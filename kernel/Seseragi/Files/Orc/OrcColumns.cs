using System.Runtime.InteropServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// Decodes one ORC column (and its subtree) of a stripe into a native Arrow builder. A column has a value for each slot
/// its parent holds (a struct's fields one per non-null struct, a list's items one per item of its non-null lists, a
/// union's member one per row choosing it); here each decoder appends a slot per row of its parent's level, given the
/// parent's mask (a byte per row, zero where the parent has no value for the child: then the child's slot is null),
/// so that Arrow's layout (children as long as their parents) comes out directly. Its own PRESENT stream (one bit per
/// slot it has a value for) narrows the mask; its value streams hold one value per set slot, decoded densely and
/// spread over the mask (<see cref="MaskExpand"/>).
/// </summary>
internal abstract class OrcColumn(int column, string path)
{
    /// <summary>The ORC column id.</summary>
    public int Column { get; } = column;

    /// <summary>The column's path (for messages).</summary>
    public string Path { get; } = path;

    /// <summary>Appends <paramref name="rows"/> slots to <paramref name="builder"/>; <paramref name="parent"/> is empty when every slot's parent has a value.</summary>
    public abstract void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder);

    /// <summary>Creates the decoders of the subtree at <paramref name="column"/>, whose Arrow type <paramref name="type"/> the schema gave it.</summary>
    public static OrcColumn Create(OrcSchema schema, int column, string path, IArrowType type)
    {
        OrcType orc = schema.Types[column];
        return orc.Kind switch
        {
            OrcTypeKind.Boolean => new BooleanColumn(column, path),
            OrcTypeKind.Byte => new ByteColumn(column, path),
            OrcTypeKind.Short => new IntegerColumn<short>(column, path),
            OrcTypeKind.Int => new IntegerColumn<int>(column, path),
            OrcTypeKind.Long when type is Time64Type => new TimeColumn(column, path),
            OrcTypeKind.Long => new IntegerColumn<long>(column, path),
            OrcTypeKind.Date => new IntegerColumn<int>(column, path),
            OrcTypeKind.Float => new FloatColumn<float>(column, path),
            OrcTypeKind.Double => new FloatColumn<double>(column, path),
            OrcTypeKind.Binary when type is FixedSizeBinaryType f => new BytesColumn(column, path, f.ByteWidth),
            OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char or OrcTypeKind.Binary => new BytesColumn(column, path, views: type is StringViewType or BinaryViewType),
            OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant => new TimestampColumn(column, path, orc.Kind == OrcTypeKind.TimestampInstant, (TimestampType)type),
            OrcTypeKind.Decimal => new DecimalColumn(column, path, (Decimal128Type)type),
            OrcTypeKind.List => new ListColumn(column, path, Create(schema, orc.Subtypes[0], path + ".item", ((ListType)type).ValueDataType)),
            OrcTypeKind.Map => new MapColumn(column, path,
                Create(schema, orc.Subtypes[0], path + ".key", ((MapType)type).KeyField.DataType),
                Create(schema, orc.Subtypes[1], path + ".value", ((MapType)type).ValueField.DataType)),
            OrcTypeKind.Struct when orc.Subtypes.Length == 0 => new EmptyStructColumn(column, path),
            OrcTypeKind.Struct => new StructColumn(column, path,
                [.. orc.Subtypes.Select((child, i) => Create(schema, child, $"{path}.{orc.FieldNames[i]}", ((StructType)type).Fields[i].DataType))]),
            OrcTypeKind.Union => new UnionColumn(column, path,
                [.. orc.Subtypes.Select((child, i) => Create(schema, child, $"{path}.field{i}", ((StructType)type).Fields[i + 1].DataType))]),
            _ => throw new OrcFormatException($"ORC column '{path}' has type {orc.Kind}, which this reader does not read."),
        };
    }

    /// <summary>
    /// The column's mask over <paramref name="rows"/> slots: the parent's narrowed by its PRESENT stream (empty when
    /// every slot has a value), and the number of slots with a value.
    /// </summary>
    protected ReadOnlySpan<byte> Mask(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, out int valid)
    {
        int candidates = parent.IsEmpty ? rows : parent.Length - parent.Count((byte)0);
        ReadOnlySpan<byte> present = decoding.Stream(Column, OrcStreamKind.Present);
        if (present.IsEmpty)
        {
            valid = candidates;
            return parent;
        }
        Span<byte> mask = decoding.Bytes(this, 0, rows);
        Span<byte> packed = decoding.Bytes(this, 1, (candidates + 7) >> 3);
        try
        {
            OrcRle.Booleans(present, mask[..candidates], packed);
        }
        catch (InvalidDataException e)
        {
            throw Damaged(e, OrcStreamKind.Present);
        }
        valid = candidates - mask[..candidates].Count((byte)0);
        if (!parent.IsEmpty) MaskExpand.InPlace(mask[..rows], candidates, SlotMask.FromBytes(parent));
        return valid == rows ? default : mask[..rows];
    }

    /// <summary>Decodes an integer stream (version 1 or 2 by the column's encoding) into <paramref name="values"/>.</summary>
    internal void Integers(OrcDecoding decoding, OrcStreamKind kind, Span<long> values, bool signed)
    {
        if (values.IsEmpty) return;
        ReadOnlySpan<byte> stream = decoding.Stream(Column, kind);
        try
        {
            if (decoding.Stripe.Encoding(Column) is OrcEncodingKind.DirectV2 or OrcEncodingKind.DictionaryV2) OrcRle.IntegersV2(stream, values, signed);
            else OrcRle.IntegersV1(stream, values, signed);
        }
        catch (InvalidDataException e)
        {
            throw Damaged(e, kind);
        }
    }

    /// <summary>Decodes a byte run-length stream into <paramref name="values"/>.</summary>
    protected void Bytes(OrcDecoding decoding, OrcStreamKind kind, Span<byte> values)
    {
        if (values.IsEmpty) return;
        ReadOnlySpan<byte> stream = decoding.Stream(Column, kind);
        try
        {
            OrcRle.Bytes(stream, values);
        }
        catch (InvalidDataException e)
        {
            throw Damaged(e, kind);
        }
    }

    /// <summary>The error of a damaged stream, naming the column and stripe.</summary>
    protected OrcFormatException Damaged(InvalidDataException e, OrcStreamKind kind) =>
        new($"ORC column '{Path}' is damaged ({kind} stream): {e.Message}", e);

    protected OrcFormatException Invalid(OrcDecoding decoding, string what) => new($"ORC column '{Path}' of stripe {decoding.Stripe.Index}: {what}.");
}

/// <summary>
/// The state of decoding one stripe: the stripe, and the scratch buffers and decompressed streams of its columns
/// (native, reused across stripes). Each column a reader decodes has a decoding of its own (<see cref="For"/>), so that
/// columns may decode side by side.
/// </summary>
internal sealed class OrcDecoding : IDisposable
{
    private readonly Dictionary<(OrcColumn, int), NativeArray<byte>> _bytes = [];
    private readonly Dictionary<(OrcColumn, int), NativeArray<long>> _longs = [];
    private readonly List<NativeByteBuffer> _streams = [];
    private readonly List<OrcDecoding> _columns = [];
    private int _streamsUsed;

    public OrcStripe Stripe { get; private set; } = null!;

    /// <summary>Starts decoding <paramref name="stripe"/> (the streams decompressed for the previous one are let go).</summary>
    public void Begin(OrcStripe stripe)
    {
        Stripe = stripe;
        _streamsUsed = 0;
    }

    /// <summary>
    /// The decoding of the reader's decoded column <paramref name="column"/> (by its place among them), begun on this
    /// decoding's stripe; called on the thread that began this one, before the columns' decodes start.
    /// </summary>
    public OrcDecoding For(int column)
    {
        while (_columns.Count <= column) _columns.Add(new OrcDecoding());
        OrcDecoding decoding = _columns[column];
        decoding.Begin(Stripe);
        return decoding;
    }

    /// <summary>A stream of the stripe, decompressed; valid until the next <see cref="Begin"/>.</summary>
    public ReadOnlySpan<byte> Stream(int column, OrcStreamKind kind)
    {
        if (!Stripe.Has(column, kind)) return default;
        if (_streamsUsed == _streams.Count) _streams.Add(new NativeByteBuffer(0, pooled: true));
        return Stripe.Stream(column, kind, _streams[_streamsUsed++]);
    }

    /// <summary>Scratch byte buffer <paramref name="slot"/> of <paramref name="owner"/>, at least <paramref name="length"/> long.</summary>
    public Span<byte> Bytes(OrcColumn owner, int slot, int length) => Scratch(_bytes, owner, slot, length);

    /// <summary>Scratch long buffer <paramref name="slot"/> of <paramref name="owner"/>, at least <paramref name="length"/> long.</summary>
    public Span<long> Longs(OrcColumn owner, int slot, int length) => Scratch(_longs, owner, slot, length);

    private static Span<T> Scratch<T>(Dictionary<(OrcColumn, int), NativeArray<T>> buffers, OrcColumn owner, int slot, int length) where T : unmanaged
    {
        if (!buffers.TryGetValue((owner, slot), out var buffer)) buffers[(owner, slot)] = buffer = new NativeArray<T>(Math.Max(length, 64));
        // Scratch keeps nothing between uses: grown without its contents.
        buffer.Reserve(length);
        return buffer.AsSpan(0, length);
    }

    public void Dispose()
    {
        foreach (var buffer in _bytes.Values) buffer.Dispose();
        foreach (var buffer in _longs.Values) buffer.Dispose();
        foreach (var buffer in _streams) buffer.Release();
        foreach (OrcDecoding column in _columns) column.Dispose();
        _bytes.Clear();
        _longs.Clear();
        _streams.Clear();
        _columns.Clear();
    }
}

internal sealed class BooleanColumn(int column, string path) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        Span<byte> values = decoding.Bytes(this, 2, rows);
        Span<byte> packed = decoding.Bytes(this, 3, (valid + 7) >> 3);
        ReadOnlySpan<byte> data = decoding.Stream(Column, OrcStreamKind.Data);
        try
        {
            OrcRle.Booleans(data, values[..valid], packed);
        }
        catch (InvalidDataException e)
        {
            throw Damaged(e, OrcStreamKind.Data);
        }
        if (!mask.IsEmpty) MaskExpand.InPlace(values, valid, SlotMask.FromBytes(mask));
        ((NativeBooleanBuilder)builder).AppendValues(values, mask);
    }
}

internal sealed class ByteColumn(int column, string path) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var bytes = (NativeFixedWidthBuilder<sbyte>)builder;
        Span<sbyte> slots = mask.IsEmpty ? bytes.AppendSlots(rows) : bytes.AppendUninitializedSlots(SlotMask.FromBytes(mask));
        Bytes(decoding, OrcStreamKind.Data, MemoryMarshal.AsBytes(slots)[..valid]);
        if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, SlotMask.FromBytes(mask));
    }
}

/// <summary>SHORT, INT, LONG and DATE: signed integers of the column's width (DATE: days since 1970-01-01).</summary>
internal sealed class IntegerColumn<T>(int column, string path) : OrcColumn(column, path) where T : unmanaged, System.Numerics.IBinaryInteger<T>, System.Numerics.IMinMaxValue<T>
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<T>)builder;
        Span<T> slots = mask.IsEmpty ? values.AppendSlots(rows) : values.AppendUninitializedSlots(SlotMask.FromBytes(mask));
        if (typeof(T) == typeof(long))
        {
            Integers(decoding, OrcStreamKind.Data, MemoryMarshal.Cast<T, long>(slots)[..valid], signed: true);
        }
        else
        {
            Span<long> wide = decoding.Longs(this, 0, valid);
            Integers(decoding, OrcStreamKind.Data, wide, signed: true);
            long min = long.CreateTruncating(T.MinValue), max = long.CreateTruncating(T.MaxValue);
            for (int i = 0; i < valid; i++)
            {
                long v = wide[i];
                if (v < min || v > max) throw Invalid(decoding, $"value {v} does not fit its {typeof(T).Name} type");
                slots[i] = T.CreateTruncating(v);
            }
        }
        if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, SlotMask.FromBytes(mask));
    }
}

/// <summary>LONG read as microseconds of the day (Iceberg's time): each value within a day, else refused.</summary>
internal sealed class TimeColumn(int column, string path) : OrcColumn(column, path)
{
    private const long MicrosPerDay = 86_400_000_000;

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<long>)builder;
        Span<long> slots = mask.IsEmpty ? values.AppendSlots(rows) : values.AppendUninitializedSlots(SlotMask.FromBytes(mask));
        Integers(decoding, OrcStreamKind.Data, slots[..valid], signed: true);
        for (int i = 0; i < valid; i++)
        {
            if ((ulong)slots[i] >= MicrosPerDay)
                throw Invalid(decoding, $"value {i} ({slots[i]}) is not a time of day in microseconds (0 to 86399999999)");
        }
        if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, SlotMask.FromBytes(mask));
    }
}

/// <summary>FLOAT and DOUBLE: IEEE 754 values, little-endian, one per value.</summary>
internal sealed class FloatColumn<T>(int column, string path) : OrcColumn(column, path) where T : unmanaged
{
    public override unsafe void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<T>)builder;
        Span<T> slots = mask.IsEmpty ? values.AppendSlots(rows) : values.AppendUninitializedSlots(SlotMask.FromBytes(mask));
        ReadOnlySpan<byte> data = decoding.Stream(Column, OrcStreamKind.Data);
        int bytes = valid * sizeof(T);
        if (data.Length < bytes) throw Invalid(decoding, $"its DATA stream holds {data.Length} bytes for {valid} values");
        data[..bytes].CopyTo(MemoryMarshal.AsBytes(slots));
        if (!BitConverter.IsLittleEndian) throw new PlatformNotSupportedException("Big-endian platforms are not supported.");
        if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, SlotMask.FromBytes(mask));
    }
}

/// <summary>
/// STRING, VARCHAR, CHAR and BINARY: bytes with their lengths (DIRECT), or indices into a dictionary of them
/// (DICTIONARY). With <paramref name="width"/>, a BINARY read as fixed-size binaries of that width (a value of another
/// length is refused); with <paramref name="views"/>, read as views (Utf8View, BinaryView): a dictionary's bytes added
/// to the batch once and each value its entry's view, a DIRECT value of more than 12 bytes copied, a shorter one inline.
/// </summary>
internal sealed class BytesColumn(int column, string path, int width = 0, bool views = false) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        if (decoding.Stripe.Encoding(Column) is OrcEncodingKind.Dictionary or OrcEncodingKind.DictionaryV2) Dictionary(decoding, rows, mask, valid, builder);
        else Direct(decoding, rows, mask, valid, builder);
    }

    private void Direct(OrcDecoding decoding, int rows, ReadOnlySpan<byte> mask, int valid, NativeColumnBuilder builder)
    {
        Span<long> wide = decoding.Longs(this, 0, valid);
        Integers(decoding, OrcStreamKind.Length, wide, signed: false);
        ReadOnlySpan<byte> blob = decoding.Stream(Column, OrcStreamKind.Data);
        Span<int> starts = Ints(decoding, 2, valid), lengths = Ints(decoding, 3, valid);
        long longBytes = Lay(decoding, wide, blob.Length, starts, lengths, "value", "DATA");
        Append(decoding, rows, mask, blob, starts, lengths, blob.Length, longBytes, builder);
    }

    private void Dictionary(OrcDecoding decoding, int rows, ReadOnlySpan<byte> mask, int valid, NativeColumnBuilder builder)
    {
        uint declared = decoding.Stripe.DictionarySize(Column);
        // (its views take 16 bytes an entry)
        if (declared > int.MaxValue / 16) throw Invalid(decoding, $"its dictionary declares {declared} entries");
        int size = (int)declared;
        Span<long> wide = decoding.Longs(this, 1, size);
        Integers(decoding, OrcStreamKind.Length, wide, signed: false);
        ReadOnlySpan<byte> blob = decoding.Stream(Column, OrcStreamKind.DictionaryData);
        Span<int> entryStarts = Ints(decoding, 4, size), entryLengths = Ints(decoding, 5, size);
        long longEntries = Lay(decoding, wide, blob.Length, entryStarts, entryLengths, "dictionary entry", "DICTIONARY_DATA");
        Span<long> wideIndices = decoding.Longs(this, 0, valid);
        Integers(decoding, OrcStreamKind.Data, wideIndices, signed: false);
        Span<int> indices = Ints(decoding, 6, valid);
        for (int i = 0; i < valid; i++)
        {
            long index = wideIndices[i];
            if ((ulong)index >= (ulong)size) throw Invalid(decoding, $"value {i} refers to dictionary entry {index} of {size}");
            indices[i] = (int)index;
        }
        if (views && width == 0)
        {
            // The entries' views once, over the dictionary's bytes added to the batch (when an entry is not inline);
            // each value a 16-byte copy of its entry's.
            var viewBuilder = (NativeBinaryViewBuilder)builder;
            int buffer = longEntries > 0 ? viewBuilder.AddBuffer(blob) : 0;
            Span<Int128> entries = MemoryMarshal.Cast<byte, Int128>(decoding.Bytes(this, 7, checked(size * 16)));
            for (int e = 0; e < size; e++) entries[e] = NativeBinaryViewBuilder.View(blob.Slice(entryStarts[e], entryLengths[e]), buffer, entryStarts[e]);
            if (mask.IsEmpty) NonTemporal.Gather<Int128>(entries, indices, viewBuilder.AppendViewSlots(rows));
            else MaskExpand.Gather<Int128>(entries, indices, viewBuilder.AppendUninitializedViewSlots(SlotMask.FromBytes(mask)), SlotMask.FromBytes(mask));
            return;
        }
        Span<int> starts = Ints(decoding, 2, valid), lengths = Ints(decoding, 3, valid);
        long total = 0, longBytes = 0;
        for (int i = 0; i < valid; i++)
        {
            int index = indices[i], length = entryLengths[index];
            starts[i] = entryStarts[index];
            lengths[i] = length;
            total += length;
            if (length > NativeBinaryViewBuilder.MaxInline) longBytes += length;
        }
        Append(decoding, rows, mask, blob, starts, lengths, total, longBytes, builder);
    }

    /// <summary>
    /// The values' places in a stream of <paramref name="blobLength"/> bytes, one after another by their
    /// <paramref name="wide"/> lengths, each checked against the bytes left; the bytes of those not inline in a view.
    /// </summary>
    private long Lay(OrcDecoding decoding, ReadOnlySpan<long> wide, int blobLength, Span<int> starts, Span<int> lengths, string what, string stream)
    {
        int at = 0;
        long longBytes = 0;
        for (int i = 0; i < wide.Length; i++)
        {
            // Each length against the room left (a sum checked afterwards could wrap around).
            long length = wide[i];
            if ((ulong)length > (ulong)(blobLength - at))
                throw Invalid(decoding, $"{what} {i} has length {length}, beyond the {blobLength - at} bytes left of a {blobLength}-byte {stream} stream");
            starts[i] = at;
            lengths[i] = (int)length;
            at += (int)length;
            if (length > NativeBinaryViewBuilder.MaxInline) longBytes += length;
        }
        return longBytes;
    }

    /// <summary>The values (dense, one per set slot of <paramref name="mask"/>, <paramref name="total"/> bytes) appended as the builder's type.</summary>
    private void Append(OrcDecoding decoding, int rows, ReadOnlySpan<byte> mask, ReadOnlySpan<byte> blob, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths,
        long total, long longBytes, NativeColumnBuilder builder)
    {
        if (width > 0) Fixed(decoding, rows, mask, blob, starts, lengths, (NativeFixedSizeBinaryBuilder)builder);
        else if (views) ((NativeBinaryViewBuilder)builder).AppendValues(blob, starts, lengths, SlotMask.FromBytes(mask), longBytes);
        else
        {
            if (total > int.MaxValue) throw Invalid(decoding, "its values in one stripe exceed 2 GB");
            ((NativeBinaryBuilder)builder).AppendValues(blob, starts, lengths, mask, total);
        }
    }

    /// <summary>The values (dense, one per set slot of <paramref name="mask"/>) as fixed-size binaries, each of the width.</summary>
    private void Fixed(OrcDecoding decoding, int rows, ReadOnlySpan<byte> mask, ReadOnlySpan<byte> blob, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths,
        NativeFixedSizeBinaryBuilder builder)
    {
        for (int i = 0; i < lengths.Length; i++)
        {
            if (lengths[i] != width) throw Invalid(decoding, $"value {i} has {lengths[i]} bytes, not the {width} of the fixed-size binary it is read as");
        }
        Span<byte> slots = builder.AppendSlots(rows, mask);
        int next = 0;
        for (int r = 0; r < rows; r++)
        {
            if (!mask.IsEmpty && mask[r] == 0) continue;
            blob.Slice(starts[next++], width).CopyTo(slots.Slice(r * width, width));
        }
    }

    /// <summary>Scratch int buffer <paramref name="slot"/>, <paramref name="length"/> long.</summary>
    private Span<int> Ints(OrcDecoding decoding, int slot, int length) => MemoryMarshal.Cast<byte, int>(decoding.Bytes(this, slot, checked(length * 4)));
}

/// <summary>
/// TIMESTAMP and TIMESTAMP_INSTANT: seconds from 2015-01-01 00:00:00 (in the writer's zone for TIMESTAMP, UTC for
/// TIMESTAMP_INSTANT) and nanoseconds (trailing zeros counted in the low 3 bits; negative from ORC's C++ writer, which
/// splits values before 1970 by truncation). A TIMESTAMP reads as the writer's wall clock, an instant as UTC, as ORC's
/// C++ reader (pyarrow) gives them.
/// </summary>
internal sealed class TimestampColumn(int column, string path, bool instant, TimestampType type) : OrcColumn(column, path)
{
    private const long Base2015 = 1_420_070_400;

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<long>)builder;
        Span<long> slots = mask.IsEmpty ? values.AppendSlots(rows) : values.AppendUninitializedSlots(SlotMask.FromBytes(mask));
        Span<long> seconds = slots[..valid], nanos = decoding.Longs(this, 0, valid);
        Integers(decoding, OrcStreamKind.Data, seconds, signed: true);
        Integers(decoding, OrcStreamKind.Secondary, nanos, signed: false);
        string? zone = instant ? null : decoding.Stripe.Footer.WriterTimezone;
        TimeZoneOffsets? offsets = zone is null or "UTC" or "GMT" or "Etc/UTC" or "Etc/GMT" or "Z" ? null
            : TimeZoneOffsets.For(zone) ?? throw Invalid(decoding, $"its writer's time zone '{zone}' is unknown to this system");
        long epoch = Base2015 - (offsets?.OffsetAt(Base2015) ?? 0);
        switch (type.Unit)
        {
            case TimeUnit.Second: Convert<Seconds>(decoding, seconds, nanos, epoch, offsets); break;
            case TimeUnit.Millisecond: Convert<Milliseconds>(decoding, seconds, nanos, epoch, offsets); break;
            case TimeUnit.Microsecond: Convert<Microseconds>(decoding, seconds, nanos, epoch, offsets); break;
            default: Convert<Nanoseconds>(decoding, seconds, nanos, epoch, offsets); break;
        }
        if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, SlotMask.FromBytes(mask));
    }

    /// <summary>
    /// The values (seconds in <paramref name="seconds"/>, encoded nanoseconds in <paramref name="nanos"/>) in the unit,
    /// in place: a loop per unit, whose divisions by constants compile to multiplications.
    /// </summary>
    private void Convert<TUnit>(OrcDecoding decoding, Span<long> seconds, ReadOnlySpan<long> nanos, long epoch, TimeZoneOffsets? offsets)
        where TUnit : struct, IUnit
    {
        long perSecond = TUnit.PerSecond, divisor = 1_000_000_000 / TUnit.PerSecond;
        // Within these seconds a value in the unit cannot overflow (beyond them it is checked).
        long safe = long.MaxValue / perSecond - 1;
        ReadOnlySpan<long> powers = PowersOfTen.Longs;
        for (int i = 0; i < seconds.Length; i++)
        {
            long encoded = nanos[i];
            int zeros = (int)(encoded & 7);
            // Trailing zeros counted in the low 3 bits: code z stands for z + 1 of them.
            long nano = zeros == 0 ? encoded >> 3 : (encoded >> 3) * powers[zeros + 1];
            // ORC's C++ writer (pyarrow) splits values before 1970 by truncation: their nanoseconds are negative.
            if (nano is > 999_999_999 or < -999_999_999) throw Invalid(decoding, $"value {i} has {nano} nanoseconds");
            long utc = seconds[i] + epoch;
            long wall = offsets is null ? utc : utc + offsets.OffsetAt(utc);
            // Writers that truncated negative seconds toward zero: as ORC's readers correct them.
            if (wall < 0 && nano > 999_999) wall--;
            if (divisor != 1 && nano % divisor != 0)
                throw Invalid(decoding, $"value {i} ({Shown(wall, nano)}) has a fraction finer than the {type.Unit} unit asked for");
            seconds[i] = wall > -safe && wall < safe ? wall * perSecond + nano / divisor : Checked(decoding, i, wall, nano, perSecond, divisor);
        }
    }

    /// <summary>
    /// A value near the ends of the unit's range, checked: one in the range's first second (a negative second and a
    /// positive fraction) counted from the second after it, whose whole units do not pass the range's end.
    /// </summary>
    private long Checked(OrcDecoding decoding, int i, long wall, long nano, long perSecond, long divisor)
    {
        try
        {
            long fraction = nano / divisor;
            return wall < 0 && fraction > 0 ? checked((wall + 1) * perSecond + (fraction - perSecond)) : checked(wall * perSecond + fraction);
        }
        catch (OverflowException)
        {
            throw Invalid(decoding, $"value {i} ({Shown(wall, nano)}) is out of the {type.Unit} range of Arrow timestamps; "
                + "read the column with a coarser unit (a given schema declaring it as microseconds, say)");
        }
    }

    private interface IUnit
    {
        static abstract long PerSecond { get; }
    }

    private readonly struct Seconds : IUnit { public static long PerSecond => 1; }

    private readonly struct Milliseconds : IUnit { public static long PerSecond => 1_000; }

    private readonly struct Microseconds : IUnit { public static long PerSecond => 1_000_000; }

    private readonly struct Nanoseconds : IUnit { public static long PerSecond => 1_000_000_000; }

    private static string Shown(long seconds, long nanos) =>
        seconds is >= -62_135_596_800 and <= 253_402_300_799
            ? DateTime.UnixEpoch.AddSeconds(seconds).ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + $".{nanos:D9}"
            : $"{seconds} s {nanos} ns from 1970";
}

/// <summary>DECIMAL: unscaled values as unbounded zigzag varints, and each value's scale (SECONDARY), brought to the column's scale exactly.</summary>
internal sealed class DecimalColumn(int column, string path, Decimal128Type type) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<Int128>)builder;
        Span<Int128> slots = mask.IsEmpty ? values.AppendSlots(rows) : values.AppendUninitializedSlots(SlotMask.FromBytes(mask));
        ReadOnlySpan<byte> data = decoding.Stream(Column, OrcStreamKind.Data);
        Span<long> scales = decoding.Longs(this, 0, valid);
        Integers(decoding, OrcStreamKind.Secondary, scales, signed: true);
        ReadOnlySpan<Int128> powers = PowersOfTen.Int128s;
        Int128 limit = powers[type.Precision];
        // Most values are of the column's scale and fit 64 bits: read and checked as longs (from 19 digits every long fits).
        bool longsChecked = type.Precision <= 18;
        long most = longsChecked ? (long)limit : long.MaxValue;
        int pos = 0;
        for (int i = 0; i < valid; i++)
        {
            long scale = scales[i];
            if (scale == type.Scale && Varint.TryRead(data, ref pos, out ulong small))
            {
                long unscaled = Varint.ZigZag(small);
                if (longsChecked && (unscaled >= most || unscaled <= -most)) throw Unfit(decoding, i, unscaled, type.Scale);
                slots[i] = unscaled;
                continue;
            }
            // Another scale, or a value beyond 64 bits (the 64-bit read leaves the position where it was).
            if (!Varint.TryRead128(data, ref pos, out UInt128 raw)) throw Invalid(decoding, $"value {i}'s varint is damaged or runs past the DATA stream");
            Int128 value = Varint.ZigZag(raw);
            if (scale != type.Scale)
            {
                if (scale < 0 || scale > 38) throw Invalid(decoding, $"value {i} has scale {scale}");
                if (scale < type.Scale)
                {
                    Int128 factor = powers[type.Scale - (int)scale];
                    // (no Abs: the most negative value has none)
                    if (value >= limit / factor || value <= -(limit / factor)) throw Unfit(decoding, i, value, (int)scale);
                    value *= factor;
                }
                else
                {
                    Int128 factor = powers[(int)scale - type.Scale];
                    if (value % factor != 0) throw Unfit(decoding, i, value, (int)scale);
                    value /= factor;
                }
            }
            if (value >= limit || value <= -limit) throw Unfit(decoding, i, value, type.Scale);
            slots[i] = value;
        }
        if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, SlotMask.FromBytes(mask));
    }

    private OrcFormatException Unfit(OrcDecoding decoding, int i, Int128 unscaled, int scale) =>
        Invalid(decoding, $"value {i} ({unscaled} × 10^-{scale}) does not fit decimal({type.Precision}, {type.Scale}) exactly; "
            + "read the column as a decimal that holds it (a given schema declaring a larger precision or scale)");
}

internal sealed class ListColumn(int column, string path, OrcColumn items) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var list = (NativeListBuilder)builder;
        int total = Lengths(this, decoding, rows, valid, mask, out ReadOnlySpan<int> lengths);
        list.AppendLists(lengths, mask);
        items.Read(decoding, total, default, list.Values);
    }

    /// <summary>The lengths of the lists (or maps) over the rows (0 for nulls) and their sum.</summary>
    internal static int Lengths(OrcColumn owner, OrcDecoding decoding, int rows, int valid, ReadOnlySpan<byte> mask, out ReadOnlySpan<int> lengths)
    {
        Span<long> wide = decoding.Longs(owner, 0, valid);
        owner.Integers(decoding, OrcStreamKind.Length, wide, signed: false);
        Span<int> slots = MemoryMarshal.Cast<byte, int>(decoding.Bytes(owner, 2, rows * 4));
        long total = 0;
        for (int i = 0; i < valid; i++)
        {
            long length = wide[i];
            // Each length against the room left (a sum checked afterwards could wrap around).
            if ((ulong)length > (ulong)(int.MaxValue - total))
                throw new OrcFormatException($"ORC column '{owner.Path}' of stripe {decoding.Stripe.Index}: list {i} has length {length}, more than 2^31 items in one stripe with the lists before it.");
            total += length;
            slots[i] = (int)length;
        }
        if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, SlotMask.FromBytes(mask));
        lengths = slots;
        return (int)total;
    }
}

internal sealed class MapColumn(int column, string path, OrcColumn keys, OrcColumn values) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var map = (NativeListBuilder)builder;
        int total = ListColumn.Lengths(this, decoding, rows, valid, mask, out ReadOnlySpan<int> lengths);
        map.AppendLists(lengths, mask);
        var entries = (NativeStructBuilder)map.Values;
        long nullsBefore = entries.Children[0].NullCount;
        keys.Read(decoding, total, default, entries.Children[0]);
        if (entries.Children[0].NullCount != nullsBefore)
            throw Invalid(decoding, "a map key is null, which Arrow maps cannot hold");
        values.Read(decoding, total, default, entries.Children[1]);
        entries.EndStructs(total);
    }
}

internal sealed class StructColumn(int column, string path, OrcColumn[] fields) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out _);
        var structs = (NativeStructBuilder)builder;
        for (int i = 0; i < fields.Length; i++) fields[i].Read(decoding, rows, mask, structs.Children[i]);
        if (mask.IsEmpty) structs.EndStructs(rows);
        else structs.EndStructs(mask);
    }
}

/// <summary>A struct without fields: read as nulls (Arrow has no struct without fields).</summary>
internal sealed class EmptyStructColumn(int column, string path) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        for (int i = 0; i < rows; i++) builder.AppendNull();
    }
}

/// <summary>UNION: a tag per value (byte runs) choosing a member; read as a struct of the tag and a field per member.</summary>
internal sealed class UnionColumn(int column, string path, OrcColumn[] members) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var structs = (NativeStructBuilder)builder;
        var tagBuilder = (NativeFixedWidthBuilder<sbyte>)structs.Children[0];
        Span<sbyte> tags = mask.IsEmpty ? tagBuilder.AppendSlots(rows) : tagBuilder.AppendUninitializedSlots(SlotMask.FromBytes(mask));
        Span<byte> dense = MemoryMarshal.AsBytes(tags);
        Bytes(decoding, OrcStreamKind.Data, dense[..valid]);
        for (int i = 0; i < valid; i++)
        {
            if (dense[i] >= members.Length) throw Invalid(decoding, $"value {i} has tag {dense[i]} of {members.Length} members");
        }
        if (!mask.IsEmpty) MaskExpand.InPlace(tags, valid, SlotMask.FromBytes(mask));
        Span<byte> chosen = decoding.Bytes(this, 4, rows);
        for (int m = 0; m < members.Length; m++)
        {
            for (int r = 0; r < rows; r++) chosen[r] = (byte)((mask.IsEmpty || mask[r] != 0) && tags[r] == m ? 1 : 0);
            members[m].Read(decoding, rows, chosen, structs.Children[m + 1]);
        }
        if (mask.IsEmpty) structs.EndStructs(rows);
        else structs.EndStructs(mask);
    }
}
