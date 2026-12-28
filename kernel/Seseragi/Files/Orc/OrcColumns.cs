using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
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

    /// <summary>The decoders of the column's children (none: a leaf).</summary>
    protected virtual OrcColumn[] Children => [];

    /// <summary>Whether a column of this subtree reads a dictionary of <paramref name="stripe"/> (see <see cref="OrcStripe.Dictionary"/>).</summary>
    public bool HasDictionary(OrcStripe stripe) => OwnDictionary(stripe) || Array.Exists(Children, c => c.HasDictionary(stripe));

    /// <summary>
    /// Loads the dictionaries of <paramref name="decoding"/>'s stripe that the columns of this subtree read, with that
    /// decoding (one of its own: the decodes of the stripe's slices then find them loaded).
    /// </summary>
    public void LoadDictionaries(OrcDecoding decoding)
    {
        if (OwnDictionary(decoding.Stripe)) LoadOwnDictionary(decoding);
        foreach (OrcColumn child in Children) child.LoadDictionaries(decoding);
    }

    /// <summary>Whether the column itself reads a dictionary of <paramref name="stripe"/>.</summary>
    protected virtual bool OwnDictionary(OrcStripe stripe) => false;

    /// <summary>Loads the column's own dictionary (see <see cref="OwnDictionary"/>).</summary>
    protected virtual void LoadOwnDictionary(OrcDecoding decoding) { }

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
        if (decoding.Stripe.Length(Column, OrcStreamKind.Present) == 0)
        {
            valid = candidates;
            return parent;
        }
        OrcSeekPosition at = decoding.At(Column, OrcStreamKind.Present);
        ReadOnlySpan<byte> present = decoding.Stream(Column, OrcStreamKind.Present);
        Span<byte> mask = decoding.Bytes(this, 0, rows);
        Span<byte> packed = decoding.Bytes(this, 1, (candidates + 15) >> 3);
        try
        {
            OrcRle.Booleans(present, mask[..candidates], packed, at.Skip, at.Bits);
        }
        catch (InvalidDataException e)
        {
            throw Damaged(e, OrcStreamKind.Present);
        }
        valid = candidates - mask[..candidates].Count((byte)0);
        if (!parent.IsEmpty) MaskExpand.InPlace(mask[..rows], candidates, SlotMask.FromBytes(parent));
        return valid == rows ? default : mask[..rows];
    }

    /// <summary>
    /// The rows decoded at a time where a column's values pass through scratch: a block whose scratch stays in the
    /// core's caches, instead of buffers as long as the stripe that go out to memory and back.
    /// </summary>
    protected const int BlockRows = 4096;

    /// <summary>
    /// An integer stream of the column (version 1 or 2 by its encoding) to read <paramref name="values"/> values of a
    /// block at a time (<see cref="Next"/>; none: the stream is not even decompressed); <paramref name="run"/> holds
    /// <see cref="IntegerRuns.MaxRun"/> values. From a row group's position, the values of its run before the group's
    /// first are passed over.
    /// </summary>
    internal IntegerRuns Runs(OrcDecoding decoding, OrcStreamKind kind, int values, bool signed, Span<long> run)
    {
        bool v2 = decoding.Stripe.Encoding(Column) is OrcEncodingKind.DirectV2 or OrcEncodingKind.DictionaryV2;
        if (values == 0) return new([], v2, signed, run);
        var runs = new IntegerRuns(decoding.Window(Column, kind), v2, signed, run);
        long skip = decoding.At(Column, kind).Skip;
        if (skip > 0)
        {
            try
            {
                runs.Skip(skip);
            }
            catch (InvalidDataException e)
            {
                throw Damaged(e, kind);
            }
        }
        return runs;
    }

    /// <summary>The next <paramref name="values"/>.Length values of an integer stream of <paramref name="kind"/>.</summary>
    internal void Next(ref IntegerRuns runs, OrcStreamKind kind, Span<long> values)
    {
        try
        {
            runs.Read(values);
        }
        catch (InvalidDataException e)
        {
            throw Damaged(e, kind);
        }
    }

    /// <summary>
    /// Whether <see cref="Read"/> appends the rows alone that its decoding picks (<see cref="OrcDecoding.Pick"/>), where it does: at the top level, a leaf whose values
    /// are laid out a block at a time.
    /// </summary>
    public virtual bool Picks => false;

    /// <summary>
    /// The slots of rows <paramref name="start"/> to <paramref name="start"/> + <paramref name="count"/> appended to
    /// <paramref name="builder"/> (uninitialized under nulls), and the number of them with a value; where rows are picked, slots of scratch, of which
    /// <see cref="SpreadBlock"/> appends the rows picked.
    /// </summary>
    protected Span<T> AppendBlock<T>(OrcDecoding decoding, NativeFixedWidthBuilder<T> builder, ReadOnlySpan<byte> mask, int start, int count, out int valid) where T : unmanaged
    {
        if (decoding.Picking)
        {
            valid = mask.IsEmpty ? count : count - mask.Slice(start, count).Count((byte)0);
            return MemoryMarshal.Cast<byte, T>(decoding.Bytes(this, 8, count * Unsafe.SizeOf<T>()));
        }
        if (mask.IsEmpty)
        {
            valid = count;
            return builder.AppendSlots(count);
        }
        ReadOnlySpan<byte> block = mask.Slice(start, count);
        valid = count - block.Count((byte)0);
        return valid == count ? builder.AppendSlots(count) : builder.AppendUninitializedSlots(SlotMask.FromBytes(block));
    }

    /// <summary>
    /// Spreads a block's <paramref name="valid"/> values (dense at its start) over its slots, by the mask of rows from <paramref name="start"/>; where rows are
    /// picked, those of the block are then appended to <paramref name="builder"/>.
    /// </summary>
    protected void SpreadBlock<T>(OrcDecoding decoding, NativeFixedWidthBuilder<T> builder, Span<T> slots, int valid, ReadOnlySpan<byte> mask, int start) where T : unmanaged
    {
        int count = slots.Length;
        ReadOnlySpan<int> picked = decoding.Picking ? decoding.Picked(start, count) : default;
        if (decoding.Picking && picked.IsEmpty) return;
        if (valid != count) MaskExpand.InPlace(slots, valid, SlotMask.FromBytes(mask.Slice(start, count)));
        if (!decoding.Picking) return;
        int first = decoding.RunStart + start;
        Span<T> taken = valid == count ? builder.AppendSlots(picked.Length) : builder.AppendUninitializedSlots(SlotMask.FromBytes(PickedMask(decoding, mask.Slice(start, count), picked, first)));
        for (int i = 0; i < taken.Length; i++) taken[i] = slots[picked[i] - first];
    }

    /// <summary>The bytes of a block's <paramref name="mask"/> at the rows <paramref name="picked"/>, the block's first row being <paramref name="first"/>.</summary>
    protected ReadOnlySpan<byte> PickedMask(OrcDecoding decoding, ReadOnlySpan<byte> mask, ReadOnlySpan<int> picked, int first)
    {
        Span<byte> taken = decoding.Bytes(this, 9, picked.Length);
        for (int i = 0; i < taken.Length; i++) taken[i] = mask[picked[i] - first];
        return taken;
    }

    /// <summary>Decodes a byte run-length stream into <paramref name="values"/>.</summary>
    protected void Bytes(OrcDecoding decoding, OrcStreamKind kind, Span<byte> values)
    {
        if (values.IsEmpty) return;
        ReadOnlySpan<byte> stream = decoding.Stream(Column, kind);
        try
        {
            OrcRle.Bytes(stream, values, decoding.At(Column, kind).Skip);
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
/// The state of decoding one stripe: the stripe, and the scratch buffers, decompressed streams and stream windows of its
/// columns (native, reused across stripes). Each column a reader decodes has a decoding of its own (<see cref="For"/>), so that
/// columns may decode side by side. A stripe decoded as runs of row groups (<see cref="OrcStripe.Runs"/>) is decoded a
/// run at a time (<see cref="Seek"/>), each column's streams opened at the run's first group's positions; a stripe
/// decoded in slices, a slice of each column by a decoding of its own, seeked to the slice. What a column keeps for
/// the stripe across its runs and slices (a dictionary) the stripe holds (<see cref="OrcStripe.Dictionary"/>).
/// </summary>
internal sealed class OrcDecoding : IDisposable
{
    private readonly Dictionary<(OrcColumn, int), NativeArray<byte>> _bytes = [];
    private readonly Dictionary<(OrcColumn, int), NativeArray<long>> _longs = [];
    // Per stream read, its window and the run it was last begun in: begun again on the stream in the stripe's next run,
    // a window starts from the chunks it holds still (a stream begun twice in one run gets another window).
    private readonly List<(int Column, OrcStreamKind Kind, OrcStreamWindow Window, int Run)> _windows = [];
    private readonly List<OrcDecoding> _columns = [];
    private int _run;
    private int _group, _next = -1;
    private NativeArray<int>? _picks; // the rows picked, numbered in the stripe, ascending
    private int _pickedFrom, _pickedTo; // those of the run

    public OrcStripe Stripe { get; private set; } = null!;

    /// <summary>Starts decoding <paramref name="stripe"/> (the streams decompressed for the previous one are let go).</summary>
    public void Begin(OrcStripe stripe)
    {
        Stripe = stripe;
        _run++;
        _group = 0;
        _next = -1;
        _picks = null;
    }

    /// <summary>Whether of the run read a column appends some rows alone (<see cref="Pick"/>).</summary>
    public bool Picking => _picks is not null;

    /// <summary>The rows picked of the run.</summary>
    public int PickedRows => _pickedTo - _pickedFrom;

    /// <summary>Where rows are picked: the run's first row in the stripe.</summary>
    public int RunStart { get; private set; }

    /// <summary>
    /// Has the column read next (<see cref="OrcColumn.Picks"/>) append of <paramref name="run"/> the rows alone that <paramref name="rows"/> (<paramref name="count"/> of the
    /// stripe's rows, ascending) hold of it.
    /// </summary>
    public void Pick(NativeArray<int> rows, int count, OrcRun run)
    {
        ReadOnlySpan<int> all = rows.AsSpan(0, count);
        _picks = rows;
        _pickedFrom = From(all, (int)run.Start);
        _pickedTo = From(all, (int)run.End);
        RunStart = (int)run.Start;

        static int From(ReadOnlySpan<int> rows, int row) => rows.BinarySearch(row) is var at && at < 0 ? ~at : at;
    }

    /// <summary>The rows picked of <paramref name="count"/> rows from the run's row <paramref name="start"/> on, by their numbers in the stripe.</summary>
    public ReadOnlySpan<int> Picked(int start, int count)
    {
        ReadOnlySpan<int> rows = _picks!.AsSpan(_pickedFrom, PickedRows);
        int from = rows.BinarySearch(RunStart + start), to = rows.BinarySearch(RunStart + start + count);
        return rows[(from < 0 ? ~from : from)..(to < 0 ? ~to : to)];
    }

    /// <summary>
    /// Starts decoding run (or slice) <paramref name="run"/> of the stripe: streams opened from its first group's
    /// positions (the streams of the run before let go).
    /// </summary>
    public void Seek(OrcRun run)
    {
        _run++;
        _group = run.Group;
        _next = run.Next;
    }

    /// <summary>Where the run decoded starts in stream <paramref name="kind"/> of <paramref name="column"/> (its start: front to back).</summary>
    public OrcSeekPosition At(int column, OrcStreamKind kind) => _group == 0 || Stripe.Seek is not { } seek ? default : seek.Position(column, kind, _group);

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

    /// <summary>
    /// A stream of the stripe, decompressed from where the run starts in it (<see cref="At"/>: the bytes from its chunk
    /// and offset; the rest of the position is the caller's) through the chunks the run's values may lie in (to the one
    /// the next group starts in, and those after it a run of values may go on into: see <see cref="OrcSeekIndex.RunChunks"/>);
    /// valid until the next <see cref="Begin"/> or <see cref="Seek"/>.
    /// </summary>
    public ReadOnlySpan<byte> Stream(int column, OrcStreamKind kind)
    {
        if (!Stripe.Has(column, kind)) return default;
        OrcSeekPosition at = At(column, kind);
        if (Stripe.Codec == OrcCompression.None) return Stripe.Raw(column, kind, at.Chunk, out _);
        OrcStreamWindow window = Window(column, kind, at);
        long last = _next >= 0 && Stripe.Seek is { } seek && seek.Positions(column, kind) ? seek.Position(column, kind, _next).Chunk : long.MaxValue;
        // A writer that may leave chunks short: how many a run takes is not known; those starting within ORC Java's slack
        // of the next group's chunk (where the bytes read for runs of groups end; a slice's run reaching past them
        // fails the decode, which reads the stripe again whole).
        int block = Stripe.BlockSize;
        if (Stripe.Seek is { FullChunks: false } && last != long.MaxValue) last += OrcSeekIndex.SlackBytes(block);
        return window.Through(last, OrcSeekIndex.RunChunks(block));
    }

    /// <summary>
    /// A stream of the stripe to read front to back, decompressed as the reading reaches it (an empty one when the
    /// stripe has none); valid until the next <see cref="Begin"/>.
    /// </summary>
    public OrcStreamWindow Window(int column, OrcStreamKind kind) => Window(column, kind, At(column, kind));

    private OrcStreamWindow Window(int column, OrcStreamKind kind, OrcSeekPosition at)
    {
        int found = -1;
        for (int i = 0; i < _windows.Count; i++)
        {
            var (c, k, _, run) = _windows[i];
            if (c == column && k == kind && run != _run)
            {
                found = i;
                break;
            }
        }
        if (found < 0)
        {
            _windows.Add((column, kind, new OrcStreamWindow(), _run));
            found = _windows.Count - 1;
        }
        OrcStreamWindow window = _windows[found].Window;
        _windows[found] = (column, kind, window, _run);
        window.Begin(Stripe, column, kind, at);
        return window;
    }

    /// <summary>
    /// Scratch byte buffer <paramref name="slot"/> of <paramref name="owner"/>, at least <paramref name="length"/> long
    /// (its contents are not kept between uses).
    /// </summary>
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
        foreach (var (_, _, window, _) in _windows) window.Dispose();
        foreach (OrcDecoding column in _columns) column.Dispose();
        _bytes.Clear();
        _longs.Clear();
        _windows.Clear();
        _columns.Clear();
    }
}

internal sealed class BooleanColumn(int column, string path) : OrcColumn(column, path)
{
    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        Span<byte> values = decoding.Bytes(this, 2, rows);
        Span<byte> packed = decoding.Bytes(this, 3, (valid + 15) >> 3);
        ReadOnlySpan<byte> data = decoding.Stream(Column, OrcStreamKind.Data);
        OrcSeekPosition at = decoding.At(Column, OrcStreamKind.Data);
        try
        {
            OrcRle.Booleans(data, values[..valid], packed, at.Skip, at.Bits);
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
    public override bool Picks => true;

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<T>)builder;
        values.Reserve(decoding.Picking ? decoding.PickedRows : rows);
        IntegerRuns runs = Runs(decoding, OrcStreamKind.Data, valid, signed: true, stackalloc long[IntegerRuns.MaxRun]);
        // Longs straight into their slots; narrower integers decoded as longs, checked and narrowed a block at a time.
        Span<long> wide = typeof(T) == typeof(long) ? default : decoding.Longs(this, 0, Math.Min(valid, BlockRows));
        long min = long.CreateTruncating(T.MinValue), max = long.CreateTruncating(T.MaxValue);
        for (int start = 0; start < rows; start += BlockRows)
        {
            Span<T> slots = AppendBlock(decoding, values, mask, start, Math.Min(BlockRows, rows - start), out int count);
            if (typeof(T) == typeof(long)) Next(ref runs, OrcStreamKind.Data, MemoryMarshal.Cast<T, long>(slots)[..count]);
            else
            {
                Span<long> block = wide[..count];
                Next(ref runs, OrcStreamKind.Data, block);
                for (int i = 0; i < block.Length; i++)
                {
                    long v = block[i];
                    if (v < min || v > max) throw Invalid(decoding, $"value {v} does not fit its {typeof(T).Name} type");
                    slots[i] = T.CreateTruncating(v);
                }
            }
            SpreadBlock(decoding, values, slots, count, mask, start);
        }
    }
}

/// <summary>LONG read as microseconds of the day (Iceberg's time): each value within a day, else refused.</summary>
internal sealed class TimeColumn(int column, string path) : OrcColumn(column, path)
{
    public override bool Picks => true;

    private const long MicrosPerDay = 86_400_000_000;

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<long>)builder;
        values.Reserve(decoding.Picking ? decoding.PickedRows : rows);
        IntegerRuns runs = Runs(decoding, OrcStreamKind.Data, valid, signed: true, stackalloc long[IntegerRuns.MaxRun]);
        int done = 0;
        for (int start = 0; start < rows; start += BlockRows)
        {
            Span<long> slots = AppendBlock(decoding, values, mask, start, Math.Min(BlockRows, rows - start), out int count);
            Next(ref runs, OrcStreamKind.Data, slots[..count]);
            for (int i = 0; i < count; i++)
            {
                if ((ulong)slots[i] >= MicrosPerDay)
                    throw Invalid(decoding, $"value {done + i} ({slots[i]}) is not a time of day in microseconds (0 to 86399999999)");
            }
            SpreadBlock(decoding, values, slots, count, mask, start);
            done += count;
        }
    }
}

/// <summary>FLOAT and DOUBLE: IEEE 754 values, little-endian, one per value.</summary>
internal sealed class FloatColumn<T>(int column, string path) : OrcColumn(column, path) where T : unmanaged
{
    public override bool Picks => true;

    public override unsafe void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<T>)builder;
        if (!BitConverter.IsLittleEndian) throw new PlatformNotSupportedException("Big-endian platforms are not supported.");
        OrcStreamWindow data = decoding.Window(Column, OrcStreamKind.Data);
        if (data.Left is int known && known < (long)valid * sizeof(T)) throw Invalid(decoding, $"its DATA stream holds {known} bytes for {valid} values");
        // A block at a time: the values decompressed, copied and spread over their slots while in the caches.
        values.Reserve(decoding.Picking ? decoding.PickedRows : rows);
        for (int start = 0; start < rows; start += BlockRows)
        {
            Span<T> slots = AppendBlock(decoding, values, mask, start, Math.Min(BlockRows, rows - start), out int count);
            ReadOnlySpan<byte> bytes;
            try
            {
                bytes = data.Take(count * sizeof(T));
            }
            catch (InvalidDataException e)
            {
                throw Invalid(decoding, $"its DATA stream ends before its {valid} values ({e.Message})");
            }
            bytes.CopyTo(MemoryMarshal.AsBytes(slots));
            SpreadBlock(decoding, values, slots, count, mask, start);
        }
    }
}

/// <summary>
/// STRING, VARCHAR, CHAR and BINARY: bytes with their lengths (DIRECT), or indices into a dictionary of them
/// (DICTIONARY). With <paramref name="width"/>, a BINARY read as fixed-size binaries of that width (a value of another
/// length is refused); with <paramref name="views"/>, read as views (Utf8View, BinaryView): a dictionary's bytes a
/// buffer of the batch (shared by the batches of the stripe's slices, not copied) and each value its entry's view, a
/// DIRECT value of more than 12 bytes copied, a shorter one inline. A stripe's dictionary is laid out once for all its
/// runs and slices (<see cref="OrcStripe.Dictionary"/>). Values are laid out and appended a block of rows at a time.
/// </summary>
internal sealed class BytesColumn(int column, string path, int width = 0, bool views = false) : OrcColumn(column, path)
{
    public override bool Picks => true;

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        if (decoding.Stripe.Encoding(Column) is OrcEncodingKind.Dictionary or OrcEncodingKind.DictionaryV2) Dictionary(decoding, rows, mask, valid, builder);
        else Direct(decoding, rows, mask, valid, builder);
    }

    private void Direct(OrcDecoding decoding, int rows, ReadOnlySpan<byte> mask, int valid, NativeColumnBuilder builder)
    {
        IntegerRuns runs = Runs(decoding, OrcStreamKind.Length, valid, signed: false, stackalloc long[IntegerRuns.MaxRun]);
        OrcStreamWindow data = decoding.Window(Column, OrcStreamKind.Data);
        int most = Math.Min(valid, BlockRows);
        Span<long> wide = decoding.Longs(this, 0, most);
        Span<int> starts = Ints(decoding, 2, most), lengths = Ints(decoding, 3, most);
        // The values' bytes are the stream's (all of them when they are as long as it): exactly when its first chunk is
        // all of it, else at most a block more; as views, those of the values past the inline length: all but at most
        // that many bytes a value when the values are longer on average.
        long stored = 0, inline = (long)valid * NativeBinaryViewBuilder.MaxInline;
        if (width == 0 && valid > 0)
        {
            data.Ahead(1);
            stored = Math.Min(data.Left ?? data.LengthAtMost(), Array.MaxLength);
        }
        if (decoding.Picking) builder.Reserve(decoding.PickedRows);
        else builder.Reserve(rows, !views ? stored : stored > inline ? stored : 0);
        int done = 0;
        long total = 0;
        for (int start = 0; start < rows; start += BlockRows)
        {
            // The block's values laid by their lengths, then their bytes taken from the stream at once.
            int n = Math.Min(BlockRows, rows - start);
            ReadOnlySpan<byte> block = mask.IsEmpty ? default : mask.Slice(start, n);
            int count = block.IsEmpty ? n : n - block.Count((byte)0);
            Next(ref runs, OrcStreamKind.Length, wide[..count]);
            long longBytes = Lay(decoding, wide[..count], data.Left, out int laid, done, starts, lengths, "value", "DATA");
            ReadOnlySpan<byte> blob;
            try
            {
                blob = data.Take(laid);
            }
            catch (InvalidDataException e)
            {
                throw Invalid(decoding, $"values {done} to {done + count - 1} run past the end of its DATA stream ({e.Message})");
            }
            if (count == n) block = default;
            int values = count, bytes = laid;
            if (decoding.Picking)
            {
                values = Compact(decoding, start, ref n, ref block, starts, lengths);
                (longBytes, bytes) = (0, 0);
                foreach (int length in lengths[..values])
                {
                    bytes += length;
                    if (length > NativeBinaryViewBuilder.MaxInline) longBytes += length;
                }
            }
            total += bytes;
            if (n > 0) Append(decoding, n, block, blob, starts[..values], lengths[..values], done, longBytes, total, bytes, builder);
            done += count;
        }
    }

    private void Dictionary(OrcDecoding decoding, int rows, ReadOnlySpan<byte> mask, int valid, NativeColumnBuilder builder)
    {
        bool viewing = views && width == 0;
        OrcDictionary dictionary = Shared(decoding);
        int size = dictionary.Size;
        ReadOnlySpan<byte> blob = dictionary.Bytes;
        ReadOnlySpan<int> entryStarts = dictionary.Starts, entryLengths = dictionary.Lengths;
        IntegerRuns runs = Runs(decoding, OrcStreamKind.Data, valid, signed: false, stackalloc long[IntegerRuns.MaxRun]);
        int most = Math.Min(valid, BlockRows);
        Span<long> wideIndices = decoding.Longs(this, 0, most);
        Span<int> indices = Ints(decoding, 6, most);
        NativeBinaryViewBuilder? viewBuilder = null;
        ReadOnlySpan<Int128> entries = default;
        if (viewing)
        {
            // Each value a 16-byte copy of its entry's view, over the dictionary's bytes the batch shares (when an entry
            // is not inline): the batch's first data buffer (its builder holds no other, the column's values all of the
            // dictionary in a stripe).
            viewBuilder = (NativeBinaryViewBuilder)builder;
            if (dictionary.Block is { } block && viewBuilder.AddShared(block, blob.Length) is not 0 and var buffer)
                throw new InvalidOperationException($"ORC column '{Path}': its dictionary's bytes are data buffer {buffer} of a batch, not its first.");
            entries = dictionary.Views;
            viewBuilder.Reserve(decoding.Picking ? decoding.PickedRows : rows);
        }
        Span<int> starts = default, lengths = default;
        if (viewBuilder is null)
        {
            starts = Ints(decoding, 2, most);
            lengths = Ints(decoding, 3, most);
            builder.Reserve(decoding.Picking ? decoding.PickedRows : rows);
        }
        int done = 0;
        long total = 0;
        for (int start = 0; start < rows; start += BlockRows)
        {
            int n = Math.Min(BlockRows, rows - start);
            ReadOnlySpan<byte> block = mask.IsEmpty ? default : mask.Slice(start, n);
            int count = block.IsEmpty ? n : n - block.Count((byte)0);
            if (count == n) block = default;
            Next(ref runs, OrcStreamKind.Data, wideIndices[..count]);
            for (int i = 0; i < count; i++)
            {
                long index = wideIndices[i];
                if ((ulong)index >= (ulong)size) throw Invalid(decoding, $"value {done + i} refers to dictionary entry {index} of {size}");
                indices[i] = (int)index;
            }
            int read = count;
            if (decoding.Picking) count = Compact(decoding, start, ref n, ref block, indices, default);
            if (n == 0)
            {
                done += read;
                continue;
            }
            if (viewBuilder is not null)
            {
                if (block.IsEmpty) NonTemporal.Gather<Int128>(entries, indices[..count], viewBuilder.AppendViewSlots(n));
                else MaskExpand.Gather<Int128>(entries, indices[..count], viewBuilder.AppendUninitializedViewSlots(SlotMask.FromBytes(block)), SlotMask.FromBytes(block));
            }
            else
            {
                long longBytes = 0, before = total;
                for (int i = 0; i < count; i++)
                {
                    int index = indices[i], length = entryLengths[index];
                    starts[i] = entryStarts[index];
                    lengths[i] = length;
                    total += length;
                    if (length > NativeBinaryViewBuilder.MaxInline) longBytes += length;
                }
                Append(decoding, n, block, blob, starts[..count], lengths[..count], done, longBytes, total, total - before, builder);
            }
            done += read;
        }
    }

    /// <summary>
    /// Leaves of a block of <paramref name="rows"/> rows from the run's row <paramref name="start"/> on those picked: of <paramref name="values"/> (and
    /// <paramref name="others"/>, when given), dense by <paramref name="mask"/>, the values of these rows, whose number is returned; the rows and their mask are then theirs.
    /// </summary>
    private int Compact(OrcDecoding decoding, int start, ref int rows, ref ReadOnlySpan<byte> mask, Span<int> values, Span<int> others)
    {
        ReadOnlySpan<int> picked = decoding.Picked(start, rows);
        int first = decoding.RunStart + start, kept = 0;
        rows = picked.Length;
        if (mask.IsEmpty)
        {
            for (int i = 0; i < picked.Length; i++) values[i] = values[picked[i] - first];
            if (!others.IsEmpty) for (int i = 0; i < picked.Length; i++) others[i] = others[picked[i] - first];
            return picked.Length;
        }
        for (int i = 0, row = 0, at = 0; i < picked.Length; i++)
        {
            int next = picked[i] - first;
            at += next - row - mask[row..next].Count((byte)0); // the values before the row
            row = next;
            if (mask[row] == 0) continue;
            values[kept] = values[at];
            if (!others.IsEmpty) others[kept] = others[at];
            kept++;
        }
        mask = PickedMask(decoding, mask, picked, first);
        if (kept == rows) mask = default;
        return kept;
    }

    protected override bool OwnDictionary(OrcStripe stripe) => stripe.Encoding(Column) is OrcEncodingKind.Dictionary or OrcEncodingKind.DictionaryV2;

    protected override void LoadOwnDictionary(OrcDecoding decoding) => Shared(decoding);

    /// <summary>The stripe's dictionary of the column, loaded by the first decode to ask (see <see cref="OrcStripe.Dictionary"/>).</summary>
    private OrcDictionary Shared(OrcDecoding decoding)
    {
        uint declared = decoding.Stripe.DictionarySize(Column);
        // (its views take 16 bytes an entry)
        if (declared > int.MaxValue / 16) throw Invalid(decoding, $"its dictionary declares {declared} entries");
        return decoding.Stripe.Dictionary(Column, (Column: this, Decoding: decoding, Size: (int)declared, Views: views && width == 0),
            static s => s.Column.Load(s.Decoding, s.Size, s.Views));
    }

    /// <summary>
    /// The stripe's dictionary of the column (<paramref name="size"/> entries), laid out by <paramref name="decoding"/>:
    /// its bytes, each entry's place in them from the lengths, and with <paramref name="viewing"/>, the entries' views.
    /// </summary>
    private OrcDictionary Load(OrcDecoding decoding, int size, bool viewing)
    {
        var dictionary = new OrcDictionary(decoding.Stripe, Column, size);
        try
        {
            Span<long> wide = decoding.Longs(this, 1, size);
            IntegerRuns entryRuns = Runs(decoding, OrcStreamKind.Length, size, signed: false, stackalloc long[IntegerRuns.MaxRun]);
            Next(ref entryRuns, OrcStreamKind.Length, wide);
            long longEntries = Lay(decoding, wide, dictionary.Bytes.Length, out _, 0, dictionary.LaidStarts, dictionary.LaidLengths, "dictionary entry", "DICTIONARY_DATA");
            if (viewing) dictionary.Viewed(longEntries > 0);
            return dictionary;
        }
        catch
        {
            dictionary.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The places of values laid one after another by their <paramref name="wide"/> lengths from 0 on, each checked
    /// against the <paramref name="left"/> bytes left of the stream (when known; else against 2 GB, the stream checking
    /// the rest as they are taken); the bytes laid in <paramref name="laid"/>, and those of the values not inline in a
    /// view returned. <paramref name="first"/> numbers the first (for messages).
    /// </summary>
    private long Lay(OrcDecoding decoding, ReadOnlySpan<long> wide, int? left, out int laid, int first, Span<int> starts, Span<int> lengths, string what, string stream)
    {
        int place = 0, end = left ?? int.MaxValue;
        long longBytes = 0;
        for (int i = 0; i < wide.Length; i++)
        {
            // Each length against the room left (a sum checked afterwards could wrap around).
            long length = wide[i];
            if ((ulong)length > (ulong)(end - place))
            {
                throw Invalid(decoding, left is null
                    ? $"{what} {first + i} has length {length}, more than 2 GB with the values before it in a block of rows"
                    : $"{what} {first + i} has length {length}, beyond the {end - place} bytes left of its {stream} stream");
            }
            starts[i] = place;
            lengths[i] = (int)length;
            place += (int)length;
            if (length > NativeBinaryViewBuilder.MaxInline) longBytes += length;
        }
        laid = place;
        return longBytes;
    }

    /// <summary>
    /// A block of <paramref name="rows"/> rows appended as the builder's type: the values dense (the first numbered
    /// <paramref name="first"/>), one per set slot of <paramref name="mask"/> (every row when empty);
    /// <paramref name="longBytes"/> of their bytes past the inline length, <paramref name="blockBytes"/> in all, and
    /// <paramref name="total"/> those of the stripe's values so far.
    /// </summary>
    private void Append(OrcDecoding decoding, int rows, ReadOnlySpan<byte> mask, ReadOnlySpan<byte> blob, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths,
        int first, long longBytes, long total, long blockBytes, NativeColumnBuilder builder)
    {
        if (width > 0) Fixed(decoding, rows, mask, blob, starts, lengths, first, (NativeFixedSizeBinaryBuilder)builder);
        else if (views) ((NativeBinaryViewBuilder)builder).AppendValues(blob, starts, lengths, SlotMask.FromBytes(mask), longBytes);
        else
        {
            if (total > int.MaxValue) throw Invalid(decoding, "its values in one stripe exceed 2 GB");
            ((NativeBinaryBuilder)builder).AppendValues(blob, starts, lengths, mask, blockBytes);
        }
    }

    /// <summary>The values (dense, one per set slot of <paramref name="mask"/>, the first numbered <paramref name="first"/>) as fixed-size binaries, each of the width.</summary>
    private void Fixed(OrcDecoding decoding, int rows, ReadOnlySpan<byte> mask, ReadOnlySpan<byte> blob, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths,
        int first, NativeFixedSizeBinaryBuilder builder)
    {
        for (int i = 0; i < lengths.Length; i++)
        {
            if (lengths[i] != width) throw Invalid(decoding, $"value {first + i} has {lengths[i]} bytes, not the {width} of the fixed-size binary it is read as");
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
/// A string column's dictionary in a stripe, laid out once for all the stripe's decodes (<see cref="OrcStripe.Dictionary"/>),
/// then only read: its bytes (DICTIONARY_DATA, decompressed), each entry's place in them, and, read as views, each
/// entry's view, the bytes then in a block every batch of the stripe shares as a buffer
/// (<see cref="NativeBinaryViewBuilder.AddShared(SharedBlock, long)"/>). Native memory, let go with the stripe (the block kept by the
/// batches sharing it).
/// </summary>
internal sealed class OrcDictionary : IDisposable
{
    private readonly NativeByteBuffer? _decompressed;
    private readonly int _length;
    private readonly OrcStripe _stripe;
    private readonly int _column;
    private readonly NativeArray<int> _starts, _lengths;
    private NativeArray<Int128>? _views;

    /// <summary>The dictionary of <paramref name="column"/> of <paramref name="stripe"/>, of <paramref name="size"/> entries, its bytes decompressed (their places laid next).</summary>
    public OrcDictionary(OrcStripe stripe, int column, int size)
    {
        (_stripe, _column, Size) = (stripe, column, size);
        if (stripe.Has(column, OrcStreamKind.DictionaryData) && stripe.Codec != OrcCompression.None)
        {
            _decompressed = new NativeByteBuffer(0, pooled: true);
            try
            {
                _length = stripe.Stream(column, OrcStreamKind.DictionaryData, _decompressed).Length;
            }
            catch
            {
                _decompressed.Release();
                throw;
            }
        }
        else _length = stripe.Raw(column, OrcStreamKind.DictionaryData).Length;
        _starts = new NativeArray<int>(Math.Max(size, 1));
        _lengths = new NativeArray<int>(Math.Max(size, 1));
    }

    /// <summary>The number of entries.</summary>
    public int Size { get; }

    /// <summary>The dictionary's bytes.</summary>
    public ReadOnlySpan<byte> Bytes => _decompressed is null ? _stripe.Raw(_column, OrcStreamKind.DictionaryData) : _decompressed.Span[.._length];

    /// <summary>Where each entry starts in <see cref="Bytes"/>.</summary>
    public ReadOnlySpan<int> Starts => _starts.AsSpan(0, Size);

    /// <summary>Each entry's length.</summary>
    public ReadOnlySpan<int> Lengths => _lengths.AsSpan(0, Size);

    /// <summary>The places, to lay out while loading.</summary>
    internal Span<int> LaidStarts => _starts.AsSpan(0, Size);

    internal Span<int> LaidLengths => _lengths.AsSpan(0, Size);

    /// <summary>The bytes as a block batches share (read as views, when an entry is not inline; else null).</summary>
    public SharedBlock? Block { get; private set; }

    /// <summary>The entries' views, those not inline pointing into a batch's first data buffer (<see cref="Block"/>).</summary>
    public ReadOnlySpan<Int128> Views => _views is null ? default : _views.AsSpan(0, Size);

    /// <summary>
    /// Makes the entries' views (once laid out), those not inline pointing into a batch's first data buffer, the bytes
    /// copied into <see cref="Block"/> when <paramref name="shared"/>.
    /// </summary>
    public unsafe void Viewed(bool shared)
    {
        if (shared)
        {
            Block = new SharedBlock(_length);
            Bytes.CopyTo(new Span<byte>(Block.Pointer, _length));
        }
        _views = new NativeArray<Int128>(Math.Max(Size, 1));
        Span<Int128> views = _views.AsSpan(0, Size);
        ReadOnlySpan<byte> bytes = Bytes;
        ReadOnlySpan<int> starts = Starts, lengths = Lengths;
        for (int e = 0; e < views.Length; e++) views[e] = NativeBinaryViewBuilder.View(bytes.Slice(starts[e], lengths[e]), 0, starts[e]);
    }

    public void Dispose()
    {
        _starts.Dispose();
        _lengths.Dispose();
        _views?.Dispose();
        _decompressed?.Release();
        Block?.Release(); // the maker's reference: the batches sharing it keep it
        Block = null;
    }
}

/// <summary>
/// TIMESTAMP and TIMESTAMP_INSTANT: seconds from 2015-01-01 00:00:00 (in the writer's zone for TIMESTAMP, UTC for
/// TIMESTAMP_INSTANT) and nanoseconds (trailing zeros counted in the low 3 bits; negative from ORC's C++ writer, which
/// splits values before 1970 by truncation). A TIMESTAMP reads as the writer's wall clock, an instant as UTC, as ORC's
/// C++ reader (pyarrow) gives them.
/// </summary>
internal sealed class TimestampColumn(int column, string path, bool instant, TimestampType type) : OrcColumn(column, path)
{
    public override bool Picks => true;

    private const long Base2015 = 1_420_070_400;

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<long>)builder;
        string? zone = instant ? null : decoding.Stripe.Footer.WriterTimezone;
        TimeZoneOffsets? offsets = zone is null or "UTC" or "GMT" or "Etc/UTC" or "Etc/GMT" or "Z" ? null
            : TimeZoneOffsets.For(zone) ?? throw Invalid(decoding, $"its writer's time zone '{zone}' is unknown to this system");
        long epoch = Base2015 - (offsets?.OffsetAt(Base2015) ?? 0);
        values.Reserve(decoding.Picking ? decoding.PickedRows : rows);
        IntegerRuns secondRuns = Runs(decoding, OrcStreamKind.Data, valid, signed: true, stackalloc long[IntegerRuns.MaxRun]);
        IntegerRuns nanoRuns = Runs(decoding, OrcStreamKind.Secondary, valid, signed: false, stackalloc long[IntegerRuns.MaxRun]);
        Span<long> nanos = decoding.Longs(this, 0, Math.Min(valid, BlockRows));
        int done = 0;
        for (int start = 0; start < rows; start += BlockRows)
        {
            // The seconds decoded into their slots, then each value converted there.
            Span<long> slots = AppendBlock(decoding, values, mask, start, Math.Min(BlockRows, rows - start), out int count);
            Span<long> seconds = slots[..count], block = nanos[..count];
            Next(ref secondRuns, OrcStreamKind.Data, seconds);
            Next(ref nanoRuns, OrcStreamKind.Secondary, block);
            switch (type.Unit)
            {
                case TimeUnit.Second: Convert<Seconds>(decoding, seconds, block, done, epoch, offsets); break;
                case TimeUnit.Millisecond: Convert<Milliseconds>(decoding, seconds, block, done, epoch, offsets); break;
                case TimeUnit.Microsecond: Convert<Microseconds>(decoding, seconds, block, done, epoch, offsets); break;
                default: Convert<Nanoseconds>(decoding, seconds, block, done, epoch, offsets); break;
            }
            SpreadBlock(decoding, values, slots, count, mask, start);
            done += count;
        }
    }

    /// <summary>
    /// The values (seconds in <paramref name="seconds"/>, encoded nanoseconds in <paramref name="nanos"/>, the first
    /// numbered <paramref name="first"/>) in the unit, in place: a loop per unit, whose divisions by constants compile
    /// to multiplications.
    /// </summary>
    private void Convert<TUnit>(OrcDecoding decoding, Span<long> seconds, ReadOnlySpan<long> nanos, int first, long epoch, TimeZoneOffsets? offsets)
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
            if (nano is > 999_999_999 or < -999_999_999) throw Invalid(decoding, $"value {first + i} has {nano} nanoseconds");
            long utc = seconds[i] + epoch;
            long wall = offsets is null ? utc : utc + offsets.OffsetAt(utc);
            // Writers that truncated negative seconds toward zero: as ORC's readers correct them.
            if (wall < 0 && nano > 999_999) wall--;
            if (divisor != 1 && nano % divisor != 0)
                throw Invalid(decoding, $"value {first + i} ({Shown(wall, nano)}) has a fraction finer than the {type.Unit} unit asked for");
            seconds[i] = wall > -safe && wall < safe ? wall * perSecond + nano / divisor : Checked(decoding, first + i, wall, nano, perSecond, divisor);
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
    public override bool Picks => true;

    /// <summary>The most bytes a value's varint takes (128 bits, 7 a byte).</summary>
    private const int MaxVarint = 19;

    /// <summary>The bytes of the DATA stream at hand at a time.</summary>
    private const int DataAhead = 4096;

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var values = (NativeFixedWidthBuilder<Int128>)builder;
        values.Reserve(decoding.Picking ? decoding.PickedRows : rows);
        OrcStreamWindow window = decoding.Window(Column, OrcStreamKind.Data);
        ReadOnlySpan<byte> data = window.Ahead(DataAhead);
        IntegerRuns scaleRuns = Runs(decoding, OrcStreamKind.Secondary, valid, signed: true, stackalloc long[IntegerRuns.MaxRun]);
        Span<long> scales = decoding.Longs(this, 0, Math.Min(valid, BlockRows));
        ReadOnlySpan<Int128> powers = PowersOfTen.Int128s;
        Int128 limit = powers[type.Precision];
        // Most values are of the column's scale and fit 64 bits: read and checked as longs (from 19 digits every long fits).
        bool longsChecked = type.Precision <= 18;
        long most = longsChecked ? (long)limit : long.MaxValue;
        int pos = 0, done = 0;
        for (int start = 0; start < rows; start += BlockRows)
        {
            Span<Int128> slots = AppendBlock(decoding, values, mask, start, Math.Min(BlockRows, rows - start), out int count);
            Span<long> blockScales = scales[..count];
            Next(ref scaleRuns, OrcStreamKind.Secondary, blockScales);
            for (int i = 0; i < blockScales.Length; i++)
            {
                // A value starts with the most bytes it takes at hand (fewer only at the stream's end).
                if (data.Length - pos < MaxVarint)
                {
                    window.Advance(pos);
                    data = window.Ahead(DataAhead);
                    pos = 0;
                }
                long scale = blockScales[i];
                (ulong small, int end) = scale == type.Scale ? Varint.Read(data, pos) : (0, -1);
                if (end >= 0)
                {
                    pos = end;
                    long unscaled = Varint.ZigZag(small);
                    if (longsChecked && (unscaled >= most || unscaled <= -most)) throw Unfit(decoding, done + i, unscaled, type.Scale);
                    slots[i] = unscaled;
                    continue;
                }
                // Another scale, or a value beyond 64 bits (the 64-bit read leaves the position where it was).
                (UInt128 raw, end) = Varint.Read128(data, pos);
                if (end < 0) throw Invalid(decoding, $"value {done + i}'s varint is damaged or runs past the DATA stream");
                pos = end;
                Int128 value = Varint.ZigZag(raw);
                if (scale != type.Scale)
                {
                    if (scale < 0 || scale > 38) throw Invalid(decoding, $"value {done + i} has scale {scale}");
                    if (scale < type.Scale)
                    {
                        Int128 factor = powers[type.Scale - (int)scale];
                        // (no Abs: the most negative value has none)
                        if (value >= limit / factor || value <= -(limit / factor)) throw Unfit(decoding, done + i, value, (int)scale);
                        value *= factor;
                    }
                    else
                    {
                        Int128 factor = powers[(int)scale - type.Scale];
                        if (value % factor != 0) throw Unfit(decoding, done + i, value, (int)scale);
                        value /= factor;
                    }
                }
                if (value >= limit || value <= -limit) throw Unfit(decoding, done + i, value, type.Scale);
                slots[i] = value;
            }
            SpreadBlock(decoding, values, slots, count, mask, start);
            done += count;
        }
    }

    private OrcFormatException Unfit(OrcDecoding decoding, int i, Int128 unscaled, int scale) =>
        Invalid(decoding, $"value {i} ({unscaled} × 10^-{scale}) does not fit decimal({type.Precision}, {type.Scale}) exactly; "
            + "read the column as a decimal that holds it (a given schema declaring a larger precision or scale)");
}

internal sealed class ListColumn(int column, string path, OrcColumn items) : OrcColumn(column, path)
{
    protected override OrcColumn[] Children { get; } = [items];

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var list = (NativeListBuilder)builder;
        int total = AppendLists(this, decoding, rows, valid, mask, list);
        items.Read(decoding, total, default, list.Values);
    }

    /// <summary>
    /// The lists (or maps) of the rows appended to <paramref name="list"/> by their lengths, a block at a time (their
    /// items left to the caller); the items they hold.
    /// </summary>
    internal static int AppendLists(OrcColumn owner, OrcDecoding decoding, int rows, int valid, ReadOnlySpan<byte> mask, NativeListBuilder list)
    {
        list.Reserve(rows);
        IntegerRuns runs = owner.Runs(decoding, OrcStreamKind.Length, valid, signed: false, stackalloc long[IntegerRuns.MaxRun]);
        Span<long> wide = decoding.Longs(owner, 0, Math.Min(valid, BlockRows));
        Span<int> lengths = MemoryMarshal.Cast<byte, int>(decoding.Bytes(owner, 2, Math.Min(rows, BlockRows) * 4));
        long total = 0;
        int done = 0;
        for (int start = 0; start < rows; start += BlockRows)
        {
            int n = Math.Min(BlockRows, rows - start);
            ReadOnlySpan<byte> block = mask.IsEmpty ? default : mask.Slice(start, n);
            int count = block.IsEmpty ? n : n - block.Count((byte)0);
            if (count == n) block = default;
            Span<long> blockWide = wide[..count];
            owner.Next(ref runs, OrcStreamKind.Length, blockWide);
            for (int i = 0; i < blockWide.Length; i++)
            {
                long length = blockWide[i];
                // Each length against the room left (a sum checked afterwards could wrap around).
                if ((ulong)length > (ulong)(int.MaxValue - total))
                    throw new OrcFormatException($"ORC column '{owner.Path}' of stripe {decoding.Stripe.Index}: list {done + i} has length {length}, more than 2^31 items in one stripe with the lists before it.");
                total += length;
                lengths[i] = (int)length;
            }
            Span<int> slots = lengths[..n];
            if (!block.IsEmpty) MaskExpand.InPlace(slots, count, SlotMask.FromBytes(block));
            list.AppendLists(slots, block);
            done += count;
        }
        return (int)total;
    }
}

internal sealed class MapColumn(int column, string path, OrcColumn keys, OrcColumn values) : OrcColumn(column, path)
{
    protected override OrcColumn[] Children { get; } = [keys, values];

    public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder)
    {
        ReadOnlySpan<byte> mask = Mask(decoding, rows, parent, out int valid);
        var map = (NativeListBuilder)builder;
        int total = ListColumn.AppendLists(this, decoding, rows, valid, mask, map);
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
    protected override OrcColumn[] Children => fields;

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
    protected override OrcColumn[] Children => members;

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
