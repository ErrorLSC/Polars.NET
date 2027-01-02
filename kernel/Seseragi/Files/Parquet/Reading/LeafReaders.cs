using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text.Unicode;
using Kaminari.Sazanami.Encodings;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files.Parquet.Encodings;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>Creates the reader of a flat leaf by its value kind.</summary>
internal static class LeafReaders
{
    public static LeafReader Create(PageReader pages, SchemaNode leaf, LeafType type, long valueCount) => type.Kind switch
    {
        ValueKind.Null => new NullLeafReader(pages, leaf, type, valueCount),
        ValueKind.Boolean => new BooleanLeafReader(pages, leaf, type, valueCount),
        ValueKind.Int32 when type.Dictionary => new FixedDictionaryLeafReader<int, SameBits<int>>(pages, leaf, type, valueCount),
        ValueKind.Int64 when type.Dictionary => new FixedDictionaryLeafReader<long, SameBits<long>>(pages, leaf, type, valueCount),
        ValueKind.Int32 when type.ArrowType is UInt32Type => new FixedLeafReader<uint, SameBits<uint>>(pages, leaf, type, valueCount),
        ValueKind.Int32 => new FixedLeafReader<int, SameBits<int>>(pages, leaf, type, valueCount),
        ValueKind.Int8 => new FixedLeafReader<sbyte, NarrowInt32<sbyte>>(pages, leaf, type, valueCount),
        ValueKind.Int16 => new FixedLeafReader<short, NarrowInt32<short>>(pages, leaf, type, valueCount),
        ValueKind.UInt8 => new FixedLeafReader<byte, NarrowInt32<byte>>(pages, leaf, type, valueCount),
        ValueKind.UInt16 => new FixedLeafReader<ushort, NarrowInt32<ushort>>(pages, leaf, type, valueCount),
        ValueKind.Int64 when type.ArrowType is UInt64Type => new FixedLeafReader<ulong, SameBits<ulong>>(pages, leaf, type, valueCount),
        ValueKind.Int64 => new FixedLeafReader<long, SameBits<long>>(pages, leaf, type, valueCount),
        ValueKind.Float => new FixedLeafReader<float, SameBits<float>>(pages, leaf, type, valueCount),
        ValueKind.Double => new FixedLeafReader<double, SameBits<double>>(pages, leaf, type, valueCount),
        ValueKind.Float16 => new FixedLeafReader<Half, SameBits<Half>>(pages, leaf, type, valueCount),
        ValueKind.DecimalFromInt32 or ValueKind.DecimalFromInt64 when type.Dictionary => type.ArrowType is DictionaryType { ValueType: Decimal64Type }
            ? new FixedDictionaryLeafReader<long, IntegerDecimal64>(pages, leaf, type, valueCount)
            : new FixedDictionaryLeafReader<Int128, IntegerDecimal>(pages, leaf, type, valueCount),
        ValueKind.DecimalFromBytes when type.Dictionary => type.ArrowType is DictionaryType { ValueType: Decimal64Type }
            ? new FixedDictionaryLeafReader<long, FixedBytesDecimal64>(pages, leaf, type, valueCount)
            : new FixedDictionaryLeafReader<Int128, FixedBytesDecimal128>(pages, leaf, type, valueCount),
        ValueKind.DecimalFromInt32 or ValueKind.DecimalFromInt64 => type.ArrowType is Decimal64Type
            ? new FixedLeafReader<long, IntegerDecimal64>(pages, leaf, type, valueCount)
            : new FixedLeafReader<Int128, IntegerDecimal>(pages, leaf, type, valueCount),
        ValueKind.DecimalFromBytes when leaf.Element.Type == ParquetType.ByteArray => type.ArrowType switch
        {
            Decimal64Type => new ByteArrayDecimalLeafReader<long>(pages, leaf, type, valueCount, Decimals.ToInt64),
            Decimal128Type => new ByteArrayDecimalLeafReader<Int128>(pages, leaf, type, valueCount, Decimals.ToInt128),
            _ => new ByteArrayDecimalLeafReader<Int256Bits>(pages, leaf, type, valueCount, Decimals.ToInt256),
        },
        ValueKind.DecimalFromBytes => type.ArrowType switch
        {
            Decimal64Type => new FixedLeafReader<long, FixedBytesDecimal64>(pages, leaf, type, valueCount),
            Decimal128Type => new FixedLeafReader<Int128, FixedBytesDecimal128>(pages, leaf, type, valueCount),
            _ => new FixedLeafReader<Int256Bits, FixedBytesDecimal256>(pages, leaf, type, valueCount),
        },
        ValueKind.Int96Timestamp => new FixedLeafReader<long, Int96Timestamp>(pages, leaf, type, valueCount),
        ValueKind.FlbaTimestamp => new FixedLeafReader<long, WideTimestamp>(pages, leaf, type, valueCount),
        ValueKind.Interval => new FixedLeafReader<MonthDayNanos, IntervalValue>(pages, leaf, type, valueCount),
        ValueKind.FixedBinary => new FixedBinaryLeafReader(pages, leaf, type, valueCount),
        ValueKind.Utf8 or ValueKind.Binary when type.Dictionary => new DictionaryOutputLeafReader(pages, leaf, type, valueCount),
        ValueKind.Utf8 or ValueKind.Binary when type.ArrowType is StringViewType or BinaryViewType => new BinaryViewLeafReader(pages, leaf, type, valueCount),
        ValueKind.Utf8 or ValueKind.Binary => new BinaryLeafReader(pages, leaf, type, valueCount),
        _ => throw new ParquetFormatException($"No reader for {type.Kind}."),
    };

    /// <summary>The PLAIN BYTE_ARRAY value at <paramref name="position"/> (a 4-byte length, then the bytes).</summary>
    public static ReadOnlySpan<byte> NextByteArray(ReadOnlySpan<byte> values, ref int position)
    {
        if (values.Length - position < 4) throw new ParquetFormatException("a BYTE_ARRAY value runs past the page.");
        int length = BinaryPrimitives.ReadInt32LittleEndian(values[position..]);
        if (length < 0 || length > values.Length - position - 4) throw new ParquetFormatException($"a BYTE_ARRAY value of {length} bytes runs past the page.");
        ReadOnlySpan<byte> value = values.Slice(position + 4, length);
        position += 4 + length;
        return value;
    }

    public static ParquetFormatException InvalidUtf8() => new("a STRING value is not valid UTF-8.");

    public static ParquetFormatException FewerEntries(int bytes, int count) => new($"a dictionary page of {bytes} bytes holds fewer than its {count} BYTE_ARRAY values.");

    /// <summary>
    /// Reads <paramref name="starts"/>.Length PLAIN BYTE_ARRAY values from <paramref name="position"/>: their starts and
    /// lengths go to the spans; returns the total length and that of the values longer than <paramref name="inline"/>.
    /// </summary>
    public static (long Total, long Long) ParsePlain(ReadOnlySpan<byte> values, ref int position, Span<int> starts, Span<int> lengths, int inline)
    {
        long total = 0, longBytes = 0;
        int at = position;
        for (int j = 0; j < starts.Length; j++)
        {
            if (values.Length - at < 4) throw new ParquetFormatException("a BYTE_ARRAY value runs past the page.");
            int length = BinaryPrimitives.ReadInt32LittleEndian(values[at..]);
            if ((uint)length > (uint)(values.Length - at - 4)) throw new ParquetFormatException($"a BYTE_ARRAY value of {length} bytes runs past the page.");
            starts[j] = at + 4;
            lengths[j] = length;
            total += length;
            if (length > inline) longBytes += length;
            at += 4 + length;
        }
        position = at;
        return (total, longBytes);
    }

    /// <summary>
    /// The views of <paramref name="views"/>.Length PLAIN BYTE_ARRAY values from <paramref name="position"/>, the long ones pointing into data buffer <paramref name="buffer"/>, where
    /// <paramref name="values"/> begin at <paramref name="start"/>; with <paramref name="utf8"/> each checked to be UTF-8. One pass over the bytes: a value lies in its page as a view
    /// has it, its length and then its bytes.
    /// </summary>
    /// <exception cref="ParquetFormatException">A value runs past the page, or is not UTF-8.</exception>
    public static unsafe void PlainViews(ReadOnlySpan<byte> values, ref int position, Span<Int128> views, int buffer, int start, bool utf8)
    {
        fixed (byte* bytes = values)
        fixed (Int128* to = views)
        {
            int at = position, end = values.Length;
            Vector256<ulong> tops = Vector256.Create(0x8080_8080_8080_8080); // set in the bytes that are not ASCII
            for (int j = 0; j < views.Length; j++)
            {
                if (end - at < 4) throw new ParquetFormatException("a BYTE_ARRAY value runs past the page.");
                byte* value = bytes + at + 4;
                int length = *(int*)(bytes + at);
                if ((uint)length > (uint)(end - at - 4)) throw new ParquetFormatException($"a BYTE_ARRAY value of {length} bytes runs past the page.");
                if (length <= NativeBinaryViewBuilder.MaxInline)
                {
                    ulong first, rest;
                    if (end - at >= 16)
                    {
                        // The length and up to twelve bytes behind it, less those of the next value.
                        (first, rest) = (*(ulong*)value, *(uint*)(value + 8));
                        if (length < 8) (first, rest) = (first & ((1UL << 8 * length) - 1), 0);
                        else rest &= (1UL << 8 * (length - 8)) - 1;
                    }
                    else
                    {
                        (first, rest) = (0, 0);
                        for (int b = 0; b < length; b++)
                        {
                            if (b < 8) first |= (ulong)value[b] << 8 * b;
                            else rest |= (ulong)value[b] << 8 * (b - 8);
                        }
                    }
                    to[j] = new Int128(first >> 32 | rest << 32, (uint)length | first << 32);
                    if (utf8 && ((first | rest) & 0x8080_8080_8080_8080) != 0 && !Utf8.IsValid(new ReadOnlySpan<byte>(value, length))) throw InvalidUtf8();
                }
                else
                {
                    to[j] = new Int128((uint)buffer | (ulong)(uint)(start + at + 4) << 32, *(ulong*)(bytes + at));
                    if (utf8)
                    {
                        Vector256<ulong> seen; // the bits of all its bytes
                        if (length >= 32)
                        {
                            byte* last = value + length - 32;
                            seen = Vector256.Load((ulong*)last);
                            for (byte* b = value; b < last; b += 32) seen |= Vector256.Load((ulong*)b);
                        }
                        else if (length >= 16) seen = Vector256.Create(Vector128.Load((ulong*)value), Vector128.Load((ulong*)(value + length - 16)));
                        else seen = Vector256.CreateScalar(*(ulong*)value | *(ulong*)(value + length - 8));
                        // (Its length lies in front of it: bytes that may be read.)
                        if ((seen & tops) != default && !Utf8Check.IsValid(value, length)) throw InvalidUtf8();
                    }
                }
                at += 4 + length;
            }
            position = at;
        }
    }

    /// <summary>The total length of byte arrays, and that of the ones longer than <paramref name="inline"/>.</summary>
    public static (long Total, long Long) Totals(ReadOnlySpan<int> lengths, int inline)
    {
        long total = 0, longBytes = 0;
        foreach (int length in lengths)
        {
            total += length;
            if (length > inline) longBytes += length;
        }
        return (total, longBytes);
    }

    /// <summary>Checks that byte arrays lying back to back in <paramref name="data"/> are UTF-8 (at once when their region is ASCII).</summary>
    public static void ValidateUtf8(ReadOnlySpan<byte> data, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths)
    {
        if (starts.IsEmpty) return;
        ValidateUtf8(data, starts[0], starts[^1] + lengths[^1], starts, lengths);
    }

    /// <summary>
    /// Checks that each value is UTF-8: at once when the whole region they lie in (length prefixes included) is ASCII,
    /// as it is for text with values shorter than 128 bytes; value by value otherwise.
    /// </summary>
    public static void ValidateUtf8(ReadOnlySpan<byte> values, int from, int to, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths)
    {
        if (System.Text.Ascii.IsValid(values[from..to])) return;
        for (int j = 0; j < starts.Length; j++)
        {
            if (!Utf8.IsValid(values.Slice(starts[j], lengths[j]))) throw InvalidUtf8();
        }
    }
}

/// <summary>Native scratch for the starts and lengths of PLAIN BYTE_ARRAY values.</summary>
internal static class PlainScratch
{
    public static void Ensure(ref NativeScratch<int> starts, ref NativeScratch<int> lengths, int count)
    {
        starts.Reserve(count);
        lengths.Reserve(count);
    }

    public static void Return(ref NativeScratch<int> starts, ref NativeScratch<int> lengths)
    {
        starts.Dispose();
        lengths.Dispose();
    }
}

/// <summary>Fixed-width Arrow values converted from fixed-width PLAIN values by <typeparamref name="TConvert"/>.</summary>
internal sealed class FixedLeafReader<T, TConvert>(PageReader pages, SchemaNode leaf, LeafType type, long valueCount)
    : LeafReader(pages, leaf, type, valueCount) where T : unmanaged where TConvert : IValueConverter<T>
{
    private readonly NativeFixedWidthBuilder<T> _builder = (NativeFixedWidthBuilder<T>)NativeColumnBuilder.Create(type.ArrowType);
    private DictionaryValues<T>? _dictionary;

    public override NativeColumnBuilder Builder => _builder;
    private ReadOnlySpan<T> Dictionary => _dictionary!.Values;
    protected override bool LaysFromEnd => true;

    protected override DictionaryEntries LoadDictionary(ReadOnlySpan<byte> plain, int count) => Load(plain, count, Type);

    /// <summary>The entries of a dictionary page of such values.</summary>
    internal static DictionaryEntries Load(ReadOnlySpan<byte> plain, int count, LeafType type)
    {
        int width = TConvert.Width(type);
        if (count > plain.Length / width) throw new ParquetFormatException($"a dictionary page of {plain.Length} bytes cannot hold {count} values of {width} bytes.");
        var entries = new DictionaryValues<T>(count, count);
        try
        {
            TConvert.Convert(plain, entries.Values, type);
            return entries;
        }
        catch
        {
            entries.Dispose();
            throw;
        }
    }

    protected override void UseDictionary(DictionaryEntries? entries) => _dictionary = (DictionaryValues<T>)entries!;

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        int bytes = PlainBytes(valid, TConvert.Width(Type), values.Length - position);
        ReadOnlySpan<byte> plain = values.Slice(position, bytes);
        bool same = typeof(TConvert) == typeof(SameBits<T>);
        if (mask.IsEmpty && same)
        {
            // Output buffers outgrow the caches: written past them (non-temporal), they cost no read before the write.
            Span<T> slots = _builder.AppendSlots(rows);
            if (FromEnd) NonTemporal.CopyTurned(plain, slots);
            else NonTemporal.Copy(plain, MemoryMarshal.AsBytes(slots));
        }
        else
        {
            Span<T> slots = mask.IsEmpty ? _builder.AppendSlots(rows) : _builder.AppendUninitializedSlots(mask);
            if (same) MaskExpand.Scatter(MemoryMarshal.Cast<byte, T>(plain), slots, mask);
            else
            {
                TConvert.Convert(plain, slots[..valid], Type);
                if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, mask);
            }
            if (FromEnd) slots.Reverse();
        }
        position += bytes;
    }

    protected override void SkipPlain(int valid, ReadOnlySpan<byte> values, ref int position) =>
        position += PlainBytes(valid, TConvert.Width(Type), values.Length - position);

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices)
    {
        // The indices were checked against the dictionary as they were decoded (LeafReader.ReadIndices).
        if (!mask.IsEmpty)
        {
            Span<T> slots = _builder.AppendUninitializedSlots(mask);
            MaskExpand.Gather(Dictionary, indices, slots, mask);
            if (FromEnd) slots.Reverse();
        }
        else if (FromEnd) NonTemporal.GatherTurned(Dictionary, indices, _builder.AppendSlots(rows));
        else NonTemporal.Gather(Dictionary, indices, _builder.AppendSlots(rows));
    }
}

/// <summary>
/// Booleans: PLAIN (bit-packed, LSB first), RLE (a 4-byte length, then the hybrid at bit width 1), or a dictionary.
/// PLAIN and RLE values stay bits: appended as they are, or laid over the valid slots when there are nulls.
/// </summary>
internal sealed class BooleanLeafReader(PageReader pages, SchemaNode leaf, LeafType type, long valueCount)
    : LeafReader(pages, leaf, type, valueCount)
{
    private readonly NativeBooleanBuilder _builder = new();
    private NativeScratch<byte> _pageBits;  // an RLE page's present values, as bits
    private int _at;                 // the next of them
    private NativeScratch<ulong> _slotBits; // values laid over a run of slots
    private DictionaryValues<byte>? _dictionary; // one byte per entry
    private NativeScratch<byte> _page;      // dictionary values of a run, one byte each
    private NativeScratch<byte> _expanded;

    public override NativeColumnBuilder Builder => _builder;
    private ReadOnlySpan<byte> Dictionary => _dictionary!.Values;

    protected override DictionaryEntries LoadDictionary(ReadOnlySpan<byte> plain, int count)
    {
        if (count > plain.Length * 8L) throw new ParquetFormatException($"a dictionary page of {plain.Length} bytes cannot hold {count} booleans.");
        // The page holds the bits: unpacking them cannot fail.
        var entries = new DictionaryValues<byte>(count, count);
        BitUnpacking.Unpack(plain, 0, 1, entries.Values);
        return entries;
    }

    protected override void UseDictionary(DictionaryEntries? entries) => _dictionary = (DictionaryValues<byte>)entries!;

    protected override bool BeginOtherEncoding(ParquetEncoding encoding, ReadOnlySpan<byte> values, int valid)
    {
        if (encoding != ParquetEncoding.Rle) return false;
        if (values.Length < 4) throw new ParquetFormatException("an RLE boolean page is too short for its length.");
        int length = BinaryPrimitives.ReadInt32LittleEndian(values);
        if (length < 0 || length > values.Length - 4) throw new ParquetFormatException($"RLE booleans of {length} bytes run past the page.");
        // Slack after the bits: they are read 8 bytes at a time (Bits.Word's fast path).
        _pageBits.Reserve((valid + 7) / 8 + 8);
        if (RleBitPackedDecoder.ReadAllBits(values.Slice(4, length), _pageBits.Span, valid, out _) != valid)
            throw new ParquetFormatException($"the page has fewer booleans than its {valid} present values.");
        _at = 0;
        return true;
    }

    protected override void AppendOther(int rows, SlotMask mask, int valid)
    {
        AppendBits(rows, mask, _pageBits.Span, _at);
        _at += valid;
    }

    protected override void SkipOther(int valid) => _at += valid;

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        // position counts bits here: PLAIN booleans are bit-packed.
        if (BitUnpacking.Bytes((long)position + valid, 1) > values.Length) throw new ParquetFormatException($"the page holds fewer booleans than its {valid} present ones.");
        AppendBits(rows, mask, values, position);
        position += valid;
    }

    protected override void SkipPlain(int valid, ReadOnlySpan<byte> values, ref int position)
    {
        if (BitUnpacking.Bytes((long)position + valid, 1) > values.Length) throw new ParquetFormatException($"the page holds fewer booleans than its {valid} present ones.");
        position += valid;
    }

    /// <summary>Appends <paramref name="rows"/> slots whose valid ones take the bits from <paramref name="first"/> on (already an LSB-first bitmap).</summary>
    private void AppendBits(int rows, SlotMask mask, ReadOnlySpan<byte> bits, long first)
    {
        if (mask.IsEmpty)
        {
            _builder.AppendBits(bits, first, rows);
            return;
        }
        int words = (rows + 63) / 64;
        _slotBits.Reserve(words);
        Span<ulong> slots = _slotBits.AsSpan(0, words);
        MaskExpand.Bits(bits, first, slots, mask);
        _builder.AppendBits(MemoryMarshal.AsBytes(slots), 0, mask);
    }

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices)
    {
        if (!mask.IsEmpty)
        {
            _expanded.Reserve(rows);
            Span<byte> values = _expanded.AsSpan(0, rows);
            MaskExpand.Gather(Dictionary, indices, values, mask);
            _builder.AppendValues(values, mask);
            return;
        }
        _page.Reserve(indices.Length);
        ReadOnlySpan<byte> dictionary = Dictionary;
        for (int i = 0; i < indices.Length; i++) _page[i] = dictionary[indices[i]];
        _builder.AppendValues(_page.AsSpan(0, indices.Length));
    }

    public override void Dispose()
    {
        _page.Dispose();
        _expanded.Dispose();
        _pageBits.Dispose();
        _slotBits.Dispose();
        base.Dispose();
    }
}

/// <summary>BYTE_ARRAY values as Utf8 (validated) or Binary.</summary>
internal sealed class BinaryLeafReader(PageReader pages, SchemaNode leaf, LeafType type, long valueCount)
    : LeafReader(pages, leaf, type, valueCount)
{
    private readonly NativeBinaryBuilder _builder = new(type.ArrowType);
    private readonly bool _utf8 = type.Kind == ValueKind.Utf8;
    private ByteArrayEntries? _dictionary;

    public override NativeColumnBuilder Builder => _builder;

    protected override DictionaryEntries LoadDictionary(ReadOnlySpan<byte> plain, int count) => new ByteArrayEntries(plain, count, _utf8);

    protected override void UseDictionary(DictionaryEntries? entries) => _dictionary = (ByteArrayEntries)entries!;

    // Dictionary-encoded: the average entry; PLAIN: the chunk's bytes per value (lengths and headers included).
    protected override long DataBytes(long slots) => DictionaryCount > 0
        ? (long)Math.Min(Math.Ceiling((double)_dictionary!.Length * slots / DictionaryCount), 1L << 30)
        : ChunkBytesPerValue(slots);

    private NativeScratch<int> _starts, _lengths;

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        PlainScratch.Ensure(ref _starts, ref _lengths, valid);
        int from = position;
        var (total, _) = LeafReaders.ParsePlain(values, ref position, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid), int.MaxValue);
        if (_utf8) LeafReaders.ValidateUtf8(values, from, position, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid));
        _builder.AppendValues(values, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid), MaskBytes(mask), total);
    }

    protected override bool TakesByteArrays => true;

    protected override void AppendByteArrays(int rows, SlotMask mask, ReadOnlySpan<byte> data, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths)
    {
        var (total, _) = LeafReaders.Totals(lengths, int.MaxValue);
        if (_utf8) LeafReaders.ValidateUtf8(data, starts, lengths);
        _builder.AppendValues(data, starts, lengths, MaskBytes(mask), total);
    }

    public override void Dispose()
    {
        PlainScratch.Return(ref _starts, ref _lengths);
        base.Dispose();
    }

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices)
    {
        ReadOnlySpan<int> offsets = _dictionary!.Offsets;
        ReadOnlySpan<byte> data = _dictionary.Data;
        for (int i = 0, j = 0; i < rows; i++)
        {
            if (!mask.IsEmpty && !mask.IsValid(i))
            {
                _builder.AppendNull();
                continue;
            }
            int index = indices[j++];
            _builder.Append(data[offsets[index]..offsets[index + 1]]);
        }
    }
}

/// <summary>
/// BYTE_ARRAY values as Utf8View (validated) or BinaryView. A dictionary-encoded page costs a 16-byte copy per value:
/// the entries' views are made once per dictionary, over the dictionary's bytes added to each batch as one buffer.
/// </summary>
internal sealed class BinaryViewLeafReader(PageReader pages, SchemaNode leaf, LeafType type, long valueCount)
    : LeafReader(pages, leaf, type, valueCount)
{
    private readonly NativeBinaryViewBuilder _builder = new(type.ArrowType);
    private readonly bool _utf8 = type.Kind == ValueKind.Utf8;
    private ViewEntries? _dictionary;   // the entries, the long ones pointing into buffer 0
    private int _batchBuffer = -1;      // the index of the dictionary's bytes in the current batch

    public override NativeColumnBuilder Builder => _builder;
    private ReadOnlySpan<Int128> Views => _dictionary!.Views;
    protected override bool LaysFromEnd => true;

    protected override DictionaryEntries LoadDictionary(ReadOnlySpan<byte> plain, int count) => new ViewEntries(plain, count, _utf8);

    protected override void UseDictionary(DictionaryEntries? entries)
    {
        _dictionary = (ViewEntries)entries!;
        _batchBuffer = -1;
    }

    protected override void OnBatchExported() => _batchBuffer = -1;

    // Dictionary pages copy no values; PLAIN ones about the chunk's bytes per value.
    protected override long DataBytes(long slots) => DictionaryCount > 0 || SharesPages ? 0 : ChunkBytesPerValue(slots);

    protected override bool KeepsValuesInPages => true;

    private NativeScratch<int> _starts, _lengths;

    // Values of a page the batch shares: their views in one pass over them, their bytes where they lie.
    private unsafe void AppendShared(SharedBlock block, int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        long at = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(values)) - block.Pointer;
        if (at < 0 || at + values.Length > block.Capacity) throw new InvalidOperationException("The page's values lie outside its block.");
        int buffer = _builder.AddShared(block, at + values.Length);
        Span<Int128> slots = mask.IsEmpty ? _builder.AppendViewSlots(rows) : _builder.AppendUninitializedViewSlots(mask);
        LeafReaders.PlainViews(values, ref position, slots[..valid], buffer, (int)at, _utf8);
        if (!mask.IsEmpty) MaskExpand.InPlace(slots, valid, mask);
        if (FromEnd) slots.Reverse();
    }

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        if (PageBlock is { } block && valid > 0)
        {
            AppendShared(block, rows, mask, valid, values, ref position);
            return;
        }
        PlainScratch.Ensure(ref _starts, ref _lengths, valid);
        int from = position;
        var (_, longBytes) = LeafReaders.ParsePlain(values, ref position, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid), NativeBinaryViewBuilder.MaxInline);
        if (_utf8) LeafReaders.ValidateUtf8(values, from, position, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid));
        _builder.AppendValues(values, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid), mask, longBytes);
    }

    protected override bool TakesByteArrays => true;

    protected override void AppendByteArrays(int rows, SlotMask mask, ReadOnlySpan<byte> data, ReadOnlySpan<int> starts, ReadOnlySpan<int> lengths)
    {
        var (_, longBytes) = LeafReaders.Totals(lengths, NativeBinaryViewBuilder.MaxInline);
        if (_utf8) LeafReaders.ValidateUtf8(data, starts, lengths);
        _builder.AppendValues(data, starts, lengths, mask, longBytes);
    }

    public override void Dispose()
    {
        PlainScratch.Return(ref _starts, ref _lengths);
        base.Dispose();
    }

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices)
    {
        if (_batchBuffer < 0 && _dictionary!.Data.Length > 0) _batchBuffer = _builder.AddBuffer(_dictionary.Data);
        // The indices were checked against the dictionary as they were decoded (LeafReader.ReadIndices).
        Span<Int128> slots;
        if (mask.IsEmpty)
        {
            slots = _builder.AppendViewSlots(rows);
            if (FromEnd) NonTemporal.GatherTurned(Views, indices, slots);
            else NonTemporal.Gather(Views, indices, slots);
        }
        else
        {
            slots = _builder.AppendUninitializedViewSlots(mask);
            MaskExpand.Gather(Views, indices, slots, mask);
            if (FromEnd) slots.Reverse();
        }
        if (_batchBuffer > 0)
        {
            // The views point into buffer 0; this batch holds the dictionary elsewhere (null views are empty).
            Span<int> words = MemoryMarshal.Cast<Int128, int>(slots);
            for (int i = 0; i < words.Length; i += 4)
            {
                if (words[i] > NativeBinaryViewBuilder.MaxInline) words[i + 2] = _batchBuffer;
            }
        }
    }
}

/// <summary>
/// BYTE_ARRAY values output dictionary-encoded (the file's Arrow schema marks the column so): each batch gets its
/// own dictionary of distinct values, in first-seen order. Without <paramref name="deduplicate"/> (a filter's column,
/// tested once per entry) nothing is hashed: a batch's dictionary holds the entries of the chunk's dictionary page its
/// rows use, in first-seen order, and one entry per value of a page not dictionary-encoded.
/// </summary>
internal sealed class DictionaryOutputLeafReader(PageReader pages, SchemaNode leaf, LeafType type, long valueCount, bool deduplicate = true)
    : LeafReader(pages, leaf, type, valueCount)
{
    private readonly NativeDictionaryBuilder _builder = new((DictionaryType)type.ArrowType);
    private readonly bool _utf8 = type.Kind == ValueKind.Utf8;
    private ByteArrayDictionary? _batchEntries; // deduplicating: the batch's entries (made when the first is added)
    private int _entries; // in the batch's dictionary
    private int _wholeAt = -1; // where the chunk's dictionary page starts in the batch's dictionary, when put there whole

    /// <summary>
    /// The most entries of a dictionary page a filter's batch takes whole (its rows' indices copied as they are) rather
    /// than the entries its rows use: testing a few thousand entries per batch costs less than mapping every row.
    /// </summary>
    internal const int WholeDictionaryEntries = 4096;
    private ByteArrayEntries? _dictionary;   // the chunk's dictionary page
    private NativeScratch<int> _fileToBatch; // dictionary page entry → batch entry, -1 until seen in this batch

    public override NativeColumnBuilder Builder => _builder;

    protected override DictionaryEntries LoadDictionary(ReadOnlySpan<byte> plain, int count) => new ByteArrayEntries(plain, count, _utf8);

    protected override void UseDictionary(DictionaryEntries? entries)
    {
        _dictionary = (ByteArrayEntries)entries!;
        _fileToBatch.Reserve(_dictionary.Count);
        FileToBatch.Fill(-1);
    }

    private Span<int> FileToBatch => _fileToBatch.AsSpan(0, DictionaryCount);

    // Entry e of the chunk's dictionary page.
    private ReadOnlySpan<byte> FileEntry(int e) => _dictionary![e];

    protected override void OnBatchExported()
    {
        _batchEntries?.Clear();
        _entries = 0;
        _wholeAt = -1;
        FileToBatch.Fill(-1);
    }

    private int Entry(ReadOnlySpan<byte> value)
    {
        if (!deduplicate) return Added(value);
        // Deduplicating, every entry of the batch is added here: the batch's entries are the dictionary's, in order.
        _batchEntries ??= new ByteArrayDictionary();
        int known = _batchEntries.Count;
        int index = _batchEntries.GetOrAdd(value);
        return index < known ? index : Added(value);
    }

    private int Added(ReadOnlySpan<byte> value)
    {
        _builder.Entries.Append(value);
        return _entries++;
    }

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        ReadOnlySpan<byte> present = mask.IsEmpty ? Ones(rows) : MaskBytes(mask);
        if (!deduplicate)
        {
            // An entry per value, appended in bulk (UTF-8 checked once for an ASCII run of values).
            PlainScratch.Ensure(ref _starts, ref _lengths, valid);
            int from = position;
            var (total, _) = LeafReaders.ParsePlain(values, ref position, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid), int.MaxValue);
            if (_utf8) LeafReaders.ValidateUtf8(values, from, position, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid));
            _builder.Entries.AppendValues(values, _starts.AsSpan(0, valid), _lengths.AsSpan(0, valid), default, total);
            Span<int> added = _builder.AppendSlots(present);
            for (int i = 0, e = _entries; i < rows; i++)
            {
                if (present[i] != 0) added[i] = e++;
            }
            _entries += valid;
            return;
        }
        Span<int> slots = _builder.AppendSlots(present);
        for (int i = 0; i < rows; i++)
        {
            if (present[i] == 0) continue;
            ReadOnlySpan<byte> value = LeafReaders.NextByteArray(values, ref position);
            if (_utf8 && !Utf8.IsValid(value)) throw LeafReaders.InvalidUtf8();
            slots[i] = Entry(value);
        }
    }

    private NativeScratch<int> _starts, _lengths;

    public override void Dispose()
    {
        PlainScratch.Return(ref _starts, ref _lengths);
        _fileToBatch.Dispose();
        _batchEntries?.Dispose();
        _ones.Dispose();
        base.Dispose();
    }

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices)
    {
        // (Of a few rows, as a filter leaves them, the entries they use are fewer.)
        if (!deduplicate && DictionaryCount <= WholeDictionaryEntries && (_wholeAt >= 0 || DictionaryCount <= rows))
        {
            AppendWhole(mask, indices);
            return;
        }
        ReadOnlySpan<byte> present = mask.IsEmpty ? Ones(rows) : MaskBytes(mask);
        Span<int> slots = _builder.AppendSlots(present);
        Span<int> fileToBatch = FileToBatch;
        for (int i = 0, j = 0; i < rows; i++)
        {
            if (present[i] == 0) continue;
            int file = indices[j++];
            int batch = fileToBatch[file];
            if (batch < 0) fileToBatch[file] = batch = Entry(FileEntry(file));
            slots[i] = batch;
        }
    }

    /// <summary>Rows of the chunk's dictionary page, the page put whole into the batch's dictionary (once per batch).</summary>
    private void AppendWhole(SlotMask mask, ReadOnlySpan<int> indices)
    {
        if (_wholeAt < 0)
        {
            _wholeAt = _entries;
            for (int e = 0; e < DictionaryCount; e++) Added(FileEntry(e));
        }
        int at = _wholeAt;
        if (mask.IsEmpty)
        {
            // Every row valid: the indices as they are, no mask built or slots cleared.
            _builder.AppendIndices(indices, at);
            return;
        }
        ReadOnlySpan<byte> present = MaskBytes(mask);
        Span<int> slots = _builder.AppendSlots(present);
        for (int i = 0, j = 0; i < slots.Length; i++)
        {
            if (present[i] != 0) slots[i] = indices[j++] + at;
        }
    }

    private NativeScratch<byte> _ones;
    private int _onesSet; // the first of them set to 1

    private ReadOnlySpan<byte> Ones(int rows)
    {
        if (_onesSet < rows)
        {
            _ones.Reserve(rows);
            _ones.Span.Fill(1);
            _onesSet = _ones.Capacity;
        }
        return _ones.AsSpan(0, rows);
    }
}

/// <summary>
/// Decimals, whole numbers or dates of a chunk with a small dictionary, output dictionary-encoded for a filter, which tests each entry once: a batch's dictionary is the
/// chunk's whole, and behind it an entry per value of a page that is not dictionary-encoded.
/// </summary>
internal sealed class FixedDictionaryLeafReader<T, TConvert>(PageReader pages, SchemaNode leaf, LeafType type, long valueCount)
    : LeafReader(pages, leaf, type, valueCount) where T : unmanaged where TConvert : IValueConverter<T>
{
    private readonly NativeDictionaryBuilder _builder = new((DictionaryType)type.ArrowType);
    private DictionaryValues<T>? _dictionary;
    private int _entries;      // in the batch's dictionary
    private int _wholeAt = -1; // where the chunk's dictionary begins in it, once it is there

    public override NativeColumnBuilder Builder => _builder;

    protected override DictionaryEntries LoadDictionary(ReadOnlySpan<byte> plain, int count) => FixedLeafReader<T, TConvert>.Load(plain, count, Type);

    protected override void UseDictionary(DictionaryEntries? entries) => _dictionary = (DictionaryValues<T>)entries!;

    protected override void OnBatchExported() => (_entries, _wholeAt) = (0, -1);

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        int bytes = PlainBytes(valid, TConvert.Width(Type), values.Length - position);
        TConvert.Convert(values.Slice(position, bytes), _builder.Fixed<T>().AppendSlots(valid), Type);
        position += bytes;
        _own.Reserve(valid);
        Span<int> own = _own.AsSpan(0, valid);
        for (int i = 0; i < own.Length; i++) own[i] = i;
        AppendIndices(mask, own, _entries);
        _entries += valid;
    }

    private NativeScratch<int> _own; // 0, 1, 2, ... for the values of a page of their own

    protected override void SkipPlain(int valid, ReadOnlySpan<byte> values, ref int position) => position += PlainBytes(valid, TConvert.Width(Type), values.Length - position);

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices)
    {
        if (_wholeAt < 0)
        {
            _wholeAt = _entries;
            _dictionary!.Values.CopyTo(_builder.Fixed<T>().AppendSlots(DictionaryCount));
            _entries += DictionaryCount;
        }
        AppendIndices(mask, indices, _wholeAt);
    }

    private void AppendIndices(SlotMask mask, ReadOnlySpan<int> indices, int at)
    {
        if (mask.IsEmpty)
        {
            _builder.AppendIndices(indices, at);
            return;
        }
        ReadOnlySpan<byte> present = MaskBytes(mask);
        Span<int> slots = _builder.AppendSlots(present);
        if (at == 0)
        {
            MaskExpand.Scatter(indices, slots, mask);
            return;
        }
        for (int i = 0, j = 0; i < slots.Length; i++)
        {
            if (present[i] != 0) slots[i] = indices[j++] + at;
        }
    }

    public override void Dispose()
    {
        _own.Dispose();
        base.Dispose();
    }
}

/// <summary>FIXED_LEN_BYTE_ARRAY values as FixedSizeBinary.</summary>
internal sealed class FixedBinaryLeafReader(PageReader pages, SchemaNode leaf, LeafType type, long valueCount)
    : LeafReader(pages, leaf, type, valueCount)
{
    private readonly NativeFixedSizeBinaryBuilder _builder = new((FixedSizeBinaryType)type.ArrowType);
    private readonly int _width = type.TypeLength;
    private DictionaryValues<byte>? _dictionary; // the entries, _width bytes each

    public override NativeColumnBuilder Builder => _builder;
    protected override bool LaysFromEnd => true;

    protected override DictionaryEntries LoadDictionary(ReadOnlySpan<byte> plain, int count)
    {
        if (count > plain.Length / _width) throw new ParquetFormatException($"a dictionary page of {plain.Length} bytes cannot hold {count} values of {_width} bytes.");
        var entries = new DictionaryValues<byte>(count, count * _width);
        plain[..(count * _width)].CopyTo(entries.Values);
        return entries;
    }

    protected override void UseDictionary(DictionaryEntries? entries) => _dictionary = (DictionaryValues<byte>)entries!;

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        int bytes = PlainBytes(valid, _width, values.Length - position);
        ReadOnlySpan<byte> present = MaskBytes(mask);
        Span<byte> slots = _builder.AppendSlots(rows, present);
        values.Slice(position, bytes).CopyTo(slots);
        position += bytes;
        SpreadBytes(slots, valid, present);
        if (FromEnd) ArrowReverse.InPlace(slots, _width);
    }

    protected override void SkipPlain(int valid, ReadOnlySpan<byte> values, ref int position) => position += PlainBytes(valid, _width, values.Length - position);

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices)
    {
        ReadOnlySpan<byte> present = MaskBytes(mask);
        Span<byte> slots = _builder.AppendSlots(rows, present);
        ReadOnlySpan<byte> dictionary = _dictionary!.Values;
        for (int i = 0; i < indices.Length; i++) dictionary.Slice(indices[i] * _width, _width).CopyTo(slots[(i * _width)..]);
        SpreadBytes(slots, indices.Length, present);
        if (FromEnd) ArrowReverse.InPlace(slots, _width);
    }

    private void SpreadBytes(Span<byte> slots, int valid, ReadOnlySpan<byte> mask)
    {
        if (mask.IsEmpty || valid == mask.Length) return;
        int j = valid - 1;
        for (int i = mask.Length - 1; i >= 0; i--)
        {
            Span<byte> slot = slots.Slice(i * _width, _width);
            if (mask[i] != 0) slots.Slice(j-- * _width, _width).CopyTo(slot);
            else slot.Clear();
        }
    }
}

/// <summary>DECIMAL in BYTE_ARRAY (variable-length big-endian two's complement).</summary>
internal sealed class ByteArrayDecimalLeafReader<T>(PageReader pages, SchemaNode leaf, LeafType type, long valueCount, ByteArrayDecimalLeafReader<T>.Converter convert)
    : LeafReader(pages, leaf, type, valueCount) where T : unmanaged
{
    public delegate T Converter(ReadOnlySpan<byte> bigEndian, LeafType type);

    private readonly NativeFixedWidthBuilder<T> _builder = (NativeFixedWidthBuilder<T>)NativeColumnBuilder.Create(type.ArrowType);
    private DictionaryValues<T>? _dictionary;

    public override NativeColumnBuilder Builder => _builder;
    private ReadOnlySpan<T> Dictionary => _dictionary!.Values;

    protected override DictionaryEntries LoadDictionary(ReadOnlySpan<byte> plain, int count)
    {
        if (count > plain.Length / 4) throw new ParquetFormatException($"a dictionary page of {plain.Length} bytes cannot hold {count} BYTE_ARRAY values.");
        var entries = new DictionaryValues<T>(count, count);
        try
        {
            Span<T> values = entries.Values;
            int position = 0;
            for (int i = 0; i < count; i++) values[i] = convert(LeafReaders.NextByteArray(plain, ref position), Type);
            return entries;
        }
        catch
        {
            entries.Dispose();
            throw;
        }
    }

    protected override void UseDictionary(DictionaryEntries? entries) => _dictionary = (DictionaryValues<T>)entries!;

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position)
    {
        ReadOnlySpan<byte> present = MaskBytes(mask);
        Span<T> slots = mask.IsEmpty ? _builder.AppendSlots(rows) : _builder.AppendSlots(present);
        for (int i = 0; i < rows; i++)
        {
            if (!mask.IsEmpty && present[i] == 0) continue;
            slots[i] = convert(LeafReaders.NextByteArray(values, ref position), Type);
        }
    }

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices)
    {
        if (!mask.IsEmpty)
        {
            MaskExpand.Gather(Dictionary, indices, _builder.AppendUninitializedSlots(mask), mask);
            return;
        }
        Span<T> slots = _builder.AppendSlots(rows);
        ReadOnlySpan<T> dictionary = Dictionary;
        for (int i = 0; i < indices.Length; i++) slots[i] = dictionary[indices[i]];
    }
}

/// <summary>The UNKNOWN annotation: always null; levels are read, values ignored.</summary>
internal sealed class NullLeafReader(PageReader pages, SchemaNode leaf, LeafType type, long valueCount)
    : LeafReader(pages, leaf, type, valueCount)
{
    private readonly NativeNullBuilder _builder = new();

    public override NativeColumnBuilder Builder => _builder;
    protected override bool KeepsRows => false;
    protected override int DictionaryCount => int.MaxValue;
    protected override DictionaryEntries? LoadDictionary(ReadOnlySpan<byte> plain, int count) => null;
    protected override bool BeginOtherEncoding(ParquetEncoding encoding, ReadOnlySpan<byte> values, int valid) => true;

    protected override void AppendPlain(int rows, SlotMask mask, int valid, ReadOnlySpan<byte> values, ref int position) => AppendOther(rows, mask, valid);

    protected override void SkipPlain(int valid, ReadOnlySpan<byte> values, ref int position) { }

    protected override void AppendFromDictionary(int rows, SlotMask mask, ReadOnlySpan<int> indices) => AppendOther(rows, mask, indices.Length);

    protected override void AppendOther(int rows, SlotMask mask, int valid)
    {
        for (int i = 0; i < rows; i++) _builder.AppendNull();
    }

    protected override void SkipOther(int valid) { }
}
