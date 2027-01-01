using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What of values beside each other becomes one JSON text.</summary>
internal enum JsonGathering
{
    /// <summary>The one value; null where it is.</summary>
    Value,

    /// <summary>An array of them.</summary>
    Array,

    /// <summary>An object: a name, a text, and the value behind it.</summary>
    Object,
}

/// <summary>How the values of a column are written as JSON, where their type does not say it.</summary>
/// <param name="Kind">What they are taken for.</param>
/// <param name="Parts">Of lists that of their items, of structs those of their fields, of maps that of their values; empty: all by their types.</param>
internal sealed record JsonForm(JsonFormKind Kind, JsonForm[] Parts)
{
    public static JsonForm ByType { get; } = new(JsonFormKind.ByType, []);

    public JsonForm Part(int part) => Parts.Length == 0 ? ByType : Parts[part];
}

internal enum JsonFormKind : byte
{
    ByType,

    /// <summary>Texts that are JSON: they are no strings in it.</summary>
    Json,

    /// <summary>Lists of structs of a name and a value: an object each.</summary>
    Entries,
}

// Values of any type as JSON texts.
internal static unsafe partial class TextBlocks
{
    /// <summary>
    /// The JSON text of each row's <paramref name="values"/>, as <paramref name="making"/> puts them together. Written of each type: a boolean and a whole number as they are; a floating
    /// number and a decimal of up to 15 digits as the double's shortest text, a wider decimal with all its places; NaN and the infinities, which JSON does not have, as null; a text in
    /// quotes; dates, times and UUIDs as a cast to text has them, in quotes; bytes as text with <c>\xAA</c> for those that are no printable ASCII, and for quotes and backslashes; a list as an array, a
    /// struct as an object of its fields, a map as one of its entries, its keys as texts; a null as null. What is JSON goes in without its blanks.
    /// </summary>
    /// <param name="values">Blocks of as many rows, one a writer.</param>
    /// <param name="writers">How those of each are written (<see cref="JsonWriterOf"/>).</param>
    /// <param name="making">What becomes of them.</param>
    /// <param name="rows">The rows.</param>
    /// <param name="wanted">Those anyone reads; empty: all.</param>
    /// <param name="memory">What is used from one block to the next.</param>
    /// <param name="scratch">Memory for the views.</param>
    /// <param name="room">Where the texts go.</param>
    public static ColumnBlock JsonMade(ReadOnlySpan<ColumnBlock> values, JsonValueWriter[] writers, JsonGathering making, int rows, ReadOnlySpan<ulong> wanted, JsonMemory memory, BlockScratch scratch, TextRoom? room)
    {
        bool isOne = rows > 1;
        foreach (ref readonly ColumnBlock block in values) isOne &= block.Encoding == BlockEncoding.Constant;
        int made = isOne ? 1 : rows;
        TextRows texts = new(made, memory.Made, scratch);
        TextOut o = new(memory.Made);
        for (int row = 0; row < made; row++)
        {
            if (!isOne && !NestedBlocks.Has(wanted, row) || making == JsonGathering.Value && !IsThere(values[0], row))
            {
                texts.Null(row);
                continue;
            }
            long start = o.Written;
            if (making == JsonGathering.Value) Write(values[0], 0, ref o);
            else
            {
                o.Byte(making == JsonGathering.Array ? (byte)'[' : (byte)'{');
                for (int i = 0; i < values.Length; i++)
                {
                    if (i > 0) o.Byte(making == JsonGathering.Object && i % 2 == 1 ? (byte)':' : (byte)',');
                    Write(values[i], i, ref o);
                }
                o.Byte(making == JsonGathering.Array ? (byte)']' : (byte)'}');
            }
            texts.Set(row, start, o.Written);

            void Write(in ColumnBlock block, int i, ref TextOut o)
            {
                int at = block.IndexOf(row);
                if (block.Encoding == BlockEncoding.Dictionary) writers[i].WriteOrNull(ref o, *block.Entries, IsValid(block, row) ? at : -1, memory);
                else writers[i].WriteOrNull(ref o, block, at, memory);
            }
        }
        o.Commit();
        ColumnBlock result = texts.End(room);
        return isOne ? Constant(result, rows) : result;

        static bool IsThere(in ColumnBlock block, int row) => block.Storage != StorageType.Null
            && (block.Encoding == BlockEncoding.Dictionary ? IsValid(block, row) && NestedBlocks.IsValid(*block.Entries, block.IndexOf(row)) : NestedBlocks.IsValid(block, block.IndexOf(row)));
    }

    /// <summary>What making JSON texts uses from one block to the next. One for each thread.</summary>
    internal sealed class JsonMemory : IDisposable
    {
        private JsonTape? _tape;

        /// <summary>The texts of the block at hand.</summary>
        public NativeBufferWriter Made { get; } = new();

        /// <summary>A text that is JSON, to be written without its blanks.</summary>
        public JsonTape Tape => _tape ??= new();

        public void Dispose()
        {
            Made.Dispose();
            _tape?.Dispose();
        }
    }

    // Texts written one behind another, whose lengths are not known before, as a block of them.
    private readonly ref struct TextRows
    {
        private readonly NativeBufferWriter _made;
        private readonly BlockScratch _scratch;
        private readonly int _rows;
        private readonly int* _places; // of each its start and its length, below 0 for a null

        public TextRows(int rows, NativeBufferWriter made, BlockScratch scratch)
        {
            (_made, _scratch, _rows) = (made, scratch, rows);
            _places = scratch.RentPointer<int>(2 * rows);
            made.ResetWrittenCount();
        }

        public void Set(int row, long start, long end) => (_places[2 * row], _places[2 * row + 1]) = ((int)start, (int)(end - start));

        public void Null(int row) => _places[2 * row + 1] = -1;

        /// <summary>The block, in <paramref name="room"/> or the scratch. What was written is committed.</summary>
        public ColumnBlock End(TextRoom? room)
        {
            ReadOnlySpan<byte> written = _made.WrittenSpan;
            ColumnBlock result = Written(_rows, written.Length, _scratch, room, out int start);
            byte* memory = result.Buffers->Pointer;
            written.CopyTo(new(memory + start, written.Length));
            if (room is not null) *result.Buffers = room.End(start + written.Length);
            ulong* valid = Bits(_rows, _scratch); // set by OR
            bool any = false;
            UInt128* views = (UInt128*)result.Values;
            for (int row = 0; row < _rows; row++)
            {
                int length = _places[2 * row + 1];
                if (length < 0)
                {
                    views[row] = default;
                    any = true;
                    continue;
                }
                valid[row >> 6] |= 1UL << (row & 63);
                SetAt(views + row, memory, start + _places[2 * row], length);
            }
            result.Valid = any ? valid : null;
            return result;
        }
    }

    // The view of a text in the first buffer.
    private static void SetAt(UInt128* view, byte* memory, int start, int length)
    {
        if (length <= BytesTests.MaxInline) SetShort(view, new(memory + start, length));
        else SetLong((int*)view, memory, ref start, length);
    }

    /// <summary>Writes values of one type, out of blocks of them, as JSON.</summary>
    internal abstract class JsonValueWriter
    {
        /// <summary>The value at <paramref name="at"/> (below 0: none) of a block that is flat, or of its one value.</summary>
        public void WriteOrNull(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            if (at < 0 || !NestedBlocks.IsValid(block, at)) o.Bytes("null"u8);
            else Write(ref o, block, at, memory);
        }

        protected abstract void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory);
    }

    /// <summary>Whether the keys of a map may be of <paramref name="type"/>: of those a cast writes as text.</summary>
    private static bool IsKey(IArrowType type) => type is StringType or StringViewType or NullType || Shows(type);

    /// <summary>What writes values of <paramref name="type"/> as JSON, in the given <paramref name="form"/>; null for a type JSON has no text of.</summary>
    /// <param name="type">Their type.</param>
    /// <param name="form">What the type does not say.</param>
    /// <param name="zone">The time zone whose clocks instants are shown by.</param>
    public static JsonValueWriter? JsonWriterOf(IArrowType type, JsonForm form, TimeZoneOffsets zone)
    {
        switch (type)
        {
            case StringType or StringViewType:
                return form.Kind == JsonFormKind.Json ? new JsonWriter() : new StringWriter();
            case NullType:
                return new StringWriter(); // (which has none to write)
            case BooleanType:
                return new TruthWriter();
            case Int8Type: return new PlainWriter<sbyte, Whole<sbyte>>(default);
            case UInt8Type: return new PlainWriter<byte, Whole<byte>>(default);
            case Int16Type: return new PlainWriter<short, Whole<short>>(default);
            case UInt16Type: return new PlainWriter<ushort, Whole<ushort>>(default);
            case Int32Type: return new PlainWriter<int, Whole<int>>(default);
            case UInt32Type: return new PlainWriter<uint, Whole<uint>>(default);
            case Int64Type: return new PlainWriter<long, Whole<long>>(default);
            case UInt64Type: return new PlainWriter<ulong, Whole<ulong>>(default);
            case HalfFloatType: return new PlainWriter<Half, JsonFloating<Half>>(default);
            case FloatType: return new PlainWriter<float, JsonFloating<float>>(default);
            case DoubleType: return new PlainWriter<double, JsonFloating<double>>(default);
            case Decimal128Type { Scale: >= 0 } few when few.Precision <= 15: return new PlainWriter<Int128, FewDigits>(new(few.Scale));
            case Decimal128Type { Scale: >= 0 } many: return new PlainWriter<Int128, Places>(new(many.Scale));
            case BinaryType or BinaryViewType:
            case FixedSizeBinaryType when ArrowTypes.IsFixedBinary(type) && !ArrowTypes.IsUuid(type):
                return new BytesWriter();
            case MapType map:
            {
                if (!IsKey(map.KeyField.DataType) || InQuotes(map.KeyField.DataType, zone) is not { } keys || JsonWriterOf(map.ValueField.DataType, form.Part(0), zone) is not { } values) return null;
                return new EntriesWriter(keys, values);
            }
            case ListType { ValueDataType: StructType { Fields: [var name, var value] } } when form.Kind == JsonFormKind.Entries:
                return InQuotes(name.DataType, zone) is { } names && JsonWriterOf(value.DataType, form.Part(0), zone) is { } entries ? new EntriesWriter(names, entries) : null;
            case ListType or LargeListType or FixedSizeListType:
                return JsonWriterOf(((NestedType)type).Fields[0].DataType, form.Part(0), zone) is { } items ? new ListWriter(items) : null;
            case StructType fields:
            {
                JsonValueWriter?[] parts = [.. fields.Fields.Select((field, i) => JsonWriterOf(field.DataType, form.Part(i), zone))];
                return parts.Contains(null) ? null : new StructWriter([.. fields.Fields.Select(static field => JsonValueText.Name(field.Name))], parts!);
            }
            default:
                return InQuotes(type, zone);
        }
    }

    // What writes values as texts in quotes: as a cast to text shows them.
    private static JsonValueWriter? InQuotes(IArrowType type, TimeZoneOffsets zone) => type switch
    {
        StringType or StringViewType or NullType => new StringWriter(),
        BooleanType => new TruthWriter(inQuotes: true),
        Int8Type => new QuotedWriter<sbyte, Whole<sbyte>>(default),
        UInt8Type => new QuotedWriter<byte, Whole<byte>>(default),
        Int16Type => new QuotedWriter<short, Whole<short>>(default),
        UInt16Type => new QuotedWriter<ushort, Whole<ushort>>(default),
        Int32Type => new QuotedWriter<int, Whole<int>>(default),
        UInt32Type => new QuotedWriter<uint, Whole<uint>>(default),
        Int64Type => new QuotedWriter<long, Whole<long>>(default),
        UInt64Type => new QuotedWriter<ulong, Whole<ulong>>(default),
        HalfFloatType => new QuotedWriter<Half, Floating<Half>>(default),
        FloatType => new QuotedWriter<float, Floating<float>>(default),
        DoubleType => new QuotedWriter<double, Floating<double>>(default),
        Decimal128Type { Scale: >= 0 } decimals => new QuotedWriter<Int128, Places>(new(decimals.Scale)),
        Date32Type => new QuotedWriter<int, Day>(default),
        Time32Type time => new QuotedWriter<int, Clock<int>>(new(ArrowTypes.UnitsPerSecond(time.Unit))),
        Time64Type time => new QuotedWriter<long, Clock<long>>(new(ArrowTypes.UnitsPerSecond(time.Unit))),
        TimestampType { Timezone: null or "" } time => new QuotedWriter<long, Moment>(new(ArrowTypes.UnitsPerSecond(time.Unit))),
        TimestampType time => new QuotedWriter<long, Instant>(new(zone, ArrowTypes.UnitsPerSecond(time.Unit))),
        _ when ArrowTypes.IsUuid(type) => new UuidWriter(),
        _ => null,
    };

    private readonly struct JsonFloating<T> : IShow<T> where T : unmanaged, System.Numerics.IFloatingPointIeee754<T>
    {
        public int Most => FloatText.MaxShortestBytes;

        public int Write(T value, Span<byte> to)
        {
            if (T.IsFinite(value)) return FloatText.Json(double.CreateTruncating(value), to);
            "null"u8.CopyTo(to);
            return 4;
        }
    }

    // (A double holds 15 digits: its shortest text has them all.)
    private readonly struct FewDigits(int scale) : IShow<Int128>
    {
        public int Most => FloatText.MaxShortestBytes;

        public int Write(Int128 value, Span<byte> to)
        {
            FastDouble.TryOfDecimal(value, scale, out double held); // (known of every value of 64 bits)
            return FloatText.Json(held, to);
        }
    }

    private sealed class TruthWriter(bool inQuotes = false) : JsonValueWriter
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            bool isTrue = (((ulong*)block.Values)[at >> 6] >> (at & 63) & 1) != 0;
            o.Bytes(inQuotes ? isTrue ? "\"true\""u8 : "\"false\""u8 : isTrue ? "true"u8 : "false"u8);
        }
    }

    private sealed class PlainWriter<T, TShow>(TShow show) : JsonValueWriter where T : unmanaged where TShow : struct, IShow<T>
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory) => o.Advance(show.Write(((T*)block.Values)[at], o.Room(show.Most)));
    }

    private sealed class QuotedWriter<T, TShow>(TShow show) : JsonValueWriter where T : unmanaged where TShow : struct, IShow<T>
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            Span<byte> to = o.Room(show.Most + 2);
            to[0] = (byte)'"';
            int length = show.Write(((T*)block.Values)[at], to[1..]);
            to[length + 1] = (byte)'"';
            o.Advance(length + 2);
        }
    }

    private sealed class StringWriter : JsonValueWriter
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory) => JsonValueText.String(ref o, block.Bytes(at), upperHex: true);
    }

    private sealed class JsonWriter : JsonValueWriter
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            ReadOnlySpan<byte> text = block.Bytes(at);
            o.Bytes(memory.Tape.TryRead(text) ? memory.Tape.Text : throw new InvalidDataException($"A value of type JSON is none: '{Utf8Text.Shown(text)}'."));
        }
    }

    private sealed class UuidWriter : JsonValueWriter
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            UuidShown show = new('D');
            Span<byte> to = o.Room(40);
            to[0] = (byte)'"';
            int length = show.Write(block.Bytes(at), to[1..], 0);
            to[length + 1] = (byte)'"';
            o.Advance(length + 2);
        }
    }

    private sealed class BytesWriter : JsonValueWriter
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            o.Byte((byte)'"');
            foreach (byte b in block.Bytes(at))
            {
                if (b is >= 32 and < 127 and not (byte)'"' and not (byte)'\'' and not (byte)'\\') o.Byte(b);
                else
                {
                    o.Bytes("\\\\x"u8);
                    o.Byte("0123456789ABCDEF"u8[b >> 4]);
                    o.Byte("0123456789ABCDEF"u8[b & 15]);
                }
            }
            o.Byte((byte)'"');
        }
    }

    private sealed class ListWriter(JsonValueWriter items) : JsonValueWriter
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            int* offsets = (int*)block.Values;
            o.Byte((byte)'[');
            for (int i = offsets[at]; i < offsets[at + 1]; i++)
            {
                if (i > offsets[at]) o.Byte((byte)',');
                items.WriteOrNull(ref o, *block.Entries, i - offsets[0], memory);
            }
            o.Byte((byte)']');
        }
    }

    private sealed class EntriesWriter(JsonValueWriter names, JsonValueWriter values) : JsonValueWriter
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            int* offsets = (int*)block.Values;
            ColumnBlock* parts = block.Entries->Entries;
            o.Byte((byte)'{');
            for (int i = offsets[at]; i < offsets[at + 1]; i++)
            {
                if (i > offsets[at]) o.Byte((byte)',');
                names.WriteOrNull(ref o, parts[0], i - offsets[0], memory);
                o.Byte((byte)':');
                values.WriteOrNull(ref o, parts[1], i - offsets[0], memory);
            }
            o.Byte((byte)'}');
        }
    }

    private sealed class StructWriter(byte[][] names, JsonValueWriter[] fields) : JsonValueWriter
    {
        protected override void Write(ref TextOut o, in ColumnBlock block, int at, JsonMemory memory)
        {
            o.Byte((byte)'{');
            for (int i = 0; i < fields.Length; i++)
            {
                if (i > 0) o.Byte((byte)',');
                o.Bytes(names[i]);
                fields[i].WriteOrNull(ref o, block.Entries[i], at, memory);
            }
            o.Byte((byte)'}');
        }
    }
}
