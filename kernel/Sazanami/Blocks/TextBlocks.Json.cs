using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Json;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What is told of a value in a JSON text.</summary>
internal enum JsonAsked
{
    /// <summary>The value as it is written, JSON again: a text.</summary>
    Json,

    /// <summary>A string's text, any other value as it is written; null for a null.</summary>
    Text,

    /// <summary>The same of a value alone: null for an object or an array too.</summary>
    Scalar,

    /// <summary>What it is: OBJECT, ARRAY, VARCHAR, BOOLEAN, NULL, and of a number UBIGINT, BIGINT (below 0) or DOUBLE.</summary>
    Type,

    /// <summary>The items of an array, counted (Int64); 0 for a value that is none.</summary>
    Length,

    /// <summary>Whether there is a value, be it a null.</summary>
    Exists,
}

// Values out of texts that are JSON, by a path (JsonPath). A text that is none is refused, whatever the path asks of it; where the path leads to nothing there is null.
internal static unsafe partial class TextBlocks
{
    /// <summary>What is <paramref name="asked"/> of the value of each text at <paramref name="path"/>. A text is a view of the same bytes, but for strings with escapes.</summary>
    public static ColumnBlock JsonRead(in ColumnBlock texts, JsonPath path, JsonAsked asked, BlockScratch scratch, out ulong* failed, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        MapKernel.Run(texts, StorageType.Views, new EachJson(path, asked), scratch, out failed, memo, wanted);

    private readonly struct EachJson(JsonPath path, JsonAsked asked) : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            JsonPath way = path;
            JsonColumn result = new(asked, flat, rows, scratch, room);
            for (int row = 0; row < flat.Length; row++)
            {
                if (!IsSet(rows, row)) continue;
                ReadOnlySpan<byte> text = flat.Bytes(row);
                if (way.TryFind(text, out JsonFound value)) result.Set(row, text, value);
                else MapKernel.Fail(ref failed, row, flat.Length, scratch);
            }
            return result.End();
        }
    }

    /// <summary>The same of several paths with one pass over each text: what is <paramref name="asked"/> of each. One for each thread, which holds the long strings made.</summary>
    internal sealed class JsonReads(JsonPaths paths, JsonAsked[] asked) : IDisposable
    {
        private readonly TextRoom[] _rooms = [.. asked.Select(static _ => new TextRoom())];
        private readonly JsonColumn[] _columns = new JsonColumn[asked.Length];

        /// <summary>Reads <paramref name="texts"/>, a flat block, into <paramref name="results"/>, a column for each question.</summary>
        public void Read(in ColumnBlock texts, BlockScratch scratch, Span<ColumnBlock> results, out ulong* failed, ReadOnlySpan<ulong> wanted = default)
        {
            failed = null;
            ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
            ulong* rows = MapKernel.Wanted(flat.Valid, wanted, scratch);
            Span<JsonColumn> columns = _columns;
            Span<JsonFound> found = scratch.Rent<JsonFound>(paths.Count);
            for (int i = 0; i < columns.Length; i++) columns[i] = new(asked[i], flat, rows, scratch, _rooms[i]);
            for (int row = 0; row < flat.Length; row++)
            {
                if (!IsSet(rows, row)) continue;
                ReadOnlySpan<byte> text = flat.Bytes(row);
                if (!paths.TryFind(text, found)) MapKernel.Fail(ref failed, row, flat.Length, scratch);
                else for (int i = 0; i < columns.Length; i++) columns[i].Set(row, text, found[i]);
            }
            for (int i = 0; i < columns.Length; i++) results[i] = columns[i].End();
        }

        public void Dispose()
        {
            foreach (TextRoom room in _rooms) room.Dispose();
        }
    }

    // The column that one question of the values of JSON texts gives, row by row: the rows not set are null.
    private struct JsonColumn
    {
        private readonly JsonAsked _asked;
        private readonly ColumnBlock _texts;
        private readonly ulong* _rows;
        private readonly BlockScratch _scratch;
        private readonly TextRoom? _room;
        private readonly void* _values;
        private readonly ulong* _found;

        // Strings without their escapes, behind the texts' own buffers: taken where the first comes that is too long for its view.
        private BytesBuffer* _made;
        private int _used;

        /// <param name="asked">The question.</param>
        /// <param name="texts">The texts, a flat block.</param>
        /// <param name="rows">Those that are looked at; null: all.</param>
        /// <param name="scratch">Memory for the values.</param>
        /// <param name="room">Where long strings go; null: the scratch.</param>
        public JsonColumn(JsonAsked asked, in ColumnBlock texts, ulong* rows, BlockScratch scratch, TextRoom? room)
        {
            (_asked, _texts, _scratch, _room) = (asked, texts, scratch, room);
            _rows = rows;
            int length = texts.Length;
            _found = Bits(length, scratch); // set by OR
            // (What stands in the rows not set is no value, but it is read by no one either: a null's view is not followed.)
            _values = asked == JsonAsked.Exists ? null : asked == JsonAsked.Length ? scratch.RentPointer<long>(length) : scratch.RentPointer<UInt128>(length);
        }

        public void Set(int row, ReadOnlySpan<byte> text, in JsonFound value)
        {
            JsonKind kind = value.Kind;
            if (kind == JsonKind.Missing || kind == JsonKind.Null && _asked is JsonAsked.Text or JsonAsked.Scalar || _asked == JsonAsked.Scalar && kind is JsonKind.Object or JsonKind.Array) return;
            _found[row >> 6] |= 1UL << (row & 63);
            if (_asked == JsonAsked.Exists) return;
            if (_asked == JsonAsked.Length)
            {
                ((long*)_values)[row] = value.Items;
                return;
            }
            UInt128* view = (UInt128*)_values + row;
            if (_asked == JsonAsked.Type) SetShort(view, TypeOf(kind, text.Slice(value.Start, value.Length)));
            else if (_asked == JsonAsked.Json && kind == JsonKind.String) SetPart(view, _texts, row, value.Start - 1, value.Length + 2);
            else if (value.IsEscaped) SetUnescaped(view, row, text.Slice(value.Start, value.Length));
            else SetPart(view, _texts, row, value.Start, value.Length);
        }

        private void SetUnescaped(UInt128* view, int row, ReadOnlySpan<byte> content)
        {
            Span<byte> few = stackalloc byte[6 * BytesTests.MaxInline];
            if (content.Length <= few.Length && JsonStrings.Unescape(content, few, 0) is var written and <= BytesTests.MaxInline)
            {
                SetShort(view, few[..written]);
                return;
            }
            if (_made == null)
            {
                long most = 0;
                for (int r = row; r < _texts.Length; r++) most += IsSet(_rows, r) ? _texts.Bytes(r).Length : 0;
                _made = Written(0, most, _scratch, _room, out _used).Buffers;
            }
            written = JsonStrings.Unescape(content, new(_made->Pointer + _used, content.Length), 0);
            if (written <= BytesTests.MaxInline)
            {
                SetShort(view, new(_made->Pointer + _used, written));
                return;
            }
            SetLong((int*)view, _made->Pointer, ref _used, written);
            ((int*)view)[2] = _texts.BufferCount;
        }

        public readonly ColumnBlock End()
        {
            // (Whether there is a value is known of every text that is none itself.)
            if (_asked == JsonAsked.Exists) return ColumnBlock.Flat(StorageType.Bit, _found, _texts.Valid, _texts.Length);
            if (_asked == JsonAsked.Length) return ColumnBlock.Flat(StorageType.Int64, _values, _found, _texts.Length);
            ColumnBlock result = _texts;
            result.Values = _values;
            result.Valid = _found;
            if (_made == null) return result;
            result.Buffers = WithOneMore(_texts.Buffers, _texts.BufferCount, _room is null ? *_made : _room.End(_used), _scratch);
            result.BufferCount++;
            return result;
        }

        private static ReadOnlySpan<byte> TypeOf(JsonKind kind, ReadOnlySpan<byte> written) => kind switch
        {
            JsonKind.Null => "NULL"u8,
            JsonKind.True or JsonKind.False => "BOOLEAN"u8,
            JsonKind.String => "VARCHAR"u8,
            JsonKind.Object => "OBJECT"u8,
            JsonKind.Array => "ARRAY"u8,
            _ => written.IndexOfAnyExceptInRange((byte)'0', (byte)'9') < 0 && ulong.TryParse(written, out _) ? "UBIGINT"u8
                : written[0] == '-' && written[1..].IndexOfAnyExceptInRange((byte)'0', (byte)'9') < 0 && long.TryParse(written, out _) ? "BIGINT"u8
                : "DOUBLE"u8,
        };
    }

    // The whole view of a string that fits into it.
    private static void SetShort(UInt128* view, ReadOnlySpan<byte> text)
    {
        *view = default;
        *(int*)view = text.Length;
        text.CopyTo(new((byte*)view + 4, BytesTests.MaxInline));
    }

    // The data buffers of a block, and one more behind them.
    private static BytesBuffer* WithOneMore(BytesBuffer* buffers, int count, BytesBuffer more, BlockScratch scratch)
    {
        BytesBuffer* all = scratch.RentPointer<BytesBuffer>(count + 1);
        for (int i = 0; i < count; i++) all[i] = buffers[i];
        all[count] = more;
        return all;
    }

    /// <summary>Whether each text is JSON (<see cref="JsonScan"/>).</summary>
    public static ColumnBlock AreJson(in ColumnBlock texts, ReadOnlySpan<ulong> wanted, BlockScratch scratch, MapMemo? memo = null) => Tested(texts, new IsJson(), wanted, scratch, memo);

    private readonly struct IsJson : ITest
    {
        public bool Is(ReadOnlySpan<byte> text) => JsonScan.IsValid(text);
    }

    /// <summary>The values of each text at <paramref name="path"/>, which leads to any number of them, as a list of texts; a JSON null among them is a null but where JSON is <paramref name="asked"/>.</summary>
    public static ColumnBlock JsonLists(in ColumnBlock texts, JsonPath path, JsonAsked asked, BlockScratch scratch, out ulong* failed, ReadOnlySpan<ulong> wanted = default)
    {
        failed = null;
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        PartLists lists = new(flat, scratch);
        FoundValues found = new(scratch);
        for (int row = 0; row < flat.Length; row++)
        {
            lists.Begin(row);
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row);
            found.KeepFirst(0);
            if (!path.TryFind(text, ref found))
            {
                MapKernel.Fail(ref failed, row, flat.Length, scratch);
                continue;
            }
            foreach (JsonFound value in found.All)
            {
                if (asked != JsonAsked.Json && value.Kind == JsonKind.Null) lists.Add(0, -1);
                else if (asked == JsonAsked.Json && value.Kind == JsonKind.String) lists.Add(value.Start - 1, value.Length + 2);
                else if (value.IsEscaped) lists.AddMade(text.Slice(value.Start, value.Length));
                else lists.Add(value.Start, value.Length);
            }
        }
        return lists.End();
    }

    private struct FoundValues(BlockScratch scratch) : IJsonSink
    {
        private JsonFound* _values = scratch.RentPointer<JsonFound>(64);
        private int _room = 64;

        public int Count { get; private set; }

        public readonly ReadOnlySpan<JsonFound> All => new(_values, Count);

        public void Add(in JsonFound found)
        {
            if (Count == _room)
            {
                JsonFound* more = scratch.RentPointer<JsonFound>(checked(2 * _room));
                All.CopyTo(new(more, Count));
                _values = more;
                _room *= 2;
            }
            _values[Count++] = found;
        }

        public void KeepFirst(int count) => Count = count;
    }

    /// <summary>The names of the members of the object of each text at <paramref name="path"/>, as a list in their order; an empty one for a value that is none.</summary>
    public static ColumnBlock JsonNames(in ColumnBlock texts, JsonPath path, BlockScratch scratch, out ulong* failed, ReadOnlySpan<ulong> wanted = default)
    {
        failed = null;
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ulong* found = Bits(flat.Length, scratch); // set by OR
        PartLists lists = new(flat, scratch);
        for (int row = 0; row < flat.Length; row++)
        {
            lists.Begin(row);
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            ReadOnlySpan<byte> text = flat.Bytes(row);
            if (!path.TryFind(text, out JsonFound value)) MapKernel.Fail(ref failed, row, flat.Length, scratch);
            else if (value.Kind != JsonKind.Missing)
            {
                found[row >> 6] |= 1UL << (row & 63);
                if (value.Kind != JsonKind.Object) continue;
                // (The text is JSON: every name has a value behind it.)
                for (int p = JsonScan.White(text, value.Start + 1); JsonScan.At(text, p) == '"';)
                {
                    int close = JsonScan.String(text, p, out bool escaped);
                    if (escaped) lists.AddMade(text[(p + 1)..(close - 1)]);
                    else lists.Add(p + 1, close - p - 2);
                    p = JsonScan.White(text, JsonScan.Value(text, JsonScan.Name(text, p, out _, out _), 0));
                    if (JsonScan.At(text, p) != ',') break;
                    p = JsonScan.White(text, p + 1);
                }
            }
        }
        ColumnBlock result = lists.End();
        result.Valid = found;
        return result;
    }
}
