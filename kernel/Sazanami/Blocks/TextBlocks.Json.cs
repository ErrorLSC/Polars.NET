using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Json;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What is taken of a value in a JSON text, as a text.</summary>
internal enum JsonTaken
{
    /// <summary>The value as it is written: JSON again.</summary>
    Json,

    /// <summary>A string's text, any other value as it is written; null for a null.</summary>
    Text,

    /// <summary>The same of a value alone: null for an object or an array too.</summary>
    Scalar,
}

// Values out of texts that are JSON, by a path (JsonPath). A text that is none is refused, whatever the path asks of it; where the path leads to nothing there is null.
internal static unsafe partial class TextBlocks
{
    /// <summary>The value of each text at <paramref name="path"/> as a text: a view of the same bytes, but for strings with escapes.</summary>
    public static ColumnBlock JsonValues(in ColumnBlock texts, JsonPath path, JsonTaken taken, BlockScratch scratch, out ulong* failed, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        MapKernel.Run(texts, StorageType.Views, new EachJson(path, taken), scratch, out failed, memo, wanted);

    private readonly struct EachJson(JsonPath path, JsonTaken taken) : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            JsonPath way = path;
            JsonTaken wanted = taken;
            int length = flat.Length;
            ColumnBlock result = flat;
            UInt128* target = scratch.RentPointer<UInt128>(length); // every view is written
            ulong* found = Bits(length, scratch); // set by OR
            // Strings without their escapes, behind the texts' own buffers: taken where the first comes that is too long for its view.
            BytesBuffer* made = null;
            int used = 0;
            Span<byte> shortOne = stackalloc byte[6 * BytesTests.MaxInline];
            for (int row = 0; row < length; row++)
            {
                target[row] = default;
                if (!IsSet(rows, row)) continue;
                ReadOnlySpan<byte> text = flat.Bytes(row);
                if (!way.TryFind(text, out JsonFound value))
                {
                    MapKernel.Fail(ref failed, row, length, scratch);
                    continue;
                }
                if (value.Kind == JsonKind.Missing || wanted != JsonTaken.Json && value.Kind == JsonKind.Null || wanted == JsonTaken.Scalar && value.Kind is JsonKind.Object or JsonKind.Array) continue;
                found[row >> 6] |= 1UL << (row & 63);
                if (wanted == JsonTaken.Json && value.Kind == JsonKind.String) SetPart(target + row, flat, row, value.Start - 1, value.Length + 2);
                else if (!value.IsEscaped) SetPart(target + row, flat, row, value.Start, value.Length);
                else
                {
                    ReadOnlySpan<byte> content = text.Slice(value.Start, value.Length);
                    if (content.Length <= shortOne.Length && JsonStrings.Unescape(content, shortOne, 0) is var written and <= BytesTests.MaxInline)
                    {
                        *(int*)(target + row) = written;
                        shortOne[..written].CopyTo(new((byte*)(target + row) + 4, written));
                        continue;
                    }
                    if (made == null)
                    {
                        long most = 0;
                        for (int r = row; r < length; r++) most += IsSet(rows, r) ? flat.Bytes(r).Length : 0;
                        ColumnBlock strings = Written(0, most, scratch, room, out used);
                        made = strings.Buffers;
                    }
                    written = JsonStrings.Unescape(content, new(made->Pointer + used, content.Length), 0);
                    if (written <= BytesTests.MaxInline)
                    {
                        *(int*)(target + row) = written;
                        new ReadOnlySpan<byte>(made->Pointer + used, written).CopyTo(new((byte*)(target + row) + 4, written));
                        continue;
                    }
                    int* view = (int*)(target + row);
                    SetLong(view, made->Pointer, ref used, written);
                    view[2] = flat.BufferCount;
                }
            }
            result.Values = target;
            result.Valid = found;
            if (made != null)
            {
                result.Buffers = WithOneMore(flat.Buffers, flat.BufferCount, room is null ? *made : room.End(used), scratch);
                result.BufferCount = flat.BufferCount + 1;
            }
            return result;
        }
    }

    // The data buffers of a block, and one more behind them.
    private static BytesBuffer* WithOneMore(BytesBuffer* buffers, int count, BytesBuffer more, BlockScratch scratch)
    {
        BytesBuffer* all = scratch.RentPointer<BytesBuffer>(count + 1);
        for (int i = 0; i < count; i++) all[i] = buffers[i];
        all[count] = more;
        return all;
    }

    /// <summary>What the value of each text at <paramref name="path"/> is: OBJECT, ARRAY, VARCHAR, BOOLEAN, NULL, and of a number UBIGINT, BIGINT (below 0) or DOUBLE.</summary>
    public static ColumnBlock JsonTypes(in ColumnBlock texts, JsonPath path, BlockScratch scratch, out ulong* failed, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        MapKernel.Run(texts, StorageType.Views, new EachJsonType(path), scratch, out failed, memo, wanted);

    private readonly struct EachJsonType(JsonPath path) : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            UInt128* target = scratch.RentPointer<UInt128>(flat.Length); // every view is written
            ulong* found = Bits(flat.Length, scratch); // set by OR
            for (int row = 0; row < flat.Length; row++)
            {
                target[row] = default;
                if (!IsSet(rows, row)) continue;
                ReadOnlySpan<byte> text = flat.Bytes(row);
                if (!path.TryFind(text, out JsonFound value)) MapKernel.Fail(ref failed, row, flat.Length, scratch);
                else if (value.Kind != JsonKind.Missing)
                {
                    // (Each fits into its view.)
                    ReadOnlySpan<byte> name = value.Kind switch
                    {
                        JsonKind.Null => "NULL"u8,
                        JsonKind.True or JsonKind.False => "BOOLEAN"u8,
                        JsonKind.String => "VARCHAR"u8,
                        JsonKind.Object => "OBJECT"u8,
                        JsonKind.Array => "ARRAY"u8,
                        _ => NumberType(text.Slice(value.Start, value.Length)),
                    };
                    *(int*)(target + row) = name.Length;
                    name.CopyTo(new((byte*)(target + row) + 4, BytesTests.MaxInline));
                    found[row >> 6] |= 1UL << (row & 63);
                }
            }
            return new() { Storage = StorageType.Views, Values = target, Valid = found, Length = flat.Length };
        }

        private static ReadOnlySpan<byte> NumberType(ReadOnlySpan<byte> number) =>
            number.IndexOfAnyExceptInRange((byte)'0', (byte)'9') < 0 && ulong.TryParse(number, out _) ? "UBIGINT"u8
            : number[0] == '-' && number[1..].IndexOfAnyExceptInRange((byte)'0', (byte)'9') < 0 && long.TryParse(number, out _) ? "BIGINT"u8
            : "DOUBLE"u8;
    }

    /// <summary>The items of the array of each text at <paramref name="path"/>, counted (Int64); 0 for a value that is none.</summary>
    public static ColumnBlock JsonLengths(in ColumnBlock texts, JsonPath path, BlockScratch scratch, out ulong* failed, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        MapKernel.Run(texts, StorageType.Views, new EachJsonLength(path), scratch, out failed, memo, wanted);

    private readonly struct EachJsonLength(JsonPath path) : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            long* target = scratch.RentPointer<long>(flat.Length); // every row is written
            ulong* found = Bits(flat.Length, scratch); // set by OR
            for (int row = 0; row < flat.Length; row++)
            {
                target[row] = 0;
                if (!IsSet(rows, row)) continue;
                ReadOnlySpan<byte> text = flat.Bytes(row);
                if (!path.TryFind(text, out JsonFound value)) MapKernel.Fail(ref failed, row, flat.Length, scratch);
                else if (value.Kind != JsonKind.Missing)
                {
                    found[row >> 6] |= 1UL << (row & 63);
                    if (value.Kind != JsonKind.Array) continue;
                    JsonScan.Nested(text, value.Start, 0, out int count);
                    target[row] = count;
                }
            }
            return ColumnBlock.Flat(StorageType.Int64, target, found, flat.Length);
        }
    }

    /// <summary>Whether each text has a value at <paramref name="path"/>, be it a null.</summary>
    public static ColumnBlock JsonExists(in ColumnBlock texts, JsonPath path, BlockScratch scratch, out ulong* failed, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        MapKernel.Run(texts, StorageType.Views, new EachJsonTest(path), scratch, out failed, memo, wanted);

    private readonly struct EachJsonTest(JsonPath path) : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            ulong* holds = Bits(flat.Length, scratch); // set by OR
            for (int row = 0; row < flat.Length; row++)
            {
                if (!IsSet(rows, row)) continue;
                if (!path.TryFind(flat.Bytes(row), out JsonFound value)) MapKernel.Fail(ref failed, row, flat.Length, scratch);
                else if (value.Kind != JsonKind.Missing) holds[row >> 6] |= 1UL << (row & 63);
            }
            return ColumnBlock.Flat(StorageType.Bit, holds, flat.Valid, flat.Length);
        }
    }

    /// <summary>Whether each text is JSON (<see cref="JsonScan"/>).</summary>
    public static ColumnBlock AreJson(in ColumnBlock texts, ReadOnlySpan<ulong> wanted, BlockScratch scratch, MapMemo? memo = null) => Tested(texts, new IsJson(), wanted, scratch, memo);

    private readonly struct IsJson : ITest
    {
        public bool Is(ReadOnlySpan<byte> text) => JsonScan.IsValid(text);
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
                    p = JsonScan.White(text, JsonScan.Value(text, JsonScan.Name(text, p, out _), 0));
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
