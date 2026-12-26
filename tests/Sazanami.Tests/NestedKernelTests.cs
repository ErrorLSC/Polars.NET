using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using static Polars.TestSupport.NestedArrays;

namespace Sazanami.Tests;

/// <summary>
/// The kernels that look into lists, maps and structs (<see cref="NestedBlocks"/>) against the arrays read row by row:
/// lengths, items, a map's keys, values and the value of a key, maps made of keys and values, and equality where the
/// values lie; with all rows wanted and with some.
/// </summary>
public unsafe class NestedKernelTests
{
    private static readonly MapType Texts = new(StringType.Default, Int32Type.Default), Numbers = new(Int64Type.Default, new ListType(StringViewType.Default));

    private static ulong[] Mask(Random random, int n)
    {
        var mask = new ulong[(n + 63) / 64];
        int shape = random.Next(4);
        for (int i = 0; i < n; i++)
        {
            if (shape switch { 0 => true, 1 => random.Next(2) == 0, 2 => i / 5 % 2 == 0, _ => random.Next(8) == 0 }) mask[i >> 6] |= 1UL << (i & 63);
        }
        return mask;
    }

    private static bool Has(ReadOnlySpan<ulong> mask, int i) => mask.IsEmpty || (mask[i >> 6] >> (i & 63) & 1) != 0;

    private static bool? Bit(in ColumnBlock block, int i) =>
        block.Storage == StorageType.Null || block.Valid != null && (block.Valid[i >> 6] >> (i & 63) & 1) == 0 ? null : (((ulong*)block.Values)[i >> 6] >> (i & 63) & 1) != 0;

    private static List<string> Rendered(IArrowType type, in ColumnBlock block, BlockScratch scratch)
    {
        using var appender = new BlockAppender(new Schema([new Field("v", type, true)], null));
        appender.Append([block], block.Length, scratch);
        using RecordBatch batch = appender.Take();
        return [.. Enumerable.Range(0, batch.Length).Select(i => Render(batch.Column(0), i))];
    }

    private static (int Start, int Count) Range(IArrowArray lists, int i) => lists switch
    {
        LargeListArray l => ((int)l.ValueOffsets[i], (int)l.GetValueLength(i)),
        ListArray l => (l.ValueOffsets[i], l.GetValueLength(i)),
        _ => throw new NotSupportedException(),
    };

    private static IArrowArray Items(IArrowArray lists) => lists switch
    {
        LargeListArray l => l.Values,
        MapArray m => m.KeyValues,
        ListArray l => l.Values,
        _ => throw new NotSupportedException(),
    };

    [Fact]
    public void Equal_IsTheRowsEquality_NullWhereEitherIsNull()
    {
        var random = new Random(20261227);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        foreach (IArrowType type in (IArrowType[])[.. Types, Texts, Numbers])
        {
            for (int round = 0; round < 40; round++)
            {
                int before = random.Next(0, 40), length = random.Next(0, 150);
                using IArrowArray made = Make(random, type, before + length + random.Next(0, 40));
                blocks.Open([made], views: true);
                using IArrowArray array = ArrowArrayFactory.Slice(made, before, length); // the rows of the block, to read them by
                scratch.Reset();
                ColumnBlock all = blocks.Block(0, before, length, scratch);
                int[] other = [.. Enumerable.Range(0, length).Select(i => random.Next(8) switch { 0 => -1, < 5 => i, _ => random.Next(length) })];
                ulong[] wanted = round % 3 == 0 ? [] : Mask(random, length);
                bool differ = round % 2 == 1;
                fixed (int* rows = other)
                {
                    ColumnBlock taken = BlockKernels.Take(all, rows, length, nullRows: true, scratch);
                    ColumnBlock equal = NestedBlocks.Equal(all, taken, differ, wanted, scratch), isNull = NestedBlocks.IsNull(taken, not: false, scratch), isNot = NestedBlocks.IsNull(taken, not: true, scratch);
                    for (int i = 0; i < length; i++)
                    {
                        bool none = other[i] < 0 || array.IsNull(other[i]);
                        Assert.Equal(none, Bit(isNull, i));
                        Assert.Equal(!none, Bit(isNot, i));
                        if (!Has(wanted, i)) continue;
                        bool? expected = none || array.IsNull(i) ? null : (Render(array, i) == Render(array, other[i])) != differ;
                        Assert.True(expected == Bit(equal, i), $"{type.Name}, round {round}, row {i} against {other[i]}: {Bit(equal, i)}, not {expected}");
                    }
                }
                blocks.Close();
            }
        }
    }

    /// <summary>Inside a value every NaN is one value and -0.0 is 0.0; a null is a null's equal and no other's.</summary>
    [Fact]
    public void Equal_TakesNaNsAsOneValue_AndZerosAsOne()
    {
        static IArrowArray Lists(double?[][] rows)
        {
            var values = new DoubleArray.Builder();
            int[] offsets = new int[rows.Length + 1];
            for (int i = 0; i < rows.Length; i++)
            {
                foreach (double? v in rows[i]) _ = v is { } some ? values.Append(some) : values.AppendNull();
                offsets[i + 1] = offsets[i] + rows[i].Length;
            }
            return ArrowArrayFactory.BuildArray(new ArrayData(new ListType(DoubleType.Default), rows.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())], [values.Build().Data]));
        }
        double otherNaN = BitConverter.Int64BitsToDouble(0x7FF8000000000001);
        using IArrowArray left = Lists([[double.NaN, 0.0], [1, null], [1, null], [1, 2], []]), right = Lists([[otherNaN, -0.0], [1, null], [1, 0], [1], []]);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([left, right], views: true);
        ColumnBlock equal = NestedBlocks.Equal(blocks.Block(0, 0, 5, scratch), blocks.Block(1, 0, 5, scratch), differ: false, default, scratch);
        Assert.Equal([true, true, false, false, true], Enumerable.Range(0, 5).Select(i => Bit(equal, i)));
    }

    [Fact]
    public void LengthsAndItems_AreTheLists()
    {
        var random = new Random(4);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        foreach (IArrowType type in Types.Where(static t => t is ListType or LargeListType).Append(Texts))
        {
            IArrowType item = type switch { MapType m => m.KeyValueType, LargeListType l => l.ValueDataType, _ => ((ListType)type).ValueDataType };
            for (int round = 0; round < 40; round++)
            {
                int before = random.Next(0, 40), length = random.Next(0, 150);
                using IArrowArray made = Make(random, type, before + length + random.Next(0, 40));
                using IArrowArray array = ArrowArrayFactory.Slice(made, before, length); // the rows of the block, to read them by
                var at = new Int64Array.Builder();
                for (int i = 0; i < length; i++) _ = random.Next(7) == 0 ? at.AppendNull() : at.Append(random.Next(-1, 5));
                using Int64Array index = at.Build();
                blocks.Open([made, index], views: true);
                scratch.Reset();
                ColumnBlock all = blocks.Block(0, before, length, scratch), lengths = NestedBlocks.Lengths(all, scratch);
                ulong[] wanted = round % 3 == 0 ? [] : Mask(random, length);
                bool constant = round % 4 == 1 && length > 0;
                ColumnBlock indices = blocks.Block(1, 0, constant ? 1 : length, scratch);
                if (constant) (indices.Encoding, indices.Length) = (BlockEncoding.Constant, length);
                List<string> items = type is MapType ? [] : Rendered(item, NestedBlocks.Item(all, indices, wanted, scratch), scratch);
                for (int i = 0; i < length; i++)
                {
                    var (start, count) = Range(array, i);
                    if (array.IsNull(i)) Assert.True(lengths.Valid != null && (lengths.Valid[i >> 6] >> (i & 63) & 1) == 0);
                    else Assert.Equal((uint)count, ((uint*)lengths.Values)[i]);
                    if (type is MapType || !Has(wanted, i)) continue;
                    long? k = index.GetValue(constant ? 0 : i);
                    string expected = array.IsNull(i) || k is null or < 0 || k >= count ? "null" : Render(Items(array), start + (int)k.Value);
                    Assert.True(expected == items[i], $"{type.Name}, round {round}, row {i}, item {k}: {items[i]}, not {expected}");
                }
                blocks.Close();
            }
        }
    }

    [Fact]
    public void AMapsKeysValuesAndTheValueOfAKey_AreItsEntries()
    {
        var random = new Random(5);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        foreach (MapType type in (MapType[])[Texts, Numbers])
        {
            for (int round = 0; round < 60; round++)
            {
                int before = random.Next(0, 40), length = random.Next(0, 150);
                using IArrowArray made = Make(random, type, before + length + random.Next(0, 40));
                using var array = (MapArray)ArrowArrayFactory.Slice(made, before, length); // the rows of the block, to read them by
                // Keys to look for: of the row's own map (any of its entries: a key may come twice), of another, of none; some null.
                int Entry(int i) => array.GetValueLength(i) > 0 && random.Next(3) > 0 ? array.ValueOffsets[i] + random.Next(array.GetValueLength(i)) : array.Keys.Length > 0 && random.Next(2) == 0 ? random.Next(array.Keys.Length) : -1;
                using IArrowArray looked = type == Texts
                    ? new StringArray.Builder().AppendRange(Enumerable.Range(0, length).Select(i => random.Next(6) == 0 ? null : Entry(i) is >= 0 and var e ? ((StringArray)array.Keys).GetString(e) : "no key")).Build()
                    : new Int64Array.Builder().AppendRange(Enumerable.Range(0, length).Select(i => Entry(i) is >= 0 and var e ? ((Int64Array)array.Keys).GetValue(e)!.Value : 7L)).Build();
                blocks.Open([made, looked], views: true);
                scratch.Reset();
                ColumnBlock all = blocks.Block(0, before, length, scratch);
                ulong[] wanted = round % 3 == 0 ? [] : Mask(random, length);
                bool constant = round % 4 == 1 && length > 0;
                ColumnBlock key = blocks.Block(1, 0, constant ? 1 : length, scratch);
                if (constant) (key.Encoding, key.Length) = (BlockEncoding.Constant, length);
                List<string> keys = Rendered(new ListType(type.KeyField.DataType), NestedBlocks.MapPart(all, 0, scratch), scratch), values = Rendered(new ListType(type.ValueField.DataType), NestedBlocks.MapPart(all, 1, scratch), scratch);
                List<string> found = Rendered(type.ValueField.DataType, NestedBlocks.MapValue(all, key, wanted, scratch), scratch);
                ColumnBlock has = NestedBlocks.MapHas(all, key, wanted, scratch);
                for (int i = 0; i < length; i++)
                {
                    IEnumerable<int> entries = Enumerable.Range(array.ValueOffsets[i], array.GetValueLength(i));
                    Assert.Equal(array.IsNull(i) ? "null" : "[" + string.Join(",", entries.Select(j => Render(array.Keys, j))) + "]", keys[i]);
                    Assert.Equal(array.IsNull(i) ? "null" : "[" + string.Join(",", entries.Select(j => Render(array.Values, j))) + "]", values[i]);
                    if (!Has(wanted, i)) continue;
                    int at = constant ? 0 : i;
                    int entry = array.IsNull(i) || looked.IsNull(at) ? -1 : entries.Where(j => Render(array.Keys, j) == Render(looked, at)).DefaultIfEmpty(-1).First();
                    Assert.True((entry < 0 ? "null" : Render(array.Values, entry)) == found[i], $"{type.Name}, round {round}, row {i}: {found[i]}");
                    Assert.Equal(array.IsNull(i) ? null : entry >= 0, Bit(has, i));
                }
                blocks.Close();
            }
        }
    }

    /// <summary>A key a map holds twice is found at its first entry; a null key is not found, whatever lies under it (0, an empty string).</summary>
    [Fact]
    public void AKeyHeldTwice_IsFoundFirst_AndANullKeyNever()
    {
        static IArrowArray Maps(IArrowArray keys, int[] values, int[] offsets)
        {
            var type = new MapType(keys.Data.DataType, Int32Type.Default);
            Int32Array held = new Int32Array.Builder().AppendRange(values).Build(); // (held by the map from here on)
            var entries = new ArrayData(type.KeyValueType, values.Length, 0, 0, [ArrowBuffer.Empty], [keys.Data, held.Data]);
            return ArrowArrayFactory.BuildArray(new ArrayData(type, offsets.Length - 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())], [entries]));
        }
        const string Long = "a key longer than what a view holds";
        using IArrowArray numbers = Maps(new Int64Array.Builder().AppendRange([1, 2, 1, 0]).Build(), [10, 20, 30, 5], [0, 3, 4]);
        using IArrowArray texts = Maps(new StringViewArray.Builder().AppendRange(["k", "k", "", Long, Long]).Build(), [1, 2, 7, 3, 4], [0, 2, 3, 5]);
        using IArrowArray number = new Int64Array.Builder().Append(1).AppendNull().Build(), text = new StringViewArray.Builder().Append("k").AppendNull().Append(Long).Build();
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([numbers, number, texts, text], views: true);
        Assert.Equal(["10", "null"], Rendered(Int32Type.Default, NestedBlocks.MapValue(blocks.Block(0, 0, 2, scratch), blocks.Block(1, 0, 2, scratch), default, scratch), scratch));
        Assert.Equal(["1", "null", "3"], Rendered(Int32Type.Default, NestedBlocks.MapValue(blocks.Block(2, 0, 3, scratch), blocks.Block(3, 0, 3, scratch), default, scratch), scratch));
        ColumnBlock has = NestedBlocks.MapHas(blocks.Block(0, 0, 2, scratch), blocks.Block(1, 0, 2, scratch), default, scratch);
        Assert.Equal([true, false], Enumerable.Range(0, 2).Select(i => Bit(has, i)));
        has = NestedBlocks.MapHas(blocks.Block(2, 0, 3, scratch), blocks.Block(3, 0, 3, scratch), default, scratch);
        Assert.Equal([true, false, true], Enumerable.Range(0, 3).Select(i => Bit(has, i)));
    }

    [Fact]
    public void AMapOfKeysAndValues_KeepsAKeysFirstPlaceAndLastValue_AndTellsNullKeys()
    {
        var random = new Random(6);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        var type = new MapType(StringViewType.Default, Int32Type.Default);
        for (int round = 0; round < 80; round++)
        {
            int length = random.Next(0, 120), entries = random.Next(1, 5);
            bool nullKeys = round % 3 == 0;
            // Few keys, so that they come again; long and short ones, of buffers of their own.
            IArrowArray[] parts = [.. Enumerable.Range(0, 2 * entries).Select(p => p % 2 == 1 ? Make(random, Int32Type.Default, length)
                : new StringViewArray.Builder().AppendRange(Enumerable.Range(0, length).Select(_ => nullKeys && random.Next(9) == 0 ? null : random.Next(2) == 0 ? "k" + random.Next(3) : "a key longer than a view holds " + random.Next(2))).Build())];
            blocks.Open(parts, views: true);
            scratch.Reset();
            ulong[] wanted = round % 4 == 0 ? [] : Mask(random, length);
            Span<ColumnBlock> given = scratch.Rent<ColumnBlock>(parts.Length);
            for (int p = 0; p < parts.Length; p++) given[p] = blocks.Block(p, 0, length, scratch);
            // Now and then a value that is the same in every row, and a column of nulls.
            if (length > 0 && round % 5 == 1) (given[1].Encoding, given[1].Length) = (BlockEncoding.Constant, length);
            bool noValue = round % 5 == 2;
            if (noValue) given[^1] = ColumnBlock.Nulls(length);
            ColumnBlock maps = NestedBlocks.MapOf(given, length, distinct: false, wanted, scratch, out ulong* failed);
            List<string> got = Rendered(type, maps, scratch);
            for (int i = 0; i < length; i++)
            {
                bool fails = Enumerable.Range(0, entries).Any(e => parts[2 * e].IsNull(i));
                if (Has(wanted, i)) Assert.Equal(fails, failed != null && (failed[i >> 6] >> (i & 63) & 1) != 0);
                List<(string Key, string Value)> expected = [];
                for (int e = 0; e < entries && Has(wanted, i) && !fails; e++)
                {
                    string key = Render(parts[2 * e], i), value = noValue && e == entries - 1 ? "null" : Render(parts[2 * e + 1], length > 0 && round % 5 == 1 && e == 0 ? 0 : i);
                    int known = expected.FindIndex(x => x.Key == key);
                    if (known >= 0) expected[known] = (key, value);
                    else expected.Add((key, value));
                }
                Assert.True("{" + string.Join(",", expected.Select(static x => $"{x.Key}:{x.Value}")) + "}" == got[i], $"round {round}, row {i}: {got[i]}");
            }
            blocks.Close();
            foreach (IArrowArray part in parts) part.Dispose();
        }
    }
}
