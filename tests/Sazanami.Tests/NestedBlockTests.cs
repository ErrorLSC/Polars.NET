using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using static Polars.TestSupport.NestedArrays;

namespace Sazanami.Tests;

/// <summary>
/// Lists, maps and structs as <see cref="ColumnBlock"/>s: read from arrays of any slice (<see cref="ArrowBlocks"/>),
/// compacted, taken and appended to batches (<see cref="BlockKernels"/>, <see cref="BlockAppender"/>), their rows are
/// the arrays' rows, nulls at every level.
/// </summary>
public unsafe class NestedBlockTests
{
    private static List<string> Rows(IArrowArray array) => [.. Enumerable.Range(0, array.Length).Select(i => Render(array, i))];

    private static ulong[] Mask(Random random, int n, out int kept)
    {
        var mask = new ulong[(n + 63) / 64];
        int shape = random.Next(5);
        kept = 0;
        for (int i = 0; i < n; i++)
        {
            bool on = shape switch { 0 => true, 1 => false, 2 => random.Next(2) == 0, 3 => i / 7 % 2 == 0, _ => random.Next(10) == 0 };
            if (!on) continue;
            mask[i >> 6] |= 1UL << (i & 63);
            kept++;
        }
        return mask;
    }

    [Fact]
    public void RowsMoved_AreTheArraysRows()
    {
        var random = new Random(20261226);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        foreach (IArrowType type in Types)
        {
            Assert.NotNull(StorageTypes.Carried(type));
            Schema schema = new([new Field("v", type, true)], null);
            for (int round = 0; round < 60; round++)
            {
                int whole = random.Next(0, 200), from = random.Next(whole + 1), length = random.Next(whole - from + 1);
                using IArrowArray made = Make(random, type, whole);
                using IArrowArray array = random.Next(3) == 0 ? ArrowArrayFactory.Slice(made, from, length) : ArrowArrayFactory.Slice(made, 0, whole);
                List<string> rows = Rows(array);
                blocks.Open([array], views: true);
                using var appender = new BlockAppender(schema);

                // As it is, in runs of rows.
                List<string> expected = [];
                for (int start = 0; start < array.Length;)
                {
                    int n = random.Next(1, array.Length - start + 1);
                    scratch.Reset();
                    appender.Append([blocks.Block(0, start, n, scratch)], n, scratch);
                    start += n;
                }
                Check(rows, "as it is");

                // A block made shorter by its length alone, and no rows taken of one: what lies inside stays as long as it was.
                if (array.Length > 0)
                {
                    scratch.Reset();
                    ColumnBlock head = blocks.Block(0, 0, array.Length, scratch);
                    int fewer = random.Next(array.Length);
                    ColumnBlock noRows = BlockKernels.Take(head, null, 0, false, scratch);
                    head.Length = fewer;
                    appender.Append([head], fewer, scratch);
                    appender.Append([noRows], 0, scratch);
                    ulong[] some = Mask(random, fewer, out int keptOfFewer);
                    appender.Append([BlockKernels.Compact(head, some, keptOfFewer, scratch)], keptOfFewer, scratch);
                    appender.Append([blocks.Block(0, array.Length - 1, 1, scratch)], 1, scratch);
                    Check([.. rows.Take(fewer), .. Enumerable.Range(0, fewer).Where(i => (some[i >> 6] >> (i & 63) & 1) != 0).Select(i => rows[i]), rows[^1]], "shortened");
                }

                // The rows a mask keeps: copied once by the appender, and compacted first (twice: what was moved moves again).
                for (int start = 0; start < array.Length;)
                {
                    int n = random.Next(1, array.Length - start + 1);
                    scratch.Reset();
                    ulong[] keep = Mask(random, n, out int kept), again = Mask(random, kept, out int keptAgain);
                    ColumnBlock block = blocks.Block(0, start, n, scratch);
                    appender.Append([block], n, keep, kept, scratch);
                    List<string> first = [.. Enumerable.Range(0, n).Where(i => (keep[i >> 6] >> (i & 63) & 1) != 0).Select(i => rows[start + i])];
                    expected.AddRange(first);
                    ColumnBlock compacted = BlockKernels.Compact(block, keep, kept, scratch);
                    appender.Append([compacted], kept, scratch);
                    expected.AddRange(first);
                    appender.Append([BlockKernels.Compact(compacted, again, keptAgain, scratch)], keptAgain, scratch);
                    expected.AddRange(Enumerable.Range(0, kept).Where(i => (again[i >> 6] >> (i & 63) & 1) != 0).Select(i => first[i]));
                    appender.Append([compacted], kept, again, keptAgain, scratch);
                    expected.AddRange(Enumerable.Range(0, kept).Where(i => (again[i >> 6] >> (i & 63) & 1) != 0).Select(i => first[i]));
                    start += n;
                }
                Check(expected, "kept");

                // Rows taken in any order, some of them no row (null), and taken again.
                expected = [];
                scratch.Reset();
                ColumnBlock all = blocks.Block(0, 0, array.Length, scratch);
                bool nullRows = random.Next(2) == 0;
                int[] taken = [.. Enumerable.Range(0, random.Next(0, 300)).Select(_ => array.Length == 0 || nullRows && random.Next(6) == 0 ? -1 : random.Next(array.Length))];
                if (array.Length == 0 && !nullRows) taken = [];
                fixed (int* at = taken)
                {
                    ColumnBlock gathered = BlockKernels.Take(all, at, taken.Length, nullRows || array.Length == 0, scratch);
                    appender.Append([gathered], taken.Length, scratch);
                    expected.AddRange(taken.Select(r => r < 0 ? "null" : rows[r]));
                    int[] second = [.. Enumerable.Range(0, taken.Length == 0 ? 0 : random.Next(0, 100)).Select(_ => random.Next(taken.Length))];
                    fixed (int* next = second)
                    {
                        appender.Append([BlockKernels.Take(gathered, next, second.Length, false, scratch)], second.Length, scratch);
                        expected.AddRange(second.Select(r => taken[r] < 0 ? "null" : rows[taken[r]]));
                    }
                }
                Check(expected, "taken");
                blocks.Close(); // before the arrays go: it holds their buffers in place

                void Check(List<string> wanted, string what)
                {
                    long count = appender.Rows;
                    using RecordBatch batch = appender.Take();
                    Assert.Equal(wanted.Count, count);
                    Assert.Equal(wanted.Count, batch.Length);
                    Assert.True(Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.SameType(type, batch.Column(0).Data.DataType), $"{type.Name} came as {batch.Column(0).Data.DataType.Name}");
                    List<string> got = Rows(batch.Column(0));
                    for (int i = 0; i < wanted.Count; i++) Assert.True(wanted[i] == got[i], $"{type.Name}, round {round}, {what}, row {i}: {got[i]}, not {wanted[i]}");
                }
            }
        }
    }

    /// <summary>A batch appended whole (the appender reads it itself) comes back as it was, and a column of nulls as nulls.</summary>
    [Fact]
    public void BatchesAndNulls_AreAppended()
    {
        var random = new Random(7);
        using var scratch = new BlockScratch();
        foreach (IArrowType type in Types)
        {
            Schema schema = new([new Field("v", type, true)], null);
            using IArrowArray array = Make(random, type, 100);
            using RecordBatch batch = new(schema, [array], 100);
            using var appender = new BlockAppender(schema);
            appender.Append(batch);
            appender.Append([ColumnBlock.Nulls(3)], 3, scratch);
            appender.Append([ColumnBlock.Nulls(70)], 70, [0x5UL, 0x1UL], 3, scratch);
            using RecordBatch result = appender.Take();
            Assert.Equal([.. Rows(batch.Column(0)), .. Enumerable.Repeat("null", 6)], Rows(result.Column(0)));
        }
    }

    /// <summary>Offsets that go down or past the items are refused when the array is opened, by name.</summary>
    [Fact]
    public void BrokenOffsets_AreRefused()
    {
        using var blocks = new ArrowBlocks();
        foreach (long[] wide in (long[][])[[0, 2, 1], [0, 2, 4], [-1, 0, 1], [0, 1, 1L << 32]])
        {
            ArrayData some = new Int64Array.Builder().AppendRange([1, 2, 3]).Build().Data;
            using IArrowArray large = ArrowArrayFactory.BuildArray(new ArrayData(new LargeListType(Int64Type.Default), 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes(wide.AsSpan()).ToArray())], [some]));
            Assert.Contains("offsets", Assert.Throws<ArgumentException>(() => blocks.Open([large], views: true)).Message);
            blocks.Close();
        }
        foreach (int[] offsets in (int[][])[[0, 2, 1], [0, 2, 4], [-1, 0, 1]])
        {
            ArrayData items = new Int64Array.Builder().AppendRange([1, 2, 3]).Build().Data;
            using IArrowArray broken = ArrowArrayFactory.BuildArray(new ArrayData(Types[0], 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())], [items]));
            Assert.Contains("offsets", Assert.Throws<ArgumentException>(() => blocks.Open([broken], views: true)).Message);
            blocks.Close();
        }
    }

    /// <summary>The items of a batch's lists are counted against what a buffer holds before they are copied: too many fail by name.</summary>
    [Fact]
    public void ItemsPastWhatABufferHolds_AreRefusedBeforeTheyAreCopied()
    {
        const int Width = 1 << 20;
        IArrowType type = new ListType(new FixedSizeBinaryType(Width));
        ArrayData item = new(new FixedSizeBinaryType(Width), 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(new byte[Width])]);
        using IArrowArray one = ArrowArrayFactory.BuildArray(new ArrayData(type, 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes<int>([0, 1]).ToArray())], [item]));
        using var blocks = new ArrowBlocks();
        using var scratch = new BlockScratch();
        using var appender = new BlockAppender(new Schema([new Field("v", type, true)], null));
        blocks.Open([one], views: true);
        int[] rows = new int[2100];
        fixed (int* at = rows)
        {
            ColumnBlock few = BlockKernels.Take(blocks.Block(0, 0, 1, scratch), at, 3, false, scratch), many = BlockKernels.Take(blocks.Block(0, 0, 1, scratch), at, rows.Length, false, scratch);
            appender.Append([few], 3, scratch);
            string message = Assert.Throws<NotSupportedException>(() => Append(appender, many, rows.Length, scratch)).Message;
            Assert.Contains("2103 items of lists at once", message);
            Assert.Contains("2 GB", message);
        }
        blocks.Close();

        static void Append(BlockAppender appender, ColumnBlock block, int rows, BlockScratch scratch) => appender.Append([block], rows, scratch);
    }

    /// <summary>
    /// With someone to take them, the rows there are leave as a batch of their own before rows whose items would not go into the
    /// same one: every row comes, in order, in batches that each hold no more items than a buffer is said to hold.
    /// </summary>
    [Fact]
    public void RowsWithoutRoomBehindThoseThere_StartABatchOfTheirOwn()
    {
        const int Most = 1024; // a run of 8 rows has 32 items of at most 16 bytes, and 128 of 4 inside those
        var random = new Random(20261227);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        // (Lists of lists of wide items: the inner ones are full before the outer ones are.)
        foreach (IArrowType type in (IArrowType[])[.. Types, new ListType(new ListType(Int64Type.Default)), new StructType([new Field("l", new ListType(Int64Type.Default), true)])])
        {
            Schema schema = new([new Field("v", type, true)], null);
            using IArrowArray array = Make(random, type, 600);
            List<string> rows = Rows(array), expected = [], got = [];
            List<RecordBatch> batches = [];
            try
            {
                using var appender = new BlockAppender(schema, batches.Add, Most);
                blocks.Open([array], views: true);
                for (int start = 0; start < array.Length;)
                {
                    int n = random.Next(1, Math.Min(8, array.Length - start) + 1);
                    scratch.Reset();
                    ColumnBlock block = blocks.Block(0, start, n, scratch);
                    bool room = appender.HasRoom([block]);
                    int before = batches.Count;
                    if (random.Next(2) == 0)
                    {
                        appender.Append([block], n, scratch);
                        expected.AddRange(rows.Skip(start).Take(n));
                    }
                    else
                    {
                        ulong[] keep = Mask(random, n, out int kept);
                        appender.Append([block], n, keep, kept, scratch);
                        expected.AddRange(Enumerable.Range(0, n).Where(i => (keep[i >> 6] >> (i & 63) & 1) != 0).Select(i => rows[start + i]));
                    }
                    // A batch is given exactly where the rows had no room, and never an empty one.
                    Assert.Equal(room ? 0 : 1, batches.Count - before);
                    start += n;
                }
                blocks.Close();
                batches.Add(appender.Take());
                Assert.All(batches.SkipLast(1), static b => Assert.True(b.Length > 0));
                foreach (RecordBatch batch in batches) got.AddRange(Rows(batch.Column(0)));
                Assert.Equal(expected, got);
                if (type is ListType { ValueDataType: Int64Type })
                {
                    Assert.True(batches.Count > 3, $"{batches.Count} batches");
                    Assert.All(batches, static b => Assert.True(((ListArray)b.Column(0)).Values.Length * sizeof(long) <= Most));
                }
                if (type is StructType { Fields: [{ DataType: BooleanType }, ..] }) Assert.Single(batches); // no lists: nothing is counted
            }
            finally
            {
                foreach (RecordBatch batch in batches) batch.Dispose();
            }
        }
    }

    /// <summary>What lies outside the rows of a block: the items of its lists by their width, and what lies outside those in turn; long strings of views.</summary>
    [Fact]
    public void BytesOutsideTheRows_AreThoseOfItemsAndLongStrings()
    {
        static ArrowBuffer Offsets(params int[] offsets) => new(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray());
        static IArrowArray List(IArrowType type, int rows, int[] offsets, ArrayData items) => ArrowArrayFactory.BuildArray(new ArrayData(type, rows, 0, 0, [ArrowBuffer.Empty, Offsets(offsets)], [items]));

        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        long Bytes(IArrowArray array, int start, int length)
        {
            blocks.Open([array], views: true);
            long bytes = BlockKernels.LongBytes(blocks.Block(0, start, length, scratch));
            blocks.Close();
            return bytes;
        }

        ArrayData longs = new Int64Array.Builder().AppendRange(Enumerable.Range(0, 9).Select(static i => (long)i)).Build().Data;
        using IArrowArray numbers = List(new ListType(Int64Type.Default), 3, [0, 2, 2, 7], longs);
        Assert.Equal(56, Bytes(numbers, 0, 3));
        Assert.Equal(40, Bytes(numbers, 1, 2));
        Assert.Equal(0, Bytes(numbers, 1, 1));
        Assert.Equal(0, Bytes(numbers, 0, 0));

        ArrayData shorts = new Int16Array.Builder().AppendRange([1, 2, 3, 4, 5, 6]).Build().Data;
        StructType pairType = new([new Field("a", Int32Type.Default, true), new Field("l", new ListType(Int16Type.Default), true)]);
        using IArrowArray inner = List(new ListType(Int16Type.Default), 3, [0, 1, 3, 6], shorts);
        using var pairs = new StructArray(pairType, 3, [new Int32Array.Builder().AppendRange([1, 2, 3]).Build(), inner], ArrowBuffer.Empty, 0);
        Assert.Equal(12, Bytes(pairs, 0, 3));
        Assert.Equal(10, Bytes(pairs, 1, 2));

        StructType pointType = new([new Field("x", Int32Type.Default, true), new Field("y", Int64Type.Default, true), new Field("b", BooleanType.Default, true)]);
        var points = new StructArray(pointType, 5, [new Int32Array.Builder().AppendRange([1, 2, 3, 4, 5]).Build(), new Int64Array.Builder().AppendRange([1, 2, 3, 4, 5]).Build(),
            new BooleanArray.Builder().AppendRange([true, false, true, true, false]).Build()], ArrowBuffer.Empty, 0);
        using IArrowArray listed = List(new ListType(pointType), 2, [0, 3, 5], points.Data);
        Assert.Equal(5 * 4 + 5 * 8 + 1, Bytes(listed, 0, 2));

        const string Long = "a string that no view holds in itself";
        ArrayData texts = new StringViewArray.Builder().Append("ab").Append(Long).AppendNull().Append("twelve bytes").Build().Data;
        using IArrowArray named = List(new ListType(StringViewType.Default), 2, [0, 3, 4], texts);
        Assert.Equal(4 * 16 + Long.Length, Bytes(named, 0, 2));
        Assert.Equal(16, Bytes(named, 1, 1));

        ArrayData ints = new Int32Array.Builder().AppendRange([1, 2, 3, 4, 5, 6]).Build().Data;
        using IArrowArray lists = List(new ListType(Int32Type.Default), 3, [0, 1, 4, 6], ints);
        using IArrowArray nested = List(new ListType(new ListType(Int32Type.Default)), 2, [0, 2, 3], lists.Data);
        Assert.Equal(3 * 4 + 6 * 4, Bytes(nested, 0, 2));
        Assert.Equal(1 * 4 + 2 * 4, Bytes(nested, 1, 1));

        Assert.Equal(0, BlockKernels.LongBytes(ColumnBlock.Nulls(5)));
    }

    [Fact]
    public void TypesNoBlockHolds_AreNamed()
    {
        Assert.Null(StorageTypes.Carried(new FixedSizeListType(LargeStringType.Default, 2)));
        Assert.Null(StorageTypes.Carried(new ListType(new DictionaryType(Int32Type.Default, StringType.Default, false))));
        Assert.Null(StorageTypes.Carried(new ListType(LargeStringType.Default)));
        Assert.Equal(StorageType.Views, StorageTypes.Carried(new DictionaryType(Int32Type.Default, StringViewType.Default, false)));
        Assert.Throws<ArgumentException>(() => new BlockAppender(new Schema([new Field("v", new FixedSizeListType(LargeStringType.Default, 2), true)], null)));
    }

    /// <summary>Lists of any number of items go into a column of lists of a fixed size where each has that many, whatever lies under the null ones; else the append fails.</summary>
    [Fact]
    public void ListsOfAnotherSize_DoNotGoIntoAColumnOfAFixedOne()
    {
        Int32Array items = new Int32Array.Builder().AppendRange([1, 2, 3, 4, 5]).Build();
        ListArray Lists(params int[] offsets) => new(new ListType(Int32Type.Default), 3, new ArrowBuffer.Builder<int>().AppendRange(offsets).Build(), items, new ArrowBuffer(new byte[] { 0b101 }), 1);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        using var appender = new BlockAppender(new Schema([new Field("v", new FixedSizeListType(Int32Type.Default, 2), true)], null));
        // The null list in the middle has one item, or none.
        foreach (ListArray lists in (ListArray[])[Lists(0, 2, 3, 5), Lists(1, 3, 3, 5)])
        {
            blocks.Open([lists], views: true);
            appender.Append([blocks.Block(0, 0, 3, scratch)], 3, scratch);
        }
        using (RecordBatch batch = appender.Take()) Assert.Equal(["[1,2]", "null", "[4,5]", "[2,3]", "null", "[4,5]"], Rows(batch.Column(0)));
        blocks.Open([Lists(0, 2, 2, 5)], views: true);
        Assert.Contains("A list of 3 items in a column of lists of 2", Assert.Throws<InvalidOperationException>(() => appender.Append([blocks.Block(0, 0, 3, scratch)], 3, scratch)).Message);
        blocks.Close();
    }
}
