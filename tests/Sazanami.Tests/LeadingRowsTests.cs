using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Ordering;
using Kaminari.Sazanami.Windowing;

namespace Sazanami.Tests;

/// <summary>Rows that are not among the first of their partition, left out by one thread or by several that share their bounds.</summary>
public sealed class LeadingRowsTests
{
    private const int Block = 1024;

    private static readonly IArrowType[] s_partitionBy = [Int32Type.Default];

    /// <summary>One thread's rows, a block after another: which of them stay.</summary>
    private sealed unsafe class Lane(IArrowType[] partitionBy, int most, LeadingBounds? shared) : IDisposable
    {
        private readonly LeadingRows _rows = new(partitionBy, most, shared);
        private readonly BlockScratch _scratch = new();

        public bool Pays => _rows.Pays;

        /// <summary>Sets in <paramref name="kept"/> the rows from <paramref name="start"/> on that stay, <paramref name="length"/> at most.</summary>
        public void Run(int[] partitions, long?[]? values, int start, int length, bool[] kept)
        {
            for (int at = start, end = Math.Min(partitions.Length, start + length); at < end; at += Block)
            {
                _scratch.Reset();
                int rows = Math.Min(Block, end - at);
                Span<ulong> keep = _scratch.RentMask(rows), valid = _scratch.RentMask(rows);
                Masks.Fill(keep, rows, true);
                valid.Clear();
                int* keys = _scratch.RentPointer<int>(rows);
                long* order = _scratch.RentPointer<long>(rows);
                for (int i = 0; i < rows; i++)
                {
                    keys[i] = partitions[at + i];
                    order[i] = values?[at + i] ?? 0;
                    if (values?[at + i] is not null) valid[i >> 6] |= 1UL << (i & 63);
                }
                fixed (ulong* bits = valid) // scratch: native memory
                {
                    ColumnBlock key = ColumnBlock.Flat(StorageType.Int32, keys, null, rows);
                    ColumnBlock? by = values is null ? null : ColumnBlock.Flat(StorageType.Int64, order, bits, rows);
                    if (Pays) _rows.Keep(partitionBy.Length == 0 ? [] : new(in key), by, new(false, NullsFirst: false), start, rows, keep, _scratch);
                }
                for (int i = 0; i < rows; i++) kept[at + i] = (keep[i >> 6] >> (i & 63) & 1) != 0;
            }
        }

        public void Dispose()
        {
            _rows.Dispose();
            _scratch.Dispose();
        }
    }

    /// <summary>The rows whose value is at most the last one of the first of their partition: nulls last, and without values as they come.</summary>
    private static void CheckKept(int[] partitions, long?[]? values, int most, bool[] kept)
    {
        long Of(int row) => values is null ? row : values[row] ?? long.MaxValue;
        foreach (var partition in Enumerable.Range(0, partitions.Length).GroupBy(row => partitions[row]))
        {
            long[] first = [.. partition.Select(Of).Order().Take(most)];
            if (partition.FirstOrDefault(row => !kept[row] && (first.Length < most || Of(row) <= first[^1]), -1) is >= 0 and var row)
                Assert.Fail($"row {row} of partition {partition.Key} was left out, but is among the first {most}");
        }
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(1, 700)]
    [InlineData(50, 3)]
    [InlineData(4000, 2)]
    [InlineData(4000, 40)]
    [InlineData(3000, 90)] // more than there is room for, in all but not in a thread's first rows
    [InlineData(100_000, 1)]
    [InlineData(1, 300_000)] // more than are held
    public void SeveralThreads_LeaveOutNoneOfTheFirst(int partitions, int most)
    {
        const int Rows = 200_000, Run = 8192;
        Random random = new(partitions + most);
        int[] keys = [.. Enumerable.Range(0, Rows).Select(_ => random.Next(partitions))];
        foreach (long?[]? values in (long?[]?[])[
            [.. keys.Select(_ => random.Next(10) == 0 ? (long?)null : random.Next(100_000))],
            [.. keys.Select(static (_, i) => (long?)-i)], // each before all others so far
            [.. keys.Select(_ => random.Next(3) == 0 ? (long?)5 : null)], // tied, and bounds that stay at the end
            null])
        {
            bool[] kept = new bool[Rows];
            using LeadingBounds shared = new(most);
            int next = 0;
            Thread[] threads = [.. Enumerable.Range(0, 8).Select(_ => new Thread(() =>
            {
                using Lane lane = new(partitions == 1 ? [] : s_partitionBy, most, shared);
                for (int run; (run = Interlocked.Increment(ref next) - 1) * Run < Rows;) lane.Run(keys, values, run * Run, Run, kept);
            }))];
            foreach (Thread thread in threads) thread.Start();
            foreach (Thread thread in threads) thread.Join();
            CheckKept(keys, values, most, kept);
        }
    }

    /// <summary>Threads that share their bounds leave out about what one does; apart each keeps the first of its own.</summary>
    [Fact]
    public void WhatOneThreadSaw_BoundsTheRowsOfTheOthers()
    {
        const int Rows = 400_000, Lanes = 8, Most = 3;
        Random random = new(3);
        int[] keys = [.. Enumerable.Range(0, Rows).Select(_ => random.Next(2000))];
        long?[] values = [.. keys.Select(_ => (long?)random.Next(1_000_000))];
        using LeadingBounds shared = new(Most);
        int together = Kept(Lanes, shared), apart = Kept(Lanes, null), alone = Kept(1, null);
        Assert.InRange(together, alone * 9 / 10, alone * 11 / 10);
        Assert.True(apart > 3 * together, $"{apart} rows apart, {together} together");

        int Kept(int count, LeadingBounds? bounds)
        {
            Lane[] lanes = [.. Enumerable.Range(0, count).Select(_ => new Lane(s_partitionBy, Most, bounds))];
            bool[] kept = new bool[Rows];
            for (int at = 0, block = 0; at < Rows; at += Block, block++) lanes[block % count].Run(keys, values, at, Block, kept);
            foreach (Lane lane in lanes) lane.Dispose();
            CheckKept(keys, values, Most, kept);
            return kept.Count(static k => k);
        }
    }

    /// <summary>Partitions of which there is no room for all, but for those of each thread: it goes on by itself.</summary>
    [Fact]
    public void MorePartitionsThanThereIsRoomFor_AreLeftToEachThread()
    {
        const int Rows = 320_000, Lanes = 4, Most = 200; // room for 1310 partitions; each thread sees 500 others
        const int Own = Rows / Lanes;
        Random random = new(4);
        int[] keys = [.. Enumerable.Range(0, Rows).Select(i => i / Own * 500 + random.Next(500) % (i % 3 == 0 ? 500 : 20))];
        long?[] values = [.. keys.Select(_ => (long?)random.Next(1_000_000))];
        using LeadingBounds bounds = new(Most);
        Lane[] lanes = [.. Enumerable.Range(0, Lanes).Select(_ => new Lane(s_partitionBy, Most, bounds))];
        bool[] kept = new bool[Rows];
        for (int at = 0; at < Own; at += Block)
        {
            for (int l = 0; l < Lanes; l++) lanes[l].Run(keys, values, l * Own + at, Math.Min(Block, Own - at), kept);
        }
        CheckKept(keys, values, Most, kept);
        // Most rows of a thread are of 20 partitions, of which it keeps few, also where the others left it no room.
        Assert.All(lanes, static lane => Assert.True(lane.Pays));
        for (int l = 0; l < Lanes; l++) Assert.InRange(kept.AsSpan(l * Own, Own).Count(true), 1, Own * 2 / 3);
        foreach (Lane lane in lanes) lane.Dispose();
    }
}
