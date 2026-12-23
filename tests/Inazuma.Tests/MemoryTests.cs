using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;
using System.Text;
using static Inazuma.Tests.WindowTests;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

/// <summary>What the engine holds at most, told by the native memory of the whole process: no other test runs beside these.</summary>
[CollectionDefinition(nameof(MemoryTests), DisableParallelization = true)]
[Collection(nameof(MemoryTests))]
public sealed class MemoryTests
{
    /// <summary>What a grouping holds follows its groups: the rows may be any number.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(4, false)]
    [InlineData(4, true)]
    public void MemoryFollowsTheGroups(int threads, bool inOrder)
    {
        Random random = new(18);
        const int groups = 20_000, times = 100;
        // Each key once in a batch: no table of a thread's own shrinks.
        int[] keys = [.. Enumerable.Range(0, groups)];
        random.Shuffle(keys);
        Row[] rows = [.. keys.Select(static k => new Row(k, k, null, null, null, null, null, null, null, null, null, null))];
        WithRows(random, rows, source =>
        {
            Counting many = new(source, times);
            LogicalPlan plan = GroupBy(Scan(), [("k", Col("I"))], [("n", Agg(AggKind.Len, null)), ("s", Agg(AggKind.Sum, Col("L")))], null, inOrder);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            List<object?[]> result = Tables.Run(plan, many, new(Threads: threads, BlockRows: 512, MorselRows: 4096, RowsApart: 1000, MostApart: 40_000));
            Assert.Equal(groups, result.Count);
            Assert.All(result, static r => Assert.Equal(((object?)(uint)times, (object?)((long)(int)r[0]! * times)), (r[1], r[2])));
            // All the rows as they are take 24 MB, and as groups of tables several times that.
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 20_000_000);
            return 0;
        });
    }

    /// <summary>The same of long strings kept of each group: what is set aside is measured by them too.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MemoryFollowsTheStringsOfTheGroups(bool least)
    {
        Random random = new(20);
        const int groups = 3000, times = 60, length = 2000;
        int[] keys = [.. Enumerable.Range(0, groups)];
        random.Shuffle(keys);
        string text = new('x', length);
        // Each key several times among a few: tables that shrink their rows, and copy a string of each group.
        Row[] rows = [.. keys.Chunk(20).SelectMany(static some => Enumerable.Repeat(some, 6).SelectMany(static k => k)).Select(k => new Row(k, null, null, null, null, null, null, $"{k:D4}{text}", null, null, null, null))];
        WithRows(random, rows, source =>
        {
            Counting many = new(source, times);
            LogicalPlan plan = GroupBy(Scan(), [("k", Col("I"))], [("s", Agg(least ? AggKind.Min : AggKind.Last, Col("V")))], null, false);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            // By their number alone no groups would be condensed.
            List<object?[]> result = Tables.Run(plan, many, new(Threads: 4, BlockRows: 512, MorselRows: 4096, RowsApart: 500, MostApart: 200_000));
            Assert.Equal(groups, result.Count);
            Assert.All(result, static r => Assert.StartsWith($"{r[0]:D4}", (string)r[1]!));
            // 6 MB of strings, each of the times they come.
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 300_000_000);
            return 0;
        });
    }

    /// <summary>A few first rows with long strings, which each round leaves some of, do not hold the rounds.</summary>
    [Fact]
    public void FirstRowsWithLongStrings_DoNotHoldTheOthers()
    {
        string text = new('x', 1000);
        Row[] rows = [.. Enumerable.Range(0, 5000).Select(i => new Row(i % 1000 == 7 ? 9 : 1, i, null, null, null, null, null, text, null, null, null, null))];
        WithRows(new Random(22), rows, source =>
        {
            LogicalPlan first = LogicalPlan.NewLimit(Sort(Scan(), (Col("I"), true, true), (Col("L"), true, true)), 0, 1024);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            Assert.Equal(1024, Tables.Run(first, new Counting(source, 100), new(Threads: 1)).Count);
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 60_000_000); // of 500 MB
            return 0;
        });
    }

    /// <summary>Of many rows only a few are held where the first ones are asked for.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void TheFirstRowsOfASort_DoNotHoldTheOthers(int threads)
    {
        Random random = new(20);
        Row[] rows = [.. Enumerable.Range(0, 12_000).Select(i => Tables.Random(random, 0.05) with { L = i })];
        WithRows(random, rows, source =>
        {
            EngineOptions options = new(Threads: threads, BlockRows: 512, MorselRows: 2048);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            Assert.Equal(10, Tables.Run(LogicalPlan.NewLimit(Sort(Scan(), (Col("L"), true, true)), 0, 10), new Counting(source, 150), options).Count);
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 25_000_000); // 1.8 million rows take ten times that
            return 0;
        });
    }
}
