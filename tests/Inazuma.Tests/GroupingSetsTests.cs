using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

using static Inazuma.Tests.WindowTests;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

// Groupings by several sets of keys, beside the random plans (which reach them with few groups alone).
public sealed class GroupingSetsTests
{
    internal static (int[], (string, ScalarExpr)[]) Level(int number, params int[] keys) => (keys, [("level", Int(number))]);

    /// <summary>So many groups that levels are made of others by several threads, from all kinds of states: each is the grouping by its keys alone.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void LevelsOfManyGroups_AreThoseOfGroupingsAlone(int threads)
    {
        Random random = new(23);
        Row[] rows = [.. Enumerable.Range(0, 20_000).Select(i => new Row(random.Next(40) == 0 ? null : random.Next(20_000), i % 7, (short)random.Next(3), null, null, i % 3, random.Next(9) == 0 ? null : $"key {random.Next(10_000)} of the strings",
            random.Next(4) == 0 ? null : $"{random.Next(1000):D3}{(i % 2 == 0 ? "" : " and some more")}", null, null, null, i % 3 == 0 ? null : random.Next(5)))];
        (string Name, ScalarExpr)[] keys = [("i", Col("I")), ("t", Col("T")), ("s", Col("S"))];
        (string, ScalarExpr)[] all = [("n", Agg(AggKind.Len, null)), ("sum", Agg(AggKind.SumOrNull, Col("M"))), ("m", Agg(AggKind.Max, Col("L"))), ("a", Agg(AggKind.Mean, Col("D"))), ("d", Agg(AggKind.Count, Col("V"), true)), ("c", Agg(AggKind.Count, Col("I"))),
            ("first", Agg(AggKind.First, Col("V"))), ("last", Agg(AggKind.Last, Col("M"))), ("some", Agg(AggKind.LastNonNull, Col("V"))), ("least", Agg(AggKind.Min, Col("V"))),
            // (The first and the last row in an order of few values: of the rows that tie, of finer groups made one, the first and the last by its place.)
            ("by", Agg(AggKind.First, ScalarExpr.NewSortBy(Col("M"), ListModule.OfArray([new SortOrder(Col("L"), false, false)])))),
            ("by last", Agg(AggKind.Last, ScalarExpr.NewSortBy(Col("I"), ListModule.OfArray([new SortOrder(Col("V"), true, false), new SortOrder(Col("L"), false, true)])))),
            ("mid", Agg(AggKind.Median, Col("L"))), ("part", Agg(AggKind.NewQuantile(0.3, QuantileMethod.Equiprobable), Col("M"))), ("often", Agg(AggKind.NewMode(false), Col("V"))), ("often most", Agg(AggKind.NewMode(true), Col("V"))), ("often short", Agg(AggKind.NewMode(false), Col("S")))];
        WithRows(random, rows, source =>
        {
            EngineOptions options = new(Threads: threads);
            // All made of one grouping; and of two, that have a level in common.
            // Distinct counts, medians and quantiles keep a table whole: without them it is taken in pieces.
            // One grouping by the keys of a level alone, made once for every time the level is asked for.
            Dictionary<string, List<object?[]>> alone = [];
            List<object?[]> Alone(int[] set, bool inOrder) => alone.TryGetValue($"{string.Join(",", set)} {inOrder}", out var known) ? known
                : alone[$"{string.Join(",", set)} {inOrder}"] = Tables.Run(set.Length == 0 ? Project(Scan(), all) : GroupBy(Scan(), [.. set.Select(k => keys[k])], all, null, inOrder), source, options);
            foreach (int[][] sets in (int[][][])[[[0, 1, 2], [0, 1], [1, 0], [0], [], [2, 1], [2], [0]], [[1], [0, 2], [2, 1], [2]]])
            foreach (var aggregates in ((string, ScalarExpr)[][])[all, [.. all.Where(static a => a.Item1 != "d")], [.. all.Where(static a => a.Item1 is not ("d" or "mid" or "part") && !a.Item1.StartsWith("often"))]])
            {
                foreach (bool inOrder in aggregates == all ? (bool[])[true] : [false, true])
                {
                    List<object?[]> actual = Tables.Run(GroupingSets(Scan(), keys, aggregates, [.. sets.Select(static (set, l) => Level(l, set))], inOrder), source, options);
                    int at = 0;
                    foreach (var (l, set) in sets.Index())
                    {
                        // Its columns put where the level has them, and of the aggregates those asked for.
                        int[] asked = [.. aggregates.Select(a => set.Length + System.Array.FindIndex(all, b => b.Item1 == a.Item1))];
                        List<object?[]> expected = [.. Alone(set, inOrder).Select(r => (object?[])[.. Enumerable.Range(0, keys.Length).Select(k => set.IndexOf(k) is >= 0 and var own ? r[own] : null), .. asked.Select(a => r[a]), l])];
                        Assert.Null(Difference(new([], expected) { InOrder = inOrder }, actual[at..(at + expected.Count)]));
                        at += expected.Count;
                    }
                    Assert.Equal(at, actual.Count);
                }
            }
            return 0;
        });
    }

    /// <summary>
    /// Roll-ups of so many groups that threads put their tables aside by partitions, where a coarser level has many groups too (its keys then tell the partitions, and the levels down to it
    /// are made in each), has few or a large one (they do not), and with levels that lack its keys, and a second grouping beside: each level is the grouping by its keys alone.
    /// </summary>
    [Theory]
    [InlineData(1, 150)]
    [InlineData(4, 150)]
    [InlineData(8, 700)]
    public void LevelsMadeInPartitions_AreThoseOfGroupingsAlone(int threads, int apart)
    {
        Random random = new(threads);
        EngineOptions options = new(Threads: threads, RowsApart: apart, MostApart: 8 * apart, MorselRows: 4096);
        foreach (int groups in (int[])[900, 12])
        {
            Row[] rows = [.. Enumerable.Range(0, 6000).Select(i => new Row(random.Next(groups) is var g && g % 50 == 7 ? null : g, random.Next(4), (short)random.Next(3), null, null, random.Next(5) == 0 ? null : random.Next(100) / 4.0,
                $"a longer name of {g} by its number", random.Next(6) == 0 ? null : $"v{random.Next(7)}", null, null, null, random.Next(1000)))];
            (string Name, ScalarExpr)[] keys = [("i", Col("I")), ("t", Col("T")), ("l", Col("L")), ("v", Col("V")), ("s", Col("S"))];
            (string, ScalarExpr)[] all = [("n", Agg(AggKind.Len, null)), ("sum", Agg(AggKind.SumOrNull, Col("M"))), ("a", Agg(AggKind.Mean, ScalarExpr.NewCast(Col("L"), LogicalTypes.Float64, false))), ("least", Agg(AggKind.Min, Col("V"))), ("first", Agg(AggKind.First, Col("M"))),
                ("mid", Agg(AggKind.Median, Col("D"))), ("d", Agg(AggKind.Count, Col("D"), true))];
            WithRows(random, rows, source =>
            {
                foreach (int[][] sets in (int[][][])[[[0, 1, 2, 3, 4], [0, 1, 2, 3], [0, 1, 2], [0, 1], [0], []], [[4, 3, 2, 1, 0], [1, 0], [2, 1, 0], [2, 3], [4], [1, 0, 4]], [[0, 1, 2, 3], [0, 1, 4], [0, 1], [1], [3]]])
                foreach (var aggregates in ((string, ScalarExpr)[][])[all, all[..4]])
                foreach (bool inOrder in (bool[])[false, true])
                {
                    List<object?[]> actual = Tables.Run(GroupingSets(Scan(), keys, aggregates, [.. sets.Select(static (set, l) => Level(l, set))], inOrder), source, options);
                    int at = 0;
                    foreach (var (l, set) in sets.Index())
                    {
                        List<object?[]> alone = Tables.Run(set.Length == 0 ? Project(Scan(), aggregates) : GroupBy(Scan(), [.. set.Select(k => keys[k])], aggregates, null, inOrder), source, new(Threads: 1));
                        List<object?[]> expected = [.. alone.Select(r => (object?[])[.. Enumerable.Range(0, keys.Length).Select(k => set.IndexOf(k) is >= 0 and var own ? r[own] : null), .. r.AsSpan(set.Length), l])];
                        Assert.Null(Difference(new([], expected) { InOrder = inOrder }, actual[at..(at + expected.Count)]));
                        at += expected.Count;
                    }
                    Assert.Equal(at, actual.Count);
                }
                return 0;
            });
        }
    }

    [Fact]
    public void LevelsOverNoRows_AndLevelsOfNoKeys()
    {
        (string, ScalarExpr)[] len = [("n", Agg(AggKind.Len, null)), ("s", Agg(AggKind.SumOrNull, Col("L")))];
        foreach (int threads in (int[])[1, 4])
        {
            EngineOptions options = new(Threads: threads);
            Assert.Equal([[null, 0u, null, 1], [null, 0u, null, 2]], Tables.Run(GroupingSets(Scan(), [("k", Col("I"))], len, [Level(0, 0), Level(1), Level(2)]), NoRows, options));
            Assert.Equal([[0u, null, 0], [0u, null, 1]], Tables.Run(GroupingSets(Scan(), [], len, [Level(0), Level(1)]), NoRows, options));
            // No level reads the grouping by every key.
            Assert.Equal([[null, 0u, null, 0]], Tables.Run(GroupingSets(Scan(), [("k", Col("I"))], len, [Level(0)]), NoRows, options));
            Assert.Empty(Tables.Run(GroupingSets(Scan(), [("k", Col("I"))], len, []), NoRows, options));
        }
    }

    /// <summary>A total that no level but one has too many digits for fails by its name; a column no one reads is not summed.</summary>
    [Fact]
    public void ATotalOfALevel_IsCheckedWhereItIsRead()
    {
        Int128 most = Int128.Parse("9" + new string('0', 37), System.Globalization.CultureInfo.InvariantCulture);
        static LogicalPlan Sets(LogicalPlan scan) => GroupingSets(scan, [("g", Col("g"))], [("s", Agg(AggKind.Sum, Col("v")))], [Level(0, 0), Level(1)]);
        foreach (int threads in (int[])[1, 3])
        {
            Assert.StartsWith("A total has more than the 38 digits", Assert.Throws<OverflowException>(() => OverDecimals([(1, most), (2, most)], Sets, threads: threads)).Message);
            Assert.Equal([[0], [0], [1]], OverDecimals([(1, most), (2, most)], static scan => Project(Sets(scan), ("level", Col("level"))), threads: threads));
            // What leaves 128 bits on the way comes back.
            (int, Int128?)[] rows = [(1, most), (2, most), (3, -most), (4, -most), (5, 5)];
            Assert.Equal([[null, 5m]], OverDecimals(rows, static scan => Project(LogicalPlan.NewFilter(Sets(scan), Bin(BinaryOp.Eq, Col("level"), Int(1))), ("g", Col("g")), ("s", Col("s"))), threads: threads));
        }
    }

    /// <summary>The rows of the levels are a stage's as any other's: a filter that bounds a rank over them leaves out rows before the windows, and they are numbered through.</summary>
    [Fact]
    public void WhatReadsLevels_SeesOneRunOfRows()
    {
        Row[] rows = [.. Enumerable.Range(0, 300).Select(static i => new Row(i % 50, i % 3, null, null, null, null, null, null, null, null, null, null))];
        LogicalPlan levels = GroupingSets(Scan(), [("i", Col("I")), ("l", Col("L"))], [("n", Agg(AggKind.Len, null))], [Level(0, 0, 1), Level(1, 1), Level(2)]);
        ScalarExpr rank = ScalarExpr.NewWindow(ScalarExpr.NewFunction(ScalarFunction.NewRank(RankMethod.Min, FSharpOption<ulong>.None), ListModule.Empty<ScalarExpr>(), LogicalTypes.UInt32), ListModule.OfArray([Col("level")]),
            ListModule.OfArray([new SortOrder(Col("i"), false, false)]), WindowFrame.Partition);
        LogicalPlan first = LogicalPlan.NewFilter(WithColumns(levels, ("r", rank)), Bin(BinaryOp.LtEq, Col("r"), Lit(LiteralValue.NewUInt32(2))));
        Stage[] stages = Kaminari.Inazuma.Binding.PlanBinder.Bind(first, [SourceBinding.NewTable(NoRows)]).Stages;
        Assert.Contains(stages.SelectMany(static s => s.Pipelines).SelectMany(static p => p.Steps), static s => s is LeadingStep);
        foreach (int threads in (int[])[1, 4])
        {
            EngineOptions options = new(BlockRows: 64, Threads: threads, MorselRows: 64);
            WithRows(new Random(3), rows, source =>
            {
                Assert.Equal([(0, 3), (1, 3), (2, 1)], Tables.Run(first, source, options).GroupBy(static r => (int)r[3]!).Select(static g => (g.Key, g.Count())));
                Assert.Equal(Enumerable.Range(0, 154).Select(static i => (object?)(uint)i), Tables.Run(LogicalPlan.NewWithRowIndex(levels, "at", FSharpOption<uint>.None), source, options).Select(static r => r[0]));
                return 0;
            });
        }
    }

    [Fact]
    public void WhatALevelMayNotHold_IsNamed()
    {
        static IReadOnlyList<string> Parts(LogicalPlan plan) => Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(NoRows)])).Parts;
        (string, ScalarExpr)[] keys = [("k", Col("I"))], len = [("n", Agg(AggKind.Len, null))];
        Assert.Equal(["GroupingSets: the column 'x', which is not a literal of one type in each level"], Parts(GroupingSets(Scan(), keys, len, [([0], [("x", Int(1))]), ([], [])])));
        Assert.Equal(["GroupingSets: the column 'x', which is not a literal of one type in each level"], Parts(GroupingSets(Scan(), keys, len, [([0], [("x", Int(1))]), ([], [("x", Lit(LiteralValue.NewInt64(1)))])])));
        Assert.Equal(["GroupingSets: the column 'x', which is not a literal of one type in each level"], Parts(GroupingSets(Scan(), keys, len, [([0], [("x", Col("I"))])])));
        Assert.Contains("GroupingSets: a level's own value for the column 'k'", Parts(GroupingSets(Scan(), keys, len, [([], [("k", Int(1))])])));
        Assert.Equal(["GroupingSets: Median(col(\"T\")) (over StringView)"], Parts(GroupingSets(Scan(), keys, [("m", Agg(AggKind.Median, Col("T")))], [Level(0, 0)])));
        Assert.Equal(["GroupingSets: more than 128 keys"], Parts(GroupingSets(Scan(), [.. Enumerable.Range(0, 129).Select(static i => ($"k{i}", (ScalarExpr)Col("I")))], len, [Level(0, 0)])));
    }

    /// <summary>Where the second grouping's tables fail to merge, the first one's are gone already: whoever meets the gatherings again finds none of them.</summary>
    [Fact]
    public unsafe void AFailedMerge_LeavesNoDisposedTables()
    {
        const int rows = 20_000;
        using NativeArray<long> values = new(rows);
        for (int i = 0; i < rows; i++) values.At(i) = i;
        using BlockScratch scratch = new();
        IPartialGathering Filled(StorageType storage, IArrowType type)
        {
            GroupingSetsSink sink = new([new(0, Int64Type.Default, StorageType.Int64), new(1, type, storage)], [], inOrder: false, [new([0], []), new([1], [])]);
            var gathering = (IPartialGathering)sink.Start();
            gathering.Append([ColumnBlock.Flat(StorageType.Int64, values.Pointer, null, rows), ColumnBlock.Flat(storage, values.Pointer, null, rows)], rows, scratch);
            gathering.Partition();
            return gathering;
        }
        // Keys of two kinds in the second grouping, which no plan has: one table does not take both.
        IPartialGathering[] parts = [Filled(StorageType.Int64, Int64Type.Default), Filled(StorageType.Float64, DoubleType.Default)];
        Assert.All(parts, static p => Assert.Equal(2 * rows, p.Rows));
        for (int time = 0; time < 2; time++)
        {
            Assert.Throws<ArgumentException>(() => parts[0].Condense(parts, 4, new()));
            Assert.All(parts, static p => Assert.Equal(rows, p.Rows));
        }
        foreach (IPartialGathering part in parts) part.Dispose();
    }

    /// <summary>What the levels take is given back: once their rows are read, and where no one wants them any more (<c>LeakCheckFramework</c> looks).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public unsafe void TheMemoryOfTheLevels_IsGivenBack(bool stops)
    {
        const int rows = 50_000;
        using NativeArray<int> values = new(2 * rows);
        for (int i = 0; i < rows; i++) (values.At(i), values.At(rows + i)) = (i, i % 20_000);
        GroupKey Key(int register) => new(register, Int32Type.Default, StorageType.Int32);
        GroupingSetsSink sink = new([Key(0), Key(1)], [], inOrder: false, [new([0, 1], []), new([1], []), new([], [])]);
        using (BlockScratch scratch = new())
        {
            IGathering gathering = sink.Start();
            gathering.Append([ColumnBlock.Flat(StorageType.Int32, values.Pointer, null, rows), ColumnBlock.Flat(StorageType.Int32, values.Pointer + rows, null, rows)], rows, scratch);
            StopFlag stop = new();
            if (stops) stop.Set();
            IRowBlocks? groups = gathering.Finish(4, stop);
            Assert.Equal(stops ? null : 70_001, groups?.Rows);
            if (stops) gathering.Dispose();
            groups?.Dispose();
        }
    }
}
