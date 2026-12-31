using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Microsoft.FSharp.Collections;
using static Inazuma.Tests.PlanTests;
using static Inazuma.Tests.WindowTests;

namespace Inazuma.Tests;

/// <summary>Rows written to temporary files where they have no room: what those give is told by <see cref="PlanTests.RandomPlans_GiveWhatTheModelGives"/>, here are the files themselves.</summary>
public sealed class SpillTests
{
    private static Row[] Rows(int count, Func<int, int> key) => [.. Enumerable.Range(0, count).Select(i => new Row(key(i), i, null, null, null, null, null, $"a string longer than a view {i}", null, null, null, null))];

    /// <summary>Rows of one key alone are cut into ranges too, and stay in the order they came.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ASortOfOneKey_IsReadInParts_InTheOrderItCame(int threads) => WithRows(new Random(1), Rows(3000, static _ => 7), source =>
    {
        SpillWatch watch = new();
        List<object?[]> rows = Tables.Run(Sort(Scan(), (Col("I"), true, false)), source, new(Threads: threads, BlockRows: 64, MorselRows: 128) { SpillFrom = 20_000, Spills = watch });
        Assert.Equal(Enumerable.Range(0, 3000).Select(static i => (object)(long)i), rows.Select(static r => r[1]));
        Assert.Equal(1, watch.Files);
        Assert.InRange(watch.Sorted, 5, 100);
        return 0;
    });

    /// <summary>A key that most rows of the build side have is in one partition, which has no room either: it is joined part by part, and gives what a join in memory does, in the same order.</summary>
    [Theory]
    [InlineData("Inner")]
    [InlineData("Left")]
    [InlineData("Semi")]
    [InlineData("Anti")]
    [InlineData("Full")]
    public void AJoinWithAKeyOfManyRows_IsDoneInParts(string how) => WithRows(new Random(4), Rows(2000, static i => i % 5 == 0 ? i : 7), source =>
    {
        JoinKind kind = how switch { "Inner" => JoinKind.Inner, "Left" => JoinKind.Left, "Semi" => JoinKind.Semi, "Anti" => JoinKind.Anti, _ => JoinKind.Full };
        // Every hundredth row looks for one of all: two of them have the key.
        LogicalPlan few = LogicalPlan.NewFilter(Scan(), ScalarExpr.NewInList(Col("L"), InListSource.NewLiterals(ListModule.OfSeq(Enumerable.Range(0, 20).Select(static i => LiteralValue.NewInt64(i * 100 + 1)).Append(LiteralValue.NewInt64(5)))), false, false));
        LogicalPlan plan = MergeJoinTests.JoinOn(Project(few, ("k", Col("I")), ("a", Col("L"))), Project(Scan(), ("j", Col("I")), ("b", Col("L")), ("c", Col("V"))), [Col("k")], [Col("j")], kind);
        SpillWatch watch = new();
        EngineOptions options = new(Threads: 4, BlockRows: 64, MorselRows: 128, Build: JoinSide.Right);
        List<object?[]> held = Tables.Run(plan, source, options), written = Tables.Run(plan, source, options with { SpillFrom = 4000, Spills = watch });
        Assert.Equal(held, written);
        Assert.InRange(watch.Apart, 1, 100);
        return 0;
    });

    /// <summary>Of a key that most rows have, a grouping holds the group, not the rows: they are not written, though those of the many other keys are.</summary>
    [Fact]
    public void AGroupingWithAKeyOfManyRows_WritesTheOthers() => WithRows(new Random(7), Rows(20_000, static i => i % 5 == 0 ? i : 7), source =>
    {
        SpillWatch watch = new();
        EngineOptions options = new(Threads: 4, BlockRows: 64, MorselRows: 128, RowsApart: 100);
        LogicalPlan plan = AggregateTests.GroupBy(Scan(), [("i", Col("I"))], [("n", AggregateTests.Agg(AggKind.Len, null)), ("f", AggregateTests.Agg(AggKind.First, Col("V"))), ("s", AggregateTests.Agg(AggKind.Sum, Col("L")))], inOrder: true);
        Assert.Equal(Tables.Run(plan, source, options), Tables.Run(plan, source, options with { SpillFrom = 20_000, Spills = watch }));
        Assert.InRange(watch.Grouped, 1, 1000);
        Assert.InRange(watch.GroupedRows, 1000, 10_000);
        return 0;
    });

    /// <summary>Windows over all rows, or over partitions one of which has most of them, are gone through in their order: each kind of function takes what it needs of the rows before or behind along.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AWindowWithoutRoom_IsGoneThroughInItsOrder(bool ofAll) => WithRows(new Random(5), Rows(2000, static i => i % 5 == 0 ? i : 7), source =>
    {
        ScalarExpr[] by = ofAll ? [] : [Col("I")];
        (ScalarExpr, bool, bool)[] tied = [(Bin(BinaryOp.Modulo, Col("L"), Lit(LiteralValue.NewInt64(90))), true, false)];
        ScalarExpr sum = AggregateTests.Agg(AggKind.Sum, Col("L")), last = AggregateTests.Agg(AggKind.Last, Col("V"));
        LogicalPlan plan = LogicalPlan.NewWithColumns(Scan(), ListModule.OfSeq(new ScalarExpr[]
        {
            Over(Fn(ScalarFunction.NewRank(RankMethod.Max, null)), by, tied), Over(Fn(ScalarFunction.NewRank(RankMethod.Dense, null)), by, tied),
            Over(sum, by, tied, Between(FrameUnit.Range, null, 0)), Over(sum, by, tied, Between(FrameUnit.Rows, 0, null)), Over(sum, by, tied, Between(FrameUnit.Groups, -2, 1)),
            Over(last, by, tied, Between(FrameUnit.Rows, null, 0)), Over(last, by, tied), Over(sum, by), Over(AggregateTests.Agg(AggKind.Median, Col("L")), by),
            Over(Fn(ScalarFunction.Shift, Col("V"), Lit(LiteralValue.NewInt64(70))), by, tied), Over(Fn(ScalarFunction.Shift, Col("L"), Lit(LiteralValue.NewInt64(-70))), by, tied),
        }.Select(static (e, i) => Tuple.Create($"w{i}", e))));
        SpillWatch watch = new();
        EngineOptions options = new(Threads: 4, BlockRows: 64, MorselRows: 128);
        List<object?[]> held = Tables.Run(plan, source, options), walked = Tables.Run(plan, source, options with { SpillFrom = 8000, Spills = watch });
        // By column: a function that went wrong is told by its own.
        for (int c = 0; c < held[0].Length; c++) Assert.Equal(held.Select(r => r[c]).Prepend($"column {c}"), walked.Select(r => r[c]).Prepend($"column {c}"));
        Assert.InRange(watch.Walked, 1, 10);
        // Their rows in any order, where only what they add up to is asked for.
        LogicalPlan total = Project(plan, [.. Enumerable.Range(0, 11).Select(static i => ($"s{i}", AggregateTests.Agg(AggKind.Max, Col($"w{i}")))), ("l", AggregateTests.Agg(AggKind.Sum, Col("L")))]);
        SpillWatch free = new();
        Assert.Equal(Tables.Run(total, source, options), Tables.Run(total, source, options with { SpillFrom = 8000, Spills = free }));
        Assert.True(free.Sorted < watch.Sorted, $"{free.Sorted} runs sorted, {watch.Sorted} with the rows in order");
        return 0;
    });

    /// <summary>Groups by several sets of keys, and the distinct values of all rows, counted, are each made of rows of their own in a file.</summary>
    [Fact]
    public void GroupsOfSeveralWays_AreWrittenEachByItsKeys() => WithRows(new Random(6), Rows(3000, static i => i * 7919 % 1500), source =>
    {
        (string, ScalarExpr)[] few = [("n", AggregateTests.Agg(AggKind.Len, null)), ("s", AggregateTests.Agg(AggKind.Sum, Col("L"))), ("f", AggregateTests.Agg(AggKind.First, Col("V")))];
        LogicalPlan Sets(bool inOrder, params int[][] sets) => AggregateTests.GroupingSets(Scan(), [("i", Col("I")), ("l", Bin(BinaryOp.Modulo, Col("L"), Lit(LiteralValue.NewInt64(7)))), ("v", Col("V"))], few, [.. sets.Select(static (s, l) => GroupingSetsTests.Level(l, s))], inOrder);
        Check(Sets(true, [0, 1], [0], [1], []), 1, inOrder: true);
        Check(Sets(true, [0, 1], [2], [0], [0], []), 2, inOrder: true);
        // (Two levels of many groups each: the partitions are told by the keys of one of them.)
        Check(Sets(true, [0, 2], [0], [2], []), 1, inOrder: true);
        Check(Sets(false, [0, 1], [2], [0], [0], []), 2, inOrder: false);
        Check(Project(Scan(), [("a", AggregateTests.Agg(AggKind.Count, Col("I"), true)), ("b", AggregateTests.Agg(AggKind.Count, Col("V"), true)), ("c", AggregateTests.Agg(AggKind.Count, Col("I"), true)), .. few]), 2, inOrder: true);
        return 0;

        void Check(LogicalPlan plan, int files, bool inOrder)
        {
            SpillWatch watch = new();
            EngineOptions options = new(Threads: 4, BlockRows: 64, MorselRows: 128, RowsApart: 100);
            List<object?[]> held = Tables.Run(plan, source, options), written = Tables.Run(plan, source, options with { SpillFrom = 4000, Spills = watch });
            if (!inOrder) (held, written) = ([.. held.OrderBy(Shown)], [.. written.OrderBy(Shown)]);
            Assert.Equal(held, written);
            Assert.True(watch.Grouped >= files, $"{watch.Grouped} runs");
        }

        static string Shown(object?[] row) => string.Join('|', row);
    });

    /// <summary>A file has no name while it is there, and is gone once its reader is, at the end of the rows or before it, also where the query fails.</summary>
    [Fact]
    public void NoFileIsLeft() => WithRows(new Random(2), Rows(2000, static i => i * 7919 % 1000), source =>
    {
        string directory = Directory.CreateTempSubdirectory("spill").FullName;
        try
        {
            EngineOptions options = new(Threads: 4, BlockRows: 64, MorselRows: 128, BatchRows: 64) { SpillFrom = 5000, SpillDirectory = directory, Spills = new() };
            LogicalPlan sort = Sort(Scan(), (Col("I"), false, false));
            using (IBatchStream stream = CompiledQuery.Create(sort, [SourceBinding.NewTable(source)], options).Execute())
            {
                using RecordBatch? first = stream.ReadNextRecordBatch();
                Assert.NotNull(first);
                Assert.Empty(Directory.GetFiles(directory));
                Assert.Equal(1, Open());
            }
            Assert.Equal(0, Open());
            Counting failing = new(source, times: 3) { FailsAt = 3 };
            Assert.ThrowsAny<Exception>(() => Tables.Run(sort, failing, options));
            Assert.Equal(2, options.Spills!.Files);
            Assert.Equal(0, Open());
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
        return 0;

        // (Other tests write files too, to directories of their own.)
        int Open() => OperatingSystem.IsLinux() ? Directory.GetFiles("/proc/self/fd").Count(f => new FileInfo(f).LinkTarget?.StartsWith(directory, StringComparison.Ordinal) == true) : 0;
    });

    [Fact]
    public void ADirectoryNoFileCanBeMadeIn_IsNamed() => WithRows(new Random(3), Rows(500, static i => i), source =>
    {
        string notOne = Path.GetTempFileName();
        try
        {
            IOException e = Assert.Throws<IOException>(() => Tables.Run(Sort(Scan(), (Col("I"), true, false)), source, new(BlockRows: 64) { SpillFrom = 1, SpillDirectory = notOne }));
            Assert.Contains($"none can be made in '{notOne}'", e.Message);
        }
        finally
        {
            File.Delete(notOne);
        }
        return 0;
    });

    /// <summary>Every buffer of a batch comes back: nulls, strings, lists of strings and structs, and columns read alone.</summary>
    [Fact]
    public void BatchesComeBackAsTheyWere()
    {
        StringViewArray.Builder texts = new();
        ListArray.Builder lists = new(StringViewType.Default);
        for (int i = 0; i < 100; i++)
        {
            string text = i % 3 == 0 ? $"{i}" : $"a string longer than a view {i}";
            if (i % 7 == 0) texts.AppendNull();
            else texts.Append(text);
            lists.Append();
            for (int k = 0; k < i % 4; k++) ((StringViewArray.Builder)lists.ValueBuilder).Append($"{text} and {k}");
        }
        Int64Array numbers = new Int64Array.Builder().AppendRange(Enumerable.Range(0, 100).Select(static i => (long)i)).Build();
        StructType both = new([new Field("n", Int64Type.Default, true)]);
        Schema schema = new([new("t", StringViewType.Default, true), new("l", new ListType(StringViewType.Default), true), new("s", both, true), new("n", Int64Type.Default, true)], null);
        using RecordBatch batch = new(schema, [texts.Build(), lists.Build(), new StructArray(both, 100, [numbers], ArrowBuffer.Empty), numbers], 100);
        using SpillFile file = new(Path.GetTempPath());
        SpilledBatch first = file.Write(batch), second = file.Write(batch);
        Assert.Equal(first.Bytes, second.Start);
        using RecordBatch whole = file.Read(second, schema);
        using RecordBatch some = file.Read(second, new([schema.FieldsList[3], schema.FieldsList[0]], null), [3, 0]);
        for (int i = 0; i < 100; i++)
        {
            for (int c = 0; c < 4; c++) Assert.Equal(Tables.Value(batch.Column(c), i), Tables.Value(whole.Column(c), i));
            Assert.Equal((Tables.Value(batch.Column(3), i), Tables.Value(batch.Column(0), i)), (Tables.Value(some.Column(0), i), Tables.Value(some.Column(1), i)));
        }
    }
}
