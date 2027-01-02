using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;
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

    /// <summary>Rows are written before a run holds what would end it, also where the limit named is all the process may use, or more; of a smaller one all is used.</summary>
    [Fact]
    public void ALimitOfAllThereIs_LeavesRoomBelowTheEnd()
    {
        long all = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
        foreach (long limit in (long[])[all, 4 * all])
        {
            QueryMemory memory = QueryMemory.Of(new() { MemoryLimit = limit })!;
            Assert.InRange(memory.Most, limit / 2, memory.End - limit / 16);
        }
        Assert.InRange(QueryMemory.Of(new() { MemoryLimit = all / 2 })!.Most, all / 2, all);
    }

    /// <summary>What a stage reads and no later one does is room for what is made of its rows at the end, but not for what is made before.</summary>
    [Fact]
    public void WhatGoesWithAStage_IsRoomForWhatIsMadeAtItsEnd()
    {
        const long Own = 1L << 49;
        QueryMemory memory = QueryMemory.Of(new() { MemoryLimit = 2 * Own })!, leaving = memory.Leaving(2 * Own);
        Assert.False(memory.IsFull(Own, 1, last: true));
        Assert.True(memory.IsFull(Own, 3, last: true));
        Assert.False(leaving.IsFull(Own, 3, last: true));
        Assert.True(leaving.IsFull(Own, 3));
        Assert.True(leaving.IsFull(Own, 5, last: true));
        leaving.Left();
        Assert.True(leaving.IsFull(Own, 3, last: true));
        // However much goes: writing the rows takes room before it does.
        Assert.False(memory.Leaving(100 * Own).IsFull(4 * Own, 1, last: true));
        Assert.True(memory.Leaving(100 * Own).IsFull(6 * Own, 1, last: true));
    }

    /// <summary>Keys of two whole numbers are held as one in the tables of a run, but for those that meet a key without a place in it: some do here, and some of the groups are written.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2000)]
    public void GroupsByWholeNumbers_AreTheSameHoweverTheirKeysAreHeld(long spillFrom)
    {
        // A group has two rows, far from one another: no thread makes much fewer of its rows, which are written then. (The far keys come behind all others, and once more at the end.)
        Row[] rows = [.. Rows(24_000, static i => i % 50).Select(static (r, i) => r with { L = i % 12_000 >= 11_990 ? long.MinValue + i % 3 : i * 7919L % 12_000 })];
        WithRows(new Random(8), rows, source =>
        {
            SpillWatch watch = new();
            LogicalPlan plan = AggregateTests.GroupBy(Scan(), [("i", Col("I")), ("l", Col("L"))], [("n", AggregateTests.Agg(AggKind.Len, null)), ("s", AggregateTests.Agg(AggKind.Sum, Col("I")))], inOrder: true);
            EngineOptions options = new(Threads: 4, BlockRows: 256, MorselRows: 1024, RowsApart: 600) { SpillFrom = spillFrom, Spills = watch };
            object?[][] expected = [.. rows.GroupBy(static r => (r.I, r.L)).Select(static g => (object?[])[g.Key.I, g.Key.L, (long)g.Count(), (long)g.Sum(static r => r.I)!])];
            Assert.Equal(expected.Select(static r => string.Join("|", r)), Tables.Run(plan, source, options).Select(static r => string.Join("|", r)));
            Assert.Equal(spillFrom > 0, watch.Grouped > 0);
            return 0;
        });
    }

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
            Over(AggregateTests.Agg(AggKind.Median, Col("L")), by, tied, Between(FrameUnit.Rows, -3, 1)),
        }.Select(static (e, i) => Tuple.Create($"w{i}", e))));
        SpillWatch watch = new();
        EngineOptions options = new(Threads: 4, BlockRows: 64, MorselRows: 128);
        List<object?[]> held = Tables.Run(plan, source, options), walked = Tables.Run(plan, source, options with { SpillFrom = 8000, Spills = watch });
        // By column: a function that went wrong is told by its own.
        for (int c = 0; c < held[0].Length; c++) Assert.Equal(held.Select(r => r[c]).Prepend($"column {c}"), walked.Select(r => r[c]).Prepend($"column {c}"));
        Assert.InRange(watch.Walked, 1, 10);
        // Their rows in any order, where only what they add up to is asked for.
        LogicalPlan total = Project(plan, [.. Enumerable.Range(0, 12).Select(static i => ($"s{i}", AggregateTests.Agg(AggKind.Max, Col($"w{i}")))), ("l", AggregateTests.Agg(AggKind.Sum, Col("L")))]);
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

    /// <summary>Every buffer of a batch comes back: nulls, strings, lists of strings and structs, and columns read alone; the buffers stored as they are, and compressed.</summary>
    [Theory]
    [InlineData(long.MaxValue)]
    [InlineData(0)]
    public void BatchesComeBackAsTheyWere(long asTheyAre)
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
        using SpillFile file = new(Path.GetTempPath(), asTheyAre);
        SpilledBatch first = file.Write(batch), second = file.Write(batch);
        Assert.Equal(first.Stored, second.Start);
        Assert.InRange(first.Stored, 1, asTheyAre > 0 ? first.Bytes : first.Bytes / 4 * 3);
        using RecordBatch whole = file.Read(second, schema);
        using RecordBatch some = file.Read(second, new([schema.FieldsList[3], schema.FieldsList[0]], null), [3, 0]);
        for (int i = 0; i < 100; i++)
        {
            for (int c = 0; c < 4; c++) Assert.Equal(Tables.Value(batch.Column(c), i), Tables.Value(whole.Column(c), i));
            Assert.Equal((Tables.Value(batch.Column(3), i), Tables.Value(batch.Column(0), i)), (Tables.Value(some.Column(0), i), Tables.Value(some.Column(1), i)));
        }
    }
}

/// <summary>What the memory of the whole process decides: no other test is to take or free any meanwhile.</summary>
[Collection(nameof(MemoryTests))]
public sealed class SpillLimitTests
{
    /// <summary>Groups held as rows are more than the rows once each has its own: they are written before the tables made of them at the end find no room.</summary>
    [Fact]
    public unsafe void RowsThatAllBecomeGroups_AreWrittenBeforeTheyHaveNoRoom()
    {
        const int Count = 2_000_000;
        using NativeByteBuffer memory = new(Count * sizeof(long));
        for (int i = 0; i < Count; i++) ((long*)memory.Pointer)[i] = i;
        Schema schema = new([new("n", Int64Type.Default, false)], null);
        using RecordBatch numbers = new(schema, [new Int64Array(new ArrowBuffer(memory.Memory[..(Count * sizeof(long))]), ArrowBuffer.Empty, Count, 0, 0)], Count);
        MemoryBatchSource source = new("numbers", schema, [numbers]);
        SpillWatch watch = new();
        LogicalPlan plan = AggregateTests.GroupBy(Scan(source.Schema), [("n", Col("n"))], [("c", AggregateTests.Agg(AggKind.Len, null))], inOrder: false);
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(Threads: 4) { MemoryLimit = 256L << 20, Spills = watch });
        NativeMemoryPool.Trim();
        GC.Collect(); // (what tests before it left on the heap would give room as it goes)
        long rows = 0, sum = 0;
        using IBatchStream stream = query.Execute();
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                rows += batch.Length;
                foreach (long n in ((Int64Array)batch.Column(0)).Values) sum += n;
            }
        }
        Assert.Equal((Count, Count * (Count - 1L) / 2), (rows, sum));
        Assert.InRange(watch.Grouped, 1, 1000);
    }

    /// <summary>Tables that have no room to be merged are as they were: the values of a group with most of them, which several threads were to share, are their groups' again, whichever partitions are asked for next.</summary>
    [Fact]
    public unsafe void TablesWithoutRoomToBeMerged_StayWhole()
    {
        const int Hot = 300_000, Keys = 2000, Step = 1000;
        IArrowType int64 = Int64Type.Default;
        AggregateSink sink = new([new GroupKey(0, int64, StorageType.Int64)], [new Aggregate(AggKind.Count, 1, int64, 0, UInt32Type.Default, Col("v")) { Distinct = true }], inOrder: false);
        using BlockScratch scratch = new();
        using NativeArray<long> keys = new(Step), values = new(Step);
        // Key 0 has values 0 to 449999, half of the second table's in the first one too; key k has k % 5 + 1 of them, the same in both.
        AggregateTable[] parts = [Filled(0), Filled(Hot / 2)];
        using (NativeMemoryLedger.Limit(1)) Assert.Throws<MemoryLimitException>(() => AggregateTable.Merged(sink, parts, 4, new(), partitioned: true));
        using AggregateTable table = new(sink);
        for (int p = 0; p < KeyGroups.Partitions; p++)
        {
            foreach (AggregateTable part in parts) table.TakePart(part, p, p + 1);
        }
        foreach (AggregateTable part in parts) part.Dispose();
        table.Settle(threads: 1);
        long* key = (long*)table.Block(0, 0, table.Groups, scratch).Values;
        uint* count = (uint*)table.Block(1, 0, table.Groups, scratch).Values;
        for (int g = 0; g < table.Groups; g++) Assert.Equal(key[g] == 0 ? Hot * 3 / 2 : key[g] % 5 + 1, count[g]);
        Assert.Equal(Keys, table.Groups);

        AggregateTable Filled(int first)
        {
            AggregateTable made = new(sink);
            for (int start = 0; start < Hot; start += Step) Add(static (_, _) => 0, static (i, from) => from + i, start, first);
            for (int start = 0; start < 5 * Keys; start += Step) Add(static (i, _) => i / 5, static (i, _) => i % 5 % (i / 5 % 5 + 1), start, 0);
            made.Partition();
            return made;

            void Add(Func<int, int, long> key, Func<int, int, long> value, int start, int from)
            {
                scratch.Reset();
                for (int i = 0; i < Step; i++) (keys.At(i), values.At(i)) = (key(start + i, from), value(start + i, from));
                made.Append([ColumnBlock.Flat(StorageType.Int64, keys.Pointer, null, Step), ColumnBlock.Flat(StorageType.Int64, values.Pointer, null, Step)], Step, scratch);
            }
        }
    }
}
