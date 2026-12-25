using System.Collections.Concurrent;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Ordering;
using static Inazuma.Tests.MergeJoinTests;

namespace Inazuma.Tests;

/// <summary>
/// The items of a grouping done as its rows come (<see cref="EngineOptions.GroupAhead"/>): rows cut off where a group ends, grouped by
/// any thread, their groups handed on in the order of the rows; and the groups too long for an item, which the reading thread groups alone.
/// </summary>
public sealed class GroupedItemsTests
{
    private static readonly (string, SortKey)[] s_byI = [("I", new SortKey())];

    // Rows of groups of the given lengths, one after another: the key of group g is g by I, and a text that sorts as g by T.
    private static Row[] Runs(Random random, params int[] lengths) =>
        [.. lengths.SelectMany((length, g) => Enumerable.Range(0, length).Select(_ => Tables.Random(random, 0.2) with { I = g, T = $"key {g:D4}, longer than a view holds" }))];

    private static List<string> Exact(LogicalPlan plan, IBatchSource source, EngineOptions options)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options);
        Assert.Equal(1, query.Grouped);
        using IBatchStream stream = query.Execute();
        return [.. Tables.Rows(stream, IrOps.InferSchema(plan)).Select(static row => string.Join("|", row.Select(static v => v switch
        {
            null => "~",
            double d => BitConverter.DoubleToInt64Bits(d).ToString("X16"),
            float f => BitConverter.SingleToInt32Bits(f).ToString("X8"),
            DateTime t => t.Ticks.ToString(),
            _ => v.ToString(),
        })))];
    }

    /// <summary>
    /// What the threads make of the items is what one thread makes of them, to the last bit of every sum of floating values: the items are
    /// cut by the rows alone, and each is grouped by one thread from its first row to its last, whichever thread and whenever. One
    /// thread that is given items (and no one to help) against two and five, with fewer items ahead too; all cut the same items, and
    /// leave the same groups to the reading thread. The rows are those of the hashed grouping.
    /// </summary>
    [Fact]
    public void ItemsGroupedByAnyThread_AreWhatOneThreadMakesOfThem_ToTheLastBit()
    {
        using Made made = new();
        Random random = new(20261226);
        int[] lengths = [.. Enumerable.Range(0, 300).Select(g => g % 60 == 7 ? 350 + g : random.Next(1, 40))];
        MemoryBatchSource source = made.Of(Runs(random, lengths), 97, s_byI);
        // No strings: the rows are the source's as they come, the same batches whatever the threads.
        (string, ScalarExpr)[] results =
        [
            ("n", PlanTests.Agg(AggKind.Len, null)), ("sd", PlanTests.Agg(AggKind.Sum, Col("D"))), ("sf", PlanTests.Agg(AggKind.Sum, Col("F"))), ("mean", PlanTests.Agg(AggKind.Mean, Col("D"))),
            ("var", PlanTests.Agg(AggKind.NewVar(1), Col("D"))), ("first", PlanTests.Agg(AggKind.First, Col("L"))), ("last", PlanTests.Agg(AggKind.LastNonNull, Col("D"))), ("d", PlanTests.Agg(AggKind.Count, Col("S"), distinct: true)),
            ("most", PlanTests.Agg(AggKind.Max, Col("F"))),
        ];
        LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], results, inOrder: true);
        EngineOptions options = new(BlockRows: 64, MorselRows: 64, BatchRows: 100, Group: true, GroupRows: 16);
        GroupingWatch alone = new();
        List<string> one = Exact(plan, source, options with { Threads = 1, GroupAhead = 4, Watch = alone });
        Assert.Equal(lengths.Length, one.Count);
        Assert.True(alone.Items > 50 && alone.Alone >= 5, $"{alone.Items} items, {alone.Alone} groups too long for one");
        foreach (var (threads, ahead) in ((int, int)[])[(2, 0), (5, 0), (5, 2), (1, 1)])
        {
            GroupingWatch watch = new();
            Assert.Equal(one, Exact(plan, source, options with { Threads = threads, GroupAhead = ahead, Watch = watch }));
            Assert.Equal((alone.Items, alone.Alone), (watch.Items, watch.Alone));
        }
        // One thread without items groups batch by batch: the same rows, their sums added up block by block from other rows on.
        GroupingWatch none = new();
        List<string> rows = GroupedRowsTests.Rows(plan, [source], options with { Threads = 1, Watch = none }, 1, [0]);
        Assert.Equal((0, 0), (none.Items, none.Alone));
        Assert.Equal(GroupedRowsTests.Rows(plan, [source], options with { Threads = 5, Group = false }, 0, []), rows);
        Assert.Equal(rows, GroupedRowsTests.Rows(plan, [source], options with { Threads = 5 }, 1, [0]));
    }

    /// <summary>
    /// A group that goes on over whole batches, past what an item holds, is grouped by the reading thread alone, wherever it stands: at
    /// the start of the rows, between short groups, behind another long one, at the end; by a number, by a string, by both. Every
    /// group comes once, in its place, with all its rows and every kind of aggregate, as the hashed grouping gives it; in batches of a
    /// few rows, and in slices cut anywhere (where a long group may lie in one batch, and is an item's then).
    /// </summary>
    [Theory]
    [InlineData("I", 37, 5, 0)]
    [InlineData("T", 37, 5, 0)]
    [InlineData("T,I", 41, 3, 2)]
    [InlineData("I", 37, 1, 3)]
    [InlineData("T", 0, 5, 0)]
    [InlineData("I", 0, 2, 1)]
    public void AGroupTooLongForAnItem_IsGroupedByTheReadingThread_WhereverItStands(string keys, int batchRows, int threads, int ahead)
    {
        Random random = new(20261227);
        int[] lengths = [400, 1, 2, 3, 1, 500, 129, 5, 1, 64, 300, 300, 2, 128, 127, 1, 450];
        Row[] rows = Runs(random, lengths);
        string[] by = keys.Split(',');
        (string, SortKey)[] order = [.. by.Select(static k => (k, new SortKey()))];
        using Made made = new();
        List<RecordBatch> sliced = batchRows == 0 ? Tables.Batches(random, rows) : [];
        try
        {
            MemoryBatchSource source = batchRows == 0 ? new("rows", sliced[0].Schema, sliced, order, DeclaredOrder.Check) : made.Of(rows, batchRows, order);
            LogicalPlan plan = PlanTests.GroupBy(Scan(0), [.. by.Select(static k => (k, Col(k)))], [("n", PlanTests.Agg(AggKind.Len, null)), ("first", PlanTests.Agg(AggKind.First, Col("L"))), ("last", PlanTests.Agg(AggKind.Last, Col("V"))),
                ("d", PlanTests.Agg(AggKind.Count, Col("V"), distinct: true)), ("s", PlanTests.Agg(AggKind.Sum, Col("S"))), ("sd", PlanTests.Agg(AggKind.Sum, Col("D"))), ("least", PlanTests.Agg(AggKind.Min, Col("V")))], inOrder: true);
            foreach (int groupRows in (int[])[1, 3, 65536])
            {
                GroupingWatch watch = new();
                EngineOptions options = new(BlockRows: 64, MorselRows: 64, BatchRows: 2, Threads: threads, GroupRows: groupRows, GroupAhead: ahead) { Watch = watch };
                List<string> hashed = GroupedRowsTests.Rows(plan, [source], options with { Group = false }, 0, []), got = GroupedRowsTests.Rows(plan, [source], options with { Group = true }, 1, [0]);
                Assert.Equal(hashed, got);
                Assert.Equal(lengths, got.Select(row => int.Parse(row.Split('|')[by.Length])));
                Assert.True(watch.Items > 0, "no item");
                // The five groups of 300 rows and more go over seven batches at least, and an item takes no whole batch more once it holds two
                // morsels' rows; those of some 128 rows are too long for one or not, by where they lie.
                if (batchRows > 0) Assert.InRange(watch.Alone, 5, 8);
            }
        }
        finally
        {
            foreach (RecordBatch batch in sliced) batch.Dispose();
        }
    }

    /// <summary>
    /// The threads of the query group the items: with five, an item begun after the first few waits until a second thread has begun
    /// one (the reading thread groups the item it waits for itself, where no other has begun it: no thread waits for the pool, so the
    /// pool is given the time to come). With one thread that is given items, it groups them all itself.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(1)]
    public void TheThreadsOfTheQuery_GroupTheItems(int threads)
    {
        using Made made = new();
        MemoryBatchSource source = made.Of([.. Enumerable.Range(0, 40_000).Select(static i => R(i / 3, i, s: (short)(i % 100)))], 512, s_byI);
        LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", PlanTests.Agg(AggKind.Len, null)), ("s", PlanTests.Agg(AggKind.Sum, Col("L")))], inOrder: false);
        ConcurrentDictionary<int, int> ran = new();
        int begun = 0;
        GroupingWatch watch = new()
        {
            Item = () =>
            {
                ran.AddOrUpdate(Environment.CurrentManagedThreadId, 1, static (_, n) => n + 1);
                if (threads == 1 || Interlocked.Increment(ref begun) <= 4) return;
                SpinWait.SpinUntil(() => ran.Count > 1, TimeSpan.FromSeconds(20));
            },
        };
        List<string> rows = GroupedRowsTests.Rows(plan, [source], new(BlockRows: 256, MorselRows: 512, BatchRows: 512, Threads: threads, Group: true, GroupAhead: 4) { Watch = watch }, 1, [0]);
        Assert.Equal(40_000 / 3 + 1, rows.Count);
        Assert.Equal(Enumerable.Range(0, 40_000).Sum(static i => (long)i), rows.Sum(static row => long.Parse(row.Split('|')[2])));
        Assert.True(watch.Items >= 70, $"{watch.Items} items");
        Assert.Equal(watch.Items, ran.Values.Sum());
        if (threads == 1) Assert.Equal([Environment.CurrentManagedThreadId], ran.Keys);
        else Assert.True(ran.Count > 1, $"one thread alone grouped the items: {string.Join(", ", ran)}");
    }

    /// <summary>
    /// A table trusted to come in an order it does not come in, grouped by the threads: the query ends, every row is in a group, and a
    /// key whose rows do not stand together is so many groups, the same on every thread count, for the groups are cut by neighbouring
    /// rows alone. Where its order is checked, the query fails, whoever checks.
    /// </summary>
    [Fact]
    public void ATableOutOfTheOrderItSays_IsCutIntoItemsAllTheSame()
    {
        using Made made = new();
        // 2000 keys of three rows, every fifth of them out of its place: behind the next key.
        Row[] rows = [.. Enumerable.Range(0, 6000).Select(static i => R(i / 3 % 5 == 2 && i % 3 == 0 ? i / 3 + 1 : i / 3, i))];
        MemoryBatchSource trusted = made.Of(rows, 61, s_byI, DeclaredOrder.Trust), checking = made.Of(rows, 61, s_byI, DeclaredOrder.Check, "checking");
        LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", PlanTests.Agg(AggKind.Len, null)), ("s", PlanTests.Agg(AggKind.Sum, Col("L")))], inOrder: true);
        EngineOptions options = new(BlockRows: 64, MorselRows: 64, BatchRows: 2, Group: true, GroupRows: 7);
        List<string> one = GroupedRowsTests.Rows(plan, [trusted], options with { Threads = 1 }, 1, [0]);
        Assert.Equal(6000, one.Sum(static row => int.Parse(row.Split('|')[1])));
        Assert.True(one.Count > 2000, $"{one.Count} groups");
        foreach (var (threads, ahead) in ((int, int)[])[(5, 0), (2, 0), (1, 3)])
        {
            GroupingWatch watch = new();
            Assert.Equal(one, GroupedRowsTests.Rows(plan, [trusted], options with { Threads = threads, GroupAhead = ahead, Watch = watch }, 1, [0]));
            Assert.True(watch.Items > 50, $"{watch.Items} items");
            Assert.Throws<InvalidDataException>(() => GroupedRowsTests.Rows(plan, [checking], options with { Threads = threads, GroupAhead = ahead }, 1, [0]));
        }
    }

    /// <summary>
    /// Rows that break the order the grouping checks, behind many that keep it: the groups of the items cut before the break are
    /// given first, whole, then the failure; the rows not cut off yet, whose last group the failed batch might have gone on with,
    /// are in no group given. With one thread that is given items it is exactly those groups; with five, some of them, in order.
    /// </summary>
    [Theory]
    [InlineData(1, 4, true)]
    [InlineData(1, 2, true)]
    [InlineData(5, 0, false)]
    public void RowsOutOfOrderBehindItems_FailAfterTheGroupsBeforeThem(int threads, int ahead, bool exactly)
    {
        using Made made = new();
        // Two rows a key, two keys a batch, up to the eleventh batch; the twelfth goes on with the key 21 and then breaks the order.
        Row[] rows = [.. Enumerable.Range(0, 44).Select(static i => R(i / 2, i)), R(21), R(21), R(5), R(5)];
        Saying asking = new(made.Of(rows, 4, name: "asking"), Microsoft.FSharp.Collections.ListModule.OfArray([new ColumnOrder("I", false, Microsoft.FSharp.Core.FSharpValueOption<bool>.Some(true))]), checks: true);
        LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", PlanTests.Agg(AggKind.Len, null))], inOrder: true);
        GroupingWatch watch = new();
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(asking)], new(BlockRows: 64, MorselRows: 64, BatchRows: 1, Threads: threads, Group: true, GroupAhead: ahead) { Watch = watch });
        Assert.Equal(1, query.Grouped);
        List<(int Key, uint Rows)> given = [];
        using IBatchStream stream = query.Execute();
        InvalidDataException wrong = Assert.Throws<InvalidDataException>(() =>
        {
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++) given.Add((((Int32Array)batch.Column(0)).GetValue(i)!.Value, ((UInt32Array)batch.Column(1)).GetValue(i)!.Value));
                }
            }
        });
        Assert.StartsWith("Row 46 of the rows a grouping reads sorts before the row above it by 'I'", wrong.Message);
        Assert.Equal(Enumerable.Range(0, given.Count).Select(static key => (key, 2u)), given);
        // The batches before the eleventh are ten items, of two groups each; the eleventh was not cut off.
        if (exactly) Assert.Equal((20, 10L), (given.Count, watch.Items));
        else Assert.InRange(given.Count, 0, 20);
        Assert.Throws<InvalidDataException>(() => stream.ReadNextRecordBatch());
    }

    /// <summary>
    /// The bytes held ahead are counted and looked at: with few of them allowed, one thread that is given eight items ahead begins an
    /// item only when the one before it is read (at no time are more than three items' groups ahead of the groups given); with more
    /// allowed than the grouping holds, the items are ahead by eight. Every byte taken (of the batches read, of the groups made, and
    /// what an item is taken to make before it has) is given back once the result is let go of.
    /// </summary>
    [Theory]
    [InlineData(1L)]
    [InlineData(64L << 20)]
    public void TheBytesHeldAhead_BoundTheItemsBegun(long aheadBytes)
    {
        using Made made = new();
        // A group a row, 512 rows a batch: an item is a batch, its groups one lot, and that a batch of the result.
        MemoryBatchSource source = made.Of([.. Enumerable.Range(0, 40_000).Select(static i => R(i, i))], 512, s_byI);
        LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", PlanTests.Agg(AggKind.Len, null)), ("s", PlanTests.Agg(AggKind.Sum, Col("L")))], inOrder: false);
        GroupingWatch watch = new();
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(BlockRows: 512, Threads: 1, MorselRows: 512, BatchRows: 512, PassRows: 1, Group: true, GroupAhead: 8, AheadBytes: aheadBytes) { Watch = watch });
        Assert.Equal(1, query.Grouped);
        long given = 0, most = 0;
        using (IBatchStream stream = query.Execute())
        {
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                most = Math.Max(most, watch.Items - given / 512);
                given += batch.Length;
                batch.Dispose();
            }
        }
        Assert.Equal(40_000, given);
        Assert.True(watch.Items >= 78, $"{watch.Items} items");
        // (The groups given are behind the items read by the groups of a batch of the result or two.)
        if (aheadBytes == 1) Assert.InRange(most, 1, 3);
        else Assert.InRange(most, 6, 11);
        Assert.True(watch.Bytes!.Peak > 512 * 12, $"{watch.Bytes.Peak} bytes held at the most");
        Assert.Equal(0, watch.Bytes.Held);
    }

    /// <summary>The items ahead are none or some: a number below none is refused, of a grouping's as of a merged join's, and so are no bytes to hold ahead.</summary>
    [Fact]
    public void ItemsAhead_AreNotFewerThanNone()
    {
        using Made made = new();
        MemoryBatchSource source = made.Of([R(1)], 1, s_byI);
        LogicalPlan plan = PlanTests.GroupBy(Scan(0), [("I", Col("I"))], [("n", PlanTests.Agg(AggKind.Len, null))], inOrder: false);
        Assert.Throws<ArgumentOutOfRangeException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(GroupAhead: -1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(MergeAhead: -1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(AheadBytes: 0)));
    }

    /// <summary>
    /// What the threads of the input's own stream hold ahead of the grouping is counted, in a count of the input's own, and bounded by
    /// it: a quarter of the bytes the grouping may hold ahead. The input is behind a filter (a bare table is handed on as it is),
    /// eight threads, a morsel of 64 rows whose piece holds 768 bytes (a number and its key). With more allowed than there is, eight
    /// morsels are ahead; with 8 KB (2 KB for the input) one is begun only while fewer than three wait; with a byte, only the one the
    /// reader waits for. The groups are the same, and nothing stays counted, read to the end or let go of after a batch.
    /// </summary>
    [Theory]
    [InlineData(64L << 20)]
    [InlineData(8L << 10)]
    [InlineData(1L)]
    public void WhatTheInputsThreadsHoldAhead_IsCountedAndBoundedByItsShare(long aheadBytes)
    {
        using Made made = new();
        MemoryBatchSource source = made.Of([.. Enumerable.Range(0, 20_000).Select(static i => R(i / 4, i))], 512, s_byI);
        LogicalPlan kept = LogicalPlan.NewFilter(Scan(0), ScalarExpr.NewBinary(BinaryOp.GtEq, Col("L"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(0))));
        LogicalPlan plan = PlanTests.GroupBy(kept, [("I", Col("I"))], [("n", PlanTests.Agg(AggKind.Len, null)), ("s", PlanTests.Agg(AggKind.Sum, Col("L")))], inOrder: true);
        GroupingWatch watch = new();
        EngineOptions options = new(BlockRows: 64, Threads: 8, MorselRows: 64, BatchRows: 100, PassRows: 1, Group: true, GroupRows: 16, AheadBytes: aheadBytes);
        Assert.Equal([.. Enumerable.Range(0, 5000).Select(static g => $"{g}|4|{16 * g + 6}")], Exact(plan, source, options with { Watch = watch }));
        const long piece = 64 * 12;
        ByteBudget input = watch.Input!;
        Assert.Equal(Math.Max(1, aheadBytes / 4), input.Max);
        Assert.Equal((0, 0), (input.Held, watch.Bytes!.Held));
        // (The first morsel of all is begun before a piece's bytes are known, and counted once it is made.)
        if (aheadBytes == 64L << 20) Assert.InRange(input.Peak, 5 * piece, 9 * piece);
        else if (aheadBytes == 8L << 10) Assert.InRange(input.Peak, 2 * piece, input.Max + 2 * piece);
        else Assert.InRange(input.Peak, piece, 2 * piece);
        GroupingWatch stopped = new();
        using (IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options with { Watch = stopped }).Execute())
        {
            using RecordBatch? first = stream.ReadNextRecordBatch();
            Assert.NotNull(first);
        }
        Assert.Equal((0, 0), (stopped.Input!.Held, stopped.Bytes!.Held));
        Assert.True(stopped.Input.Peak > 0, "nothing of the input was counted");
    }
}
