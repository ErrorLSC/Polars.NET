using System.Collections.Concurrent;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Ordering;

namespace Inazuma.Tests;

// The items of a merged join: a left batch with the right batches its rows can have a match in, paired by any thread.
public partial class MergeJoinTests
{
    /// <summary>Batches as the tables give them (none put together), 64 rows a block and a morsel.</summary>
    private static EngineOptions Items(int threads, int ahead, MergingWatch watch, long aheadBytes = 64 << 20, int runPairs = 16384) =>
        new(BlockRows: 64, Threads: threads, MorselRows: 64, BatchRows: 100, PassRows: 1, MergeAhead: ahead, AheadBytes: aheadBytes, RunPairs: runPairs) { Merging = watch };

    /// <summary>
    /// The bytes a thread may hold ahead in the shape `long`: more than two batches of 64 right rows hold (a number and its key, 768
    /// bytes a batch: a side gives the columns that are read and no other), fewer than the three its long key fills with those above them.
    /// </summary>
    private const long LongShare = 2 << 10;

    /// <summary>Two rows of each number on the left, one on the right: 512 rows a batch.</summary>
    private static (MemoryBatchSource Left, MemoryBatchSource Right) ForeignKey(Made made, int keys) => (
        made.Of([.. Enumerable.Range(0, 2 * keys).Select(static i => R(i / 2, i))], 512, s_byI), made.Of([.. Enumerable.Range(0, keys).Select(static i => R(i, i))], 512, s_byI));

    /// <summary>
    /// The shapes a left batch and its right batches take, each joined every way, by one thread that is given items ahead and by
    /// several: the rows are the hashed join's in their order, and the counters say which way the pairs were made, the same on one
    /// thread as on five (the reading thread decides, by the rows alone).
    /// <list type="bullet">
    /// <item>fk: two left rows a key, one right row: items alone, none gone on with, none left to the reading thread.</item>
    /// <item>unique: a left row a key, four right rows: each left batch with four right batches and more; items alone.</item>
    /// <item>many: forty rows a key on both sides, the keys over the ends of batches: an item makes more pairs than it has rows, and
    /// is gone on with as its pairs are read.</item>
    /// <item>long: a key of 300 right rows among keys of one: its rows fill right batches whole, and the left batches that meet them
    /// are the reading thread's; items before and after.</item>
    /// <item>sparse: a left row for every 16th right key, and hardly a byte to hold ahead: the right batches of a left batch hold
    /// more, and the reading thread pairs alone, time and again.</item>
    /// <item>wide: the rows of `many`, and hardly a byte to hold ahead: the reading thread pairs alone, with rows of one key copied together
    /// at hand at the end of a left batch (it goes on alone then, and loses none of them).</item>
    /// <item>back: three left rows of every other number in batches of two, two right rows of it and one of the next in batches of
    /// three, and hardly a byte: a left batch that needs two right batches is the reading thread's, which ends it in the middle of a
    /// key, standing at the first right row of that key; the next left batch, an item, has its right rows from that row on.</item>
    /// <item>runs: the rows of `many`, and the rows of one key handed on as left rows by right rows from 256 pairs on (seven left rows
    /// of a key by its forty right ones), their pairs not written: an item is not gone on with for them, however many they are.</item>
    /// <item>nulls: a tail of null keys on both sides, behind keys of two and one rows.</item>
    /// <item>gaps: every other key on each side missing, some of the left's past the last right row.</item>
    /// </list>
    /// </summary>
    [Theory]
    [InlineData("fk")]
    [InlineData("unique")]
    [InlineData("many")]
    [InlineData("long")]
    [InlineData("sparse")]
    [InlineData("wide")]
    [InlineData("back")]
    [InlineData("runs")]
    [InlineData("nulls")]
    [InlineData("gaps")]
    public void ALeftBatchAndItsRightBatches_ArePairedAsAnItem_OrByTheReadingThread(string shape)
    {
        using Made made = new();
        Row[] Of(int rows, Func<int, int?> key) => [.. Enumerable.Range(0, rows).Select(i => R(key(i), i, $"t{i % 7}", s: (short)(i % 5)))];
        var (leftRows, rightRows, leftBatch, rightBatch) = shape switch
        {
            "fk" => (Of(4000, static i => i / 2), Of(2000, static i => i), 96, 80),
            "unique" => (Of(1000, static i => i), Of(4000, static i => i / 4), 96, 80),
            "many" or "wide" or "runs" => (Of(600, static i => i / 40), Of(600, static i => i / 40), 64, 72),
            "back" => (Of(300, static i => i / 3 * 2), Of(300, static i => i / 3 * 2 + (i % 3 == 2 ? 1 : 0)), 2, 3),
            "long" => (Of(1500, static i => i / 2), Of(1300, static i => i < 400 ? i : i < 700 ? 400 : i - 299), 96, 64),
            "sparse" => (Of(250, static i => i * 16), Of(4000, static i => i), 50, 80),
            "nulls" => (Of(500, static i => i < 360 ? i / 2 : null), Of(330, static i => i < 180 ? i : null), 96, 80),
            _ => (Of(2000, static i => i / 2 * 4), Of(700, static i => i * 4 + 2 * (i % 2)), 96, 80),
        };
        MemoryBatchSource left = made.Of(leftRows, leftBatch, s_byI), right = made.Of(rightRows, rightBatch, s_byI);
        // Hardly a byte for `sparse`; for `long` what the batches of a short key hold, and not those of the long one.
        long bytes = shape switch { "sparse" or "wide" => 64, "back" => 1, "long" => LongShare, _ => 64 << 20 };
        int runPairs = shape == "runs" ? 256 : 16384;
        foreach (JoinKind kind in s_kinds)
        {
            foreach (bool nullsEqual in (bool[])[false, true])
            {
                LogicalPlan plan = Project(Join(Scan(0), Scan(1), ["I"], kind, nullsEqual), [.. ((string[])["I", "L", "T", .. kind.IsInner || kind.IsLeft ? (string[])["L_r"] : []]).Select(static c => (c, Col(c)))]);
                MergingWatch one = new(), five = new(), two = new(), none = new();
                List<string> rows = Same(plan, [left, right], 1, Items(1, 4, one, bytes, runPairs));
                Assert.Equal(rows, Same(plan, [left, right], 1, Items(5, 0, five, bytes, runPairs)));
                Assert.Equal(rows, Same(plan, [left, right], 1, Items(2, 3, two, bytes, runPairs)));
                Assert.Equal(rows, Same(plan, [left, right], 1, Items(1, 0, none, bytes, runPairs)));
                string where = $"{shape}, {kind}, nulls equal {nullsEqual}: {one.Items} items, {one.Alone} times alone, {one.Continued} gone on with, {one.Runs} runs not written";
                // Only where it is asked for from few pairs on is a key's rows handed on unwritten; and whoever pairs, the same of them.
                if (shape != "runs") Assert.True((one.Runs, five.Runs, two.Runs, none.Runs) == (0, 0, 0, 0), where);
                // No items at all with one thread that is given none ahead.
                Assert.Equal((0, 0, 0), (none.Items, none.Alone, none.Continued));
                // The reading thread decides by the rows, whoever pairs: the threads change nothing of it (the bytes held do: not here, but for `sparse`).
                if (shape is not ("sparse" or "long" or "wide" or "back")) Assert.True((one.Items, one.Alone, one.Continued) == (five.Items, five.Alone, five.Continued), $"{where}; five threads: {five.Items}, {five.Alone}, {five.Continued}");
                bool pairs = kind.IsInner || kind.IsLeft;
                switch (shape)
                {
                    case "fk" or "unique" or "gaps":
                        Assert.True(one.Items >= (shape == "gaps" ? 8 : 10) && one.Alone == 0 && one.Continued == 0, where);
                        break;
                    case "many":
                        // Semi and anti joins make a pair a left row at most.
                        Assert.True(one.Items >= 5 && one.Alone == 0 && (pairs ? one.Continued >= 3 : one.Continued == 0), where);
                        break;
                    case "runs":
                        // Fifteen keys; one whose left rows end a batch with fewer than seven of them has those written. (Semi and anti
                        // joins pair no rows.) Without the pairs of whole keys an item writes fewer pairs than it has rows.
                        Assert.True(pairs ? one.Runs >= 15 && one.Runs == five.Runs && one.Runs == two.Runs && none.Runs >= 15 && one.Continued == 0 : (one.Runs, five.Runs, none.Runs) == (0, 0, 0),
                            $"{where}; five threads: {five.Runs} runs, two: {two.Runs}, one without items: {none.Runs}");
                        Assert.True(one.Items >= 5 && one.Alone == 0, where);
                        break;
                    case "long":
                        // (Semi and anti joins copy no rows of a key: one right row of it decides.)
                        Assert.True(one.Items >= 8 && five.Items >= 8 && (pairs ? one.Alone >= 1 && five.Alone >= 1 : five.Alone == 0), $"{where}; five threads: {five.Items}, {five.Alone}");
                        // A thread's share is what counts, and the batch above the whole ones with them: with 16 KB for five threads the
                        // three batches the long key fills (768 bytes each) are within a share, and with the three above them beyond it.
                        MergingWatch shared = new();
                        Assert.Equal(rows, Same(plan, [left, right], 1, Items(5, 0, shared, 16 << 10)));
                        Assert.True(pairs ? shared.Alone == 1 : shared.Alone == 0, $"{where}; 16 KB for five threads: {shared.Alone} times alone");
                        break;
                    case "sparse" or "wide":
                        Assert.True(one.Alone >= 2 && five.Alone >= 2, where);
                        break;
                    case "back":
                        Assert.True(one.Alone >= 20 && one.Items >= 20 && five.Alone >= 20 && five.Items >= 20, $"{where}; five threads: {five.Items}, {five.Alone}");
                        break;
                    case "nulls":
                        Assert.True(one.Items >= 3, where);
                        break;
                }
            }
        }
    }

    /// <summary>
    /// The bytes held ahead are counted and looked at: with few of them allowed (a byte: no second right batch is held for a left one;
    /// 40 KB: what an item and a half hold), one thread that is given eight items ahead begins an item only when room was made for it
    /// (at no time are more than five items' rows ahead of the rows given), and what is held stays below what is allowed and an item
    /// or two; with more allowed than the join holds, the items are ahead by eight. Every byte taken is given back once the result
    /// is let go of.
    /// </summary>
    [Theory]
    [InlineData(1L)]
    [InlineData(40L << 10)]
    [InlineData(64L << 20)]
    public void TheBytesHeldAhead_BoundTheItemsBegun(long aheadBytes)
    {
        using Made made = new();
        var (left, right) = ForeignKey(made, 20_000);
        MergingWatch watch = new();
        CompiledQuery query = CompiledQuery.Create(Project(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), ("I", Col("I")), ("L", Col("L")), ("L_r", Col("L_r"))), [SourceBinding.NewTable(left), SourceBinding.NewTable(right)],
            new(BlockRows: 512, Threads: 1, MorselRows: 512, BatchRows: 512, PassRows: 1, Merge: true, MergeAhead: 8, AheadBytes: aheadBytes) { Merging = watch });
        long given = 0, most = 0;
        using (IBatchStream stream = query.Execute())
        {
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                // An item is a left batch of 512 rows, each with its one match.
                most = Math.Max(most, watch.Items - given / 512);
                given += batch.Length;
                batch.Dispose();
            }
        }
        Assert.Equal(40_000, given);
        // (The rows given are behind the items read by the rows of a batch of the result or two.)
        if (aheadBytes < 64 << 20) Assert.InRange(most, 1, aheadBytes == 1 ? 3 : 5);
        else Assert.InRange(most, 6, 11);
        // With a byte allowed every other left batch is the reading thread's (its second right batch is one too many); with 40 KB none is.
        Assert.True(aheadBytes == 1 ? watch.Alone >= 30 : watch.Alone == 0, $"{watch.Alone} times alone");
        // A left batch (4 and 8 bytes a row), the two right batches it may meet and its pairs: what one item holds.
        const long item = 3 * 512 * 12 + 2 * 512 * 8;
        Assert.InRange(watch.Bytes!.Peak, item / 2, aheadBytes == 1 ? 3 * item : aheadBytes == 40 << 10 ? aheadBytes + 2 * item : 16 * item);
        Assert.Equal(0, watch.Bytes.Held);
    }

    /// <summary>
    /// Rows of one key handed on as left rows by right rows hold their two batches until they are let go of, read or not: a reader
    /// that wants ten rows of them and stops leaves nothing counted (their batches are freed), with items and without.
    /// </summary>
    [Theory]
    [InlineData(5, 0)]
    [InlineData(1, 3)]
    [InlineData(1, 0)]
    public void RowsOfOneKeyNotWritten_AreLetGoOfWhenTheReaderStops(int threads, int ahead)
    {
        using Made made = new();
        Row[] rows = [.. Enumerable.Range(0, 600).Select(static i => R(i / 40, i))];
        MemoryBatchSource left = made.Of(rows, 64, s_byI), right = made.Of(rows, 72, s_byI);
        foreach (JoinKind kind in (JoinKind[])[JoinKind.Inner, JoinKind.Left])
        {
            MergingWatch watch = new();
            LogicalPlan plan = LogicalPlan.NewLimit(Project(Join(Scan(0), Scan(1), ["I"], kind), ("L", Col("L")), ("L_r", Col("L_r"))), 0, 50);
            List<string> got = Rows(plan, [left, right], Items(threads, ahead, watch, runPairs: 256) with { Merge = true }, 1, [0, 1]);
            // The first left row with the forty right rows of its key, then the second with its first ten.
            Assert.Equal([.. Enumerable.Range(0, 50).Select(static i => $"{i / 40}|{i % 40}")], got);
            Assert.True(watch.Runs >= 1, $"{kind}: {watch.Runs} runs not written");
            if (watch.Bytes is { } held) Assert.Equal(0, held.Held);
        }
    }

    /// <summary>
    /// Left rows of a key handed on with its right rows are as many as make about 2^30 rows at a time, and one where the right rows
    /// alone are more: rows are numbered by an int, and one left row by the rows of any batch is within it.
    /// </summary>
    [Theory]
    [InlineData(3, 10, 3)]
    [InlineData(5000, 3000, 5000)]
    [InlineData(5, 1 << 29, 2)]
    [InlineData(5, (1 << 30) + 1, 1)]
    [InlineData(5, int.MaxValue, 1)]
    [InlineData(int.MaxValue, 16, 1 << 26)]
    public void LeftRowsHandedOnWithTheRightRowsOfTheirKey_AreNumberedWithinAnInt(int leftRows, int run, int expected)
    {
        int taken = MergedRows.LeftRowsTaken(leftRows, run);
        Assert.Equal(expected, taken);
        Assert.InRange((long)taken * run, 1, int.MaxValue);
    }

    /// <summary>
    /// What the threads of a side's own stream hold ahead of the merge is counted, in a count of the side's own, and bounded by it: a
    /// quarter of the bytes the merge may hold ahead. Each side is behind a filter here (a bare table is handed on as it is, and
    /// nothing of it is ahead), eight threads, a morsel of 64 rows whose piece holds 768 bytes (a number and its key). With more
    /// allowed than there is, eight morsels are ahead; with 8 KB (2 KB a side) a morsel is begun only while fewer than three wait;
    /// with a byte, only the one the reader waits for. The rows are the same, and nothing stays counted: whether the join is read to
    /// its end, or let go of after a batch.
    /// </summary>
    [Theory]
    [InlineData(64L << 20)]
    [InlineData(8L << 10)]
    [InlineData(1L)]
    public void WhatASidesThreadsHoldAhead_IsCountedAndBoundedByItsShare(long aheadBytes)
    {
        using Made made = new();
        var (left, right) = ForeignKey(made, 20_000);
        static LogicalPlan Kept(int slot) => LogicalPlan.NewFilter(Scan(slot), ScalarExpr.NewBinary(BinaryOp.GtEq, Col("L"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(0))));
        LogicalPlan plan = Project(Join(Kept(0), Kept(1), ["I"], JoinKind.Inner), ("I", Col("I")), ("L", Col("L")), ("L_r", Col("L_r")));
        MergingWatch watch = new();
        List<string> rows = Same(plan, [left, right], 1, Items(8, 0, watch, aheadBytes));
        Assert.Equal(40_000, rows.Count);
        const long piece = 64 * 12;
        ByteBudget[] sides = [watch.Left!, watch.Right!];
        foreach (ByteBudget side in sides)
        {
            Assert.Equal(Math.Max(1, aheadBytes / 4), side.Max);
            Assert.Equal(0, side.Held);
            // (The first morsel of all is begun before a piece's bytes are known, and counted once it is made.)
            if (aheadBytes == 64L << 20) Assert.InRange(side.Peak, 5 * piece, 9 * piece);
            else if (aheadBytes == 8L << 10) Assert.InRange(side.Peak, 2 * piece, side.Max + 2 * piece);
            else Assert.InRange(side.Peak, piece, 2 * piece);
        }
        Assert.Equal(0, watch.Bytes!.Held);
        // Let go of after a batch: what the sides' threads made and no one read is given back as it is freed.
        MergingWatch stopped = new();
        using (IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], Items(8, 0, stopped, aheadBytes) with { Merge = true }).Execute())
        {
            using RecordBatch? first = stream.ReadNextRecordBatch();
            Assert.NotNull(first);
        }
        Assert.Equal((0, 0, 0), (stopped.Left!.Held, stopped.Right!.Held, stopped.Bytes!.Held));
        Assert.True(stopped.Left.Peak > 0 && stopped.Right.Peak > 0, "nothing of the sides was counted");
    }

    /// <summary>
    /// Keys in memory that is not the pool's (arrays of another library, here managed arrays) are read by the addresses of their
    /// buffers as well, held in place for as long as the batch is held: a string view key and a number, a table handed on to the
    /// merge as it is. The rows are the hashed join's.
    /// </summary>
    [Theory]
    [InlineData(1, 0)]
    [InlineData(4, 0)]
    public void KeysInMemoryOfAnother_AreReadByAddressToo(int threads, int ahead)
    {
        using Made made = new();
        Row[] Of(int rows, int each) => [.. Enumerable.Range(0, rows).Select(i => R(i, i / each, $"a key longer than a view holds, {i / each / 3:D5}"))];
        (string, SortKey)[] byTL = [("T", new SortKey()), ("L", new SortKey())];
        List<RecordBatch> managed = [];
        try
        {
            MemoryBatchSource Managed(Row[] rows, int batchRows)
            {
                int first = managed.Count;
                foreach (Row[] some in rows.Chunk(batchRows))
                {
                    using Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Row> builder = new();
                    builder.AppendRange(some);
                    using RecordBatch batch = builder.ExportBatch();
                    managed.Add(new(batch.Schema, [.. Enumerable.Range(0, batch.ColumnCount).Select(c =>
                    {
                        ArrayData data = batch.Column(c).Data;
                        return ArrowArrayFactory.BuildArray(new ArrayData(data.DataType, data.Length, data.NullCount, data.Offset, [.. data.Buffers.Select(static b => b.IsEmpty ? ArrowBuffer.Empty : new ArrowBuffer(b.Span.ToArray()))]));
                    })], batch.Length));
                }
                return new("rows", managed[first].Schema, managed[first..], byTL, DeclaredOrder.Check);
            }
            MemoryBatchSource left = Managed(Of(900, 2), 96), right = Managed(Of(400, 1), 80);
            foreach (JoinKind kind in s_kinds)
            {
                MergingWatch watch = new();
                LogicalPlan plan = Project(Join(Scan(0), Scan(1), ["T", "L"], kind), [.. ((string[])["I", "T", .. kind.IsInner || kind.IsLeft ? (string[])["I_r"] : []]).Select(static c => (c, Col(c)))]);
                List<string> rows = Same(plan, [left, right], 1, Items(threads, ahead, watch));
                Assert.Equal(kind.IsInner || kind.IsSemi ? 800 : kind.IsLeft ? 900 : 100, rows.Count);
                Assert.Equal(0, watch.ThroughArrays);
            }
        }
        finally
        {
            foreach (RecordBatch batch in managed) batch.Dispose();
        }
    }

    /// <summary>
    /// Rows of one key that go on to the end of the right side are copied together by the reading thread, which pairs the left batch that
    /// meets them alone (hardly a byte may be held ahead here); once a left row of another key has come, no such rows are at hand, and
    /// the left batches that follow are items again, each row of theirs without a match.
    /// </summary>
    [Theory]
    [InlineData(4, 0)]
    [InlineData(1, 3)]
    public void AfterRowsOfOneKeyThatEndTheRightSide_ItemsBeginAgain(int threads, int ahead)
    {
        using Made made = new();
        MemoryBatchSource left = made.Of([[R(7, 0)], .. Enumerable.Range(0, 10).Select(static b => (Row[])[R(8 + 2 * b, 1 + 2 * b), R(9 + 2 * b, 2 + 2 * b)])], s_byI);
        MemoryBatchSource right = made.Of([[R(1, 100), R(7, 101)], [R(7, 102), R(7, 103)]], s_byI);
        foreach (JoinKind kind in (JoinKind[])[JoinKind.Left, JoinKind.Anti])
        {
            MergingWatch watch = new();
            List<string> rows = Same(Project(Join(Scan(0), Scan(1), ["I"], kind), ("L", Col("L"))), [left, right], 1, Items(threads, ahead, watch, aheadBytes: 1));
            Assert.Equal(kind.IsLeft ? 23 : 20, rows.Count);
            Assert.True(watch.Alone == 1 && watch.Items >= 8, $"{kind}: {watch.Items} items, {watch.Alone} times alone");
        }
    }

    /// <summary>
    /// The threads of the query pair the items: with five, an item begun after the first few waits until a second thread has begun
    /// one (the reading thread pairs the item it waits for itself, where no other has begun it: no thread waits for the pool, so the
    /// pool is given the time to come). With one thread that is given items, it pairs them all itself.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(1)]
    public void TheThreadsOfTheQuery_PairTheItems(int threads)
    {
        using Made made = new();
        var (left, right) = ForeignKey(made, 20_000);
        ConcurrentDictionary<int, int> ran = new();
        int begun = 0;
        MergingWatch watch = new()
        {
            Item = () =>
            {
                ran.AddOrUpdate(Environment.CurrentManagedThreadId, 1, static (_, n) => n + 1);
                if (threads == 1 || Interlocked.Increment(ref begun) <= 4) return;
                SpinWait.SpinUntil(() => ran.Count > 1, TimeSpan.FromSeconds(20));
            },
        };
        LogicalPlan plan = Project(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), ("n", Len), ("s", PlanTests.Agg(AggKind.Sum, Col("L_r"))));
        List<string> rows = Rows(plan, [left, right], new(BlockRows: 256, MorselRows: 512, BatchRows: 512, Threads: threads, Merge: true, MergeAhead: 4) { Merging = watch }, 1, [0, 1]);
        Assert.Equal([$"40000|{2 * Enumerable.Range(0, 20_000).Sum(static i => (long)i)}"], rows);
        Assert.True(watch.Items >= 70 && watch.Alone == 0 && watch.Continued == 0, $"{watch.Items} items, {watch.Alone} times alone, {watch.Continued} gone on with");
        Assert.Equal(watch.Items, ran.Values.Sum());
        if (threads == 1) Assert.Equal([Environment.CurrentManagedThreadId], ran.Keys);
        else Assert.True(ran.Count > 1, $"one thread alone paired the items: {string.Join(", ", ran)}");
    }

    /// <summary>
    /// A reader that wants a few rows has few items made for it: they are begun one, then two, then four at a time, as their pairs
    /// are taken, and of a side no more is read than they need.
    /// </summary>
    [Theory]
    [InlineData(5, 0)]
    [InlineData(1, 8)]
    public void AFewRowsOfAMergedJoin_AreAFewItems(int threads, int ahead)
    {
        using Made made = new();
        var (left, right) = ForeignKey(made, 20_000);
        MergingWatch watch = new();
        LogicalPlan plan = LogicalPlan.NewLimit(Project(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), ("I", Col("I")), ("L", Col("L"))), 0, 10);
        List<string> rows = Rows(plan, [left, right], new(BlockRows: 256, MorselRows: 512, BatchRows: 512, Threads: threads, Merge: true, MergeAhead: ahead) { Merging = watch }, 1, [0, 1]);
        Assert.Equal([.. Enumerable.Range(0, 10).Select(static i => $"{i / 2}|{i}")], rows);
        // 79 left batches there are.
        Assert.InRange(watch.Items, 1, 3);
    }

    /// <summary>
    /// Tables trusted to come in an order they do not come in, merged by items: where their end rows tell wrong and a first right row
    /// is searched for among rows not in order, the join still ends, gives no more rows than every pair of rows there is, and every
    /// left row of a left join; whatever the bytes that may be held ahead.
    /// </summary>
    [Theory]
    [InlineData(1, 4, 64 << 20, 16384)]
    [InlineData(5, 0, 64 << 20, 16)]
    [InlineData(5, 0, 1, 16)]
    [InlineData(2, 3, 300, 16384)]
    public void TablesTrustedWrongly_EndTheJoinMadeOfItems(int threads, int ahead, long aheadBytes, int runPairs)
    {
        using Made made = new();
        long items = 0, runs = 0;
        for (int seed = 0; seed < 12; seed++)
        {
            Random random = new(56000000 + seed);
            Row[] Shuffled(int rows) => [.. Enumerable.Range(0, rows).Select(i => R(random.Next(5) == 0 ? null : random.Next(40), i))];
            // In order but for some rows, or in none.
            Row[] Nearly(int rows) => [.. Enumerable.Range(0, rows).Select(i => R(random.Next(20) == 0 ? random.Next(rows / 2) : i / 2, i))];
            // Keys of thirty rows, some rows of other keys among them: where rows of one key are handed on unwritten, the look ahead that
            // says there may be enough of them is wrong at times.
            Row[] Hot(int rows) => [.. Enumerable.Range(0, rows).Select(i => R(random.Next(20) == 0 ? random.Next(rows / 30) : i / 30, i))];
            bool near = seed % 2 == 0, hot = seed % 3 == 2;
            MemoryBatchSource left = made.Of(hot ? Hot(600) : near ? Nearly(600) : Shuffled(600), 1 + seed % 7 * 9, s_byI, DeclaredOrder.Trust),
                right = made.Of(hot ? Hot(400) : near ? Nearly(400) : Shuffled(400), 1 + seed % 5 * 11, s_byI, DeclaredOrder.Trust);
            foreach (JoinKind kind in s_kinds)
            {
                MergingWatch watch = new();
                List<string> rows = Rows(Project(Join(Scan(0), Scan(1), ["I"], kind, nullsEqual: seed % 3 == 0), ("L", Col("L"))), [left, right], Items(threads, ahead, watch, aheadBytes, runPairs) with { Merge = true }, 1, [0, 1]);
                Assert.InRange(rows.Count, 0, AtMost(kind, 600, 400));
                runs += watch.Runs;
                if (kind.IsLeft) Assert.Equal(600, rows.Distinct().Count());
                else if (!kind.IsInner) Assert.Equal(rows.Count, rows.Distinct().Count());
                items += watch.Items;
            }
        }
        Assert.True(items > 100, $"{items} items");
        // (With a byte to hold ahead most left batches are the reading thread's, and fewer keys are whole in a window.)
        Assert.True(runPairs == 16 ? runs >= 5 : runs == 0, $"{runs} runs of one key not written");
    }
}
