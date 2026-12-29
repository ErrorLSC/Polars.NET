using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Data.Building;
using Microsoft.FSharp.Collections;
using static Inazuma.Tests.MergeJoinTests;

namespace Inazuma.Tests;

/// <summary>
/// A merged join as it runs: the threads behind it, and what is left of it when its reader stops, cancels, or a side fails. Told by
/// what the whole process holds and by the threads of its pool: no other test runs beside these.
/// </summary>
[Collection(nameof(MemoryTests))]
public sealed class MergeJoinRunTests
{
    /// <summary>A table whose reads are seen before they are done: to fail one, or to cancel in one. It says what its table says.</summary>
    private sealed class Hooked(IBatchSource rows, Action<int, CancellationToken>? beforeRead = null) : IBatchSource, ISourceOrdering
    {
        public int Opened, Closed;
        public string Name => rows.Name;
        public LogicalSchema Schema => rows.Schema;
        public FSharpList<ColumnOrder> RowOrder => ((ISourceOrdering)rows).RowOrder;
        public bool ChecksOrder => rows.ChecksOrder;
        public IBatchStream Open(IReadOnlyList<int> columns) => new Stream(this, rows.Open(columns), beforeRead);
        public IBatchStream Open(SourceRead read) => new Stream(this, rows.Open(read), beforeRead);

        private sealed class Stream : IBatchStream
        {
            private readonly Hooked _owner;
            private readonly IBatchStream _inner;
            private readonly Action<int, CancellationToken>? _beforeRead;
            private int _reads;

            public Stream(Hooked owner, IBatchStream inner, Action<int, CancellationToken>? beforeRead)
            {
                (_owner, _inner, _beforeRead) = (owner, inner, beforeRead);
                Interlocked.Increment(ref owner.Opened);
            }

            public Schema Schema => _inner.Schema;

            public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
            {
                await Task.Yield();
                return ReadNextRecordBatch(cancellationToken);
            }

            public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
            {
                _beforeRead?.Invoke(++_reads, cancellationToken);
                return _inner.ReadNextRecordBatch(cancellationToken);
            }

            public void Dispose()
            {
                Interlocked.Increment(ref _owner.Closed);
                _inner.Dispose();
            }
        }
    }

    /// <summary>Two rows of each number on the left, one on the right, with a string too long for a view: 512 rows a batch.</summary>
    private static (MemoryBatchSource Left, MemoryBatchSource Right) Sides(Made made, int keys) => (
        made.Of([.. Enumerable.Range(0, 2 * keys).Select(static i => R(i / 2, i, $"a text of the left row {i}, long", s: (short)(i % 100)))], 512, s_byI),
        made.Of([.. Enumerable.Range(0, keys).Select(static i => R(i, i, $"a text of the right row {i}, long"))], 512, s_byI));

    private static readonly EngineOptions s_merging = new(BlockRows: 256, MorselRows: 1024, BatchRows: 700, Merge: true);

    /// <summary>
    /// <see cref="s_merging"/> with so many threads; a negative number: with one thread that is given as many items ahead (no other
    /// thread begins one: each is paired when its pairs are taken, or when the join is let go of with items not begun).
    /// </summary>
    private static EngineOptions Merging(int threads) => threads > 0 ? s_merging with { Threads = threads } : s_merging with { Threads = 1, MergeAhead = -threads };

    /// <summary>The rows of a table through a filter the table does not apply itself: the side then has steps, and threads, of its own.</summary>
    private static LogicalPlan Side(int slot, bool filtered) => filtered ? LogicalPlan.NewFilter(Scan(slot), ScalarExpr.NewUnary(UnaryOp.IsNotNull, Col("L"))) : Scan(slot);

    private static RecordBatch? Read(IBatchStream stream, bool async, CancellationToken cancellationToken = default) =>
        async ? stream.ReadNextRecordBatchAsync(cancellationToken).AsTask().GetAwaiter().GetResult() : stream.ReadNextRecordBatch(cancellationToken);

    private static IEnumerable<string> Lines(RecordBatch batch) =>
        Enumerable.Range(0, batch.Length).Select(i => string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(c => Tables.Value(batch.Column(c), i) ?? "~")));

    /// <summary>
    /// Whatever a merged join holds when its reader stops after a few batches (the batches of both sides at hand, pairs made and not
    /// taken, what each side read ahead), nothing stays allocated, and each side's table is closed: without a collection.
    /// </summary>
    [Theory]
    [InlineData(1, false, false)]
    [InlineData(5, false, false)]
    [InlineData(1, true, true)]
    [InlineData(5, true, false)]
    [InlineData(5, false, true)]
    [InlineData(5, true, true)]
    [InlineData(-4, false, false)]
    [InlineData(-4, true, true)]
    public void AMergedJoinLeftEarly_LeavesNothing(int threads, bool async, bool filtered)
    {
        long before = NativeMemoryOwner.Live;
        using (Made made = new())
        {
            var (left, right) = Sides(made, 10_000);
            Hooked[] sources = [new(left), new(right)];
            foreach (JoinKind kind in (JoinKind[])[JoinKind.Inner, JoinKind.Left, JoinKind.Semi])
            {
                for (int taken = 0; taken < 5; taken++)
                {
                    CompiledQuery query = CompiledQuery.Create(Join(Side(0, filtered), Side(1, filtered), ["I"], kind), [.. sources.Select(SourceBinding.NewTable)], Merging(threads));
                    Assert.Equal(1, query.Merged);
                    using IBatchStream stream = query.Execute();
                    for (int t = 0; t < taken; t++) Read(stream, async)!.Dispose();
                }
            }
            Assert.All(sources, static s => Assert.Equal((s.Opened, true), (s.Closed, s.Opened >= 12)));
        }
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>
    /// A read cancelled ends the join, whether the token is cancelled when the read starts or while a side reads its table: that read
    /// fails as cancelled and so does every later one, and nothing stays allocated.
    /// </summary>
    [Theory]
    [InlineData(1, false, 0)]
    [InlineData(5, false, 0)]
    [InlineData(5, true, 0)]
    [InlineData(1, false, 1)]
    [InlineData(5, false, 1)]
    [InlineData(5, true, 1)]
    [InlineData(1, true, 2)]
    [InlineData(5, false, 2)]
    [InlineData(5, true, 2)]
    [InlineData(-4, false, 0)]
    [InlineData(-4, true, 1)]
    [InlineData(-4, false, 2)]
    public void AMergedJoinCancelled_EndsAndLeavesNothing(int threads, bool async, int cancelsIn)
    {
        long before = NativeMemoryOwner.Live;
        using (Made made = new())
        {
            var (left, right) = Sides(made, 10_000);
            foreach (bool filtered in (bool[])[false, true])
            {
                using CancellationTokenSource cancelled = new();
                // In the tenth read of a side's table: batches before it were paired, and some of their rows given.
                void Cancel(int read, CancellationToken token)
                {
                    if (read == 10) cancelled.Cancel();
                    token.ThrowIfCancellationRequested();
                }
                Hooked[] sources = [new(left, cancelsIn == 1 ? Cancel : null), new(right, cancelsIn == 2 ? Cancel : null)];
                CompiledQuery query = CompiledQuery.Create(Join(Side(0, filtered), Side(1, filtered), ["I"], JoinKind.Left), [.. sources.Select(SourceBinding.NewTable)], Merging(threads));
                Assert.Equal(1, query.Merged);
                using (IBatchStream stream = query.Execute())
                {
                    Read(stream, async, cancelled.Token)!.Dispose();
                    if (cancelsIn == 0) cancelled.Cancel();
                    Assert.ThrowsAny<OperationCanceledException>(() =>
                    {
                        while (Read(stream, async, cancelled.Token) is { } batch) batch.Dispose();
                    });
                    Assert.ThrowsAny<OperationCanceledException>(() => Read(stream, async));
                    Assert.ThrowsAny<OperationCanceledException>(() => Read(stream, !async));
                }
                Assert.All(sources, static s => Assert.Equal((1, 1), (s.Opened, s.Closed)));
            }
        }
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>
    /// A side whose table fails in a read fails the join: after rows paired of what the side gave before (the join's first ones, in their
    /// order), the table's failure comes as it is, every later read fails the same, and nothing stays allocated.
    /// <para>
    /// The table fails in its eighth read: seven batches were read, 3584 rows, which pair into as many rows of the join where the left
    /// fails and into twice as many where the right does (two left rows a key). They were paired, and are given but for those the
    /// failing read was at (a batch of the result not yet full, the last rows of the side at hand): half of them at the least, also
    /// where a side has a filter, whose stage gives the pieces its threads made of the batches read before it says the failure.
    /// </para>
    /// </summary>
    [Theory]
    [InlineData(1, false, false, false)]
    [InlineData(5, false, false, false)]
    [InlineData(1, true, true, true)]
    [InlineData(5, true, false, false)]
    [InlineData(5, false, true, false)]
    [InlineData(5, true, true, false)]
    [InlineData(5, false, false, true)]
    [InlineData(5, true, false, true)]
    [InlineData(5, false, true, true)]
    [InlineData(5, true, true, true)]
    [InlineData(-4, false, false, true)]
    [InlineData(-4, true, true, true)]
    public void ASideThatFails_FailsTheJoinAfterTheRowsBeforeIt(int threads, bool async, bool rightFails, bool keepsUnmatched)
    {
        long before = NativeMemoryOwner.Live;
        using (Made made = new())
        {
            var (left, right) = Sides(made, 10_000);
            foreach (bool filtered in (bool[])[false, true])
            {
                LogicalPlan plan = PlanTests.Project(Join(Side(0, filtered), Side(1, filtered), ["I"], keepsUnmatched ? JoinKind.Left : JoinKind.Inner), ("I", Col("I")), ("L", Col("L")), ("T", Col("T")), ("T_r", Col("T_r")));
                EngineOptions options = Merging(threads);
                List<string> all = [];
                using (IBatchStream whole = CompiledQuery.Create(plan, [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], options).Execute())
                {
                    while (Read(whole, async) is { } batch)
                    {
                        using (batch) all.AddRange(Lines(batch));
                    }
                }
                Assert.Equal(20_000, all.Count);

                // The eighth batch of the table: seven were read, 3584 rows of it.
                static void Fail(int read, CancellationToken token)
                {
                    if (read == 8) throw new IOException("the eighth read");
                }
                Hooked[] sources = [new(left, rightFails ? null : Fail), new(right, rightFails ? Fail : null)];
                List<string> given = [];
                using (IBatchStream stream = CompiledQuery.Create(plan, [.. sources.Select(SourceBinding.NewTable)], options).Execute())
                {
                    IOException failure = Assert.Throws<IOException>(() =>
                    {
                        while (Read(stream, async) is { } batch)
                        {
                            using (batch) given.AddRange(Lines(batch));
                        }
                    });
                    Assert.Equal("the eighth read", failure.Message);
                    Assert.Equal("the eighth read", Assert.Throws<IOException>(() => Read(stream, async)).Message);
                    Assert.Equal("the eighth read", Assert.Throws<IOException>(() => Read(stream, !async)).Message);
                }
                int least = (rightFails ? 2 : 1) * 7 * 512 / 2;
                Assert.True(given.Count >= least && given.Count < all.Count, $"{given.Count} rows before the failure, at least {least} expected");
                Assert.True(all.Take(given.Count).SequenceEqual(given), "the rows before the failure are not the join's first ones");
                Assert.All(sources, static s => Assert.Equal((1, 1), (s.Opened, s.Closed)));
            }
        }
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>
    /// A side that ends its read as cancelled, though no one cancelled the query, ends the join at once: the items begun before that
    /// read are not waited for, as they are for a failure (their rows come before it), for whoever cancels wants no more rows. The left
    /// table says so in its fourth read, of one thread that is given items ahead: the first left batch was read alone and paired, the
    /// second and the third together; the pairs of the third, an item not yet read, never come.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ASideThatEndsAsCancelled_EndsTheJoinBeforeTheItemsAhead(bool async)
    {
        long before = NativeMemoryOwner.Live;
        using (Made made = new())
        {
            var (left, right) = Sides(made, 10_000);
            Hooked[] sources = [new(left, static (read, _) =>
            {
                if (read == 4) throw new OperationCanceledException("the fourth read");
            }), new(right)];
            long given = 0;
            using (IBatchStream stream = CompiledQuery.Create(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), [.. sources.Select(SourceBinding.NewTable)], Merging(-4)).Execute())
            {
                Assert.Equal("the fourth read", Assert.Throws<OperationCanceledException>(() =>
                {
                    while (Read(stream, async) is { } batch)
                    {
                        using (batch) given += batch.Length;
                    }
                }).Message);
            }
            // Two left batches of 512 rows were paired and read, a row a pair: no row of the third.
            Assert.InRange(given, 1, 2 * 512);
            Assert.All(sources, static s => Assert.Equal((1, 1), (s.Opened, s.Closed)));
        }
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>
    /// Pairs made before the right side fails are given before its failure, and the failure is not passed over: the left rows are of
    /// the numbers 1, 2 and 2, and the right side fails behind its first batch (1 and 2) while the merge reads on for the rows of 2.
    /// The row of 1 comes, then the failure as it is, at that read and at every later one, and no row of 2 ever, though the batch
    /// behind the one that failed has such a row and could be read. The failure is the table's own (its second read), or the join's:
    /// a second batch out of the order the table has the join check.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PairsMadeBeforeTheRightSideFails_AreGivenAndThenItsFailure_EverAfter(bool outOfOrder)
    {
        long before = NativeMemoryOwner.Live;
        using (Made made = new())
        {
            MemoryBatchSource left = made.Of([R(1, 0), R(2, 1), R(2, 2)], 3, s_byI);
            IBatchSource right = outOfOrder
                ? new Saying(made.Of([[R(1, 10), R(2, 11)], [R(1, 12)], [R(2, 13), R(3, 14)]], name: "right"), ListModule.OfArray([new ColumnOrder("I", false, Microsoft.FSharp.Core.FSharpValueOption<bool>.Some(true))]), checks: true)
                : new Hooked(made.Of([[R(1, 10), R(2, 11)], [R(2, 12)], [R(2, 13), R(3, 14)]], s_byI), static (read, _) =>
                {
                    if (read == 2) throw new IOException("the second read");
                });
            LogicalPlan plan = PlanTests.Project(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), ("I", Col("I")), ("L", Col("L")), ("L_r", Col("L_r")));
            // One thread, no items: the merge reads the right side as it pairs. A row a batch: none waits in a batch not yet full.
            CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], new(BlockRows: 64, Threads: 1, MorselRows: 64, BatchRows: 1, PassRows: 1, Merge: true));
            Assert.Equal(1, query.Merged);
            List<string> given = [];
            using IBatchStream stream = query.Execute();
            void ReadOn()
            {
                while (Read(stream, async: false) is { } batch)
                {
                    using (batch) given.AddRange(Lines(batch));
                }
            }
            string message = outOfOrder ? Assert.Throws<InvalidDataException>(ReadOn).Message : Assert.Throws<IOException>(ReadOn).Message;
            Assert.StartsWith(outOfOrder ? "Row 2 of the right side of a join sorts before the row above it by 'I' (key 1 of the join): 1 after 2" : "the second read", message);
            for (int again = 0; again < 2; again++) Assert.Equal(message, Assert.ThrowsAny<Exception>(ReadOn).Message);
            Assert.Equal(["1|0|10"], given);
        }
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>
    /// Rows of one key that fill right batches whole are copied together and their batches let go of, each one: 1500 right rows of
    /// one number, in batches of 512 (the second of them is all of that number), with two left rows of it. Every pair comes, and
    /// nothing stays allocated; on one thread, which reads the batches as it copies, and on several, where an item holds them.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void RightBatchesWhollyOfOneKey_AreLetGoOfOnceCopied(int threads)
    {
        long before = NativeMemoryOwner.Live;
        using (Made made = new())
        {
            MemoryBatchSource left = made.Of([R(0, 0), R(1, 1), R(1, 2), R(2, 3)], 512, s_byI);
            MemoryBatchSource right = made.Of([R(0, 0), .. Enumerable.Range(1, 1500).Select(static i => R(1, i)), R(2, 1501)], 512, s_byI);
            LogicalPlan plan = PlanTests.Project(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), ("n", PlanTests.Agg(AggKind.Len, null)), ("s", PlanTests.Agg(AggKind.Sum, Col("L_r"))));
            Assert.Equal([$"3002|{2 * (1500 * 1501 / 2) + 1501}"], Rows(plan, [left, right], Merging(threads), 1, [0, 1]));
        }
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>
    /// Left rows that are read as they lie (each once, one after another) hold their batch's long strings only where they are many
    /// of its rows: a few of them have their strings copied, as a few rows taken by their numbers have, and do not keep a whole
    /// batch for a few strings. Told by where the result has its long strings, once the join and the tables are gone: for 20 rows
    /// of each batch of 512, nowhere in the tables' memory; for 400 of each, in the memory of every batch of the table (shared, not
    /// copied a second time). The strings are the hashed join's either way, and nothing stays allocated behind the result.
    /// </summary>
    [Theory]
    [InlineData(20)]
    [InlineData(400)]
    public void AFewLeftRowsReadAsTheyLie_DoNotHoldTheirBatchesStrings(int matched)
    {
        static string Text(int i) => $"a text of the left row {i:D4}, long";
        static unsafe nint At(ArrowBuffer buffer) => (nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(buffer.Span));
        const int batches = 4;
        List<RecordBatch> lefts = [], results = [];
        long before = NativeMemoryOwner.Live;
        try
        {
            HashSet<nint> tables;
            using (Made made = new())
            {
                foreach (Row[] rows in Enumerable.Range(0, batches * 512).Select(static i => R(i, i, Text(i))).Chunk(512))
                {
                    using ArrowRowBuilder<Row> builder = new();
                    builder.AppendRange(rows);
                    lefts.Add(builder.ExportBatch());
                }
                MemoryBatchSource left = new("rows", lefts[0].Schema, lefts, s_byI, DeclaredOrder.Check);
                // The rows 100 and on of each left batch.
                MemoryBatchSource right = made.Of([.. Enumerable.Range(0, batches).SelectMany(b => Enumerable.Range(b * 512 + 100, matched)).Select(static i => R(i))], 512, s_byI);
                LogicalPlan plan = PlanTests.Project(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), ("T", Col("T")));
                // A morsel holds the pairs of a left batch: its rows with a match are one run of pairs.
                EngineOptions options = new(BlockRows: 512, Threads: 1, MorselRows: 512, BatchRows: 512);
                List<string> hashed = Rows(plan, [left, right], options with { Merge = false, Group = false }, 0, []);
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], options with { Merge = true });
                Assert.Equal(1, query.Merged);
                using (IBatchStream stream = query.Execute())
                {
                    while (stream.ReadNextRecordBatch() is { } batch) results.Add(batch);
                }
                Assert.Equal(hashed, results.SelectMany(Lines));
                // Each left batch has its long strings in one buffer.
                tables = [.. lefts.Select(static batch => At(batch.Column("T").Data.Buffers[2]))];
                Assert.Equal(batches, tables.Count);
            }
            foreach (RecordBatch batch in lefts) batch.Dispose();
            lefts.Clear();
            // The join and the tables are gone: the strings are read from what the result holds.
            Assert.Equal(Enumerable.Range(0, batches).SelectMany(b => Enumerable.Range(b * 512 + 100, matched)).Select(Text), results.SelectMany(Lines));
            int shared = results.SelectMany(static batch => batch.Column(0).Data.Buffers.Skip(2)).Select(At).Where(tables.Contains).Distinct().Count();
            Assert.Equal(matched * 8 < 512 ? 0 : batches, shared);
        }
        finally
        {
            foreach (RecordBatch batch in lefts) batch.Dispose();
            foreach (RecordBatch batch in results) batch.Dispose();
        }
        Assert.Equal(before, NativeMemoryOwner.Live);
    }

    /// <summary>The threads that ran the steps watched, and whether the first of them waited in vain for another.</summary>
    private sealed class Ran
    {
        public readonly ConcurrentDictionary<int, int> Threads = [];
        public int Entered;
        public volatile bool Alone;
    }

    /// <summary>
    /// A step that tells which threads run it. Where another thread is <paramref name="awaited"/>, the first thread to come stays in the
    /// step until a second one has come, 20 seconds at most: rows that are forked meet a second thread however late the pool gives one,
    /// and rows that one thread works through alone never do.
    /// </summary>
    private sealed class Seen(Step step, Ran ran, bool awaited) : Step
    {
        private static readonly TimeSpan s_wait = TimeSpan.FromSeconds(20);

        public override IEnumerable<int> Reads => step.Reads;

        public override int Writes => step.Writes;

        public override bool Computes => step.Computes;

        public override void Run(Worker worker)
        {
            ran.Threads.AddOrUpdate(Environment.CurrentManagedThreadId, 1, static (_, blocks) => blocks + 1);
            if (awaited && Interlocked.Exchange(ref ran.Entered, 1) == 0 && !SpinWait.SpinUntil(() => ran.Threads.Count > 1, s_wait)) ran.Alone = true;
            step.Run(worker);
        }
    }

    /// <summary>
    /// One thread pairs the rows of a merged join; what is computed of the pairs is the work of all the query's threads. (A stage whose
    /// rows come from a merged join is one that reads a table, not one of a few rows that a single thread does.) Told by a step of the
    /// stage behind the join, a sum of two columns, which says the threads it ran on: the first of them waits in the step for a second
    /// one, so that no stage passes for being quick, and none fails for a pool that is slow to help.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void TheThreadsOfTheQuery_WorkBehindAMergedJoin(int threads)
    {
        using Made made = new();
        const int keys = 100_000;
        var (left, right) = Sides(made, keys);
        LogicalPlan summed = LogicalPlan.NewWithColumns(Join(Scan(0), Scan(1), ["I"], JoinKind.Inner), ListModule.OfArray([Tuple.Create("x", ScalarExpr.NewBinary(BinaryOp.Add, Col("L"), Col("L_r")))]));
        LogicalPlan plan = PlanTests.GroupBy(summed, [("S", Col("S"))], [("n", PlanTests.Agg(AggKind.Len, null)), ("x", PlanTests.Agg(AggKind.Sum, Col("x")))], inOrder: false);
        var (stages, schema) = PlanBinder.Bind(plan, [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], null, null, merge: true, group: false, out _, out int merged, out _, out _);
        Assert.Equal(1, merged);
        Ran seen = new();
        ConcurrentDictionary<int, int> ran = seen.Threads;
        int watched = 0;
        stages = [.. stages.Select(stage => stage with
        {
            Pipelines = [.. stage.Pipelines.Select(pipeline => pipeline.Entry is null ? pipeline : pipeline with
            {
                Steps = [.. pipeline.Steps.Select(step =>
                {
                    if (step is SelectingStep || !step.Computes) return step;
                    watched++;
                    return new Seen(step, seen, awaited: threads > 1);
                })],
            })],
        })];
        Assert.True(watched > 0, "no step of the stage behind the join computes a value");
        List<object?[]> rows;
        using (IBatchStream stream = new ResultStream(stages, schema, new(BlockRows: 512, Threads: threads, MorselRows: 2048)))
        {
            rows = Tables.Rows(stream);
        }
        // Each left row once, with the right row of its number: 2000 rows of each of the hundred groups.
        Assert.Equal(100, rows.Count);
        Assert.All(rows, static row => Assert.Equal((uint)(2 * keys / 100), row[1]));
        Assert.Equal(Enumerable.Range(0, 2 * keys).Sum(static i => (long)i + i / 2), rows.Sum(static row => (long)row[2]!));
        Assert.True(ran.Values.Sum() >= 2 * keys / 512, $"the step ran {ran.Values.Sum()} times");
        Assert.False(seen.Alone, $"one thread alone ran the steps behind the join: no second one came while the first waited for it ({string.Join(", ", ran)})");
        if (threads == 1) Assert.Equal([Environment.CurrentManagedThreadId], ran.Keys);
        else Assert.True(ran.Count > 1, $"one thread alone ran the steps behind the join: {string.Join(", ", ran)}");
    }
}
