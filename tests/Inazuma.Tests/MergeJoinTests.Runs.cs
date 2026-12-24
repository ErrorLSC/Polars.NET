using System.Collections.Concurrent;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Interop;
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
                    CompiledQuery query = CompiledQuery.Create(Join(Side(0, filtered), Side(1, filtered), ["I"], kind), [.. sources.Select(SourceBinding.NewTable)], s_merging with { Threads = threads });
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
                CompiledQuery query = CompiledQuery.Create(Join(Side(0, filtered), Side(1, filtered), ["I"], JoinKind.Left), [.. sources.Select(SourceBinding.NewTable)], s_merging with { Threads = threads });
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
    public void ASideThatFails_FailsTheJoinAfterTheRowsBeforeIt(int threads, bool async, bool rightFails, bool keepsUnmatched)
    {
        long before = NativeMemoryOwner.Live;
        using (Made made = new())
        {
            var (left, right) = Sides(made, 10_000);
            foreach (bool filtered in (bool[])[false, true])
            {
                LogicalPlan plan = PlanTests.Project(Join(Side(0, filtered), Side(1, filtered), ["I"], keepsUnmatched ? JoinKind.Left : JoinKind.Inner), ("I", Col("I")), ("L", Col("L")), ("T", Col("T")), ("T_r", Col("T_r")));
                EngineOptions options = s_merging with { Threads = threads };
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
        var (stages, schema) = PlanBinder.Bind(plan, [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], null, null, merge: true, group: false, out _, out int merged, out _);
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
