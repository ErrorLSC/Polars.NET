using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using static Inazuma.Tests.MergeJoinTests;
using static Inazuma.Tests.TurnedRowsTests;

namespace Inazuma.Tests;

/// <summary>Sorts by the order a table says of its rows, the other way round: read from the end with the rows of equal keys turned back (<see cref="TurnedInput"/>), against the same rows sorted.</summary>
public sealed class TurnedRowsTests
{
    private static readonly EngineOptions s_sorted = new(Merge: false, Group: false);

    /// <summary>How many sorts of a plan are such reads.</summary>
    internal static int Turned(LogicalPlan plan, IBatchSource[] sources)
    {
        return Count(PlanBinder.Bind(plan, [.. sources.Select(SourceBinding.NewTable)], null, null, true, true, out _, out _, out _, out _, threads: true).Stages);

        static int Count(Stage[] stages) => stages.SelectMany(static s => s.Pipelines).Sum(static p => p.Entry switch
        {
            TurnedInput turned => 1 + Count(turned.Input),
            LimitedInput limited => Count(limited.Input),
            GroupedInput grouped => Count(grouped.Input),
            MergeJoin merge => Count(merge.Left) + Count(merge.Right),
            _ => 0,
        });
    }

    private static void Same(LogicalPlan plan, IBatchSource[] sources, EngineOptions options, int turned, string where = "")
    {
        Assert.True(turned == Turned(plan, sources), $"{where}: {turned} sorts to be read from the end, not {Turned(plan, sources)}, of rows by {string.Join(", ", ((sources[0] as ISourceOrdering)?.RowOrder ?? FSharpList<ColumnOrder>.Empty).Select(static o => o.ToString()))}\n{IrOps.Format(plan)}");
        List<string> sorted = GroupedRowsTests.Rows(plan, sources, s_sorted with { Threads = options.Threads }, 0, []), got = GroupedRowsTests.Rows(plan, sources, options with { Group = false }, 0);
        Assert.True(sorted.SequenceEqual(got), $"{where}: {sorted.Count} rows sorted, {got.Count} turned; first difference at row {sorted.Zip(got).TakeWhile(static p => p.First == p.Second).Count()}\n{IrOps.Format(plan)}");
    }

    internal static LogicalPlan Sort(LogicalPlan input, params (string Column, SortKey Key)[] by) =>
        LogicalPlan.NewSort(input, ListModule.OfSeq(by.Select(static k => new SortOrder(Col(k.Column), k.Key.Descending, !k.Key.NullsFirst))));

    private static SortKey Flip(SortKey key) => new(!key.Descending, !key.NullsFirst);

    private static readonly string[][] s_orders = [["I"], ["L"], ["S"], ["T"], ["D"], ["F"], ["Day"], ["M"], ["B"], ["B", "L"], ["I", "T"], ["B", "S", "U"], ["V", "At"]];

    /// <summary>
    /// Random tables in random orders (nulls, NaN and zeros of both signs among the keys), in batches of a few rows, sorted by the first
    /// keys of the order turned round and any number of the next as they are: the rows are a stable sort's, those equal in the keys as they
    /// lie in the table, whichever columns are read, behind filters and up to limits, whatever the threads, the rows a thread takes at a time
    /// and the rows from which on a piece of a run is one thread's work. A sort the order does not serve so is one still.
    /// </summary>
    [Fact]
    public void ASortByTheOrderTurnedRound_IsWhatTheSortGives()
    {
        int sorts = 0;
        for (int round = 0; round < 300; round++)
        {
            Random random = new(66000000 + round);
            (string Column, SortKey Key)[] order = [.. s_orders[random.Next(s_orders.Length)].Select(k => (k, new SortKey(random.Next(3) == 0, random.Next(2) == 0)))];
            int[] sizes = [0, 1, 2, 64, 65, 300, 1500, 1500];
            using Made made = new();
            MemoryBatchSource source = made.Random(random.Next(), sizes[random.Next(sizes.Length)], random.Next(3) * 0.2, order);
            int first = random.Next(1, order.Length + 1), next = random.Next(order.Length - first + 1);
            (string Column, SortKey Key)[] by = [.. order.Take(first).Select(static k => (k.Column, Flip(k.Key))), .. order.Skip(first).Take(next)];
            // One the order does not serve: a later key of those as they are turned round as well, with one between that is not.
            bool served = !(by.Length > first + 1 && random.Next(2) == 0);
            if (!served) by[^1] = (by[^1].Column, Flip(by[^1].Key));
            LogicalPlan plan = Scan(0);
            if (random.Next(3) == 0) plan = LogicalPlan.NewFilter(plan, ScalarExpr.NewBinary(BinaryOp.NotEq, Col("S"), ScalarExpr.NewLiteral(LiteralValue.NewInt16(1))));
            if (random.Next(3) == 0) plan = PlanTests.Project(plan, [.. order.Select(static k => (k.Column, Col(k.Column))), ("other", Col("At")), ("V2", Col("V"))]);
            plan = Sort(plan, by);
            switch (random.Next(5))
            {
                case 0:
                    plan = LogicalPlan.NewLimit(plan, random.Next(3) * random.Next(100), (uint)random.Next(1, 200));
                    break;
                case 1:
                    // The keys are not among what is read of the rows; what follows leaves rows out, and is behind a limit.
                    plan = LogicalPlan.NewFilter(LogicalPlan.NewLimit(PlanTests.Project(plan, [("k", Col(order[0].Column))]), random.Next(50), 700), ScalarExpr.NewUnary(UnaryOp.IsNotNull, Col("k")));
                    break;
                case 2:
                    plan = LogicalPlan.NewWithRowIndex(plan, "row", Microsoft.FSharp.Core.FSharpOption<uint>.None);
                    break;
            }
            int block = 64 << random.Next(3);
            EngineOptions options = new(BlockRows: block, Threads: random.Next(3) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(3), BatchRows: random.Next(3) switch { 0 => 1, 1 => 7, _ => 65536 },
                PassRows: random.Next(3) switch { 0 => 1, 1 => 50, _ => 8192 }, AheadBytes: random.Next(3) switch { 0 => 1, 1 => 2000, _ => 64 << 20 });
            Same(plan, [source], options, served ? 1 : 0, $"round {round}");
            if (served) sorts++;
        }
        Assert.True(sorts > 250, $"only {sorts} sorts were read from the end");
    }

    /// <summary>A run over many batches, all rows one of them too: its rows come as they lie in the table, however many of them a limit wants.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ARunOverManyBatches_ComesAsItLies(int threads)
    {
        using Made made = new();
        (string, SortKey)[] order = [("I", new(false, true))];
        foreach (int run in (int[])[3000, 1000, 299])
        {
            MemoryBatchSource source = made.Of([.. Enumerable.Range(0, 3000).Select(i => R(i / run, i, $"a text too long for a view, {i}"))], 100, order);
            LogicalPlan sorted = Sort(Scan(0), ("I", new(true, false)));
            foreach (LogicalPlan plan in (LogicalPlan[])[sorted, LogicalPlan.NewLimit(sorted, 0, 1), LogicalPlan.NewLimit(sorted, 0, 99), LogicalPlan.NewLimit(sorted, 150, 101), LogicalPlan.NewLimit(sorted, 990, 20), LogicalPlan.NewLimit(sorted, -5, 5)])
                Same(plan, [source], new(BlockRows: 64, Threads: threads, MorselRows: 64, PassRows: 64), 1);
        }
    }

    /// <summary>
    /// A key encoded as a dictionary one of whose entries is null, no index being so: its rows are null all the same. They match none in a join that merges by
    /// it, and a sort that wants them at the other end than the table has them is one.
    /// </summary>
    [Fact]
    public void ANullEntryOfADictionary_IsANull()
    {
        StringArray.Builder entries = new();
        entries.AppendNull().Append("a").Append("b");
        using StringArray dictionary = entries.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        DictionaryType type = new(Int32Type.Default, StringType.Default, false);
        ArrowBuffer indices = new(System.Runtime.InteropServices.MemoryMarshal.AsBytes<int>([0, 0, 1, 1, 2]).ToArray()), numbers = new(System.Runtime.InteropServices.MemoryMarshal.AsBytes<int>([0, 1, 2, 3, 4]).ToArray());
        DictionaryArray keys = new(new ArrayData(type, 5, 0, 0, [ArrowBuffer.Empty, indices], [], dictionary.Data));
        Schema schema = new([new Field("k", StringViewType.Default, true), new Field("n", Int32Type.Default, true)], null);
        RecordBatch batch = new(schema, [keys, new Int32Array(new ArrayData(Int32Type.Default, 5, 0, 0, [ArrowBuffer.Empty, numbers]))], 5);
        MemoryBatchSource source = new("rows", schema, [batch], [("k", new(false, true))]);
        // (A table that says so of its column gives its values all the same.)
        LogicalField declared = new MemoryBatchSource("rows", new([new Field("k", type, true)], null), []).Schema.Fields.Single();
        Assert.IsType<StringType>(Assert.IsType<LogicalType.Arrow>(declared.DataType).arrowType);
        LogicalPlan scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), other = LogicalPlan.NewRename(scan, ListModule.OfArray(["k", "n"]), ListModule.OfArray(["k2", "n2"]));
        LogicalPlan join = JoinOn(scan, other, [Col("k")], [Col("k2")], JoinKind.Inner);
        List<string> hashed = GroupedRowsTests.Rows(join, [source], s_sorted, 0, []);
        Assert.Equal(5, hashed.Count);
        Assert.Equal(hashed, GroupedRowsTests.Rows(join, [source], new(Threads: 1), 0, [0], merged: 1));
        Same(Sort(scan, ("k", new(true, false))), [source], new(Threads: 1), 1);
        Assert.Equal(["b|4", "a|3", "a|2", "~|1", "~|0"], GroupedRowsTests.Rows(LogicalPlan.NewReverse(scan), [source], new(Threads: 1), 0));
        // The same column with offsets, which the table says are views too.
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange([R(1, 1, "a text too long for a view"), R(2, 2, "b")]);
        using RecordBatch views = builder.ExportBatch(), offsets = Tables.WithOffsets(views, "T");
        MemoryBatchSource strings = new("strings", offsets.Schema, [offsets]);
        Assert.Equal(["b", "a text too long for a view"], GroupedRowsTests.Rows(LogicalPlan.NewReverse(PlanTests.Project(Scan(0), ("T", Col("T")))), [strings], new(Threads: 1), 0));
        Same(Sort(scan, ("k", new(true, true))), [source], new(Threads: 1), 0);
        Same(Sort(scan, ("k", new(false, false))), [source], new(Threads: 1), 0);
    }

    /// <summary>
    /// What is no read of the table's rows one by one from the end is sorted: rows a limit chose (the last ones by their places, not by the order asked for), those
    /// others read too, a table that says no order or is not read from its end; and every sort, where the engine is told to lean on no order.
    /// </summary>
    [Fact]
    public void WhereTheRowsDoNotComeFromTheEnd_TheyAreSorted()
    {
        using Made made = new();
        SortKey up = new(false, true), down = new(true, false);
        Row[] rows = [.. Enumerable.Range(0, 1000).Select(static i => R(i / 9, i, "t"))];
        MemoryBatchSource source = made.Of(rows, 100, [("I", up)]), silent = made.Of(rows, 100, [("I", up)], DeclaredOrder.Ignore);
        LogicalPlan sorted = Sort(Scan(0), ("I", down));
        EngineOptions options = new(Threads: 3);
        Same(sorted, [source], options, 1);
        Same(sorted, [silent], options, 0);
        Same(sorted, [new Counted(source, fromEnd: false)], options, 0);
        Same(Sort(LogicalPlan.NewLimit(Scan(0), 0, 500), ("I", down)), [source], options, 0);
        Same(Sort(LogicalPlan.NewShared(1, Scan(0)), ("I", down)), [source], options, 1);
        LogicalPlan shared = LogicalPlan.NewShared(1, Scan(0));
        Same(LogicalPlan.NewUnion(Sort(shared, ("I", down)), shared, true), [source], options, 0);
        Same(Sort(Scan(0), ("I", down), ("L", up)), [source], options, 0); // a key the order says nothing of
        Same(Sort(Scan(0), ("I", up)), [source], options, 0); // left out
        // The last rows by their places, sorted: which they are the places tell, the order among equal ones the table's.
        Same(Sort(LogicalPlan.NewLimit(Scan(0), -13, 13), ("I", down)), [source], options, 1);
        // Read both ways in one plan, each scan its own.
        Same(LogicalPlan.NewUnion(sorted, LogicalPlan.NewLimit(Sort(Scan(0), ("I", up)), 0, 30), true), [source], options, 1);
    }
}

/// <summary>What such a read holds as it runs, and what is left of it when it ends early. Told by what the whole process holds: no other test runs beside these.</summary>
[Collection(nameof(MemoryTests))]
public sealed class TurnedRowsRunTests
{
    /// <summary>
    /// What a sort by a table's order turned round holds follows the threads and the rows of a key, not the table's; and where all rows have one key,
    /// the rows a limit asks for.
    /// </summary>
    [Fact]
    public void WhatIsHeld_IsARun_NotTheTable()
    {
        using Made made = new();
        foreach (var (run, limit, most) in ((int, uint, long)[])[(100, uint.MaxValue, 4), (20_000, 10, 4)])
        {
            MemoryBatchSource rows = made.Of([.. Enumerable.Range(0, 20_000).Select(i => R(i / run, i, "t"))], 200, [("I", new(false, true))]);
            long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
            LogicalPlan sorted = LogicalPlan.NewLimit(Sort(Scan(0), ("I", new(true, false))), 0, limit);
            foreach (int threads in (int[])[1, 2])
            {
                Kaminari.Sazanami.Buffers.NativeMemoryLedger.ResetPeak();
                using (IBatchStream stream = CompiledQuery.Create(sorted, [SourceBinding.NewTable(rows)], new(BlockRows: 64, Threads: threads, MorselRows: 256, BatchRows: 256, PassRows: 64)).Execute())
                {
                    while (stream.ReadNextRecordBatch() is { } batch) batch.Dispose();
                }
                long held = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Peak - before;
                Assert.True(held < before / most, $"{held} bytes held of a table of {before}, runs of {run} rows, {threads} threads");
            }
        }
    }

    /// <summary>A table whose read fails, or a read cancelled or closed early, leaves nothing behind; the rows before the failure, whose runs were read to their ends, come first.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ARunThatEndsEarly_LeavesNothing(int threads)
    {
        long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes;
        using (Made made = new())
        {
            MemoryBatchSource rows = made.Of([.. Enumerable.Range(0, 4000).Select(static i => R(i / 30, i, $"text {i}"))], 100, [("I", new(false, true))]);
            LogicalPlan sorted = Sort(Scan(0), ("I", new(true, false)));
            EngineOptions options = new(BlockRows: 64, Threads: threads, MorselRows: 128, BatchRows: 1, PassRows: 1);
            using (IBatchStream closed = CompiledQuery.Create(sorted, [SourceBinding.NewTable(rows)], options).Execute())
            {
                using RecordBatch some = closed.ReadNextRecordBatch()!;
                Assert.Equal(3990L, ((Int64Array)some.Column("L")).GetValue(0));
            }
            using (IBatchStream cancelled = CompiledQuery.Create(sorted, [SourceBinding.NewTable(rows)], options).Execute())
            {
                using CancellationTokenSource source = new();
                cancelled.ReadNextRecordBatch(source.Token)!.Dispose();
                source.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => { while (cancelled.ReadNextRecordBatch(source.Token) is { } more) more.Dispose(); });
            }
            using (IBatchStream failing = CompiledQuery.Create(sorted, [SourceBinding.NewTable(new Broken(rows, 20))], options).Execute())
            {
                long given = 0;
                IOException error = Assert.Throws<IOException>(() =>
                {
                    while (failing.ReadNextRecordBatch() is { } more)
                    {
                        using (more) given += more.Length;
                    }
                });
                Assert.Equal("the read broke", error.Message);
                Assert.InRange(given, 1, 2000);
                Assert.Equal(10, given % 30); // the last key has ten rows, and no run but the one that was read last is missing
            }
        }
        Assert.Equal(before, Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes);
    }

    /// <summary>A table whose reads fail behind some batches.</summary>
    private sealed class Broken(MemoryBatchSource rows, int batches) : IBatchSource, ISourceOrdering
    {
        public string Name => rows.Name;
        public LogicalSchema Schema => rows.Schema;
        public FSharpList<ColumnOrder> RowOrder => rows.RowOrder;
        public bool ReadsFromEnd => true;
        public IBatchStream Open(IReadOnlyList<int> columns) => rows.Open(columns);
        public IBatchStream Open(SourceRead read) => new Stream(rows.Open(read), batches);

        private sealed class Stream(IBatchStream inner, int left) : IBatchStream
        {
            public Schema Schema => inner.Schema;
            public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => left-- > 0 ? inner.ReadNextRecordBatch(cancellationToken) : throw new IOException("the read broke");
            public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));
            public void Dispose() => inner.Dispose();
        }
    }
}
