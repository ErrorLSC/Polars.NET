using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Building;

using static Inazuma.Tests.WindowTests;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

// Several threads on one query: beside the random plans, what only a few rows or a failure would show.
public sealed class ParallelTests
{
    /// <summary>Small morsels and small tables of each thread, so that a few rows bring them all into play.</summary>
    internal static readonly EngineOptions SideBySide = new(BlockRows: 64, BatchRows: 100, Threads: 4, MorselRows: 64, RowsApart: 5);

    internal static Row OfNumber(int i) => new(i, null, null, null, null, null, null, null, null, null, null, null);

    internal static readonly Row[] Thousands = [.. Enumerable.Range(0, 20_000).Select(OfNumber)];

    [Fact]
    public void TheRowsOfAFilter_StayInOrder()
    {
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.NotEq, Col("I"), Int(777))), ("I", Col("I")));
        for (int round = 0; round < 20; round++)
        {
            List<object?[]> rows = WithRows(new Random(round), Thousands, source => Tables.Run(plan, source, SideBySide));
            Assert.Equal(Thousands.Select(static r => r.I).Where(static i => i != 777), rows.Select(static r => (int?)r[0]));
        }
    }

    /// <summary>Of several failures it is always the one the rows come to first, whichever thread was the first to fail.</summary>
    [Fact]
    public void TheFirstRowThatFails_IsTheOneNamed()
    {
        Row[] rows = [.. Enumerable.Range(0, 5000).Select(static i => new Row(null, i < 1500 ? 1 : int.MaxValue + (long)i, null, null, null, null, null, null, null, null, null, null))];
        ScalarExpr narrow = ScalarExpr.NewCast(Col("L"), LogicalTypes.Int32, true);
        foreach (LogicalPlan plan in (LogicalPlan[])[Project(Scan(), ("x", narrow)), Project(Scan(), ("x", Agg(AggKind.Sum, narrow))), Sort(Scan(), (narrow, false, false)),
            GroupBy(Scan(), [("k", narrow)], [("n", Agg(AggKind.Len, null))], inOrder: false)])
        {
            for (int round = 0; round < 20; round++)
            {
                string message = Assert.Throws<OverflowException>(() => WithRows(new Random(round), rows, source => Tables.Run(plan, source, SideBySide with { RowsApart = round % 2 }))).Message;
                Assert.Contains($"{int.MaxValue + 1500L}", message);
            }
        }
    }

    /// <summary>The rows before a read that fails come first; then every read fails as that one did.</summary>
    [Fact]
    public void AReadThatFails_FailsAfterTheRowsBeforeIt() => WithRows(new Random(9), Thousands[..300], source =>
    {
        long before = 0;
        Counting whole = new(source, times: 6);
        Assert.Equal(1800, Tables.Run(Scan(), whole, SideBySide).Count);
        Counting failing = new(source, times: 6) { FailsAt = whole.Read };
        using IBatchStream stream = CompiledQuery.Create(Scan(), [SourceBinding.NewTable(failing)], SideBySide with { BatchRows = 1 }).Execute();
        var error = Assert.Throws<IOException>(() =>
        {
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                using (batch) before += batch.Length;
            }
        });
        Assert.Equal("the third read", error.Message);
        Assert.InRange(before, 1, 1799);
        Assert.Throws<IOException>(() => stream.ReadNextRecordBatch());
        Assert.Equal(1, failing.Closed);
        return 0;
    });

    /// <summary>A consumer that stops has had few batches read ahead; what was being worked on is let go (the leak check looks).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunLeftEarly_ReadsLittleAhead(bool async)
    {
        List<RecordBatch> batches = Tables.Batches(new Random(3), Thousands[..500]);
        Counting source = new(new MemoryBatchSource("rows", batches[0].Schema, batches), times: 1000);
        using (IBatchStream stream = CompiledQuery.Create(Scan(), [SourceBinding.NewTable(source)], SideBySide with { BatchRows = 1 }).Execute())
        {
            for (int i = 0; i < 6; i++)
            {
                using RecordBatch batch = (async ? await stream.ReadNextRecordBatchAsync() : stream.ReadNextRecordBatch())!;
            }
        }
        Assert.InRange(source.Read, 1, 6 + 2 * SideBySide.Threads);
        Assert.Equal(1, source.Closed);
        foreach (RecordBatch batch in batches) batch.Dispose();
    }

    /// <summary>A token cancelled between two reads is that read's no more; one cancelled in a read ends the run.</summary>
    [Fact]
    public async Task ACancellation_IsThatOfTheReadAtHand()
    {
        List<RecordBatch> batches = Tables.Batches(new Random(4), Thousands[..2000]);
        MemoryBatchSource source = new("rows", batches[0].Schema, batches);
        using (IBatchStream stream = CompiledQuery.Create(Scan(), [SourceBinding.NewTable(source)], SideBySide with { BatchRows = 1 }).Execute())
        {
            long rows = 0;
            while (true)
            {
                using CancellationTokenSource read = new();
                using RecordBatch? batch = await stream.ReadNextRecordBatchAsync(read.Token);
                await read.CancelAsync();
                if (batch is null) break;
                rows += batch.Length;
            }
            Assert.Equal(2000, rows);
        }
        using (IBatchStream stream = CompiledQuery.Create(Sort(Scan(), (Col("I"), true, false)), [SourceBinding.NewTable(source)], SideBySide).Execute())
        {
            Assert.ThrowsAny<OperationCanceledException>(() => stream.ReadNextRecordBatch(new CancellationToken(true)));
            Assert.ThrowsAny<OperationCanceledException>(() => stream.ReadNextRecordBatch());
        }
        foreach (RecordBatch batch in batches) batch.Dispose();
    }

    /// <summary>
    /// A source of batches of fifty rows: its morsels are given to the threads many at a time, up to the rows of a morsel, never one
    /// each; the rows of a scan and of a filter stay in order, groups come in the order of their first rows, sums and sorts are those
    /// of one thread, and the row that fails first is the one named.
    /// </summary>
    [Fact]
    public void MorselsOfFewRows_AreGivenToAThreadTogether()
    {
        Row[] rows = [.. Enumerable.Range(0, 30_000).Select(static i => new Row(i, i < 20_000 ? i % 977 : int.MaxValue + (long)i, (short)(i % 13), null, null, null, i % 5 == 0 ? null : $"a text of row {i}, long", null, null, null, null, null))];
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        List<RecordBatch> batches = [.. Enumerable.Range(0, 600).Select(b => Kaminari.Sazanami.Arrow.Compute.ArrowBatches.SliceShared(all.Schema, [.. all.Arrays], 50 * b, 50))];
        try
        {
            MemoryBatchSource source = new("rows", all.Schema, batches);
            LogicalPlan early = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(20_000)));
            (string Name, LogicalPlan Plan)[] plans =
            [
                ("scan", Project(Scan(), ("I", Col("I")), ("T", Col("T")))),
                ("filter", Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.NotEq, Col("S"), Lit(LiteralValue.NewInt16(7)))), ("I", Col("I")), ("T", Col("T")))),
                ("every row kept", Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(0))), ("T", Col("T")), ("I", Col("I")))),
                ("groups", GroupBy(early, [("k", Col("L"))], [("n", Agg(AggKind.Len, null)), ("s", Agg(AggKind.Sum, Col("I")))], inOrder: true)),
                ("sum", Project(Scan(), ("s", Agg(AggKind.Sum, Col("I"))))),
                ("sort", Sort(early, (Col("L"), true, false), (Col("I"), false, false))),
            ];
            foreach ((string name, LogicalPlan plan) in plans)
            {
                List<object?[]> alone = Tables.Run(plan, source, new(Threads: 1));
                foreach (int morselRows in (int[])[1024, 65536])
                {
                    WorkWatch work = new();
                    List<object?[]> several = Tables.Run(plan, source, new(BlockRows: 64, Threads: 4, MorselRows: morselRows, PassRows: 512, RowsApart: 500) { Work = work });
                    Assert.True(alone.Count == several.Count && alone.Zip(several).All(static p => p.First.SequenceEqual(p.Second)), $"{name}, morsels of {morselRows}: other rows than one thread gives");
                    // Twenty morsels an item where a morsel has 1024 rows, and no item of more rows than that; thirty-two, the most an
                    // item has, where it has room for all.
                    Assert.True(work.MostRows <= morselRows && work.MostRows >= 1000, $"{name}, morsels of {morselRows}: an item of {work.MostRows} rows");
                    Assert.Equal(morselRows == 1024 ? 20 : 32, work.MostMorsels);
                    Assert.True(work.Morsels >= 400 && work.Items <= work.Morsels / 10, $"{name}, morsels of {morselRows}: {work.Morsels} morsels in {work.Items} items");
                }
            }
            // The first row that cannot be a 32-bit number is row 20,000, in the middle of an item, whichever thread fails first.
            ScalarExpr narrow = ScalarExpr.NewCast(Col("L"), LogicalTypes.Int32, true);
            foreach (LogicalPlan plan in (LogicalPlan[])[Project(Scan(), ("x", narrow)), Project(Scan(), ("x", Agg(AggKind.Sum, narrow))), Sort(Scan(), (narrow, false, false))])
            {
                for (int round = 0; round < 10; round++)
                {
                    string message = Assert.Throws<OverflowException>(() => Tables.Run(plan, source, new(BlockRows: 64, Threads: 4, MorselRows: 1024, RowsApart: round % 2 * 500))).Message;
                    Assert.Contains($"{int.MaxValue + 20_000L}", message);
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>A read cancelled while the source reads fails itself, though rows before it are there to give.</summary>
    [Fact]
    public async Task ACancelledRead_FailsAtOnce()
    {
        List<RecordBatch> batches = Tables.Batches(new Random(4), Thousands[..2000]);
        using CancellationTokenSource cancelled = new();
        Counting source = new(new MemoryBatchSource("rows", batches[0].Schema, batches), times: 1) { CancelsAt = 3, Cancelled = cancelled };
        using (IBatchStream stream = CompiledQuery.Create(Scan(), [SourceBinding.NewTable(source)], SideBySide with { BatchRows = 1, MorselRows = 1024 }).Execute())
        {
            // One morsel, then two ahead: the third is read while the second is there to take.
            using (RecordBatch first = (await stream.ReadNextRecordBatchAsync(cancelled.Token))!) Assert.True(first.Length > 0);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await stream.ReadNextRecordBatchAsync(cancelled.Token));
        }
        foreach (RecordBatch batch in batches) batch.Dispose();
    }

    /// <summary>Totals whose partial sums leave 128 bits in some threads' tables and not in others'.</summary>
    [Fact]
    public void DecimalsSummedApart_AreExact()
    {
        Int128 most = Int128.Parse("99999999999999999999999999999999999999");
        (int, Int128?)[] rows = [.. Enumerable.Repeat((2, (Int128?)5), 64), .. Enumerable.Repeat((1, (Int128?)most), 640), .. Enumerable.Repeat((3, (Int128?)null), 64), .. Enumerable.Repeat((1, (Int128?)-most), 640), (1, 7)];
        ScalarExpr sum = Agg(AggKind.SumOrNull, Col("v"));
        for (int round = 0; round < 50; round++)
        {
            Assert.Equal([[327m]], OverDecimals(rows, scan => Project(scan, ("s", sum)), threads: 2 + round % 3));
            Assert.Equal([[1, 7m], [2, 320m], [3, null]], OverDecimals(rows, scan => Sort(GroupBy(scan, [("g", Col("g"))], [("s", sum)], inOrder: false), (Col("g"), false, false)), threads: 2 + round % 3));
            Assert.Throws<OverflowException>(() => OverDecimals([.. rows, (1, most)], scan => GroupBy(scan, [("g", Col("g"))], [("s", sum)], inOrder: false), threads: 2 + round % 3));
        }
    }

    /// <summary>Long and short strings, nulls and numbers as keys of tables merged again and again.</summary>
    [Fact]
    public void GroupsMerged_AreThoseOfOneThread()
    {
        Row[] rows = [.. Enumerable.Range(0, 20_000).Select(static i => new Row(i % 7 == 0 ? null : i % 90, i, null, null, null, i % 13 / 2.0, i % 11 == 0 ? null : $"key {i % 900}", i % 5 == 0 ? null : $"a key longer than a view holds {i % 70}", null, null, null, i % 100 / 4m))];
        LogicalPlan plan = GroupBy(Scan(), [("t", Col("T")), ("v", Col("V")), ("i", Col("I"))], [("n", Agg(AggKind.Len, null)), ("c", Agg(AggKind.Count, Col("I"))), ("s", Agg(AggKind.Sum, Col("L"))),
            ("m", Agg(AggKind.Mean, Col("D"))), ("least", Agg(AggKind.Min, Col("L"))), ("most", Agg(AggKind.Max, Col("D"))), ("d", Agg(AggKind.Sum, Col("M")))], inOrder: false);
        WithRows(new Random(6), rows, source =>
        {
            List<object?[]> one = Tables.Run(plan, source, SideBySide with { Threads = 1 });
            Assert.True(one.Count > 5000);
            foreach (int apart in (int[])[0, 100, 65536])
                Assert.Null(Difference(new([], one) { InOrder = false }, Tables.Run(plan, source, SideBySide with { RowsApart = apart })));
            return 0;
        });
    }

    /// <summary>Strings are shared with the source where an eighth of its rows are kept, else copied: a few rows never hold a whole batch.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void StringsHoldTheirSource_WhereEnoughRowsAreKept(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 4096).Select(static i => new Row(i, i % 100, null, null, null, null, $"a string longer than a view {i}", null, null, null, null, null))];
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch batch = builder.ExportBatch();
        MemoryBatchSource source = new("rows", batch.Schema, [batch]);
        object held = OwnerOf(batch.Column(batch.Schema.GetFieldIndex("V")).Data.Buffers[^1]) ?? OwnerOf(batch.Column(0).Data.Buffers[1])!;
        foreach (var (percent, shared) in ((long, bool)[])[(100, true), (30, true), (3, false)])
        {
            LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("L"), Lit(LiteralValue.NewInt64(percent)))), ("T", Col("T")),
                ("either", ScalarExpr.NewConditional(Bin(BinaryOp.Gt, Col("I"), Int(2000)), Col("T"), Lit(LiteralValue.NewString("a literal longer than a view")))));
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(BlockRows: 1024, Threads: threads, MorselRows: 1024)).Execute();
            using RecordBatch result = stream.ReadNextRecordBatch()!;
            foreach (int c in (int[])[0, 1])
                Assert.Equal(shared, result.Column(c).Data.Buffers.Skip(2).Any(b => OwnerOf(b) == held));
        }

        // Rows that lie together, whole blocks of them, are no more than they are.
        foreach (LogicalPlan plan in (LogicalPlan[])[LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(400))), LogicalPlan.NewLimit(Scan(), 1000, 400), Sort(LogicalPlan.NewLimit(Scan(), 0, 400), (Col("I"), false, false))])
        {
            using IBatchStream stream = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(BlockRows: 128, Threads: threads, MorselRows: 4096)).Execute();
            using RecordBatch result = stream.ReadNextRecordBatch()!;
            Assert.Equal(400, result.Length);
            Assert.DoesNotContain(result.Column(result.Schema.GetFieldIndex("T")).Data.Buffers.Skip(2), b => OwnerOf(b) == held);
        }

        static object? OwnerOf(ArrowBuffer buffer) => System.Runtime.InteropServices.MemoryMarshal.TryGetMemoryManager(buffer.Memory, out Kaminari.Sazanami.Arrow.Interop.NativeBufferMemory? memory) ? memory.Owner : null;
    }

    [Fact]
    public void AMorselMakesWholeBlocks()
    {
        foreach (EngineOptions options in (EngineOptions[])[new(MorselRows: 0), new(MorselRows: 100), new(BlockRows: 128, MorselRows: 64), new(Threads: -1)])
            Assert.ThrowsAny<ArgumentException>(() => CompiledQuery.Create(Scan(), [SourceBinding.NewTable(NoRows)], options));
    }

    /// <summary>
    /// A thread that comes to its rows late, when others have made of rows behind them as many as a limit wants, still gives them: what is counted of the later ones is no word on these.
    /// (Seen as a row group of a file missing from the first rows, once in some thousand runs on a machine with much else to do.)
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void RowsWorkedOnLate_AreAmongTheFirst(long late)
    {
        Int64Array numbers = new Int64Array.Builder().AppendRange(Enumerable.Range(0, 64 * 1024).Select(static i => (long)i)).Build();
        using RecordBatch batch = new(new Schema([new("n", Int64Type.Default, true)], null), [numbers], numbers.Length);
        MemoryBatchSource table = new("t", batch.Schema, [batch]);
        LogicalPlan odd = LogicalPlan.NewFilter(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema), PlanTests.Bin(BinaryOp.Gt, PlanTests.Bin(BinaryOp.Modulo, PlanTests.Col("n"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(10))), ScalarExpr.NewLiteral(LiteralValue.NewInt64(8))));
        long[] expected = [.. Enumerable.Range(0, 64 * 1024).Where(static i => i % 10 > 8).Skip(5).Take(450).Select(static i => (long)i)];
        for (int run = 0; run < 5; run++)
        {
            int begun = 0;
            WorkWatch watch = new()
            {
                Begins = item =>
                {
                    Interlocked.Increment(ref begun);
                    if (item != late) return;
                    // Until all others that may be ahead of it are done with.
                    SpinWait.SpinUntil(() => Volatile.Read(ref begun) >= late + 4, TimeSpan.FromMilliseconds(500));
                    Thread.Sleep(10);
                },
            };
            CompiledQuery query = CompiledQuery.Create(LogicalPlan.NewLimit(odd, 5, 450), [SourceBinding.NewTable(table)], new(BlockRows: 256, MorselRows: 1024, Threads: 4) { Work = watch });
            using IBatchStream stream = query.Execute();
            Assert.Equal(expected, Tables.Rows(stream).Select(static r => Convert.ToInt64(r[0])));
        }
    }
}
