using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Data.Building;
using Microsoft.FSharp.Core;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

/// <summary>
/// Rows of a source behind steps that only leave some out: a morsel of which every row is kept is a piece of the source's batch,
/// sharing its memory; any other is copied, what was kept of it before the first row left out as what comes after; the same rows
/// either way, in their order. And what a stream that feeds a join's merge makes of its pieces.
/// </summary>
[Collection(nameof(MemoryTests))]
public sealed class KeptTests
{
    private static bool Shares(RecordBatch result, List<RecordBatch> source) =>
        result.Arrays.Any(a => a.Data.Buffers.Length > 1 && !a.Data.Buffers[1].IsEmpty && source.Any(b => b.Arrays.Any(s => s.Data.Buffers.Length > 1 && s.Data.Buffers[1].Memory.Equals(a.Data.Buffers[1].Memory))));

    private static List<object?[]> Values(RecordBatch batch) =>
        [.. Enumerable.Range(0, batch.Length).Select(i => (object?[])[.. Enumerable.Range(0, batch.ColumnCount).Select(c => Tables.Value(batch.Column(c), i))])];

    // Awaited or waited for, by turns.
    private static void Read(IBatchStream stream, List<RecordBatch> results)
    {
        for (bool async = false; (async ? stream.ReadNextRecordBatchAsync().AsTask().GetAwaiter().GetResult() : stream.ReadNextRecordBatch()) is { } batch; async = !async) results.Add(batch);
    }

    private static ScalarExpr And(ScalarExpr l, ScalarExpr r) => Bin(BinaryOp.And, l, r);

    /// <summary>
    /// Filters by the place of a row (its number as a column of the table, or the number the engine gives it): all rows, a stretch of
    /// them, all but one, all but a stretch, the two ends. Columns of the table in any order, some twice, are the rows the filter
    /// keeps, in their order, whatever the blocks, the morsels, the threads and the batches of the table; whole morsels share the
    /// table's memory where a slice can hold it, and the results outlive the table.
    /// </summary>
    [Fact]
    public void RandomFilters_GiveTheRowsTheyKeep_WholeMorselsAsTheyLie()
    {
        List<string> wrong = [];
        long shared = 0, copied = 0, both = 0, numbered = 0, sourceFirst = 0;
        string[] names = [.. Tables.Schema.Fields.Select(static f => f.Name)];
        int[] lengths = [0, 1, 64, 65, 700, 2500, 6000];
        for (int round = 0; round < 1500; round++)
        {
            Random random = new(47000000 + round);
            int count = lengths[random.Next(lengths.Length)];
            // I: the place of the row.
            Row[] rows = [.. Enumerable.Range(0, count).Select(i => Tables.Random(random, random.Next(3) * 0.3) with { I = i })];
            int a = random.Next(count + 1), b = random.Next(count + 1);
            if (a > b) (a, b) = (b, a);
            bool byNumber = random.Next(4) == 0;
            string place = byNumber ? "n" : "I";
            ScalarExpr At(int row) => byNumber ? Lit(LiteralValue.NewUInt32((uint)row)) : Int(row);
            int kind = random.Next(6);
            var (predicate, keeps) = kind switch
            {
                0 => (Bin(BinaryOp.GtEq, Col(place), At(0)), (Func<int, bool>)(static _ => true)),
                1 => (And(Bin(BinaryOp.GtEq, Col(place), At(a)), Bin(BinaryOp.Lt, Col(place), At(b))), i => i >= a && i < b),
                2 => (Bin(BinaryOp.NotEq, Col(place), At(a)), i => i != a),
                3 => (Bin(BinaryOp.Or, Bin(BinaryOp.Lt, Col(place), At(a)), Bin(BinaryOp.GtEq, Col(place), At(b))), i => i < a || i >= b),
                4 => (Bin(BinaryOp.Lt, Col(place), At(b)), i => i < b),
                _ => (And(Bin(BinaryOp.NotEq, Col(place), At(a)), Bin(BinaryOp.NotEq, Col(place), At(b))), i => i != a && i != b),
            };
            int[] picked = [.. Enumerable.Range(0, random.Next(1, 6)).Select(_ => random.Next(names.Length))];
            LogicalPlan input = byNumber ? LogicalPlan.NewWithRowIndex(Scan(), "n", FSharpOption<uint>.None) : Scan();
            LogicalPlan plan = Project(LogicalPlan.NewFilter(input, predicate), [.. picked.Select((p, i) => (random.Next(2) == 0 && picked.Count(q => q == p) == 1 ? names[p] : $"c{i}", Col(names[p])))]);
            int block = random.Next(2) == 0 ? 64 : 128;
            EngineOptions options = new(block, BatchRows: random.Next(3) switch { 0 => 1, 1 => 256, _ => 65536 }, Threads: random.Next(3) switch { 0 => 1, 1 => 2, _ => 5 }, MorselRows: block << random.Next(4),
                PassRows: random.Next(3) switch { 0 => 1, 1 => 100, _ => 8192 });
            string What() => $"round {round}, kind {kind}, rows {a} and {b} of {count}, {options}\n{IrOps.Format(plan)}";
            List<RecordBatch> source = Tables.Batches(random, rows), results = [];
            try
            {
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(new MemoryBatchSource("rows", source[0].Schema, source))], options);
                using (IBatchStream stream = query.Execute())
                {
                    Read(stream, results);
                }
                long sharedBefore = shared, copiedBefore = copied;
                foreach (RecordBatch result in results)
                {
                    if (Shares(result, source)) shared++;
                    else copied++;
                    foreach (IArrowArray column in result.Arrays)
                    {
                        if (column.Data.NullCount != Enumerable.Range(0, column.Length).Count(column.IsNull)) wrong.Add($"a column of {column.Length} rows says {column.Data.NullCount} nulls\n{What()}");
                    }
                }
                if (shared > sharedBefore && copied > copiedBefore) both++;
                if (byNumber) numbered++;
                // The table goes before the results, in half the rounds: what they share with it they hold.
                if (random.Next(2) == 0)
                {
                    foreach (RecordBatch batch in source) batch.Dispose();
                    source.Clear();
                    sourceFirst++;
                }
                Model whole = Start(rows);
                Model model = new([.. picked.Select(p => whole.Columns[p])], [.. whole.Rows.Where((_, i) => keeps(i)).Select(r => (object?[])[.. picked.Select(p => r[p])])]);
                List<object?[]> values = [];
                foreach (RecordBatch result in results)
                {
                    values.AddRange(Values(result));
                    result.Dispose();
                }
                results.Clear();
                if (Difference(model, values) is { } difference) wrong.Add($"{difference}\n{What()}");
            }
            catch (Exception e)
            {
                wrong.Add($"{e}\n{What()}");
            }
            finally
            {
                foreach (RecordBatch batch in results) batch.Dispose();
                foreach (RecordBatch batch in source) batch.Dispose();
            }
        }
        if (wrong.Count > 0) Assert.Fail($"{wrong.Count} filters went wrong:\n{string.Join("\n\n", wrong.OrderBy(static w => w.Length).Take(5))}");
        Assert.True(shared > 500 && copied > 500 && both > 100 && numbered > 100 && sourceFirst > 100, $"{shared} batches shared, {copied} copied, both in {both} rounds, rows numbered in {numbered}, the table disposed first {sourceFirst} times");
    }

    /// <summary>
    /// One batch of 4096 rows, morsels of 1024, blocks of 128, behind a filter that keeps the rows before 2500 but row 1500: the first
    /// morsel is the table's own memory; of the second the blocks before the one row 1500 lies in were remembered and are copied when
    /// it is met, with the rest; of the third the rows before 2500 are; the fourth gives nothing. Columns in another order than the
    /// table's, one twice, with the column the filter reads between them in the table.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void AMorselKeptWholeIsThePieceOfItsBatch_AnyOtherIsCopiedInItsOrder(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 4096).Select(static i => new Row(i, 3L * i, (short)(i % 100), null, null, null, i % 7 == 0 ? null : $"a text of row {i}, long", $"v{i}", null, null, null, null))];
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        List<RecordBatch> source = [ArrowBatches.SliceShared(all.Schema, [.. all.Arrays], 0, all.Length)];
        try
        {
            LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), And(Bin(BinaryOp.Lt, Col("I"), Int(2500)), Bin(BinaryOp.NotEq, Col("I"), Int(1500)))),
                ("T", Col("T")), ("L", Col("L")), ("again", Col("T")), ("S", Col("S")));
            foreach (int passRows in (int[])[512, 8192])
            {
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, source))], new(BlockRows: 128, Threads: threads, MorselRows: 1024, PassRows: passRows));
                List<RecordBatch> results = [];
                try
                {
                    using (IBatchStream stream = query.Execute())
                    {
                        while (stream.ReadNextRecordBatch() is { } batch) results.Add(batch);
                    }
                    // From 512 rows on: the first morsel as it lies, then what was copied of the two after it, put together. With 8192 no
                    // morsel is long enough to be handed on: all is copied into one batch.
                    Assert.Equal(passRows == 512 ? [1024, 1475] : [2499], results.Select(static r => r.Length));
                    Assert.Equal(passRows == 512 ? [true, false] : [false], results.Select(r => Shares(r, source)));
                    Row[] kept = [.. rows.Where(static r => r.I < 2500 && r.I != 1500)];
                    Assert.Equal(kept.Select(static r => ((object?)r.T, (object?)r.L, (object?)r.T, (object?)r.S)), results.SelectMany(Values).Select(static v => (v[0], v[1], v[2], v[3])));
                }
                finally
                {
                    foreach (RecordBatch batch in results) batch.Dispose();
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in source) batch.Dispose();
        }
    }

    /// <summary>
    /// A block of which no row is kept, between blocks kept whole (the filter leaves out rows 128 to 255, a block exactly): nothing is
    /// appended for it, and the morsel is no piece of the batch: its rows kept are copied, without those. The morsel after it is one.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void ABlockWithoutARowAmongBlocksKeptWhole_IsLeftOut(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 2048).Select(static i => new Row(i, 3L * i, null, null, null, null, $"a text of row {i}, long", null, null, null, null, null))];
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        List<RecordBatch> source = [all];
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Or, Bin(BinaryOp.Lt, Col("I"), Int(128)), Bin(BinaryOp.GtEq, Col("I"), Int(256)))), ("L", Col("L")), ("T", Col("T")));
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, source))], new(BlockRows: 128, Threads: threads, MorselRows: 1024, PassRows: 512));
        List<RecordBatch> results = [];
        try
        {
            using (IBatchStream stream = query.Execute())
            {
                while (stream.ReadNextRecordBatch() is { } batch) results.Add(batch);
            }
            Assert.Equal([896, 1024], results.Select(static r => r.Length));
            Assert.Equal([false, true], results.Select(r => Shares(r, source)));
            Assert.Equal(rows.Where(static r => r.I is < 128 or >= 256).Select(static r => ((object?)r.L, (object?)r.T)), results.SelectMany(Values).Select(static v => (v[0], v[1])));
        }
        finally
        {
            foreach (RecordBatch batch in results) batch.Dispose();
        }
    }

    /// <summary>
    /// A morsel of fewer rows than are handed on as they lie (the 50 rows a batch ends in, all kept, where the filter leaves out the
    /// 1024 before them) goes on as it comes: its strings are copied, for a few rows hold no batch.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void AShortMorselKeptWhole_IsCopiedAsFewRowsAre(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 1074).Select(static i => new Row(i, i, null, null, null, null, $"a text of row {i}, long", null, null, null, null, null))];
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        object held = OwnerOf(all.Column(all.Schema.GetFieldIndex("T")).Data.Buffers[^1])!;
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(1024))), ("T", Col("T")), ("I", Col("I")));
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, [all]))], new(BlockRows: 128, Threads: threads, MorselRows: 1024, PassRows: 512));
        using IBatchStream stream = query.Execute();
        using RecordBatch result = stream.ReadNextRecordBatch()!;
        Assert.Equal(50, result.Length);
        Assert.Equal(rows.Skip(1024).Select(static r => (object?)r.T), Values(result).Select(static v => v[0]));
        Assert.DoesNotContain(result.Column(0).Data.Buffers.Skip(2), b => ReferenceEquals(OwnerOf(b), held));

        static object? OwnerOf(ArrowBuffer buffer) => System.Runtime.InteropServices.MemoryMarshal.TryGetMemoryManager(buffer.Memory, out Kaminari.Sazanami.Arrow.Interop.NativeBufferMemory? memory) ? memory.Owner : null;
    }

    /// <summary>
    /// A morsel of 128 blocks whose one row left out lies near its end: the blocks before it are copied as they would have been had
    /// each been copied as it came: the strings of the first ones copied too (a few rows hold no batch), those of the later ones
    /// shared with the table, from an eighth of the rows on.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void BlocksRememberedAreCopiedAsTheyWouldHaveBeen_TheirStringsSharedFromAnEighthOn(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 8192).Select(static i => new Row(i, i, null, null, null, null, $"a text of row {i}, long", null, null, null, null, null))];
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        object held = OwnerOf(all.Column(all.Schema.GetFieldIndex("T")).Data.Buffers[^1])!;
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.NotEq, Col("I"), Int(8000))), ("T", Col("T")), ("I", Col("I")));
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, [all]))], new(BlockRows: 64, Threads: threads, MorselRows: 8192, PassRows: 4096));
        using IBatchStream stream = query.Execute();
        using RecordBatch result = stream.ReadNextRecordBatch()!;
        Assert.Equal(8191, result.Length);
        Assert.Equal(rows.Where(static r => r.I != 8000).Select(static r => ((object?)r.T, (object?)r.I)), Values(result).Select(static v => (v[0], v[1])));
        // The strings of the blocks that came before an eighth of the rows was kept (rows 0 to 959: the block that makes it 1024 is
        // shared already) lie in memory of the result's own, the later ones in the table's.
        ArrayData text = result.Column(0).Data;
        ReadOnlySpan<int> views = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(text.Buffers[1].Span); // of each: length, prefix, buffer, offset
        for (int i = 0; i < result.Length; i++)
        {
            bool shared = ReferenceEquals(held, OwnerOf(text.Buffers[2 + views[4 * (text.Offset + i) + 2]]));
            Assert.True(shared == i >= 960, $"row {i} {(shared ? "shares the table's memory" : "was copied")}");
        }

        static object? OwnerOf(ArrowBuffer buffer) => System.Runtime.InteropServices.MemoryMarshal.TryGetMemoryManager(buffer.Memory, out Kaminari.Sazanami.Arrow.Interop.NativeBufferMemory? memory) ? memory.Owner : null;
    }

    /// <summary>
    /// A failure in a morsel whose first blocks were remembered: the query fails with it, nothing is given of the rows remembered,
    /// and nothing is left held.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public void AFailureBehindBlocksKeptWhole_FailsTheQuery(int threads)
    {
        // S + 32000 as a 16-bit number: beyond it in row 900 alone.
        Row[] rows = [.. Enumerable.Range(0, 2048).Select(static i => new Row(i, i, (short)(i == 900 ? 1000 : 1), null, null, null, $"a text of row {i}, long", null, null, null, null, null))];
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange(rows);
        using RecordBatch all = builder.ExportBatch();
        ScalarExpr sum = ScalarExpr.NewCast(Bin(BinaryOp.Add, ScalarExpr.NewCast(Col("S"), LogicalTypes.Int32, true), Int(32000)), LogicalTypes.Int16, true);
        LogicalPlan plan = Project(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, sum, Lit(LiteralValue.NewInt16(0)))), ("T", Col("T")), ("I", Col("I")));
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(new MemoryBatchSource("rows", all.Schema, [all]))], new(BlockRows: 128, BatchRows: 100, Threads: threads, MorselRows: 1024, PassRows: 256));
        long before = Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes, given = 0;
        using (IBatchStream stream = query.Execute())
        {
            Assert.ThrowsAny<Exception>(() =>
            {
                while (stream.ReadNextRecordBatch() is { } batch)
                {
                    given += batch.Length;
                    batch.Dispose();
                }
            });
        }
        // (Batches of 100 rows: rows copied before the failure would have filled some.)
        Assert.Equal(0, given);
        Assert.Equal(before, Kaminari.Sazanami.Buffers.NativeMemoryLedger.Bytes);
    }

    /// <summary>
    /// A side of a merged join behind a filter that keeps every other row: what a thread made of a morsel is a batch of the side as it
    /// is from <see cref="EngineOptions.PassRows"/> rows on (an item of the merge each), and put together with its neighbours below
    /// that; the join's rows are the hashed join's either way.
    /// </summary>
    [Theory]
    [InlineData(256, 4)]
    [InlineData(8192, 1)]
    public void PiecesOfASideAreItsBatches_FromPassRowsOn(int passRows, int items)
    {
        using MergeJoinTests.Made made = new();
        IBatchSource[] sources =
        [
            made.Of([.. Enumerable.Range(0, 4096).Select(static i => MergeJoinTests.R(i, i % 2, $"a text of the left row {i}, long"))], 1024, MergeJoinTests.s_byI),
            made.Of([.. Enumerable.Range(0, 4096).Select(static i => MergeJoinTests.R(i, i))], 1024, MergeJoinTests.s_byI),
        ];
        LogicalPlan left = LogicalPlan.NewFilter(MergeJoinTests.Scan(0), Bin(BinaryOp.Eq, Col("L"), Lit(LiteralValue.NewInt64(0))));
        LogicalPlan plan = MergeJoinTests.Join(left, MergeJoinTests.Scan(1), ["I"], JoinKind.Inner);
        MergingWatch watch = new();
        EngineOptions options = new(BlockRows: 64, Threads: 4, MorselRows: 1024, PassRows: passRows) { Merging = watch };
        List<string> merged = MergeJoinTests.Rows(plan, sources, options, 1);
        Assert.Equal(2048, merged.Count);
        Assert.Equal(MergeJoinTests.Rows(plan, sources, options with { Merge = false, Group = false, Merging = null }, 0), merged);
        Assert.Equal(items, watch.Items);
    }
}
