using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Seseragi.Files.Parquet;
using Microsoft.FSharp.Collections;
using Seseragi.Files.Tests;

namespace Inazuma.Tests;

/// <summary>Parquet files as tables: the plans' rows are those of the same rows in memory, whatever the reader does of the work.</summary>
public sealed class ParquetSourceTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("inazuma-parquet").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Int(int value) => ScalarExpr.NewLiteral(LiteralValue.NewInt32(value));

    private static ScalarExpr Bin(BinaryOp op, ScalarExpr l, ScalarExpr r) => ScalarExpr.NewBinary(op, l, r);

    private static LogicalPlan Scan(int slot = 0) => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), Tables.Schema);

    private static List<RecordBatch> Batches(Row[] rows)
    {
        List<RecordBatch> batches = [];
        foreach (Row[] some in rows.Chunk(700))
        {
            using ArrowRowBuilder<Row> builder = new();
            builder.AppendRange(some);
            batches.Add(builder.ExportBatch());
        }
        return batches;
    }

    // The batches as files, a few of them in each, with row groups of a few hundred rows.
    private ParquetBatchSource Write(string name, List<RecordBatch> batches, int files) => Write(name, batches, files, new ParquetWriteOptions { RowGroupRows = 500 });

    private ParquetBatchSource Write(string name, List<RecordBatch> batches, int files, ParquetWriteOptions options)
    {
        string folder = Path.Combine(_directory, name);
        Directory.CreateDirectory(folder);
        foreach (var (f, some) in batches.Chunk((batches.Count + files - 1) / files).Index())
        {
            using ParquetWriter writer = ParquetWriter.Create(Path.Combine(folder, $"{f:000}.parquet"), batches[0].Schema, options);
            foreach (RecordBatch batch in some) writer.Write(batch);
        }
        return ParquetBatchSource.Open(folder);
    }

    private static List<object?[]> Run(LogicalPlan plan, IBatchSource[] sources, int threads, EngineOptions? options = null)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [.. sources.Select(static s => SourceBinding.NewTable(s))], (options ?? new(BlockRows: 256, MorselRows: 1024)) with { Threads = threads });
        using IBatchStream stream = query.Execute();
        return Tables.Rows(stream);
    }

    [Fact]
    public void FiltersAndJoins_GiveTheRowsOfTheSameTableInMemory()
    {
        Random random = new(1);
        Row[] rows = [.. Enumerable.Range(0, 6000).Select(i => Tables.Random(random, 0.1) with { L = i })];
        List<RecordBatch> batches = Batches(rows);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write("rows", batches, 3);
            Assert.Equal(batches.Sum(static b => (long)b.Length), files.EstimatedRows!.Value);
            RandomExpressions expressions = new(random);
            (string, LogicalType)[] columns = [.. Tables.Schema.Fields.Select(static f => (f.Name, f.DataType))];
            for (int round = 0; round < 150; round++)
            {
                LogicalPlan plan = LogicalPlan.NewFilter(Scan(), expressions.Of(LogicalTypes.Boolean, columns, random.Next(1, 4)));
                if (random.Next(2) == 0) plan = LogicalPlan.NewFilter(LogicalPlan.NewRename(plan, ListModule.OfArray(["I"]), ListModule.OfArray(["i2"])), Bin(BinaryOp.GtEq, Col("i2"), Int(random.Next(-6, 6))));
                if (random.Next(3) == 0) plan = LogicalPlan.NewLimit(plan, random.Next(5), (uint)random.Next(1, 400));
                if (random.Next(3) == 0) plan = LogicalPlan.NewFilter(plan, Bin(BinaryOp.Lt, Col("L"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(random.Next(6000)))));
                if (random.Next(2) == 0)
                {
                    // Few keys, near one another: their range goes to the files.
                    int from = random.Next(6000);
                    LogicalPlan few = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.And, Bin(BinaryOp.GtEq, Col("L"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(from))), Bin(BinaryOp.Lt, Col("L"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(from + random.Next(300))))));
                    JoinKind kind = random.Next(4) switch { 0 => JoinKind.Inner, 1 => JoinKind.Semi, 2 => JoinKind.Left, _ => JoinKind.Anti };
                    string key = random.Next(3) switch { 0 => "L", 1 => "Day", _ => "S" };
                    if (key == "L" || kind.IsSemi || kind.IsAnti)
                        plan = LogicalPlan.NewJoin(plan, few, ListModule.OfArray([Col(key)]), ListModule.OfArray([Col(key)]), kind, null, JoinKeyCoalescing.KeepBoth, random.Next(2) == 0, true);
                }
                int threads = random.Next(1, 5);
                List<object?[]> expected = Run(plan, [memory], threads), actual = Run(plan, [files], threads);
                Assert.Equal(expected.Count, actual.Count);
                for (int i = 0; i < expected.Count; i++)
                {
                    if (!expected[i].SequenceEqual(actual[i])) Assert.Fail($"round {round}, row {i}: {string.Join(", ", actual[i])}, not {string.Join(", ", expected[i])}\n{IrOps.Format(plan)}");
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>
    /// A join tells the files' reader which rows it keeps (<see cref="JoinKeyTest"/>): the reader decodes the key columns, asks, and
    /// gives the engine the rows with a match alone; the plan's rows are those of the same tables in memory, where no one is told.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AJoin_TellsTheFilesWhichRowsItKeeps(bool pageIndex)
    {
        Random random = new(pageIndex ? 3 : 4);
        // 30000 rows whose keys are spread over 0..5999; the other side has a few hundred of them, and nulls.
        Row[] rows = [.. Enumerable.Range(0, 30_000).Select(i => Tables.Random(random, 0.05) with { I = i, L = random.Next(20) == 0 ? null : random.Next(6000), T = $"key {random.Next(6000)}" })];
        Row[] few = [.. Enumerable.Range(0, 400).Select(i => Tables.Random(random, 0.05) with { I = i, L = i == 9 ? null : random.Next(6000), T = i == 11 ? null : $"key {random.Next(6000)}" })];
        Row[] many = [.. Enumerable.Range(0, 9000).Select(i => Tables.Random(random, 0) with { I = i, L = 1000 + i % 4500 * 2 })]; // more keys than are asked for one by one, with gaps
        Row[] quarter = [.. Enumerable.Range(0, 1500).Select(i => Tables.Random(random, 0) with { I = i, L = random.Next(6000) })]; // keys asked for one by one, of a quarter of the rows
        List<RecordBatch> batches = Batches(rows), fewBatches = Batches(few), manyBatches = Batches(many), quarterBatches = Batches(quarter);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches), small = new("few", fewBatches[0].Schema, fewBatches), large = new("many", manyBatches[0].Schema, manyBatches), listed = new("quarter", quarterBatches[0].Schema, quarterBatches);
            ParquetBatchSource files = Write($"joined-{pageIndex}", batches, 3, new ParquetWriteOptions { RowGroupRows = 4000, DataPageRows = 700, PageIndex = pageIndex });
            EngineOptions told = new(BlockRows: 256, MorselRows: 1024, Build: JoinSide.Right, KeyTestRows: 0), untold = told with { KeyTestRows = long.MaxValue };
            LogicalPlan Join(JoinKind kind, bool nullsEqual, int right, params string[] keys) => JoinOf(Scan(), kind, nullsEqual, right, keys);
            LogicalPlan JoinOf(LogicalPlan left, JoinKind kind, bool nullsEqual, int right, params string[] keys) => LogicalPlan.NewJoin(left, Scan(right), ListModule.OfSeq(keys.Select(Col)), ListModule.OfSeq(keys.Select(Col)), kind,
                Microsoft.FSharp.Core.FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, nullsEqual, false);
            LogicalPlan late = LogicalPlan.NewFilter(Scan(), ScalarExpr.NewBinary(BinaryOp.GtEq, Col("I"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(9000))));
            (string Name, LogicalPlan Plan, int Tests)[] cases =
            [
                ("two keys", Join(JoinKind.Inner, false, 1, "L", "S"), 1),
                ("a string key", Join(JoinKind.Semi, false, 1, "T"), 1),
                ("a string key, nulls equal", Join(JoinKind.Inner, true, 1, "T"), 1),
                ("a key and nulls equal", Join(JoinKind.Semi, true, 1, "L"), 1),
                ("many keys with gaps", Join(JoinKind.Semi, false, 2, "L"), 1),
                ("few keys: asked for one by one", Join(JoinKind.Inner, false, 1, "L"), 0),
                // Beside a filter of the plan, and beside keys asked for one by one: the files read the test's columns after those, for the rows they keep.
                ("a filter of the plan and a string key", JoinOf(late, JoinKind.Semi, false, 1, "T"), 1),
                ("a filter of the plan and two keys", JoinOf(late, JoinKind.Inner, false, 1, "L", "S"), 1),
                ("keys asked for one by one and a string key", JoinOf(Join(JoinKind.Semi, false, 3, "L"), JoinKind.Semi, false, 1, "T"), 1),
                ("a left join", Join(JoinKind.Left, false, 1, "L", "S"), 0),
                ("an anti join", Join(JoinKind.Anti, false, 1, "T"), 0),
            ];
            foreach (var (name, plan, tests) in cases)
            {
                foreach (int threads in (int[])[1, 4])
                {
                    IBatchSource[] others = [small, large, listed];
                    List<object?[]> expected = Run(plan, [memory, .. others], threads, untold);
                    Counted counted = new(files), whole = new(files);
                    List<object?[]> actual = Run(plan, [counted, .. others], threads, told), without = Run(plan, [whole, .. others], threads, untold);
                    string where = $"{name}, {threads} threads";
                    foreach (List<object?[]> got in (List<object?[]>[])[actual, without])
                    {
                        Assert.True(expected.Count == got.Count, $"{where}: {got.Count} rows, not {expected.Count}");
                        string[] a = [.. expected.Select(static r => string.Join("|", r)).Order(StringComparer.Ordinal)], b = [.. got.Select(static r => string.Join("|", r)).Order(StringComparer.Ordinal)];
                        Assert.True(a.SequenceEqual(b), where);
                    }
                    Assert.Equal(tests, counted.Reads.Single().Tests.Count);
                    Assert.Empty(whole.Reads.Single().Tests);
                    if (tests == 0) continue;
                    // The rows the join drops are not given: those it keeps are few (each key of the other side has some five rows here).
                    long kept = plan is LogicalPlan.Join { how.IsSemi: true } ? expected.Count : expected.Select(static r => r[0]).Distinct().Count();
                    Assert.True(counted.Rows == kept, $"{where}: the files gave {counted.Rows} rows, the join keeps {kept} of them");
                    Assert.True(2 * whole.Rows > 3 * counted.Rows, $"{where}: {whole.Rows} rows without the test, {counted.Rows} with it");
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches.Concat(fewBatches).Concat(manyBatches).Concat(quarterBatches)) batch.Dispose();
        }
    }

    /// <summary>
    /// Read by awaiting, the files' reader decodes ahead on threads of its own, and is let go without being waited for: it asks the
    /// join's table while the query runs, and may ask after the query is gone, when every row passes and no one reads what was freed.
    /// </summary>
    [Fact]
    public async Task AJoinsTable_IsAskedByAReaderThatMayOutliveTheQuery()
    {
        Random random = new(8);
        Row[] rows = [.. Enumerable.Range(0, 40_000).Select(i => Tables.Random(random, 0.05) with { I = i, L = random.Next(2000), T = $"key {random.Next(2000)}" })];
        Row[] few = [.. Enumerable.Range(0, 300).Select(i => Tables.Random(random, 0.05) with { I = i, L = random.Next(2000), T = $"key {random.Next(2000)}" })];
        List<RecordBatch> batches = Batches(rows), fewBatches = Batches(few);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches), small = new("few", fewBatches[0].Schema, fewBatches);
            ParquetBatchSource files = Write("outlived", batches, 4, new ParquetWriteOptions { RowGroupRows = 1000 });
            LogicalPlan plan = LogicalPlan.NewJoin(Scan(), Scan(1), ListModule.OfArray([Col("L"), Col("T")]), ListModule.OfArray([Col("L"), Col("T")]), JoinKind.Semi,
                Microsoft.FSharp.Core.FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, true, false);
            // Batches of a few rows: the first is there long before the files are read to their end.
            EngineOptions told = new(BlockRows: 256, MorselRows: 1024, BatchRows: 4, Threads: 4, Build: JoinSide.Right, KeyTestRows: 0);
            string[] expected = [.. Run(plan, [memory, small], 4, told with { KeyTestRows = long.MaxValue }).Select(static r => string.Join("|", r)).Order(StringComparer.Ordinal)];
            Assert.NotEmpty(expected);
            for (int round = 0; round < 40; round++)
            {
                Counted counted = new(files);
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(counted), SourceBinding.NewTable(small)], told);
                using IBatchStream stream = query.Execute();
                List<string> got = [];
                while (await stream.ReadNextRecordBatchAsync() is { } batch)
                {
                    using (batch)
                    {
                        for (int i = 0; i < batch.Length; i++) got.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(c => Tables.Value(batch.Column(c), i))));
                    }
                    if (round % 4 != 0) break; // left after the first rows: the reader is still at work
                }
                Assert.Single(counted.Reads.Single().Tests);
                if (round % 4 == 0) Assert.True(expected.SequenceEqual(got.Order(StringComparer.Ordinal)), $"round {round}: {got.Count} rows, not {expected.Length}");
            }
            await Task.Delay(300); // what was read ahead is let go of by then
        }
        finally
        {
            foreach (RecordBatch batch in batches.Concat(fewBatches)) batch.Dispose();
        }
    }

    /// <summary>What the reader filters by itself the engine does not look at again, and reads no column for.</summary>
    [Fact]
    public void AFilterTheReaderApplies_IsNoStep()
    {
        List<RecordBatch> batches = Batches([.. Enumerable.Range(0, 2000).Select(static i => Tables.Random(new Random(i), 0) with { I = i })]);
        try
        {
            ParquetBatchSource files = Write("steps", batches.Take(1).ToList(), 1);
            // The year is the engine's to work out.
            ScalarExpr year = ScalarExpr.NewFunction(ScalarFunction.DtYear, ListModule.OfArray([Col("Day")]), LogicalTypes.Int32);
            LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.And, Bin(BinaryOp.Gt, Col("I"), Int(5)), Bin(BinaryOp.Gt, year, Int(1969)))), ListModule.OfArray([Tuple.Create("L", Col("L"))]));
            Pipeline pipeline = PlanBinder.Bind(plan, [SourceBinding.NewTable(files)]).Stages[0].Pipelines[0];
            Assert.Equal("(col(\"I\") > 5)", IrOps.Format(pipeline.Filter!));
            Assert.Single(pipeline.Steps.OfType<FilterStep>());
            Assert.Equal(["Day", "L"], pipeline.Columns.Select(static c => c.Name).Order());
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>A few row groups stand for the others where values are spread, not where they come in order.</summary>
    [Fact]
    public void ASample_IsTakenOfColumnsSpreadOverTheFiles()
    {
        Random random = new(6);
        List<RecordBatch> batches = Batches([.. Enumerable.Range(0, 7000).Select(i => new Row(random.Next(50), i, i % 2 == 0 ? null : (short)1, null, null, null, $"text {random.Next(20)}", $"text {i / 700}", null, new DateOnly(2000, 1, 1).AddDays(i / 10), null, random.Next(100) / 4m))]);
        try
        {
            ParquetBatchSource files = Write("sample", batches, 2);
            ColumnStatistics Of(string column) => files.TryGetColumnStatistics(column)!.Value;
            Assert.InRange(Of("I").DistinctCount!.Value, 45, 55);
            Assert.InRange(Of("T").DistinctCount!.Value, 19, 21);
            Assert.NotNull(Of("M").Histogram);
            foreach (string inOrder in (string[])["L", "Day"])
            {
                Assert.Null(Of(inOrder).Histogram);
                Assert.Null(Of(inOrder).DistinctCount);
                Assert.NotNull(Of(inOrder).Max);
            }
            Assert.Null(files.TryGetColumnStatistics("V"));
            Assert.Equal(0.5, Of("S").NullFraction!.Value, 3);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>The file's path and its rows' numbers come with every batch of the reader: a plan sees them only where it asks.</summary>
    [Fact]
    public void ColumnsOfTheFilesThemselves_AreReadWhereAskedFor()
    {
        List<RecordBatch> batches = Batches([.. Enumerable.Range(0, 1400).Select(static i => new Row(i, 1399 - i, null, null, null, null, null, null, null, null, null, null))]);
        try
        {
            Write("own", batches, 2);
            using ParquetDataset dataset = ParquetDataset.Open(Path.Combine(_directory, "own"), new ParquetDatasetOptions { FilePathColumn = "file", FileRowIndexColumn = "at" });
            ParquetBatchSource files = new("own", dataset);
            LogicalPlan scan = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), files.Schema);
            LogicalPlan Project(LogicalPlan input, params string[] columns) => LogicalPlan.NewProject(input, ListModule.OfSeq(columns.Select(static c => Tuple.Create(c, Col(c)))));
            Assert.Equal(1400, Run(Project(scan, "L", "I"), [files], 2).Count);
            Assert.Equal([1400u], Run(LogicalPlan.NewProject(scan, ListModule.OfArray([Tuple.Create("n", ScalarExpr.NewAggregation(AggKind.Len, null, false))])), [files], 2).Single());
            Assert.Equal(1400, Run(Project(LogicalPlan.NewFilter(scan, Bin(BinaryOp.LtEq, Col("at"), Col("L"))), "I"), [files], 1).Count + Run(Project(LogicalPlan.NewFilter(scan, Bin(BinaryOp.Gt, Col("at"), Col("L"))), "I"), [files], 1).Count);
            Assert.Equal(0L, Run(Project(LogicalPlan.NewLimit(scan, 0, 1), "at", "file"), [files], 1).Single()[0]);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    [Fact]
    public void TheFooters_TellRowsAndRanges()
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(static i => new Row(i % 7 == 0 ? null : i - 1000, i * 3L, null, null, i / 2f, -i / 4.0, "x", null, null, new DateOnly(1990, 1, 1).AddDays(i), null, null))];
        List<RecordBatch> batches = Batches(rows);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write("footers", batches, 2);
            foreach (string column in (string[])["I", "L", "Day"]) Assert.Equal(memory.TryGetColumnRange(column)!.Value, files.TryGetColumnRange(column)!.Value);
            Assert.Null(files.TryGetColumnRange("T"));
            Assert.Null(files.TryGetColumnRange("none"));
            ColumnStatistics whole = files.TryGetColumnStatistics("I")!.Value;
            Assert.InRange(whole.NullFraction!.Value, 0.13, 0.16);
            Assert.Equal(1.0, files.TryGetColumnStatistics("S")!.Value.NullFraction!.Value);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }
}
