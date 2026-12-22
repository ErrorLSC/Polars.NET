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
    private ParquetBatchSource Write(string name, List<RecordBatch> batches, int files)
    {
        string folder = Path.Combine(_directory, name);
        Directory.CreateDirectory(folder);
        foreach (var (f, some) in batches.Chunk((batches.Count + files - 1) / files).Index())
        {
            using ParquetWriter writer = ParquetWriter.Create(Path.Combine(folder, $"{f:000}.parquet"), batches[0].Schema, new ParquetWriteOptions { RowGroupRows = 500 });
            foreach (RecordBatch batch in some) writer.Write(batch);
        }
        return ParquetBatchSource.Open(folder);
    }

    private static List<object?[]> Run(LogicalPlan plan, IBatchSource[] sources, int threads)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [.. sources.Select(static s => SourceBinding.NewTable(s))], new(Threads: threads, BlockRows: 256, MorselRows: 1024));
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
