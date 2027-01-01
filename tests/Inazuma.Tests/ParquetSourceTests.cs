using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Seseragi.Files.IO;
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
        return ParquetBatchSource.Open(folder, declaredOrder: DeclaredOrder.Check); // what these tests are of; not the default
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
        Row[] sixth = [.. Enumerable.Range(0, 5000).Select(i => rows[6 * i] with { L = i % 3 == 0 ? rows[6 * i].L : 10_000 + i })]; // of a key's columns one has every sixth of the values, too many to be asked for one by one
        List<RecordBatch> batches = Batches(rows), fewBatches = Batches(few), manyBatches = Batches(many), quarterBatches = Batches(quarter), sixthBatches = Batches(sixth);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches), small = new("few", fewBatches[0].Schema, fewBatches), large = new("many", manyBatches[0].Schema, manyBatches), listed = new("quarter", quarterBatches[0].Schema, quarterBatches), marked = new("sixth", sixthBatches[0].Schema, sixthBatches);
            ParquetBatchSource files = Write($"joined-{pageIndex}", batches, 3, new ParquetWriteOptions { RowGroupRows = 4000, DataPageRows = 700, PageIndex = pageIndex });
            EngineOptions told = new(BlockRows: 256, MorselRows: 1024, Build: JoinSide.Right, KeyTestRows: 0) { KeyRows = 0 }, untold = told with { KeyTestRows = long.MaxValue };
            LogicalPlan Join(JoinKind kind, bool nullsEqual, int right, params string[] keys) => JoinOf(Scan(), kind, nullsEqual, right, keys);
            LogicalPlan JoinOf(LogicalPlan left, JoinKind kind, bool nullsEqual, int right, params string[] keys) => LogicalPlan.NewJoin(left, Scan(right), ListModule.OfSeq(keys.Select(Col)), ListModule.OfSeq(keys.Select(Col)), kind,
                Microsoft.FSharp.Core.FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, nullsEqual, false);
            LogicalPlan late = LogicalPlan.NewFilter(Scan(), ScalarExpr.NewBinary(BinaryOp.GtEq, Col("I"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(9000))));
            (string Name, LogicalPlan Plan, int Tests)[] cases =
            [
                // (The values of one are asked for one by one: of a quarter of the rows, of which the whole key is then asked.)
                ("two keys", Join(JoinKind.Inner, false, 3, "L", "S"), 1),
                // (The values of one are marked: that one is asked first, then the whole key of the rows it leaves.)
                ("two keys, one of few of the values", Join(JoinKind.Inner, false, 4, "L", "I"), 2),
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
                    IBatchSource[] others = [small, large, listed, marked];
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
            foreach (RecordBatch batch in batches.Concat(fewBatches).Concat(manyBatches).Concat(quarterBatches).Concat(sixthBatches)) batch.Dispose();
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

    /// <summary>
    /// A source is told of a limit that takes the first of the rows it gives, and of no other: not of one behind a filter the engine
    /// applies, a join or a sort, nor behind one that takes them for itself. The rows are those of the table in memory.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(6)]
    public void ALimitOfTheRowsRead_IsToldToTheSource(int threads)
    {
        List<RecordBatch> batches = Batches([.. Enumerable.Range(0, 6000).Select(static i => Tables.Random(new Random(i), 0) with { I = i })]);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write($"first{threads}", batches, 3);
            ScalarExpr late = Bin(BinaryOp.Gt, Col("I"), Int(2600)), year = Bin(BinaryOp.Gt, ScalarExpr.NewFunction(ScalarFunction.DtYear, ListModule.OfArray([Col("Day")]), LogicalTypes.Int32), Int(1969));
            LogicalPlan numbered = LogicalPlan.NewWithRowIndex(Scan(), "at", null);
            foreach (var (plan, most) in ((LogicalPlan, long?)[])
                     [
                         (Scan(), null),
                         (LogicalPlan.NewLimit(Scan(), 0, 10), 10),
                         (LogicalPlan.NewLimit(Scan(), 700, 1200), 1900),
                         (LogicalPlan.NewLimit(Scan(), 5990, 100), 6090),
                         (LogicalPlan.NewLimit(Scan(), long.MaxValue, 5), long.MaxValue),
                         (LogicalPlan.NewLimit(LogicalPlan.NewLimit(Scan(), 5, 900), 100, 30), 135),
                         (LogicalPlan.NewLimit(numbered, 3, 600), 603),
                         (LogicalPlan.NewLimit(LogicalPlan.NewFilter(Scan(), late), 0, 700), 700),
                         (LogicalPlan.NewFilter(LogicalPlan.NewLimit(Scan(), 0, 3000), late), 3000),
                         (LogicalPlan.NewLimit(LogicalPlan.NewFilter(Scan(), year), 0, 10), null),
                         (LogicalPlan.NewLimit(LogicalPlan.NewFilter(LogicalPlan.NewLimit(Scan(), 0, 800), year), 0, 10), 800),
                         (LogicalPlan.NewLimit(Sort(Scan(), ("L", false, true)), 0, 10), null),
                         (LogicalPlan.NewLimit(Scan(), -10, 10), 10),
                     ])
            {
                Counted told = new(files);
                Assert.Equal(Lines(Run(plan, [memory], threads)), Lines(Run(plan, [told], threads)));
                Assert.Equal(most, Assert.Single(told.Reads).MostRows);
            }
            // The two halves of a union: each is read for the limit of its own alone.
            Counted one = new(files), other = new(files);
            LogicalPlan both = LogicalPlan.NewLimit(LogicalPlan.NewUnion(LogicalPlan.NewLimit(Scan(), 0, 20), Scan(1), true), 0, 600);
            Assert.Equal(Lines(Run(both, [memory, memory], threads)), Lines(Run(both, [one, other], threads)));
            Assert.Equal([20L, null], [Assert.Single(one.Reads).MostRows, Assert.Single(other.Reads).MostRows]);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>
    /// The last rows, and rows turned round: a source is read from its end through what looks at each row by itself, told how many of
    /// its last rows anybody looks at, and not where something between needs the rows as they come. The rows are those of the same plan
    /// over a source that is only read from its start.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(6)]
    public void RowsFromTheEnd_AreReadFromThere(int threads)
    {
        List<RecordBatch> batches = Batches([.. Enumerable.Range(0, 6000).Select(static i => Tables.Random(new Random(i), 0.1) with { I = i })]);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write($"last{threads}", batches, 3);
            ScalarExpr early = Bin(BinaryOp.Lt, Col("I"), Int(4100)), year = Bin(BinaryOp.Gt, ScalarExpr.NewFunction(ScalarFunction.DtYear, ListModule.OfArray([Col("Day")]), LogicalTypes.Int32), Int(1969));
            LogicalPlan made = LogicalPlan.NewWithColumns(Scan(), ListModule.OfArray([Tuple.Create("I", Bin(BinaryOp.Add, Col("I"), Int(1)))]));
            LogicalPlan renamed = LogicalPlan.NewFilter(LogicalPlan.NewRename(made, ListModule.OfArray(["I"]), ListModule.OfArray(["i2"])), Bin(BinaryOp.Lt, Col("i2"), Int(3000)));
            LogicalPlan summed = LogicalPlan.NewWithColumns(Scan(), ListModule.OfArray([Tuple.Create("all", ScalarExpr.NewAggregation(AggKind.Sum, Microsoft.FSharp.Core.FSharpOption<ScalarExpr>.Some(Col("I")), false))]));
            LogicalPlan Last(LogicalPlan plan, int from, uint count) => LogicalPlan.NewLimit(plan, -from, count);
            LogicalPlan Turned(LogicalPlan plan) => LogicalPlan.NewReverse(plan);
            foreach (var (plan, fromEnd, most) in ((LogicalPlan, bool, long?)[])
                     [
                         (Last(Scan(), 1, 1), true, 1),
                         (Last(Scan(), 1300, 5), true, 1300),
                         (Last(Scan(), 700, 9000), true, 700),
                         (Last(Scan(), 6005, 10), true, 6005), // five of them lie before the first row
                         (Last(LogicalPlan.NewFilter(Scan(), early), 900, 850), true, 900),
                         (Last(LogicalPlan.NewFilter(Scan(), year), 30, 30), true, null),
                         (Last(renamed, 40, 40), true, null),
                         (Turned(Scan()), true, null),
                         (Turned(renamed), true, null),
                         (Turned(Last(Scan(), 800, 300)), true, 800),
                         (Last(Turned(Scan()), 20, 20), false, 20), // the first ones, turned round
                         (LogicalPlan.NewLimit(Turned(LogicalPlan.NewFilter(Scan(), early)), 100, 750), true, 850),
                         (Last(LogicalPlan.NewFilter(Last(Scan(), 900, 900), year), 20, 20), true, 900),
                         (Turned(LogicalPlan.NewFilter(Turned(LogicalPlan.NewLimit(Scan(), 3, 40)), early)), false, 43),
                         (LogicalPlan.NewWithRowIndex(Turned(Scan()), "at", null), true, null),
                         // What needs the rows as they come, or more of them.
                         (Turned(LogicalPlan.NewWithRowIndex(Scan(), "at", null)), false, null),
                         (Last(summed, 10, 10), false, null),
                         (Last(LogicalPlan.NewLimit(Scan(), 0, 500), 10, 10), false, 500),
                         (Last(Sort(Scan(), ("L", false, true)), 10, 10), false, null),
                         (LogicalPlan.NewSkipLast(Scan(), 5000), false, null),
                     ])
            {
                foreach (IBatchSource source in (IBatchSource[])[files, memory])
                {
                    Counted told = new(source), forward = new(source, fromEnd: false);
                    Assert.Equal(Lines(Run(plan, [forward], threads)), Lines(Run(plan, [told], threads)));
                    Assert.False(Assert.Single(forward.Reads).FromEnd);
                    SourceRead read = Assert.Single(told.Reads);
                    // (The table in memory filters nothing: a limit behind a filter is not told to it.)
                    Assert.True(fromEnd == read.FromEnd && (read.MostRows == most || read.MostRows is null && source == memory), $"{read.FromEnd}, {read.MostRows}: {IrOps.Format(plan)}");
                    if (fromEnd && read.MostRows is { } rows) Assert.InRange(told.Rows, 1, rows);
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>
    /// Rows a limit skips are passed over by the source, none of them given; and where it knows how many rows it has, the last ones are read so,
    /// forward, through what looks at each row by itself. The rows are those of the same plan over a source that does neither.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(6)]
    public void RowsSkipped_AreNotReadFromTheSource(int threads)
    {
        List<RecordBatch> batches = Batches([.. Enumerable.Range(0, 6000).Select(static i => Tables.Random(new Random(i), 0.1) with { I = i })]);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write($"skipped{threads}", batches, 3);
            Assert.Null(files.ExactRows); // the footers of two files are not at hand, and are not read for it
            Assert.Equal(6000, files.EstimatedRows!.Value);
            Assert.Equal(6000, files.ExactRows);
            ScalarExpr early = Bin(BinaryOp.Lt, Col("I"), Int(5500));
            LogicalPlan made = LogicalPlan.NewRename(LogicalPlan.NewWithColumns(Scan(), ListModule.OfArray([Tuple.Create("I", Bin(BinaryOp.Add, Col("I"), Int(1)))])), ListModule.OfArray(["I"]), ListModule.OfArray(["i2"]));
            LogicalPlan Last(LogicalPlan plan, int from, uint count) => LogicalPlan.NewLimit(plan, -from, count);
            foreach (var (plan, skip, most, fromEnd) in ((LogicalPlan, long, long?, bool)[])
                     [
                         (LogicalPlan.NewLimit(Scan(), 700, 1200), 700, 1200, false),
                         (LogicalPlan.NewLimit(Scan(), 5990, 100), 5990, 100, false),
                         (LogicalPlan.NewLimit(Scan(), 6000, 5), 6000, 5, false),
                         (LogicalPlan.NewLimit(Scan(), long.MaxValue, 5), long.MaxValue, 0, false), // no table has so many
                         (LogicalPlan.NewLimit(LogicalPlan.NewLimit(Scan(), 5, 900), 100, 30), 105, 30, false),
                         // The rows passed over have their numbers.
                         (LogicalPlan.NewLimit(LogicalPlan.NewWithRowIndex(Scan(), "at", null), 2103, 600), 2103, 600, false),
                         (LogicalPlan.NewFilter(LogicalPlan.NewLimit(Scan(), 3000, 2700), early), 3000, 2700, false),
                         (LogicalPlan.NewLimit(LogicalPlan.NewReverse(Scan()), 1450, 700), 1450, 700, true),
                         // Which rows a filter leaves none knows before it is asked.
                         (LogicalPlan.NewLimit(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("I"), Int(100))), 700, 1200), 0, null, false),
                         (Last(Scan(), 1, 1), 5999, 1, false),
                         (Last(Scan(), 1300, 5), 4700, 5, false),
                         (Last(Scan(), 700, 9000), 5300, 9000, false),
                         (Last(Scan(), 6000, 6000), 0, 6000, false),
                         (Last(Scan(), 6005, 10), 0, 5, false), // five of them lie before the first row
                         (Last(Scan(), 6005, 5), 0, 0, false),
                         (Last(made, 40, 40), 5960, 40, false),
                         (LogicalPlan.NewFilter(Last(made, 900, 850), Bin(BinaryOp.Gt, Col("i2"), Int(5300))), 5100, 850, false),
                         (LogicalPlan.NewReverse(Last(Scan(), 800, 300)), 500, 300, true),
                         (LogicalPlan.NewSkipLast(made, 5000), 0, 1000, false),
                         (LogicalPlan.NewSkipLast(Scan(), 7000), 0, 0, false),
                         (Last(LogicalPlan.NewFilter(Scan(), early), 900, 850), 50, null, true),
                     ])
            {
                foreach (IBatchSource source in (IBatchSource[])[files, memory])
                {
                    Counted told = new(source, skips: true), forward = new(source, fromEnd: false);
                    Assert.Equal(Lines(Run(plan, [forward], threads)), Lines(Run(plan, [told], threads)));
                    Assert.All(forward.Reads, static r => Assert.Equal(0, r.SkipRows));
                    SourceRead read = Assert.Single(told.Reads);
                    // (The table in memory passes over whole batches, 700 rows each, and the engine over the rest; it filters nothing.)
                    long passed = most is null ? 0 : source == files || fromEnd ? skip : skip < 6000 ? skip / 700 * 700 : 6000;
                    Assert.True(read.FromEnd == fromEnd && read.SkipRows == passed, $"{read.FromEnd}, {read.SkipRows}, {read.MostRows}: {IrOps.Format(plan)}");
                    if (most is null) continue; // what is behind a filter
                    Assert.Equal(skip - passed + most, read.MostRows);
                    if (source == files) Assert.InRange(told.Rows, 0, most.Value);
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>
    /// The last rows by the order a file says: the sort is left out and the file read from its end, equal keys as a stable sort leaves them;
    /// where the order is checked, a row out of order in what is read fails the plan, wherever in its row group it lies.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void TheLastRowsBySaidOrder_AreReadFromTheEnd(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(static i => Tables.Random(new Random(i), 0) with { I = i / 7, L = i })];
        List<RecordBatch> batches = Batches(rows);
        (rows[2600], rows[2650]) = (rows[2650], rows[2600]);
        List<RecordBatch> wrong = Batches(rows);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write($"ends{threads}", batches, 1, Sorted(new ParquetSortingColumn("I"))), lying = Write($"lyingEnds{threads}", wrong, 1, Sorted(new ParquetSortingColumn("I")));
            foreach (LogicalPlan plan in (LogicalPlan[])[LogicalPlan.NewLimit(Sort(Scan(), ("I", false, true)), -10, 10), LogicalPlan.NewReverse(Sort(Scan(), ("I", false, true)))])
            {
                List<object?[]> expected = Run(plan, [new Counted(memory, fromEnd: false)], threads);
                Assert.Equal(Lines(expected), Lines(Run(plan, [files], threads)));
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(files)], new(Threads: threads));
                Assert.Equal([0], query.LeansOn);
                ParquetFormatException refused = Assert.Throws<ParquetFormatException>(() => Run(plan, [lying], threads));
                Assert.Contains("of row group 5 sorts before the row read before it by 'I'", refused.Message);
            }
            // Which rows are the first ones the order tells: those skipped are looked at too where it is checked, and not where it is trusted.
            LogicalPlan behind = LogicalPlan.NewLimit(Sort(Scan(), ("I", false, true)), 2990, 5);
            Assert.Equal(Lines(Run(behind, [memory], threads)), Lines(Run(behind, [files], threads)));
            Assert.Throws<ParquetFormatException>(() => Run(behind, [lying], threads));
            ParquetBatchSource trusted = ParquetBatchSource.Open(Path.Combine(_directory, $"ends{threads}"));
            Assert.Equal(3000, trusted.ExactRows); // of one file the footer is at hand
            foreach (LogicalPlan plan in (LogicalPlan[])[behind, LogicalPlan.NewLimit(Sort(Scan(), ("I", false, true)), -10, 5)])
            {
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(trusted)], new(Threads: threads));
                Assert.Equal([0], query.LeansOn);
                Assert.Equal(Lines(Run(plan, [memory], threads)), Lines(Run(plan, [trusted], threads)));
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches.Concat(wrong)) batch.Dispose();
        }
    }

    /// <summary>
    /// The order a file says asked for the other way round: the file is read from its end and nothing sorted, the nulls at whichever end where its footer counts
    /// none. Where the order is checked, a row out of order fails the plan; where it is ignored, the rows are sorted.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ASortBySaidOrderTurnedRound_IsReadFromTheEnd(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(static i => Tables.Random(new Random(i), 0.1) with { I = i / 5, S = (short)(i % 5 / 3) })];
        List<RecordBatch> batches = Batches(rows);
        (rows[2600], rows[2650]) = (rows[2650], rows[2600]);
        List<RecordBatch> wrong = Batches(rows);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches), lies = new("rows", wrong[0].Schema, wrong);
            ParquetWriteOptions order = Sorted(new ParquetSortingColumn("I"), new ParquetSortingColumn("S"));
            ParquetBatchSource files = Write($"turned{threads}", batches, 1, order), lying = Write($"lyingTurned{threads}", wrong, 1, order);
            foreach (bool nullsLast in (bool[])[false, true])
            {
                foreach ((string, bool, bool)[] by in ((string, bool, bool)[][])[[("I", true, nullsLast)], [("I", true, nullsLast), ("S", false, nullsLast)], [("I", true, nullsLast), ("S", true, nullsLast)]])
                {
                    foreach (LogicalPlan plan in (LogicalPlan[])[Sort(Scan(), by), LogicalPlan.NewLimit(Sort(Scan(), by), 5, 10)])
                    {
                        Assert.Equal(Lines(Run(plan, [memory], threads)), Lines(Run(plan, [files], threads)));
                        Assert.Equal([0], CompiledQuery.Create(plan, [SourceBinding.NewTable(files)], new(Threads: threads)).LeansOn);
                        ParquetFormatException refused = Assert.Throws<ParquetFormatException>(() => Run(plan, [lying], threads));
                        Assert.Contains("of row group 5 sorts before the row read before it by 'I'", refused.Message);
                        ParquetBatchSource ignored = ParquetBatchSource.Open(Path.Combine(_directory, $"lyingTurned{threads}"), declaredOrder: DeclaredOrder.Ignore);
                        Assert.Equal(Lines(Run(plan, [lies], threads)), Lines(Run(plan, [ignored], threads)));
                    }
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches.Concat(wrong)) batch.Dispose();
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

    // ---------------------------------------------------------------------------------------------------------------
    // The order a file says

    private static ScalarExpr By(string name) => Col(name);

    private static LogicalPlan Sort(LogicalPlan input, params (string Column, bool Descending, bool NullsLast)[] keys) =>
        LogicalPlan.NewSort(input, ListModule.OfSeq(keys.Select(static k => new SortOrder(By(k.Column), k.Descending, k.NullsLast))));

    private static ParquetWriteOptions Sorted(params ParquetSortingColumn[] keys) => new() { RowGroupRows = 500, SortingColumns = keys };

    private static string Said(ISourceOrdering source) =>
        string.Join(", ", source.RowOrder.Select(static o => $"{o.Column} {(o.Descending ? "desc" : "asc")} {(o.NullsLast is { IsSome: true, Value: var last } ? last ? "nulls last" : "nulls first" : "no nulls")}"));

    // The optimizer's plan with what the sources say of their order, and the slots it leans on.
    private static (LogicalPlan Plan, int[] InOrder) Optimized(LogicalPlan plan, params IBatchSource[] sources)
    {
        var (optimized, leaned) = LogicalOptimizer.optimizeCompleteInOrder(false, false, [.. sources.Select(static s => SourceBinding.NewTable(s))], plan);
        return (optimized, [.. leaned]);
    }

    private static List<object?[]> RunInOrder(LogicalPlan plan, int[] inOrder, IBatchSource source, int threads)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], new(BlockRows: 256, MorselRows: 1024, Threads: threads), inOrder);
        using IBatchStream stream = query.Execute();
        return Tables.Rows(stream);
    }

    private static string Lines(List<object?[]> rows) => string.Join("\n", rows.Select(static r => string.Join("|", r.Select(static v => v ?? "null"))));

    /// <summary>Files say the keys they declare that their footers prove of all the rows and a read can check; columns given from outside say none.</summary>
    [Fact]
    public void Files_SayTheOrderTheirFootersProve()
    {
        Row[] rows = [.. Enumerable.Range(0, 2000).Select(static i => Tables.Random(new Random(i), 0) with { I = i, L = -i })];
        Row[] tied = [.. rows.Select(static r => r with { I = r.I / 3 })];
        List<RecordBatch> batches = Batches(rows), tiedBatches = Batches(tied);
        try
        {
            ParquetSortingColumn[] keys = [new("I"), new("L", descending: true, nullsFirst: true)];
            Assert.Equal("I asc no nulls, L desc no nulls", Said(Write("whole", batches, 1, Sorted(keys))));
            // Row groups that tie at a boundary follow each other by the first key alone.
            Assert.Equal("I asc no nulls", Said(Write("tied", tiedBatches, 1, Sorted(keys))));
            Assert.Equal("", Said(Write("undeclared", batches, 1)));
            // Files that follow each other are as one; not listed in the order, they have none.
            Assert.Equal("I asc no nulls, L desc no nulls", Said(Write("several", batches, 3, Sorted(keys))));
            batches.Reverse();
            Assert.Equal("", Said(Write("backwards", batches, 3, Sorted(keys))));
            batches.Reverse();
            // Columns given from outside are not the file's own: what is read under a name is then the dataset's to say.
            Write("given", batches, 1, Sorted(keys));
            using ParquetDataset given = ParquetDataset.Open(Path.Combine(_directory, "given"), new ParquetDatasetOptions { Schema = batches[0].Schema });
            Assert.Equal("", Said(new ParquetBatchSource("given", given)));
            using ParquetDataset blind = ParquetDataset.Open(Path.Combine(_directory, "given"), new ParquetDatasetOptions { CaseInsensitiveNames = true });
            Assert.Equal("", Said(new ParquetBatchSource("blind", blind)));
        }
        finally
        {
            foreach (RecordBatch batch in batches.Concat(tiedBatches)) batch.Dispose();
        }
    }

    /// <summary>A Sort by the order a file says is no part of the plan that runs: the file's rows come as the Sort would give them, read with the order checked.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ASortByTheFilesOrder_IsLeftOut_AndTheRowsAreTheSame(int threads)
    {
        Random random = new(5);
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(i => Tables.Random(random, 0.2) with { I = i / 3 }).OrderBy(static r => r.I).ThenBy(static r => r.S is null).ThenByDescending(static r => r.S)];
        List<RecordBatch> batches = Batches(rows);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write($"sorted{threads}", batches, 1, Sorted(new("I"), new("S", descending: true)));
            Assert.Equal("I asc no nulls", Said(files)); // 500 rows a row group, three rows a value: a boundary ties
            ScalarExpr some = Bin(BinaryOp.Gt, Col("L"), Int(-3));
            (string What, LogicalPlan Plan, bool Leans)[] plans =
            [
                ("the scan", Sort(Scan(), ("I", false, true)), true),
                ("a filter", Sort(LogicalPlan.NewFilter(Scan(), some), ("I", false, true)), true),
                ("the first rows", LogicalPlan.NewLimit(Sort(LogicalPlan.NewFilter(Scan(), some), ("I", false, true)), 10, 700), true),
                ("a column that is not the key", LogicalPlan.NewProject(Sort(Scan(), ("I", false, true)), ListModule.OfArray([Tuple.Create("T", Col("T"))])), true),
                ("the other direction", Sort(Scan(), ("I", true, true)), false),
                ("nulls at the other end, of a key without any", Sort(Scan(), ("I", false, false)), true),
                ("a second key the footer does not prove", Sort(Scan(), ("I", false, true), ("S", true, true)), false),
            ];
            foreach (var (what, plan, leans) in plans)
            {
                var (optimized, inOrder) = Optimized(plan, files);
                Assert.True(leans == !IrOps.Format(optimized).Contains("Sort"), $"{what}: {IrOps.Format(optimized)}");
                Assert.Equal(leans ? [0] : [], inOrder);
                Stage[] stages = PlanBinder.Bind(optimized, [SourceBinding.NewTable(files)], inOrder: inOrder).Stages;
                Assert.Equal(leans, stages[0].Pipelines[0].InOrder);
                Assert.Equal(leans ? 1 : 2, stages.Length);
                Assert.Equal(Lines(Run(plan, [memory], threads)), Lines(RunInOrder(optimized, inOrder, files, threads)));
            }
            // The key is not among the columns the engine reads: the reader reads it for the check alone.
            var (keyless, leaned) = Optimized(plans[3].Plan, files);
            Assert.Equal(["T"], PlanBinder.Bind(keyless, [SourceBinding.NewTable(files)], inOrder: leaned).Stages[0].Pipelines[0].Columns.Select(static c => c.Name));
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>
    /// A file whose rows do not come in the order it declares gives them as they are to a plan that does not lean on it, and fails the plan
    /// that does, naming the file and the row: also where the rows a limit takes come before the one out of order in its row group.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void AFileThatDeclaresAnOrderItsRowsDoNotHave_FailsThePlanThatLeansOnIt(int threads)
    {
        Row[] rows = [.. Enumerable.Range(0, 2000).Select(static i => Tables.Random(new Random(i), 0) with { I = i })];
        // Within the second row group: the row groups still follow each other by their statistics.
        (rows[700], rows[701]) = (rows[701], rows[700]);
        List<RecordBatch> batches = Batches(rows);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write($"lying{threads}", batches, 1, Sorted(new ParquetSortingColumn("I")));
            Assert.Equal("I asc no nulls", Said(files));
            // No Sort to leave out: the rows as they are.
            LogicalPlan plain = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, Col("I"), Int(600)));
            var (asIs, none) = Optimized(plain, files);
            Assert.Empty(none);
            Assert.Equal(Lines(Run(plain, [memory], threads)), Lines(RunInOrder(asIs, none, files, threads)));

            foreach (LogicalPlan leaning in (LogicalPlan[])
                     [
                         Sort(Scan(), ("I", false, true)),
                         Sort(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, Col("I"), Int(600))), ("I", false, true)),
                         LogicalPlan.NewProject(Sort(Scan(), ("I", false, true)), ListModule.OfArray([Tuple.Create("T", Col("T"))])),
                         // Rows 500 .. 509 are of the second row group, before the row out of order: it is checked whole before they are given.
                         LogicalPlan.NewLimit(Sort(Scan(), ("I", false, true)), 0, 510),
                     ])
            {
                var (optimized, inOrder) = Optimized(leaning, files);
                Assert.Equal([0], inOrder);
                ParquetFormatException refused = Assert.Throws<ParquetFormatException>(() => RunInOrder(optimized, inOrder, files, threads));
                Assert.Contains("000.parquet: Row 201 of row group 1 sorts before the row read before it by 'I': 700 after 701", refused.Message);
                // What to do about it is said to whoever asked the query, who set no option of the reader's.
                Assert.EndsWith($"The file's declared order is wrong: a sort was left out of the query for it, a join merges its sides by it, or groups are made as its rows come. Open the table 'lying{threads}' with DeclaredOrder.Ignore to have the query run without it.", refused.Message);
                Assert.DoesNotContain("VerifySortingColumns", refused.Message);
            }
            // Ignored, the declaration says nothing: the Sort stays, and the rows come sorted.
            string folder = Path.Combine(_directory, $"lying{threads}");
            LogicalPlan sorted = Sort(Scan(), ("I", false, true));
            ParquetBatchSource ignoring = ParquetBatchSource.Open(folder, declaredOrder: DeclaredOrder.Ignore);
            Assert.Equal("", Said(ignoring));
            var (sorting, nothing) = Optimized(sorted, ignoring);
            Assert.Empty(nothing);
            Assert.Contains("Sort", IrOps.Format(sorting));
            Assert.Equal(Lines(Run(sorted, [memory], threads)), Lines(RunInOrder(sorting, nothing, ignoring, threads)));
            // Trusted, as a table is unless said otherwise, it is leaned on and nothing checks it: the rows as the file has them, which is
            // not what the query asked for.
            ParquetBatchSource trusting = ParquetBatchSource.Open(folder);
            Assert.Equal("I asc no nulls", Said(trusting));
            var (unsorted, trusted) = Optimized(sorted, trusting);
            Assert.Equal([0], trusted);
            Assert.Equal(Lines(Run(Scan(), [memory], threads)), Lines(RunInOrder(unsorted, trusted, trusting, threads)));
            Assert.NotEqual(Lines(Run(sorted, [memory], threads)), Lines(RunInOrder(unsorted, trusted, trusting, threads)));
            // A limit within the first row group reads rows that are in order, and the first of all by the statistics.
            var (first, leaned) = Optimized(LogicalPlan.NewLimit(Sort(Scan(), ("I", false, true)), 0, 100), files);
            try
            {
                Assert.Equal(Lines(Run(LogicalPlan.NewLimit(Scan(), 0, 100), [memory], threads)), Lines(RunInOrder(first, leaned, files, threads)));
            }
            catch (ParquetFormatException e) when (threads > 1 && e.Message.Contains("Row 201 of row group 1"))
            {
                // Read ahead by another thread: the failure of rows not needed may still be told.
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>
    /// Files that follow each other in the order they declare are of use for all an order is: a sort by it left out, one the other way round read from the
    /// end (a run of equal keys may lie in two files), a grouping done as the rows come, a join merged. The rows are those of the same table without an order.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void FilesThatFollowEachOther_ServeSortsGroupingsAndJoins(int threads)
    {
        Random random = new(6);
        Row[] rows = [.. Enumerable.Range(0, 3500).Select(i => Tables.Random(random, 0.2) with { I = i / 3, L = i })];
        List<RecordBatch> batches = Batches(rows), fewer = Batches([.. rows.Where(static r => r.I % 4 == 1)]);
        try
        {
            IBatchSource[] memory = [new MemoryBatchSource("rows", batches[0].Schema, batches), new MemoryBatchSource("few", batches[0].Schema, fewer)];
            IBatchSource[] files = [Write($"many{threads}", batches, 4, Sorted(new ParquetSortingColumn("I"))), Write($"few{threads}", fewer, 2, Sorted(new ParquetSortingColumn("I")))];
            Assert.All(files, static f => Assert.Equal("I asc no nulls", Said((ISourceOrdering)f)));
            LogicalPlan some = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Gt, Col("L"), Int(900)));
            LogicalPlan counted = LogicalPlan.NewGroupBy(Scan(), ListModule.OfArray([Col("I")]),
                ListModule.OfArray([Tuple.Create("n", ScalarExpr.NewAggregation(AggKind.Len, null, false)), Tuple.Create("most", ScalarExpr.NewAggregation(AggKind.Max, Col("L"), false))]), null, true);
            (string What, LogicalPlan Plan, int Turned, int Grouped, int Merged)[] plans =
            [
                ("a sort", Sort(Scan(), ("I", false, true)), 0, 0, 0),
                ("the first rows of one", LogicalPlan.NewLimit(Sort(some, ("I", false, true)), 1100, 900), 0, 0, 0),
                ("a sort the other way round", Sort(Scan(), ("I", true, true)), 1, 0, 0),
                ("the first rows of one the other way round", LogicalPlan.NewLimit(Sort(some, ("I", true, true)), 0, 1500), 1, 0, 0),
                ("a grouping", counted, 0, 1, 0),
                ("a join", LogicalPlan.NewJoin(Scan(), Scan(1), ListModule.OfArray([Col("I")]), ListModule.OfArray([Col("I")]), JoinKind.Left, null, JoinKeyCoalescing.KeepBoth, false, true), 0, 0, 1),
            ];
            foreach (var (what, plan, turned, grouped, merged) in plans)
            {
                IBatchSource[] read = merged > 0 ? files : [files[0]];
                Assert.True(turned == TurnedRowsTests.Turned(plan, read), what);
                CompiledQuery query = CompiledQuery.Create(plan, [.. read.Select(SourceBinding.NewTable)], new(BlockRows: 256, MorselRows: 1024, Threads: threads));
                Assert.Equal((what, grouped, merged), (what, query.Grouped, query.Merged));
                Assert.Equal(merged > 0 ? [0, 1] : [0], query.LeansOn);
                using IBatchStream stream = query.Execute();
                Assert.Equal(Lines(Run(plan, memory, threads)), Lines(Tables.Rows(stream)));
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches.Concat(fewer)) batch.Dispose();
        }
    }

    /// <summary>The order of many files costs their footers: a plan that has no use for one does not ask for it.</summary>
    [Fact]
    public void APlanWithoutUseForAnOrder_DoesNotReadTheFootersForIt()
    {
        List<RecordBatch> batches = Batches([.. Enumerable.Range(0, 28_000).Select(static i => Tables.Random(new Random(i), 0) with { I = i })]);
        try
        {
            Write("unasked", batches, 40, Sorted(new ParquetSortingColumn("I")));
            foreach (var (plan, asks) in ((LogicalPlan, bool)[])[(LogicalPlan.NewLimit(Scan(), 0, 10), false), (LogicalPlan.NewLimit(Sort(Scan(), ("I", false, true)), 0, 10), true)])
            {
                OpenedStore store = new();
                using ParquetDataset dataset = ParquetDataset.Open(Path.Combine(_directory, "unasked", "*.parquet"), new ParquetDatasetOptions { Store = store, MaxFilesInFlight = 2 }); // (else a store that is not local has files opened far ahead)
                Assert.Equal(10, Run(plan, [new ParquetBatchSource("unasked", dataset)], 1).Count);
                Assert.Equal(asks, store.Opened.Keys.Any(static path => path.EndsWith("039.parquet")));
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>The local files, with the paths of those opened.</summary>
    private sealed class OpenedStore : IFileStore
    {
        private readonly LocalFileStore _files = new();

        public System.Collections.Concurrent.ConcurrentDictionary<string, bool> Opened { get; } = [];

        public bool CanList => true;

        public IAsyncEnumerable<StoredFile> ListAsync(string prefix, bool recursive, CancellationToken cancellationToken = default) => _files.ListAsync(prefix, recursive, cancellationToken);

        public ValueTask<StoredFile?> StatAsync(string path, CancellationToken cancellationToken = default) => _files.StatAsync(path, cancellationToken);

        public ValueTask<IRandomAccess> OpenAsync(StoredFile file, CancellationToken cancellationToken = default)
        {
            Opened[file.Path] = true;
            return _files.OpenAsync(file, cancellationToken);
        }

        public ValueTask<IRandomAccess?> OpenAsync(string path, CancellationToken cancellationToken = default)
        {
            Opened[path] = true;
            return _files.OpenAsync(path, cancellationToken);
        }
    }

    /// <summary>A key behind those the file's footer proves is no one's to lean on, and not checked: rows out of order by it alone fail nothing.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void KeysDeclaredBehindTheOrderSaid_AreNotChecked(int threads)
    {
        // Three rows a value of I, S rising among them where the file declares it falling; row groups of 500 rows tie at a boundary.
        Row[] rows = [.. Enumerable.Range(0, 2000).Select(static i => Tables.Random(new Random(i), 0) with { I = i / 3, S = (short)(i % 3) })];
        List<RecordBatch> batches = Batches(rows);
        try
        {
            MemoryBatchSource memory = new("rows", batches[0].Schema, batches);
            ParquetBatchSource files = Write($"behind{threads}", batches, 1, Sorted(new("I"), new("S", descending: true)));
            Assert.Equal("I asc no nulls", Said(files));
            LogicalPlan sorted = Sort(Scan(), ("I", false, true));
            var (optimized, inOrder) = Optimized(sorted, files);
            Assert.Equal([0], inOrder);
            Assert.Equal(Lines(Run(sorted, [memory], threads)), Lines(RunInOrder(optimized, inOrder, files, threads)));
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>A column that the folder's name gives is no column of the file: what the file is sorted by under that name says nothing of the table's rows.</summary>
    [Fact]
    public void AKeyThatAPartitionColumnStandsInFor_EndsTheOrderSaid()
    {
        Row[] rows = [.. Enumerable.Range(0, 300).Select(static i => Tables.Random(new Random(i), 0) with { I = i, L = -i })];
        List<RecordBatch> batches = Batches(rows);
        try
        {
            // The file by itself is in order of I, then L.
            Assert.Equal("I asc no nulls, L asc no nulls", Said(Write(Path.Combine("parted", "I=5"), batches, 1, Sorted(new("I"), new ParquetSortingColumn("L", nullsFirst: true)))));
            ParquetBatchSource table = ParquetBatchSource.Open(Path.Combine(_directory, "parted"));
            Assert.Equal("", Said(table));
            // Every row's I is the folder's, and the rows are sorted by L for the query that asks so.
            LogicalPlan sorted = Sort(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), table.Schema), ("I", false, true), ("L", false, false));
            var (optimized, inOrder) = Optimized(sorted, table);
            Assert.Empty(inOrder);
            List<object?[]> given = RunInOrder(optimized, inOrder, table, 1);
            int l = table.Schema.Fields.Select(static f => f.Name).ToList().IndexOf("L");
            Assert.Equal(rows.Select(static r => r.L).Order(), given.Select(r => (long?)r[l]));
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>The slots a plan leans on belong to the plan: with a source that says no order they are refused, not believed.</summary>
    [Fact]
    public void APlanLeaningOnASourceThatSaysNoOrder_IsRefused()
    {
        List<RecordBatch> batches = Batches([.. Enumerable.Range(0, 10).Select(static i => Tables.Random(new Random(i), 0))]);
        try
        {
            MemoryBatchSource silent = new("silent", batches[0].Schema, batches);
            ArgumentException none = Assert.Throws<ArgumentException>(() => CompiledQuery.Create(Scan(), [SourceBinding.NewTable(silent)], inOrder: [0]));
            Assert.Contains("leans on the order the rows of 'silent' come in, but that source says none", none.Message);
            Assert.Contains("slot 3, which is no table of the query", Assert.Throws<ArgumentException>(() => CompiledQuery.Create(Scan(), [SourceBinding.NewTable(silent)], inOrder: [3])).Message);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }
}
