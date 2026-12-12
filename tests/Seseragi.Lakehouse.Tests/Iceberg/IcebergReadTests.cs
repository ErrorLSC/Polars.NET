using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Rows read from the corpus's tables (data files by field id through Seseragi's Parquet datasets) against the rows
/// Spark (or Iceberg's Java generic reader) reads: every case of every table without delete files (types of every
/// kind, partition transforms, schema and partition evolution, time travel by snapshot, time, branch and tag, files
/// without field ids, defaults, identity partition values a file lacks, pyiceberg's tables), the 200k-row table by its
/// aggregates, and data files that are not Parquet refused.
/// </summary>
public sealed class IcebergReadTests
{
    /// <summary>The tables whose snapshots have delete files (read by the delete tests).</summary>
    internal static readonly HashSet<string> WithDeletes = ["del_mor_v2", "del_mor_v3", "del_evolved_v2", "eqdel_v2", "eqdel_part_v2"];

    private static readonly HashSet<string> Elsewhere = ["big_v2", "orcdata_v2", "avrodata_v2"]; // read through the engine (IcebergScanTests)

    public static TheoryData<string, string> Cases()
    {
        var data = new TheoryData<string, string>();
        foreach (string table in IcebergCorpus.TableNames.Where(t => !WithDeletes.Contains(t) && !Elsewhere.Contains(t)))
        {
            foreach (JsonElement c in IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray()) data.Add(table, c.GetProperty("name").GetString()!);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void RowsAreSparks(string table, string @case)
    {
        (TableScan scan, List<string> rows, List<string> expected) = Read(table, @case);
        Assert.All(scan.Tasks, t => Assert.True(t.PositionDeletes.Count == 0 && t.DeletionVector is null && t.EqualityDeletes.Count == 0));
        Assert.Equal(CaseOf(table, @case).GetProperty("rows").GetInt32(), rows.Count);
        Assert.Equal(expected, rows);
    }

    [Fact]
    public void TheColumnsAreTheSnapshotsSchemas()
    {
        // Time travel reads a snapshot in its own schema (the column renamed later keeps its old name there).
        foreach (string @case in (string[])["snapshot_0", "snapshot_2", "current"])
        {
            (TableScan scan, _, _) = Read("evolve_v2", @case);
            string[] columns = [.. CaseOf("evolve_v2", @case).GetProperty("columns").EnumerateArray().Select(c => c.GetString()!)];
            Assert.Equal(columns, scan.ArrowSchema.FieldsList.Select(f => f.Name));
        }
    }

    [Fact]
    public void TheLargeTableReadsAllItsRows()
    {
        JsonElement summary = JsonDocument.Parse(File.ReadAllText(Path.Combine(IcebergCorpus.Root, "expected/big_v2/summary.jsonl"))).RootElement;
        (TableScan scan, Opened dataset) = Open("big_v2", SnapshotSelector.Current);
        using (dataset)
        {
            Assert.True(scan.Tasks.Count >= 4);
            long count = 0, sumId = 0, minId = long.MaxValue, maxId = long.MinValue, from1000 = 0, fromMar2 = 0;
            decimal sumX = 0;
            HashSet<string> distinct = [];
            long marchSecond = (new DateTime(2024, 3, 2, 0, 0, 0, DateTimeKind.Utc).Ticks - DateTime.UnixEpoch.Ticks) / 10;
            using var reader = dataset.OpenReader(new ParquetReadOptions { ViewTypes = false });
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    var id = (Int64Array)batch.Column("id");
                    var s = (StringArray)batch.Column("s");
                    var x = (DoubleArray)batch.Column("x");
                    var ts = (TimestampArray)batch.Column("ts");
                    for (int r = 0; r < batch.Length; r++)
                    {
                        long v = id.GetValue(r)!.Value;
                        count++;
                        sumId += v;
                        minId = Math.Min(minId, v);
                        maxId = Math.Max(maxId, v);
                        if (v is >= 1000 and <= 1999) from1000++;
                        if (ts.Values[r] >= marchSecond) fromMar2++;
                        distinct.Add(s.GetString(r));
                        sumX += (decimal)x.GetValue(r)!.Value;
                    }
                }
            }
            Assert.Equal(summary.GetProperty("count").GetInt64(), count);
            Assert.Equal(summary.GetProperty("sum_id").GetInt64(), sumId);
            Assert.Equal((summary.GetProperty("min_id").GetInt64(), summary.GetProperty("max_id").GetInt64()), (minId, maxId));
            Assert.Equal(summary.GetProperty("distinct_s").GetInt32(), distinct.Count);
            Assert.Equal(summary.GetProperty("count_id_1000s").GetInt64(), from1000);
            Assert.Equal(summary.GetProperty("count_ts_from_mar2").GetInt64(), fromMar2);
            Assert.Equal(decimal.Parse(summary.GetProperty("sum_x").GetRawText(), CultureInfo.InvariantCulture), Math.Round(sumX, 6));
        }
    }

    [Fact]
    public void DataFilesInAnotherFormatAreRefused()
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage("orcdata_v2")).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage("orcdata_v2"), m);
        ContentFile file = scan.Tasks[0].File;
        Assert.Equal(TableFileFormat.Orc, TableScan.FormatOf(file with { FileFormat = "orc" })); // any case
        ContentFile lance = file with { FileFormat = "LANCE" };
        var error = Assert.Throws<IcebergException>(() => TableScan.FormatOf(lance));
        Assert.Contains("is LANCE: this kernel reads Iceberg tables whose data files are Parquet, Avro or ORC", error.Message);
    }

    /// <summary>
    /// The scan asks the first data file's dataset which filters it applies exactly (IcebergKernelScan.Exactly), for a
    /// table whose files may come in all three formats: Parquet, Avro and ORC datasets of one table answer alike.
    /// </summary>
    [Fact]
    public void ParquetAvroAndOrcDatasetsAgreeOnTheFiltersTheyApplyExactly()
    {
        ScalarExpr id = ScalarExpr.NewColumn("id"), s = ScalarExpr.NewColumn("s"), x = ScalarExpr.NewColumn("x"), file = ScalarExpr.NewColumn("__file");
        static ScalarExpr B(BinaryOp op, ScalarExpr a, ScalarExpr b) => ScalarExpr.NewBinary(op, a, b);
        static ScalarExpr L(LiteralValue v) => ScalarExpr.NewLiteral(v);
        ScalarExpr[] filters =
        [
            B(BinaryOp.Lt, id, L(LiteralValue.NewInt32(5))),
            B(BinaryOp.Eq, s, L(LiteralValue.NewString("value-0-1"))),
            B(BinaryOp.Gt, x, L(LiteralValue.NewFloat64(1.0))),
            B(BinaryOp.And, B(BinaryOp.Lt, id, L(LiteralValue.NewInt32(5))), B(BinaryOp.Gt, x, L(LiteralValue.NewFloat64(1.0)))),
            B(BinaryOp.Or, B(BinaryOp.Eq, s, L(LiteralValue.NewString("value-1-2"))), B(BinaryOp.GtEq, id, L(LiteralValue.NewInt32(15)))),
            B(BinaryOp.Gt, B(BinaryOp.Add, id, L(LiteralValue.NewInt32(1))), L(LiteralValue.NewInt32(3))),
            B(BinaryOp.Eq, file, L(LiteralValue.NewString("elsewhere"))),
            B(BinaryOp.Or, B(BinaryOp.Eq, file, L(LiteralValue.NewString("elsewhere"))), B(BinaryOp.Lt, id, L(LiteralValue.NewInt32(5)))),
        ];
        bool[] parquet = Answers("metrics_v2"), avro = Answers("avrodata_v2"), orc = Answers("orcdata_v2");
        Assert.Equal(parquet, avro);
        Assert.Equal(parquet, orc);

        bool[] Answers(string table)
        {
            TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
            TableScan scan = TableScan.Plan(IcebergCorpus.Storage(table), m);
            ContentFile first = scan.Tasks[0].File;
            var store = new LocalFileStore();
            Dictionary<string, object?>? values = TableScan.FileValues(first, "__file", rowLineage: false);
            string path = IcebergCorpus.Map(first.FilePath);
            return [.. filters.Select(filter =>
            {
                if (TableScan.FormatOf(first) == TableFileFormat.Avro)
                {
                    using var dataset = Kaminari.Seseragi.Files.Avro.AvroDataset.Open([new Kaminari.Seseragi.Files.Avro.AvroDatasetFile(path, first.FileSizeInBytes, values)],
                        scan.AvroDatasetOptions(store, "__file"));
                    using var reader = dataset.OpenReader(new Kaminari.Seseragi.Files.Avro.AvroReadOptions { Filter = filter, FilterRows = true });
                    return reader.FiltersExactly;
                }
                if (TableScan.FormatOf(first) == TableFileFormat.Orc)
                {
                    using var dataset = Kaminari.Seseragi.Files.Orc.OrcDataset.Open([new Kaminari.Seseragi.Files.Orc.OrcDatasetFile(path, first.FileSizeInBytes, values)],
                        scan.OrcDatasetOptions(store, "__file"));
                    using var reader = dataset.OpenReader(new Kaminari.Seseragi.Files.Orc.OrcReadOptions { Filter = filter, FilterRows = true });
                    return reader.FiltersExactly;
                }
                using var parquetDataset = ParquetDataset.Open([new ParquetDatasetFile(path, first.FileSizeInBytes, values)], scan.DatasetOptions(store, "__file"));
                using var parquetReader = parquetDataset.OpenReader(TableScan.ReadOptions(new ParquetReadOptions { Filter = filter, FilterRows = true }));
                return parquetReader.FiltersExactly;
            })];
        }
    }

    /// <summary>
    /// ORC stripes ruled out by their statistics, read as Iceberg reads them (matched by field id, decoded as the table
    /// types them): metrics_v2 keeps no bounds of s in its manifests (truncate(2): "va") nor of x (counts), so only the
    /// files' own statistics rule its files out. Each file holds the rows of one insert (s "value-k-i").
    /// </summary>
    [Fact]
    public void OrcStripesTheFilterRulesOutAreNotRead()
    {
        const string table = "orc/metrics_v2";
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage(table), m);
        Kaminari.Seseragi.Files.Orc.OrcDatasetFile[] files = [.. scan.Tasks.Select(t => new Kaminari.Seseragi.Files.Orc.OrcDatasetFile(
            IcebergCorpus.Map(t.File.FilePath), t.File.FileSizeInBytes, TableScan.FileValues(t.File, null, rowLineage: false)))];
        Assert.All(scan.Tasks, t => Assert.Equal(TableFileFormat.Orc, TableScan.FormatOf(t.File)));
        static ScalarExpr B(BinaryOp op, ScalarExpr a, ScalarExpr b) => ScalarExpr.NewBinary(op, a, b);

        (int[] Ids, int Stripes) all = Read(null);
        Assert.Equal(20, all.Ids.Length);
        var text = Read(B(BinaryOp.Eq, ScalarExpr.NewColumn("s"), ScalarExpr.NewLiteral(LiteralValue.NewString("value-1-3"))));
        Assert.Equal([13], text.Ids);
        Assert.True(text.Stripes <= all.Stripes - 2, $"{text.Stripes} of {all.Stripes} stripes read: the first insert's files are not ruled out");
        // Below the least x of two files (3.5 and 1.5). (Above the greatest would rule nothing out: ORC keeps no count
        // of NaNs, which the IR orders above every number.)
        var number = Read(B(BinaryOp.Lt, ScalarExpr.NewColumn("x"), ScalarExpr.NewLiteral(LiteralValue.NewFloat64(1.0))));
        Assert.Equal([0, 10], number.Ids);
        Assert.Equal(all.Stripes - 2, number.Stripes);
        var greater = Read(B(BinaryOp.Gt, ScalarExpr.NewColumn("x"), ScalarExpr.NewLiteral(LiteralValue.NewFloat64(9.0))));
        Assert.Equal([9, 19], greater.Ids);
        Assert.Equal(all.Stripes, greater.Stripes);

        (int[] Ids, int Stripes) Read(ScalarExpr? filter)
        {
            using var dataset = Kaminari.Seseragi.Files.Orc.OrcDataset.Open(files, scan.OrcDatasetOptions(new LocalFileStore()));
            using var reader = dataset.OpenReader(new Kaminari.Seseragi.Files.Orc.OrcReadOptions { Columns = ["id"], Filter = filter, FilterRows = filter is not null });
            List<int> ids = [];
            foreach (Apache.Arrow.RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    var column = (Apache.Arrow.Int32Array)batch.Column(0);
                    for (int r = 0; r < batch.Length; r++) ids.Add(column.GetValue(r)!.Value);
                }
            }
            return ([.. ids.Order()], reader.StripesRead);
        }
    }

    [Fact]
    public void SnapshotsThatDoNotExistAreNamed()
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage("travel_v2")).Metadata;
        IcebergException Fails(SnapshotSelector s) => Assert.Throws<IcebergException>(() => TableScan.Plan(IcebergCorpus.Storage("travel_v2"), m, s));
        Assert.Contains("no snapshot 42", Fails(new SnapshotSelector(SnapshotId: 42)).Message);
        Assert.Contains("no branch or tag 'nope'; it has 'b1', 'main', 't1'", Fails(new SnapshotSelector(Reference: "nope")).Message);
        Assert.Contains("had no snapshot at 1970-01-01", Fails(new SnapshotSelector(AsOfMs: 0)).Message);
        Assert.Throws<ArgumentException>(() => TableScan.Plan(IcebergCorpus.Storage("travel_v2"), m, new SnapshotSelector(SnapshotId: 1, Reference: "b1")));
    }

    // ------------------------------------------------------------------

    internal static JsonElement CaseOf(string table, string @case) =>
        IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray().Single(c => c.GetProperty("name").GetString() == @case);

    internal static SnapshotSelector SelectorOf(string table, string @case)
    {
        JsonElement read = CaseOf(table, @case).GetProperty("read");
        return read.GetProperty("kind").GetString() switch
        {
            "current" => SnapshotSelector.Current,
            "snapshot" => new SnapshotSelector(SnapshotId: read.GetProperty("value").GetInt64()),
            "timestamp" => new SnapshotSelector(AsOfMs: read.GetProperty("value").GetInt64()),
            "branch" or "tag" => new SnapshotSelector(Reference: read.GetProperty("value").GetString()),
            var k => throw new InvalidOperationException(k),
        };
    }

    /// <summary>A table's data files open as a dataset, with the equality delete keys they probe (disposed with it).</summary>
    internal sealed class Opened(ParquetDataset dataset, ScanFiles files) : IDisposable
    {
        public ParquetDataset Dataset { get; } = dataset;

        public ParquetDatasetReader OpenReader(ParquetReadOptions options) => Dataset.OpenReader(options);

        public void Dispose()
        {
            Dataset.Dispose();
            files.Dispose();
        }
    }

    internal static (TableScan, Opened) Open(string table, SnapshotSelector selector)
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage(table), m, selector);
        var store = new LocalFileStore();
        ScanFiles files = scan.DatasetFiles(store, IcebergCorpus.Map);
        return (scan, new Opened(ParquetDataset.Open(files.Files.Parquet, scan.DatasetOptions(store)), files));
    }

    /// <summary>A case's rows as read and as expected, rendered (see <see cref="IcebergRows"/>).</summary>
    internal static (TableScan Scan, List<string> Rows, List<string> Expected) Read(string table, string @case, bool views = true)
    {
        (TableScan scan, Opened dataset) = Open(table, SelectorOf(table, @case));
        using (dataset)
        {
            using var reader = dataset.OpenReader(TableScan.ReadOptions(new ParquetReadOptions { ViewTypes = views }));
            Apache.Arrow.Schema schema = reader.Schema;
            List<string> rows = IcebergRows.Render(reader.ReadBatches());
            string file = IcebergCorpus.ExpectedFile(table, CaseOf(table, @case).GetProperty("file").GetString()!);
            return (scan, rows, IcebergRows.Expected(file, schema));
        }
    }
}
