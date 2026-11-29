#nullable enable
using System.Globalization;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using ArrowSchema = Apache.Arrow.Schema;

namespace Polars.CSharp.Tests;

/// <summary>
/// Iceberg tables read through the engine (<see cref="IcebergKernelScan"/> as a managed scan): every case of every
/// table of the corpus (Spark, Iceberg's Java API, pyiceberg; deletes of every kind) against the rows its writers read,
/// each column alone, counts, leading rows, the path column, repeated and concurrent runs, the engine's types, and
/// the public entry over a table on disk.
/// </summary>
public sealed class IcebergScanTests
{
    private static readonly HashSet<string> NotRead = ["big_v2", "orcdata_v2", "avrodata_v2"];

    private static readonly HashSet<string> WithDeletes = ["del_mor_v2", "del_mor_v3", "del_evolved_v2", "eqdel_v2", "eqdel_part_v2"];

    public static TheoryData<string, string> Cases()
    {
        var data = new TheoryData<string, string>();
        foreach (string table in IcebergCorpus.TableNames.Where(t => !NotRead.Contains(t)))
        {
            foreach (JsonElement c in IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray()) data.Add(table, c.GetProperty("name").GetString()!);
        }
        return data;
    }

    /// <summary>The cases of the tables with deletes, and of those whose columns come from elsewhere than the files.</summary>
    public static TheoryData<string, string> ColumnCases()
    {
        var data = new TheoryData<string, string>();
        foreach (string table in (string[])[.. WithDeletes, "defaults_v3", "namemap_v2", "part_identity_v2", "evolve_v2", "addfiles_part_v2", "py_v2"])
        {
            foreach (JsonElement c in IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray()) data.Add(table, c.GetProperty("name").GetString()!);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void RowsAreTheWritersRows(string table, string @case)
    {
        (LazyFrame lf, TableScan scan) = Open(table, @case);
        using (lf)
        {
            List<string> rows = Rows(lf);
            Assert.Equal(CaseOf(table, @case).GetProperty("rows").GetInt32(), rows.Count);
            Assert.Equal(Expected(table, @case, scan.ArrowSchema), rows);
        }
    }

    [Theory]
    [MemberData(nameof(ColumnCases))]
    public void EachColumnAloneHoldsItsValues(string table, string @case)
    {
        (LazyFrame lf, TableScan scan) = Open(table, @case);
        using (lf)
        {
            foreach (Apache.Arrow.Field field in scan.ArrowSchema.FieldsList)
            {
                using LazyFrame one = lf.Select(Col(field.Name));
                Assert.Equal(Expected(table, @case, new ArrowSchema([field], null)), Rows(one));
            }
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void CountsAreTheCasesRows(string table, string @case)
    {
        (LazyFrame lf, _) = Open(table, @case);
        using (lf)
        {
            using LazyFrame counted = lf.Select(Len());
            using DataFrame df = counted.Collect();
            Assert.Equal(CaseOf(table, @case).GetProperty("rows").GetInt64(), Convert.ToInt64(df[0, 0], CultureInfo.InvariantCulture));
        }
    }

    [Theory]
    [InlineData("del_mor_v2")]
    [InlineData("del_mor_v3")]
    [InlineData("del_evolved_v2")]
    [InlineData("eqdel_v2")]
    [InlineData("eqdel_part_v2")]
    [InlineData("part_identity_v2")]
    public void LeadingRowsAreRowsOfTheTable(string table)
    {
        (LazyFrame lf, TableScan scan) = Open(table, "current");
        using (lf)
        {
            List<string> expected = Expected(table, "current", scan.ArrowSchema);
            foreach (int n in (int[])[1, expected.Count - 1, expected.Count, expected.Count + 5])
            {
                using LazyFrame head = lf.Head((uint)n);
                List<string> rows = Rows(head);
                Assert.Equal(Math.Min(n, expected.Count), rows.Count);
                List<string> left = [.. expected];
                Assert.All(rows, r => Assert.True(left.Remove(r), $"{r} is not a row of the table (or is read twice)."));
            }
        }
    }

    [Theory]
    [InlineData("del_mor_v2")]
    [InlineData("eqdel_part_v2")]
    [InlineData("part_identity_v2")]
    [InlineData("py_v2")]
    public void ThePathColumnNamesEachRowsDataFileAsTheManifestsDo(string table)
    {
        (LazyFrame lf, TableScan scan) = Open(table, "current", pathColumn: "_file");
        using (lf)
        {
            HashSet<string> files = [.. scan.Tasks.Select(t => t.File.FilePath)];
            using DataFrame df = lf.Collect();
            Assert.Equal("_file", df.Columns.Last());
            Assert.Equal(DataTypeKind.String, df.Schema["_file"].Kind);
            Series paths = df.Column("_file");
            Assert.All(Enumerable.Range(0, (int)df.Height), r => Assert.Contains((string)paths[r]!, files));
            // The table's columns are as read without it; the column alone counts every row.
            using LazyFrame without = lf.Drop("_file");
            Assert.Equal(Expected(table, "current", scan.ArrowSchema), Rows(without));
            using LazyFrame alone = lf.Select(Col("_file"));
            using DataFrame only = alone.Collect();
            Assert.Equal(df.Height, only.Height);
        }
        var error = Assert.Throws<IcebergException>(() => Open(table, "current", pathColumn: scan.ArrowSchema.FieldsList[0].Name));
        Assert.Contains($"has a column named '{scan.ArrowSchema.FieldsList[0].Name}'", error.Message);
    }

    [Theory]
    [InlineData("del_mor_v2")]
    [InlineData("del_mor_v3")]
    [InlineData("eqdel_v2")]
    [InlineData("eqdel_part_v2")]
    public void TheEagerEngineReadsTheSameRows(string table)
    {
        (LazyFrame lf, TableScan scan) = Open(table, "current");
        using (lf)
        {
            List<string> expected = Expected(table, "current", scan.ArrowSchema);
            Assert.Equal(expected, Rows(lf, eager: true));
            Apache.Arrow.Field last = scan.ArrowSchema.FieldsList[^1];
            using LazyFrame one = lf.Select(Col(last.Name));
            Assert.Equal(Expected(table, "current", new ArrowSchema([last], null)), Rows(one, eager: true));
            using LazyFrame head = lf.Head(2);
            List<string> rows = Rows(head, eager: true);
            Assert.Equal(2, rows.Count);
            Assert.All(rows, r => Assert.Contains(r, expected));
        }
    }

    [Fact]
    public void AFileThatFailsWhenTheFrameRunsFailsWithTheKernelsException()
    {
        // The delete files are read on the first run: a missing one fails the run (lazy and eager) as the kernel says.
        TableMetadata metadata = MetadataFiles.Load(IcebergCorpus.Storage("del_mor_v2")).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage("del_mor_v2"), metadata);
        HashSet<string> deletes = [.. scan.Tasks.SelectMany(t => t.PositionDeletes).Select(d => d.FilePath)];
        Assert.NotEmpty(deletes);
        string Resolve(string path) => deletes.Contains(path) ? IcebergCorpus.Map(path) + ".gone" : IcebergCorpus.Map(path);
        using var lf = new LazyFrame(IcebergKernelScan.Scan(IcebergCorpus.Storage("del_mor_v2"), null, null, null, null, null, Resolve, CloudArgs.Local, "del_mor_v2"));
        foreach (Func<DataFrame> run in (Func<DataFrame>[])[() => lf.Collect(), lf.CollectEagerRead])
        {
            var error = Assert.Throws<IcebergException>(() => run().Dispose());
            Assert.Contains("The position delete file", error.Message);
            Assert.Contains("cannot be read", error.Message);
        }
    }

    [Fact]
    public void AFrameRunsAgainAndSideBySide()
    {
        (LazyFrame lf, TableScan scan) = Open("eqdel_part_v2", "current");
        using (lf)
        {
            List<string> expected = Expected("eqdel_part_v2", "current", scan.ArrowSchema);
            Assert.Equal(expected, Rows(lf));
            Assert.Equal(expected, Rows(lf));
            List<string>[] side = [.. Enumerable.Range(0, 4).AsParallel().Select(_ => Rows(lf))];
            Assert.All(side, rows => Assert.Equal(expected, rows));
        }
    }

    [Fact]
    public void TheLargeTableAddsUp()
    {
        JsonElement summary = JsonDocument.Parse(File.ReadAllText(Path.Combine(IcebergCorpus.Root, "expected/big_v2/summary.jsonl"))).RootElement;
        (LazyFrame lf, _) = Open("big_v2", "summary");
        using (lf)
        {
            using LazyFrame agg = lf.Select(
                Len().Alias("count"), Col("id").Sum().Alias("sum_id"), Col("id").Min().Alias("min_id"), Col("id").Max().Alias("max_id"),
                Col("s").NUnique().Alias("distinct_s"));
            using DataFrame df = agg.Collect();
            Assert.Equal(summary.GetProperty("count").GetInt64(), Convert.ToInt64(df[0, "count"], CultureInfo.InvariantCulture));
            Assert.Equal(summary.GetProperty("sum_id").GetInt64(), Convert.ToInt64(df[0, "sum_id"], CultureInfo.InvariantCulture));
            Assert.Equal(summary.GetProperty("min_id").GetInt64(), Convert.ToInt64(df[0, "min_id"], CultureInfo.InvariantCulture));
            Assert.Equal(summary.GetProperty("max_id").GetInt64(), Convert.ToInt64(df[0, "max_id"], CultureInfo.InvariantCulture));
            Assert.Equal(summary.GetProperty("distinct_s").GetInt64(), Convert.ToInt64(df[0, "distinct_s"], CultureInfo.InvariantCulture));
            // Filters are the engine's: every row is read and tested.
            using LazyFrame thousands = lf.Filter(Col("id").IsBetween(Lit(1000L), Lit(1999L))).Select(Len());
            using DataFrame t = thousands.Collect();
            Assert.Equal(summary.GetProperty("count_id_1000s").GetInt64(), Convert.ToInt64(t[0, 0], CultureInfo.InvariantCulture));
        }
    }

    [Fact]
    public void TheEngineTakesEveryIcebergType()
    {
        (LazyFrame java, _) = Open("jtypes_v3", "current");
        using (java)
        {
            using DataFrame df = java.Collect();
            Assert.Equal(DataTypeKind.Binary, df.Schema["u"].Kind);  // uuid: its 16 bytes
            Assert.Equal(DataTypeKind.Binary, df.Schema["fx"].Kind); // fixed[5]
            Assert.Equal(DataTypeKind.Time, df.Schema["t"].Kind);
            Assert.All(Enumerable.Range(0, (int)df.Height), r => Assert.True(df.Column("u")[r] is null or byte[] { Length: 16 }));
        }
        (LazyFrame spark, _) = Open("types_v3", "current");
        using (spark)
        {
            using DataFrame df = spark.Collect();
            PolarsSchema schema = df.Schema;
            Assert.Equal((DataTypeKind.Decimal, 38, 10), (schema["dec38"].Kind, schema["dec38"].Precision, schema["dec38"].Scale));
            Assert.Equal((DataTypeKind.Datetime, "UTC"), (schema["ts"].Kind, schema["ts"].TimeZone));
            Assert.Equal((DataTypeKind.Datetime, ""), (schema["tsntz"].Kind, schema["tsntz"].TimeZone ?? ""));
            Assert.Equal(DataTypeKind.Map, schema["m"].Kind);
            Assert.Equal(DataTypeKind.Struct, schema["st"].Kind);
            Assert.Equal(DataTypeKind.List, schema["arr"].Kind);
        }
    }

    [Theory]
    [InlineData("orcdata_v2", "ORC")]
    [InlineData("avrodata_v2", "AVRO")]
    public void TablesWhoseDataFilesAreNotParquetAreRefusedWhenScanned(string table, string format)
    {
        var error = Assert.Throws<IcebergException>(() => Open(table, "current"));
        Assert.Contains($"is {format}: this kernel reads Iceberg tables whose data files are Parquet", error.Message);
    }

    // ------------------------------------------------------------------ the public entry

    [Fact]
    public void AnEmptyTableReadsByItsDirectoryOrItsMetadataFile()
    {
        string table = EmptyTable();
        string metadata = Path.Combine(table, "metadata", "v1.metadata.json");
        foreach (string location in (string[])[table, table + "/", metadata])
        {
            using LazyFrame lf = LazyFrame.ScanIceberg(location);
            using DataFrame df = lf.Collect();
            Assert.Equal(0, df.Height);
            Assert.Equal(["a", "b"], df.Columns);
            Assert.Equal((DataTypeKind.Int64, DataTypeKind.String), (df.Schema["a"].Kind, df.Schema["b"].Kind));
        }
        using DataFrame eager = DataFrame.ReadIceberg(table, includePathColumn: "_file");
        Assert.Equal(["a", "b", "_file"], eager.Columns);
    }

    [Fact]
    public void WrongReadsAreRefusedWithTheirReason()
    {
        string table = EmptyTable();
        Assert.Throws<ArgumentException>(() => LazyFrame.ScanIceberg(table, snapshotId: 1, reference: "main"));
        Assert.Throws<ArgumentException>(() => LazyFrame.ScanIceberg(table, reference: "b", asOf: DateTimeOffset.UnixEpoch));
        Assert.Throws<ArgumentException>(() => LazyFrame.ScanIceberg(table, includePathColumn: " "));
        Assert.Contains("no snapshot 42", Assert.Throws<IcebergException>(() => LazyFrame.ScanIceberg(table, snapshotId: 42)).Message);
        Assert.Contains("no branch or tag 'nope'", Assert.Throws<IcebergException>(() => LazyFrame.ScanIceberg(table, reference: "nope")).Message);
        string missing = Path.Combine(Path.GetTempPath(), "iceberg-missing-" + Guid.NewGuid().ToString("N"));
        Assert.Throws<IcebergTableNotFoundException>(() => LazyFrame.ScanIceberg(missing));
    }

    [Theory]
    [InlineData("/w/db/t", "/w/db/t", null)]
    [InlineData("/w/db/t/", "/w/db/t", null)]
    [InlineData("/w/db/t/metadata/v3.metadata.json", "/w/db/t", "/w/db/t/metadata/v3.metadata.json")]
    [InlineData("/w/db/t/metadata/00002-abc.metadata.json", "/w/db/t", "/w/db/t/metadata/00002-abc.metadata.json")]
    [InlineData("/w/db/t/metadata/v3.metadata.json.gz", "/w/db/t", "/w/db/t/metadata/v3.metadata.json.gz")]
    [InlineData("s3://b/w/t/metadata/v1.metadata.json", "s3://b/w/t", "s3://b/w/t/metadata/v1.metadata.json")]
    [InlineData("s3://b/w/t", "s3://b/w/t", null)]
    [InlineData("/w/elsewhere/v1.metadata.json", "/w/elsewhere", "/w/elsewhere/v1.metadata.json")]
    public void ALocationNamesATableOrOneOfItsMetadataFiles(string location, string root, string? file)
    {
        Assert.Equal((root, file), IcebergKernelScan.Split(location));
    }

    [Theory]
    [InlineData("file:/tmp/w/t/data/a.parquet", "/tmp/w/t/data/a.parquet")]   // Spark (Hadoop)
    [InlineData("file:///tmp/w/t/data/a.parquet", "/tmp/w/t/data/a.parquet")] // pyiceberg, Java
    [InlineData("/tmp/w/t/data/a.parquet", "/tmp/w/t/data/a.parquet")]
    [InlineData("s3a://bucket/w/t/data/a.parquet", "s3a://bucket/w/t/data/a.parquet")]
    [InlineData("abfss://c@acct.dfs.core.windows.net/t/a.parquet", "abfss://c@acct.dfs.core.windows.net/t/a.parquet")]
    public void FilePathsResolveToLocalPathsOrStayUrls(string path, string resolved)
    {
        Assert.Equal(resolved, DeltaKernelScan.Combine("/somewhere/else", path));
    }

    // ------------------------------------------------------------------

    /// <summary>A case's frame (read through the engine) and the kernel's plan of the same snapshot (its schema types the expected rows).</summary>
    private static (LazyFrame, TableScan) Open(string table, string @case, string? pathColumn = null)
    {
        JsonElement read = CaseOf(table, @case).GetProperty("read");
        (long? id, string? reference, DateTimeOffset? asOf) = read.GetProperty("kind").GetString() switch
        {
            "current" => ((long?)null, (string?)null, (DateTimeOffset?)null),
            "snapshot" => (read.GetProperty("value").GetInt64(), null, null),
            "timestamp" => (null, null, DateTimeOffset.FromUnixTimeMilliseconds(read.GetProperty("value").GetInt64())),
            "branch" or "tag" => (null, read.GetProperty("value").GetString(), null),
            var k => throw new InvalidOperationException(k),
        };
        var lf = new LazyFrame(IcebergKernelScan.Scan(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table), id, reference, asOf, pathColumn,
            IcebergCorpus.Map, CloudArgs.Local, table));
        TableMetadata metadata = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage(table), metadata, new SnapshotSelector(id, reference, asOf?.ToUnixTimeMilliseconds()));
        return (lf, scan);
    }

    private static JsonElement CaseOf(string table, string @case) =>
        IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray().Single(c => c.GetProperty("name").GetString() == @case);

    private static List<string> Rows(LazyFrame lf, bool eager = false)
    {
        using DataFrame df = eager ? lf.CollectEagerRead() : lf.Collect();
        return IcebergRows.Render([df.ToArrow()]);
    }

    private static List<string> Expected(string table, string @case, ArrowSchema schema) =>
        IcebergRows.Expected(Path.Combine(IcebergCorpus.Root, CaseOf(table, @case).GetProperty("file").GetString()!), schema);

    /// <summary>A table without snapshots (columns a long, b string), in a new directory.</summary>
    private static string EmptyTable()
    {
        string table = Directory.CreateTempSubdirectory("iceberg-empty-").FullName;
        Directory.CreateDirectory(Path.Combine(table, "metadata"));
        File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"), $$"""
            {"format-version": 2, "table-uuid": "8b1c7e8e-5a43-4c5f-9a32-0d6c1d1e2f3a", "location": "file:{{table}}", "last-sequence-number": 0,
             "last-updated-ms": 1, "last-column-id": 2,
             "schemas": [{"schema-id": 0, "type": "struct", "fields": [{"id": 1, "name": "a", "required": false, "type": "long"}, {"id": 2, "name": "b", "required": false, "type": "string"}]}],
             "current-schema-id": 0, "default-spec-id": 0, "last-partition-id": 999, "partition-specs": [{"spec-id": 0, "fields": []}],
             "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "current-snapshot-id": -1}
            """);
        return table;
    }
}
