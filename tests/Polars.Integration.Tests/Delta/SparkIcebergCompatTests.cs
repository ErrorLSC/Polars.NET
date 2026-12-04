using System.Text.Json;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Parquet;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;
using DataFrame = Polars.CSharp.DataFrame;

namespace Polars.Integration.Tests;

/// <summary>
/// IcebergCompat 2 and 3 (UniForm's writer side) against Delta Spark 4.4: the same statements on a table Spark makes
/// and on one the kernel makes give the same column and nested ids, properties, tags and file layout; each writes on
/// the other's table; Spark's <c>REORG … UPGRADE UNIFORM</c> finds nothing to rewrite in the kernel's files; the
/// kernel's upgrade does what Spark's does; and Spark's Iceberg converter (Spark 4.1 with delta-iceberg, in its
/// session catalog) turns the kernel's files into Iceberg metadata the Iceberg reader reads the rows from.
/// </summary>
[Trait("DeltaKernel", "Spark")]
public class SparkIcebergCompatTests
{
    private sealed record Inner(int a, string[] l);
    private sealed record Row(int id, string s, int[]? arr, Dictionary<string, Inner>? m, Inner? st, string p);
    private sealed record Plain(int id, string s);

    private const string Columns = "id INT, s STRING, arr ARRAY<INT>, m MAP<STRING, STRUCT<a: INT, l: ARRAY<STRING>>>, st STRUCT<a: INT, l: ARRAY<STRING>>, p STRING";

    private const string Values =
        "(1, 'a', array(1, 2), map('k', named_struct('a', 1, 'l', array('u'))), named_struct('a', 7, 'l', array('w')), 'x')," +
        "(2, 'b', null, null, null, 'y')";

    private static readonly Row[] Rows =
    [
        new(1, "a", [1, 2], new() { ["k"] = new(1, ["u"]) }, new(7, ["w"]), "x"),
        new(2, "b", null, null, null, "y"),
    ];

    private static string Properties(int version) =>
        $"'delta.universalFormat.enabledFormats'='iceberg','delta.enableIcebergCompatV{version}'='true'";

    private static Dictionary<string, string> PropertiesOf(int version) => new()
    {
        ["delta.universalFormat.enabledFormats"] = "iceberg", [$"delta.enableIcebergCompatV{version}"] = "true",
    };

    private static void InRoot(Action<string> body)
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_uniform_{Guid.NewGuid():N}");
        try
        {
            body(root);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    private static Snapshot Latest(string table) => Snapshot.Load(new LocalFileSystem(table));

    /// <summary>Each struct field's logical path by its physical name, at any depth.</summary>
    private static Dictionary<string, string> LogicalNames(StructType schema)
    {
        var names = new Dictionary<string, string>(StringComparer.Ordinal);
        Walk(schema, "");
        return names;

        void Walk(DeltaType type, string path)
        {
            switch (type)
            {
                case StructType s:
                    foreach (StructField f in s.Fields)
                    {
                        string at = path.Length == 0 ? f.Name : $"{path}.{f.Name}";
                        names[f.PhysicalName] = at;
                        Walk(f.Type, at);
                    }
                    break;
                case ArrayType a:
                    Walk(a.ElementType, path);
                    break;
                case MapType m:
                    Walk(m.KeyType, path);
                    Walk(m.ValueType, path);
                    break;
            }
        }
    }

    private static string Logical(string path, Dictionary<string, string> names) =>
        string.Join('.', path.Split('.').Select(part => names.GetValueOrDefault(part, part)));

    /// <summary>
    /// What IcebergCompat decides about a table, physical names replaced by logical paths: every struct field's id and
    /// nested ids, the highest column id, the compat properties, the writer features.
    /// </summary>
    private static List<string> Describe(string table)
    {
        Snapshot snapshot = Latest(table);
        Dictionary<string, string> names = LogicalNames(snapshot.Schema);
        var lines = new List<string>();
        Walk(snapshot.Schema, "");
        IReadOnlyDictionary<string, string> c = snapshot.Metadata.Configuration;
        foreach (string key in (string[])["delta.columnMapping.mode", "delta.columnMapping.maxColumnId", "delta.enableIcebergCompatV2",
                     "delta.enableIcebergCompatV3", "delta.universalFormat.enabledFormats", "delta.universalFormat.iceberg.atomicConversion.supported",
                     "delta.enableRowTracking", "delta.enableDeletionVectors"])
            lines.Add($"{key}={c.GetValueOrDefault(key)}");
        lines.Add("features=" + string.Join(",", TableFeatures.WriterFeaturesOf(snapshot.Protocol).Order(StringComparer.Ordinal)));
        lines.Add($"partitions={string.Join(",", snapshot.PartitionColumns)}");
        return lines;

        void Walk(DeltaType type, string path)
        {
            switch (type)
            {
                case StructType s:
                    foreach (StructField f in s.Fields)
                    {
                        string at = path.Length == 0 ? f.Name : $"{path}.{f.Name}";
                        string nested = string.Join(",", IcebergCompat.NestedIds(f).OrderBy(n => n.Value).Select(n => $"{Logical(n.Key, names)}:{n.Value}"));
                        lines.Add($"{at} id={f.FieldId} nested=[{nested}] has-key={f.Metadata.ContainsKey(IcebergCompat.NestedIdsKey)}");
                        Walk(f.Type, at);
                    }
                    break;
                case ArrayType a:
                    Walk(a.ElementType, path);
                    break;
                case MapType m:
                    Walk(m.KeyType, path);
                    Walk(m.ValueType, path);
                    break;
            }
        }
    }

    /// <summary>The fields of the file of partition <paramref name="partition"/> (logical paths, field ids, in file order) and its tags.</summary>
    private static List<string> FileLayout(string table, string partition)
    {
        Snapshot snapshot = Latest(table);
        Dictionary<string, string> names = LogicalNames(snapshot.Schema);
        AddAction file = snapshot.Files.First(f => snapshot.PartitionValuesOf(f).GetValueOrDefault("p") == partition);
        ParquetMetadata footer = ParquetFooters.Read(new LocalFileSystem(table), [file.DecodedPath])[0].Footer;
        var lines = new List<string> { "tags=" + string.Join(",", (file.Tags ?? new Dictionary<string, string?>()).Where(t => t.Key == IcebergCompat.VersionTag).Select(t => $"{t.Key}:{t.Value}")) };
        int at = 1;
        for (int child = 0; child < footer.Schema[0].ChildCount; child++) Walk("");
        return lines;

        void Walk(string parent)
        {
            ParquetSchemaElement e = footer.Schema[at++];
            string path = parent.Length == 0 ? e.Name : $"{parent}.{e.Name}";
            // Row tracking's materialized columns are named per table: by their field ids.
            string shown = e.FieldId is IcebergCompat.RowIdFieldId or IcebergCompat.RowCommitVersionFieldId ? "(row tracking)" : Logical(path, names);
            lines.Add($"{shown} id={e.FieldId}");
            for (int child = 0; child < e.ChildCount; child++) Walk(path);
        }
    }

    private static string SparkRows(string table) =>
        string.Join(" ", LocalSpark.Run("read", table)[0].RootElement.GetProperty("rows").EnumerateArray().Select(r => r.GetRawText()));

    private static string[] Operations(string table, long from) =>
        [.. History.Read(new LocalFileSystem(table)).Where(h => h.Version >= from).OrderBy(h => h.Version).Select(h => h.CommitInfo?.Operation ?? "(none)")];

    [SparkTheory]
    [InlineData(2)]
    [InlineData(3)]
    public void SameStatements_GiveTheSameIdsPropertiesTagsAndFiles(int version)
    {
        InRoot(root =>
        {
            string spark = Path.Combine(root, "spark"), ours = Path.Combine(root, "ours");
            LocalSpark.Run("statements",
                $"CREATE TABLE delta.`{spark}` ({Columns}) USING delta PARTITIONED BY (p) TBLPROPERTIES({Properties(version)})",
                $"INSERT INTO delta.`{spark}` VALUES {Values}");
            Delta.CreateTable(ours, PolarsSchema.From<Row>(), partitionBy: ["p"], properties: PropertiesOf(version));
            using (DataFrame df = DataFrame.From(Rows)) df.WriteDelta(ours);

            Assert.Equal(Describe(spark), Describe(ours));
            Assert.Equal(FileLayout(spark, "x"), FileLayout(ours, "x"));
            Assert.Equal(SparkRows(spark), SparkRows(ours));
        });
    }

    [SparkFact]
    public void SparkWritesOnTheKernelsTable_AndItsUpgradeFindsNothingToRewrite()
    {
        InRoot(root =>
        {
            string ours = Path.Combine(root, "ours");
            Delta.CreateTable(ours, PolarsSchema.From<Row>(), partitionBy: ["p"], properties: PropertiesOf(2));
            using (DataFrame df = DataFrame.From(Rows)) df.WriteDelta(ours);
            Delta.Update(ours, Col("id") == 1, new Dictionary<string, Expr> { ["s"] = Lit("u") });

            LocalSpark.Run("statements",
                $"INSERT INTO delta.`{ours}` (id, s, p) VALUES (3, 'c', 'x')",
                $"UPDATE delta.`{ours}` SET s = 'v' WHERE id = 2",
                $"DELETE FROM delta.`{ours}` WHERE id = 3");
            long before = Latest(ours).Version;
            LocalSpark.Run("statements", $"REORG TABLE delta.`{ours}` APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION = 2))");

            Assert.Equal(before, Latest(ours).Version); // every file has the tag and the version is on: no commit
            using DataFrame read = DataFrame.ReadDelta(ours).Sort("id");
            Assert.Equal(["u", "v"], read.Column("s").ToArray<string>());
        });
    }

    [SparkTheory]
    [InlineData(2)]
    [InlineData(3)]
    public void TheKernelWritesOnSparksTable_AsSparkWrites(int version)
    {
        InRoot(root =>
        {
            string spark = Path.Combine(root, "spark");
            LocalSpark.Run("statements",
                $"CREATE TABLE delta.`{spark}` ({Columns}) USING delta PARTITIONED BY (p) TBLPROPERTIES({Properties(version)})",
                $"INSERT INTO delta.`{spark}` VALUES {Values}");
            using (DataFrame df = DataFrame.From<Row>([new(3, "c", [3], null, new(8, []), "x")])) df.WriteDelta(spark);
            Delta.Update(spark, Col("id") == 1, new Dictionary<string, Expr> { ["s"] = Lit("u") });
            Delta.Optimize(spark);

            Snapshot table = Latest(spark);
            Assert.All(table.Files, f => Assert.Equal(version.ToString(System.Globalization.CultureInfo.InvariantCulture), f.Tags![IcebergCompat.VersionTag]));
            if (version == 2)
            {
                LocalSpark.Run("statements", $"REORG TABLE delta.`{spark}` APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION = 2))");
                Assert.Equal(table.Version, Latest(spark).Version);
            }
            string rows = SparkRows(spark);
            Assert.Contains("\"id\": 1, \"s\": \"u\"", rows);
            Assert.Contains("\"id\": 3, \"s\": \"c\"", rows);
        });
    }

    [SparkFact]
    public void UpgradeUniform_DoesWhatSparksReorgDoes()
    {
        InRoot(root =>
        {
            string spark = Path.Combine(root, "spark"), ours = Path.Combine(root, "ours");
            const string create = "(id INT, s STRING) USING delta TBLPROPERTIES('delta.enableDeletionVectors'='true')";
            LocalSpark.Run("statements",
                $"CREATE TABLE delta.`{spark}` {create}",
                $"INSERT INTO delta.`{spark}` VALUES (1, 'a'), (2, 'b'), (3, 'c')",
                $"DELETE FROM delta.`{spark}` WHERE id = 2");
            LocalSpark.Run("statements",
                $"CREATE TABLE delta.`{ours}` {create}",
                $"INSERT INTO delta.`{ours}` VALUES (1, 'a'), (2, 'b'), (3, 'c')",
                $"DELETE FROM delta.`{ours}` WHERE id = 2");
            long from = Latest(spark).Version + 1;

            LocalSpark.Run("statements", $"REORG TABLE delta.`{spark}` APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION = 2))");
            Delta.UpgradeUniform(ours);

            Assert.Equal(Operations(spark, from), Operations(ours, from));
            Assert.Equal(Describe(spark), Describe(ours));
            Snapshot upgraded = Latest(ours);
            Assert.Equal((Latest(spark).Protocol.MinReaderVersion, Latest(spark).Protocol.MinWriterVersion),
                (upgraded.Protocol.MinReaderVersion, upgraded.Protocol.MinWriterVersion));
            Assert.All(upgraded.Files, f => Assert.Equal("2", f.Tags![IcebergCompat.VersionTag]));
            Assert.Equal(SparkRows(spark), SparkRows(ours));
        });
    }

    [IcebergSparkTheory]
    [InlineData(2)]
    [InlineData(3)]
    public void SparksIcebergConverter_TakesTheKernelsFiles(int version)
    {
        InRoot(root =>
        {
            string ours = Path.Combine(root, "ours");
            Delta.CreateTable(ours, PolarsSchema.From<Row>(), partitionBy: ["p"], properties: PropertiesOf(version));
            using (DataFrame df = DataFrame.From(Rows)) df.WriteDelta(ours);
            Delta.Update(ours, Col("id") == 1, new Dictionary<string, Expr> { ["s"] = Lit("u") });

            // Registered in Spark's session catalog, the table's next commit is converted (whole: that catalog keeps no pointer).
            List<string[]> results = IcebergOracles.Spark("delta_uniform.py", Path.Combine(root, "warehouse"),
                $"CREATE TABLE t USING delta LOCATION '{ours}'",
                "ALTER TABLE t SET TBLPROPERTIES ('seseragi.converted' = 'true')",
                "META:t");
            string metadata = Assert.Single(results[^1]);

            using DataFrame delta = DataFrame.ReadDelta(ours).Sort("id");
            using DataFrame iceberg = LazyFrame.ScanIceberg(metadata).Collect().Sort("id");
            Assert.Equal(delta.Columns, iceberg.Columns);
            Assert.Equal(delta.ToString(), iceberg.ToString());
        });
    }
}
