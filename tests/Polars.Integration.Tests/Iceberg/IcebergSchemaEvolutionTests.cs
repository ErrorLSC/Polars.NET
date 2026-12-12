using System.Text;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.Integration.Tests.Fixtures;
using Polars.CSharp;
using static Polars.CSharp.Polars;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Schema, partition spec and property changes of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 +
/// Iceberg 1.12 (a Hadoop catalog over the warehouse): twin tables made by the same statements, Spark's changed by its
/// <c>ALTER TABLE</c> statements, ours by the same changes through <see cref="Polars.CSharp.Iceberg"/>, hold the same
/// schemas (ids, field ids, names, types, comments), specs and properties; Spark reads ours and we read Spark's.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergSchemaEvolutionTests
{
    private static IEnumerable<string> Twins(string name, params string[] statements) =>
        [.. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark")), .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours"))];

    private static string Json(Action<Utf8JsonWriter> write)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream)) write(w);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    /// <summary>What a table's metadata says of its schemas and specs: each schema and spec as JSON, the current ones and the last ids.</summary>
    private static string Shape(string table)
    {
        TableMetadata m = Metadata(table);
        return string.Join("\n", [
            .. m.Schemas.Select(s => Json(w => MetadataJson.WriteSchema(w, s))),
            $"current-schema-id {m.CurrentSchemaId} last-column-id {m.LastColumnId}",
            .. m.Specs.Select(s => Json(w => MetadataJson.WriteSpec(w, s))),
            $"default-spec-id {m.DefaultSpecId} last-partition-id {m.LastPartitionId}"]);
    }

    /// <summary>Every row of a table as Spark reads it, its columns as JSON, in order.</summary>
    private static string[] SparkRows(Warehouse wh, string table) =>
        [.. wh.Spark($"Q:SELECT to_json(struct(*)) FROM local.db.{table}")[0].Order(StringComparer.Ordinal)];

    /// <summary>Every row of a table as we read it, as Spark's to_json writes it, in order (null fields left out).</summary>
    private static string[] OurRows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        string lines = Encoding.UTF8.GetString(read.WriteJsonMemory(JsonFormat.JsonLines));
        return [.. lines.Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(Compact).Order(StringComparer.Ordinal)];

        static string Compact(string line)
        {
            using JsonDocument d = JsonDocument.Parse(line);
            return Json(w => Write(w, d.RootElement));

            static void Write(Utf8JsonWriter w, JsonElement e)
            {
                switch (e.ValueKind)
                {
                    case JsonValueKind.Object:
                        w.WriteStartObject();
                        foreach (JsonProperty p in e.EnumerateObject().Where(static p => p.Value.ValueKind != JsonValueKind.Null))
                        {
                            w.WritePropertyName(p.Name);
                            Write(w, p.Value);
                        }
                        w.WriteEndObject();
                        break;
                    case JsonValueKind.Array:
                        w.WriteStartArray();
                        foreach (JsonElement item in e.EnumerateArray()) Write(w, item);
                        w.WriteEndArray();
                        break;
                    // Decimals: Spark's to_json writes numbers, ours text.
                    case JsonValueKind.String when System.Text.RegularExpressions.Regex.IsMatch(e.GetString()!, @"^-?\d+\.\d+$"):
                        w.WriteRawValue(e.GetString()!);
                        break;
                    default:
                        e.WriteTo(w);
                        break;
                }
            }
        }
    }

    [IcebergSparkFact]
    public void Columns_are_added_as_Spark_adds_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("a",
            "CREATE TABLE {t} (id bigint, s struct<x:int,y:string>, l array<struct<p:int>>, m map<string,struct<q:int>>) USING iceberg PARTITIONED BY (bucket(2, id)) TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO {t} VALUES (1, named_struct('x', 1, 'y', 'a'), array(named_struct('p', 1)), map('k', named_struct('q', 1)))")]);
        wh.Spark(
            "ALTER TABLE local.db.a_spark ADD COLUMN c1 string COMMENT 'the c1'",
            "ALTER TABLE local.db.a_spark ADD COLUMNS (c2 int, c3 struct<u:int,v:array<int>>)",
            "ALTER TABLE local.db.a_spark ADD COLUMN s.z double AFTER x",
            "ALTER TABLE local.db.a_spark ADD COLUMN c0 int FIRST",
            "ALTER TABLE local.db.a_spark ADD COLUMN l.element.p2 string",
            "ALTER TABLE local.db.a_spark ADD COLUMN m.value.q2 long");
        string t = wh.Table("a_ours");
        Polars.CSharp.Iceberg.AddColumns(t, [new("c1", DataType.String, Comment: "the c1")]);
        Polars.CSharp.Iceberg.AddColumns(t, [new("c2", DataType.Int32), new("c3", DataType.Struct(new Field("u", DataType.Int32), new Field("v", DataType.List(DataType.Int32))))]);
        Polars.CSharp.Iceberg.AddColumns(t, [new("s.z", DataType.Float64, After: "x")]);
        Polars.CSharp.Iceberg.AddColumns(t, [new("c0", DataType.Int32, First: true)]);
        Polars.CSharp.Iceberg.AddColumns(t, [new("l.element.p2", DataType.String)]);
        Polars.CSharp.Iceberg.AddColumns(t, [new("m.value.q2", DataType.Int64)]);

        Assert.Equal(Shape(wh.Table("a_spark")), Shape(t));
        // Refused as Spark refuses them: a name the struct has (in any case), a parent that is not a struct.
        foreach (IcebergNewColumn refused in (IcebergNewColumn[])[new("id", DataType.Int32), new("ID", DataType.Int32), new("s.x", DataType.Int32),
                     new("id.sub", DataType.Int32), new("c5", DataType.Int32, After: "nope")])
            Assert.StartsWith($"The table at {t} was not changed: ", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.AddColumns(t, [refused])).Message);
        Assert.Equal(Shape(wh.Table("a_spark")), Shape(t));
        // Spark reads ours (and its rows) alike, and so do we.
        wh.Spark([.. Twins("a", "INSERT INTO {t} (id, c0, c1, s) VALUES (2, 7, 'x', named_struct('x', 2, 'z', 2.5, 'y', 'b'))")]);
        Assert.Equal(SparkRows(wh, "a_spark"), SparkRows(wh, "a_ours"));
        Assert.Equal(SparkRows(wh, "a_ours"), OurRows(t));
    }

    [IcebergSparkFact]
    public void Columns_are_renamed_dropped_widened_and_moved_as_Spark_changes_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("c",
            "CREATE TABLE {t} (id bigint NOT NULL, i int, f float, dec decimal(10,2), s struct<n:int,x:int NOT NULL,y:string>, l array<int>, m map<string,int>, e int, a int, b int, part string) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO {t} VALUES (1, 2, 1.5, 3.25, named_struct('n', 2, 'x', 3, 'y', 'q'), array(1), map('a', 1), 5, 6, 7, 'p')")]);
        string[] spark =
        [
            "RENAME COLUMN id TO key", "RENAME COLUMN s.x TO xx", "RENAME COLUMN part TO region", "DROP COLUMN e", "DROP COLUMN s.y",
            "ALTER COLUMN i TYPE bigint", "ALTER COLUMN f TYPE double", "ALTER COLUMN dec TYPE decimal(12,2)", "ALTER COLUMN s.n TYPE bigint",
            "ALTER COLUMN l.element TYPE bigint", "ALTER COLUMN m.value TYPE bigint", "ALTER COLUMN key DROP NOT NULL", "ALTER COLUMN s.xx DROP NOT NULL",
            "ALTER COLUMN a COMMENT 'the a'", "ALTER COLUMN b FIRST", "ALTER COLUMN b AFTER a", "ALTER COLUMN s.n AFTER xx", "ADD COLUMN z int",
            "DROP COLUMN z",
        ];
        wh.Spark([.. spark.Select(static s => $"ALTER TABLE local.db.c_spark {s}")]);
        string t = wh.Table("c_ours");
        IcebergChange[] ours =
        [
            IcebergChange.RenameColumn("id", "key"), IcebergChange.RenameColumn("s.x", "xx"), IcebergChange.RenameColumn("part", "region"),
            IcebergChange.DropColumn("e"), IcebergChange.DropColumn("s.y"), IcebergChange.ChangeColumnType("i", DataType.Int64),
            IcebergChange.ChangeColumnType("f", DataType.Float64), IcebergChange.ChangeColumnType("dec", DataType.Decimal(12, 2)),
            IcebergChange.ChangeColumnType("s.n", DataType.Int64), IcebergChange.ChangeColumnType("l.element", DataType.Int64),
            IcebergChange.ChangeColumnType("m.value", DataType.Int64), IcebergChange.DropColumnNotNull("key"), IcebergChange.DropColumnNotNull("s.xx"),
            IcebergChange.SetColumnComment("a", "the a"), IcebergChange.MoveColumn("b"), IcebergChange.MoveColumn("b", "a"),
            IcebergChange.MoveColumn("s.n", "xx"), IcebergChange.AddColumn("z", DataType.Int32), IcebergChange.DropColumn("z"),
        ];
        foreach (IcebergChange change in ours) Polars.CSharp.Iceberg.AlterTable(t, [change]);

        Assert.Equal(Shape(wh.Table("c_spark")), Shape(t));
        // No change, nothing committed: the same comment, the same type, a missing column with ifExists.
        int files = Directory.GetFiles(Path.Combine(t, "metadata"), "*.metadata.json").Length;
        Polars.CSharp.Iceberg.SetColumnComment(t, "a", "the a");
        Polars.CSharp.Iceberg.ChangeColumnType(t, "i", DataType.Int64);
        Polars.CSharp.Iceberg.DropColumns(t, ["nope"], ifExists: true);
        Assert.Equal(files, Directory.GetFiles(Path.Combine(t, "metadata"), "*.metadata.json").Length);
        // Refused as Spark refuses them: narrowing, another scale, string to int, a partition source, a name taken, a missing column.
        foreach (IcebergChange refused in (IcebergChange[])[IcebergChange.ChangeColumnType("i", DataType.Int32), IcebergChange.ChangeColumnType("dec", DataType.Decimal(12, 3)),
                     IcebergChange.ChangeColumnType("dec", DataType.Decimal(9, 2)), IcebergChange.DropColumn("region"), IcebergChange.RenameColumn("key", "region"),
                     IcebergChange.RenameColumn("key", "A"), IcebergChange.DropColumn("nope"), IcebergChange.RenameColumn("nope", "x")])
            Assert.StartsWith($"The table at {t} was not changed: ", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.AlterTable(t, [refused])).Message);
        Assert.Equal(files, Directory.GetFiles(Path.Combine(t, "metadata"), "*.metadata.json").Length);

        wh.Spark([.. Twins("c", "INSERT INTO {t} (key, i, s, region) VALUES (9, 10000000000, named_struct('xx', 4, 'n', 5), 'r')")]);
        Assert.Equal(SparkRows(wh, "c_spark"), SparkRows(wh, "c_ours"));
        Assert.Equal(SparkRows(wh, "c_ours"), OurRows(t));
    }

    [IcebergSparkFact]
    public void Partition_specs_evolve_as_Spark_evolves_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("f",
            "CREATE TABLE {t} (id bigint, ts timestamp, cat string, n int) USING iceberg PARTITIONED BY (cat) TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO {t} VALUES (1, TIMESTAMP '2024-01-02 03:04:05', 'a', 7)")]);
        string[] spark =
        [
            "ADD PARTITION FIELD bucket(4, id)", "ADD PARTITION FIELD days(ts) AS day", "ADD PARTITION FIELD truncate(2, cat)", "ADD PARTITION FIELD bucket(8, id)",
            "DROP PARTITION FIELD id_bucket_4", "DROP PARTITION FIELD id_bucket_8", "REPLACE PARTITION FIELD day WITH months(ts) AS month",
            "ADD PARTITION FIELD bucket(4, id)", "DROP PARTITION FIELD cat", "DROP PARTITION FIELD cat_trunc_2", "DROP PARTITION FIELD month",
            "DROP PARTITION FIELD id_bucket_4", "ADD PARTITION FIELD cat",
        ];
        string t = wh.Table("f_ours");
        IcebergChange[] ours =
        [
            IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("id", 4)), IcebergChange.AddPartitionField(IcebergPartitionField.Day("ts", "day")),
            IcebergChange.AddPartitionField(IcebergPartitionField.Truncate("cat", 2)), IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("id", 8)),
            IcebergChange.DropPartitionField("id_bucket_4"), IcebergChange.DropPartitionField("id_bucket_8"),
            IcebergChange.ReplacePartitionField("day", IcebergPartitionField.Month("ts", "month")), IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("id", 4)),
            IcebergChange.DropPartitionField("cat"), IcebergChange.DropPartitionField("cat_trunc_2"), IcebergChange.DropPartitionField("month"),
            IcebergChange.DropPartitionField("id_bucket_4"), IcebergChange.AddPartitionField(IcebergPartitionField.Identity("cat")),
        ];
        for (int i = 0; i < spark.Length; i++)
        {
            wh.Spark($"ALTER TABLE local.db.f_spark {spark[i]}");
            Polars.CSharp.Iceberg.AlterTable(t, [ours[i]]);
            Assert.Equal(Shape(wh.Table("f_spark")), Shape(t));
        }
        // Refused: a transform the spec has, a name it has, a missing field, a transform that does not apply.
        foreach (IcebergChange refused in (IcebergChange[])[IcebergChange.AddPartitionField(IcebergPartitionField.Identity("cat")),
                     IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("n", 2, "cat")), IcebergChange.DropPartitionField("nope"),
                     IcebergChange.AddPartitionField(IcebergPartitionField.Day("cat"))])
            Assert.StartsWith($"The table at {t} was not changed: ", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.AlterTable(t, [refused])).Message);

        // Rows written after each spec read alike; ours writes by the current spec.
        Polars.CSharp.Iceberg.AddPartitionField(t, IcebergPartitionField.Hour("ts"));
        wh.Spark("ALTER TABLE local.db.f_spark ADD PARTITION FIELD hours(ts)");
        wh.Spark([.. Twins("f", "INSERT INTO {t} VALUES (2, TIMESTAMP '2024-02-02 03:04:05', 'b', 8)")]);
        using (DataFrame more = DataFrame.From<Row>([new(3, new DateTime(2024, 3, 3, 4, 5, 6), "c", 9)]))
        using (DataFrame zoned = more.WithColumns(Polars.CSharp.Polars.Col("ts").Dt.ReplaceTimeZone("UTC")))
            zoned.WriteIceberg(t);
        Assert.Equal(["1", "2", "3"], wh.Spark("Q:SELECT CAST(id AS STRING) FROM local.db.f_ours ORDER BY id")[0]);
        using DataFrame read = DataFrame.ReadIceberg(t);
        Assert.Equal([1L, 2, 3], read.Sort(Polars.CSharp.Polars.Col("id"))["id"].ToArray<long>());
    }

    [IcebergSparkFact]
    public void Many_changes_commit_as_one_and_end_as_Sparks_statements_end()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("b",
            "CREATE TABLE {t} (id bigint, p string, q string) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO {t} VALUES (1, 'x', 'a')")]);
        wh.Spark(
            "ALTER TABLE local.db.b_spark DROP PARTITION FIELD p", "ALTER TABLE local.db.b_spark DROP COLUMN p", "ALTER TABLE local.db.b_spark ADD COLUMN n bigint",
            "ALTER TABLE local.db.b_spark ADD PARTITION FIELD bucket(4, n)", "ALTER TABLE local.db.b_spark RENAME COLUMN q TO tmp",
            "ALTER TABLE local.db.b_spark RENAME COLUMN id TO q", "ALTER TABLE local.db.b_spark RENAME COLUMN tmp TO id",
            "ALTER TABLE local.db.b_spark SET TBLPROPERTIES ('k'='v')");
        string t = wh.Table("b_ours");
        int before = Directory.GetFiles(Path.Combine(t, "metadata"), "*.metadata.json").Length;
        Polars.CSharp.Iceberg.AlterTable(t, [
            IcebergChange.DropPartitionField("p"), IcebergChange.DropColumn("p"), IcebergChange.AddColumn("n", DataType.Int64),
            IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("n", 4)), IcebergChange.RenameColumn("q", "tmp"), IcebergChange.RenameColumn("id", "q"),
            IcebergChange.RenameColumn("tmp", "id"), IcebergChange.SetTableProperties(new Dictionary<string, string> { ["k"] = "v" }),
        ]);

        // One commit: one schema and one spec added (Spark's statements made one each).
        Assert.Equal(before + 1, Directory.GetFiles(Path.Combine(t, "metadata"), "*.metadata.json").Length);
        TableMetadata spark = Metadata(wh.Table("b_spark")), ours = Metadata(t);
        Assert.Equal(Json(w => MetadataJson.WriteSchema(w, spark.CurrentSchema with { SchemaId = 0 })), Json(w => MetadataJson.WriteSchema(w, ours.CurrentSchema with { SchemaId = 0 })));
        Assert.Equal(Json(w => MetadataJson.WriteSpecFields(w, spark.Spec(spark.DefaultSpecId).Fields)), Json(w => MetadataJson.WriteSpecFields(w, ours.Spec(ours.DefaultSpecId).Fields)));
        Assert.Equal((2, 2), (ours.Schemas.Count, ours.Specs.Count));
        Assert.Equal("v", ours.Properties["k"]);
        // A failing change commits none of them.
        var e = Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.AlterTable(t, [IcebergChange.AddColumn("w", DataType.Int32), IcebergChange.DropColumn("n")]));
        Assert.Contains("partition field 'n_bucket_4'", e.Message);
        Assert.Equal(before + 1, Directory.GetFiles(Path.Combine(t, "metadata"), "*.metadata.json").Length);

        wh.Spark([.. Twins("b", "INSERT INTO {t} (q, id, n) VALUES (2, 'b', 5)")]);
        Assert.Equal(SparkRows(wh, "b_spark"), SparkRows(wh, "b_ours"));
        Assert.Equal(SparkRows(wh, "b_ours"), OurRows(t));
    }

    [IcebergSparkFact]
    public void Properties_are_set_and_removed_and_reserved_ones_refused()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("g", "CREATE TABLE {t} (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2')")]);
        wh.Spark("ALTER TABLE local.db.g_spark SET TBLPROPERTIES ('a'='1', 'b'='2')", "ALTER TABLE local.db.g_spark UNSET TBLPROPERTIES ('a')");
        string t = wh.Table("g_ours");
        Polars.CSharp.Iceberg.SetTableProperties(t, new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" });
        Polars.CSharp.Iceberg.UnsetTableProperties(t, ["a"]);
        Assert.Equal(Metadata(wh.Table("g_spark")).Properties.OrderBy(static p => p.Key), Metadata(t).Properties.OrderBy(static p => p.Key));

        int files = Directory.GetFiles(Path.Combine(t, "metadata"), "*.metadata.json").Length;
        Polars.CSharp.Iceberg.SetTableProperties(t, new Dictionary<string, string> { ["b"] = "2" }); // as it is: nothing committed
        Polars.CSharp.Iceberg.UnsetTableProperties(t, ["nope"], ifExists: true);
        Assert.Equal(files, Directory.GetFiles(Path.Combine(t, "metadata"), "*.metadata.json").Length);
        Assert.Contains("no property 'nope'", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.UnsetTableProperties(t, ["nope"])).Message);
        Assert.Contains("'format-version' is not set as a property: upgrade the table's format version with IcebergChange.UpgradeFormatVersion", Assert.Throws<IcebergException>(() =>
            Polars.CSharp.Iceberg.SetTableProperties(t, new Dictionary<string, string> { ["format-version"] = "3" })).Message);
        Assert.Contains("reserved", Assert.Throws<IcebergException>(() =>
            Polars.CSharp.Iceberg.SetTableProperties(t, new Dictionary<string, string> { ["current-snapshot-id"] = "3" })).Message);
    }

    [IcebergSparkFact]
    public void A_write_of_another_shape_evolves_the_schema_as_Sparks_merge_schema_does()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("w",
            "CREATE TABLE {t} (id bigint, n int, s struct<x:int>) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.spark.accept-any-schema'='true')",
            "INSERT INTO {t} (id, n, s) VALUES (1, 1, named_struct('x', 1))")]);
        wh.Spark("""MERGESCHEMA:{"name": "w_spark", "sql": "SELECT 2L AS id, 5000000000L AS n, named_struct('x', 2, 'y', 'q') AS s, 'new' AS w"}""");
        string t = wh.Table("w_ours");
        using (DataFrame rows = DataFrame.From<Evolved>([new(2, 5_000_000_000, new(2, "q"), "new")]))
        {
            Assert.Throws<IcebergException>(() => rows.WriteIceberg(t));
            rows.WriteIceberg(t, canEvolve: true);
        }

        // The same schema (n widened, s.y and w added, their ids), Spark's by two commits, ours by one.
        TableMetadata spark = Metadata(wh.Table("w_spark")), ours = Metadata(t);
        Assert.Equal(Json(w => MetadataJson.WriteSchema(w, spark.CurrentSchema)), Json(w => MetadataJson.WriteSchema(w, ours.CurrentSchema)));
        Assert.Equal(spark.LastColumnId, ours.LastColumnId);
        Assert.Equal(ours.CurrentSchemaId, ours.CurrentSnapshot!.SchemaId);
        Assert.Equal(spark.MetadataLog.Count - 1, ours.MetadataLog.Count);
        Assert.Equal(SparkRows(wh, "w_spark"), SparkRows(wh, "w_ours"));
    }

    [IcebergSparkFact]
    public void A_merge_of_whole_rows_evolves_the_schema_as_Sparks_merge_with_schema_evolution_does()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("m",
            "CREATE TABLE {t} (id bigint, v string) USING iceberg TBLPROPERTIES ('format-version'='2')", "INSERT INTO {t} VALUES (1, 'a'), (2, 'b')")]);
        wh.Spark("""MERGE WITH SCHEMA EVOLUTION INTO local.db.m_spark t USING (SELECT * FROM VALUES (1L, 'A', 10), (3L, 'C', 30) AS v(id, v, extra)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""");
        string t = wh.Table("m_ours");
        using (DataFrame source = DataFrame.From<Merged>([new(1, "A", 10), new(3, "C", 30)]))
            source.MergeIceberg(t, ["id"], canEvolve: true).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();

        Assert.Equal(Json(w => MetadataJson.WriteSchema(w, Metadata(wh.Table("m_spark")).CurrentSchema)), Json(w => MetadataJson.WriteSchema(w, Metadata(t).CurrentSchema)));
        Assert.Equal(SparkRows(wh, "m_spark"), SparkRows(wh, "m_ours"));
        Assert.Equal(["{\"id\":1,\"v\":\"A\",\"extra\":10}", "{\"id\":2,\"v\":\"b\"}", "{\"id\":3,\"v\":\"C\",\"extra\":30}"], SparkRows(wh, "m_ours"));
    }

    [IcebergSparkFact]
    public void Rows_are_changed_by_the_columns_Sparks_alter_table_left()
    {
        using var wh = new Warehouse();
        wh.Spark(
            "CREATE TABLE local.db.r (id bigint, v string, n int) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
            "INSERT INTO local.db.r VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)",
            "ALTER TABLE local.db.r RENAME COLUMN v TO label", "ALTER TABLE local.db.r ADD COLUMN note string", "ALTER TABLE local.db.r ALTER COLUMN n TYPE bigint");
        string t = wh.Table("r");
        // Our changes read the rows by the current schema (not the snapshot's, written before Spark's changes).
        Polars.CSharp.Iceberg.Update(t, Polars.CSharp.Polars.Col("label") == "a", new Dictionary<string, Expr> { ["note"] = Polars.CSharp.Polars.Lit("x") });
        Polars.CSharp.Iceberg.Delete(t, Polars.CSharp.Polars.Col("n") == 2);
        using (DataFrame source = DataFrame.From<Relabeled>([new(3, "C", 30, "y"), new(4, "d", 4, null)]))
            source.MergeIceberg(t, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Assert.Equal(["{\"id\":1,\"label\":\"a\",\"n\":1,\"note\":\"x\"}", "{\"id\":3,\"label\":\"C\",\"n\":30,\"note\":\"y\"}", "{\"id\":4,\"label\":\"d\",\"n\":4}"],
            SparkRows(wh, "r"));
        Assert.Equal(SparkRows(wh, "r"), OurRows(t));
    }

    private sealed record Row(long id, DateTime ts, string cat, int n);

    private sealed record S(int x, string y);

    private sealed record Evolved(long id, long n, S s, string w);

    private sealed record Merged(long id, string v, int extra);

    private sealed record Relabeled(long id, string label, long n, string? note);

    /// <summary>
    /// Partition sources widened (int to long, float to double), then one dropped: Spark deletes and inserts on its twin,
    /// we delete, append, overwrite a partition and rewrite manifests on ours. Spark reads ours as it reads its own,
    /// and we read Spark's (deletes it wrote after the widening, of files written before) as we read ours.
    /// </summary>
    [IcebergSparkTheory]
    [InlineData("2", "merge-on-read")]
    [InlineData("3", "merge-on-read")]
    [InlineData("2", "copy-on-write")]
    public void Widened_and_dropped_partition_sources_read_alike_here_and_in_Spark(string version, string mode)
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("w",
            $"CREATE TABLE {{t}} (id bigint, k int, f float) USING iceberg PARTITIONED BY (k, f) TBLPROPERTIES ('format-version'='{version}', "
            + $"'write.delete.mode'='{mode}', 'write.update.mode'='{mode}')",
            "INSERT INTO {t} VALUES (1, 1, 0.1), (2, 12, 2.5), (4, 1, 0.1), (5, 1, 0.1), (6, 12, 2.5)")]);
        string t = wh.Table("w_ours");

        wh.Spark([.. ((string[])["ALTER COLUMN k TYPE bigint", "ALTER COLUMN f TYPE double"]).Select(static s => $"ALTER TABLE local.db.w_spark {s}"),
            "DELETE FROM local.db.w_spark WHERE id = 1",
            "INSERT INTO local.db.w_spark VALUES (8, 1, CAST(CAST(0.1 AS FLOAT) AS DOUBLE)), (10, 12, 2.5)",
            "SET spark.sql.sources.partitionOverwriteMode=dynamic", // only the partitions written are replaced
            "INSERT OVERWRITE local.db.w_spark SELECT 12L, 1L, CAST(CAST(0.1 AS FLOAT) AS DOUBLE)",
            "CALL local.system.rewrite_manifests('db.w_spark')",
            "DELETE FROM local.db.w_spark WHERE id = 2"]);
        Polars.CSharp.Iceberg.AlterTable(t, [IcebergChange.ChangeColumnType("k", DataType.Int64), IcebergChange.ChangeColumnType("f", DataType.Float64)]);
        Polars.CSharp.Iceberg.Delete(t, Col("id") == 1);
        using (DataFrame rows = DataFrame.From<Widened>([new(8, 1, (double)0.1f), new(10, 12, 2.5)])) rows.WriteIceberg(t);
        using (DataFrame rows = DataFrame.From<Widened>([new(12, 1, (double)0.1f)])) rows.WriteIceberg(t, IcebergSaveMode.OverwritePartitions);
        Polars.CSharp.Iceberg.RewriteManifests(t);
        Polars.CSharp.Iceberg.Delete(t, Col("id") == 2);
        Assert.Equal(SparkRows(wh, "w_spark"), SparkRows(wh, "w_ours"));
        Assert.Equal(OurRows(t), OurRows(wh.Table("w_spark")));
        Assert.Equal(["{\"id\":10,\"k\":12,\"f\":2.5}", "{\"id\":12,\"k\":1,\"f\":0.10000000149011612}", "{\"id\":6,\"k\":12,\"f\":2.5}"],
            SparkRows(wh, "w_ours"));

        // k dropped (only an older spec partitions by it): its files are deleted from and their manifests written again.
        // Spark 4.1 + Iceberg 1.12 cannot delete from its own table so by merge-on-read ("Cannot find field 1000: k:
        // optional unknown", 2026-12-12): there it only reads.
        bool sparkDeletes = mode == "copy-on-write";
        wh.Spark([.. (string[])["ALTER TABLE local.db.w_spark DROP PARTITION FIELD k", "ALTER TABLE local.db.w_spark DROP COLUMN k"],
            .. sparkDeletes ? (string[])["DELETE FROM local.db.w_spark WHERE id = 6"] : [], "CALL local.system.rewrite_manifests('db.w_spark')"]);
        Polars.CSharp.Iceberg.AlterTable(t, [IcebergChange.DropPartitionField("k"), IcebergChange.DropColumn("k")]);
        Polars.CSharp.Iceberg.Delete(t, Col("id") == 6);
        Polars.CSharp.Iceberg.RewriteManifests(t);
        Assert.Equal(["{\"id\":10,\"f\":2.5}", "{\"id\":12,\"f\":0.10000000149011612}"], SparkRows(wh, "w_ours"));
        Assert.Equal(SparkRows(wh, "w_spark"), OurRows(wh.Table("w_spark")));
        if (sparkDeletes) Assert.Equal(OurRows(t), OurRows(wh.Table("w_spark")));
    }

    private sealed record Widened(long id, long k, double f);
}

/// <summary>
/// Schema changes and schema-evolving writes through Apache Iceberg's REST catalog test server by
/// <see cref="Polars.CSharp.IcebergRestCatalog"/>: committed through the catalog (one commit each), read by Spark.
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergRestSchemaEvolutionTests(IcebergRestFixture rest) : IClassFixture<IcebergRestFixture>
{
    private TableMetadata Metadata(Polars.CSharp.IcebergRestCatalog catalog, string ns, string table) =>
        MetadataParser.Parse(File.ReadAllBytes(catalog.Detail([ns], table).MetadataLocation!.Replace("file:", "")));

    [IcebergSparkFact]
    public async Task Changes_and_evolving_writes_commit_through_the_catalog()
    {
        using var catalog = new Polars.CSharp.IcebergRestCatalog(rest.Url);
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        using (DataFrame rows = DataFrame.From<Item>([new(1, "x", 10), new(2, "y", 20)])) catalog.WriteTable([ns], "t", rows, partitionBy: [IcebergPartitionField.Identity("p")]);
        int log = Metadata(catalog, ns, "t").MetadataLog.Count;

        catalog.AlterTable([ns], "t", [IcebergChange.DropPartitionField("p"), IcebergChange.RenameColumn("p", "region"), IcebergChange.ChangeColumnType("n", DataType.Int64),
            IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("id", 4)), IcebergChange.SetTableProperties(new Dictionary<string, string> { ["k"] = "v" })]);
        await catalog.DropColumnsAsync([ns], "t", ["nope"], ifExists: true); // nothing: no commit
        TableMetadata m = Metadata(catalog, ns, "t");
        Assert.Equal(log + 1, m.MetadataLog.Count);
        Assert.Equal(["id", "region", "n"], m.CurrentSchema.Fields.Select(static f => f.Name));
        Assert.Equal(["id_bucket_4"], m.Spec(m.DefaultSpecId).Fields.Select(static f => f.Name));
        Assert.Equal("v", m.Properties["k"]);
        // A refused change sends nothing.
        Assert.Throws<IcebergException>(() => catalog.AlterTable([ns], "t", [IcebergChange.AddColumn("w", DataType.Int32), IcebergChange.DropColumn("id")]));
        Assert.Equal(log + 1, Metadata(catalog, ns, "t").MetadataLog.Count);

        using (DataFrame wider = DataFrame.From<Wider>([new(3, "z", 30, "e")])) await catalog.WriteTableAsync([ns], "t", wider, canEvolve: true);
        m = Metadata(catalog, ns, "t");
        Assert.Equal(log + 2, m.MetadataLog.Count);
        Assert.Equal(["id", "region", "n", "extra"], m.CurrentSchema.Fields.Select(static f => f.Name));
        Assert.Equal(m.CurrentSchemaId, m.CurrentSnapshot!.SchemaId);
        Assert.Equal(["1,x,10,", "2,y,20,", "3,z,30,e"],
            rest.Spark($"Q:SELECT concat_ws(',', CAST(id AS STRING), region, CAST(n AS STRING), coalesce(extra, '')) FROM rest.{ns}.t ORDER BY id")[0]);
    }

    private sealed record Item(long id, string p, int n);

    private sealed record Wider(long id, string region, long n, string extra);
}

