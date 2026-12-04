using System.Text;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.CSharp;
using static Polars.CSharp.Polars;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Column defaults (format version 3's <c>initial-default</c> and <c>write-default</c>) against Iceberg 1.12's Java
/// library and Spark 4.1 (Spark SQL sets no defaults: Java's <c>UpdateSchema</c> sets them, through the runner's
/// <c>JDEFAULT:</c>): twin tables changed by Java and by <see cref="Polars.CSharp.Iceberg.AlterTable"/> hold the same
/// schemas, defaults as Java writes them; rows lacking a column are written with its write default as Spark writes
/// them (appends, merges' inserts; a required column; a partition source), and Spark and Java read ours alike.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergDefaultValueTests
{
    private static IEnumerable<string> Twins(string name, params string[] statements) =>
    [
        .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark").Replace("{n}", $"{name}_spark")),
        .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours").Replace("{n}", $"{name}_ours")),
    ];

    /// <summary>A schema update of Java's (see the runner's <c>JDEFAULT:</c>) of table <c>{n}</c>.</summary>
    private static string Java(params string[] changes) => $$"""JDEFAULT:{"name": "{n}", "changes": [{{string.Join(", ", changes)}}]}""";

    private static string Json(Action<Utf8JsonWriter> write)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream)) write(w);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    /// <summary>A table's schemas as JSON (defaults as their text), the current one and the last column id.</summary>
    private static string Shape(string table)
    {
        TableMetadata m = Metadata(table);
        return string.Join("\n", [.. m.Schemas.Select(s => Json(w => MetadataJson.WriteSchema(w, s))), $"current-schema-id {m.CurrentSchemaId} last-column-id {m.LastColumnId}"]);
    }

    /// <summary>Every row of a table as Spark reads it, its columns as JSON, in order.</summary>
    private static string[] SparkRows(Warehouse wh, string table) =>
        [.. wh.Spark($"Q:SELECT to_json(struct(*)) FROM local.db.{table}")[0].Order(StringComparer.Ordinal)];

    private const string Fields =
        """{"id": 1, "name": "id", "required": false, "type": "long"}, {"id": 2, "name": "st", "required": false, "type": {"type": "struct", "fields": [{"id": 5, "name": "a", "required": false, "type": "int"}]}}, {"id": 3, "name": "u", "required": false, "type": "uuid"}, {"id": 4, "name": "fx", "required": false, "type": "fixed[2]"}""";

    private sealed record IdOnly(long id);

    private sealed record IdQ(long id, long q);

    [IcebergSparkFact]
    public void Defaults_are_set_as_Javas_UpdateSchema_sets_them_and_rows_lacking_columns_written_as_Spark_writes_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("d",
            $$$"""JCREATE:{"name": "{n}", "schema": {"type": "struct", "schema-id": 0, "fields": [{{{Fields}}}]}, "spec": []}""",
            "ALTER TABLE {t} SET TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO {t} (id, st, u, fx) VALUES (1, named_struct('a', 1), 'f79c3e09-677c-4bbd-a479-3f349cb785e7', X'0102')")]);
        wh.Spark(Java(
                """{"add": "bo", "type": "boolean", "default": true}""",
                """{"add": "i", "type": "int", "default": -3, "doc": "an int"}""",
                """{"add": "l", "type": "long", "default": 9000000000}""",
                """{"add": "fa", "type": "float", "default": 0.1}""",
                """{"add": "d", "type": "double", "default": 1e20}""",
                """{"add": "de", "type": "decimal(10,2)", "default": "1.50"}""",
                """{"add": "s", "type": "string", "default": "a\"bé"}""",
                """{"add": "dt", "type": "date", "default": "2024-01-02"}""",
                """{"add": "ts", "type": "timestamp", "default": "2024-01-02T03:04:00"}""",
                """{"add": "tz", "type": "timestamptz", "default": "2024-01-02T03:04:05.000123+00:00"}""",
                """{"add": "bi", "type": "binary", "default": "01AB"}""",
                """{"add": "q", "type": "long", "default": 5, "required": true}""",
                """{"add": "b", "parent": "st", "type": "string", "default": "bb"}""").Replace("{n}", "d_spark"),
            Java(
                """{"set": "u", "type": "uuid", "default": "f79c3e09-677c-4bbd-a479-3f349cb785e7"}""",
                """{"set": "fx", "type": "fixed[2]", "default": "01AB"}""",
                """{"set": "i", "type": "int", "default": 8}""",
                """{"set": "st.b", "type": "string", "default": "cc"}""",
                """{"set": "q", "type": "long", "default": null}""").Replace("{n}", "d_spark"),
            "ALTER TABLE local.db.d_spark ALTER COLUMN fa TYPE double");
        string t = wh.Table("d_ours");
        Polars.CSharp.Iceberg.AlterTable(t,
        [
            IcebergChange.AddColumn("bo", DataType.Boolean, defaultValue: true),
            IcebergChange.AddColumn("i", DataType.Int32, comment: "an int", defaultValue: -3),
            IcebergChange.AddColumn("l", DataType.Int64, defaultValue: 9_000_000_000L),
            IcebergChange.AddColumn("fa", DataType.Float32, defaultValue: 0.1f),
            IcebergChange.AddColumn("d", DataType.Float64, defaultValue: 1e20),
            IcebergChange.AddColumn("de", DataType.Decimal(10, 2), defaultValue: 1.5m),
            IcebergChange.AddColumn("s", DataType.String, defaultValue: "a\"bé"),
            IcebergChange.AddColumn("dt", DataType.Date, defaultValue: new DateOnly(2024, 1, 2)),
            IcebergChange.AddColumn("ts", DataType.Datetime(TimeUnit.Microseconds), defaultValue: new DateTime(2024, 1, 2, 3, 4, 0)),
            IcebergChange.AddColumn("tz", DataType.Datetime(TimeUnit.Microseconds, "UTC"), defaultValue: new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero).AddTicks(1230)),
            IcebergChange.AddColumn("bi", DataType.Binary, defaultValue: (byte[])[0x01, 0xab]),
            IcebergChange.AddColumn("q", DataType.Int64, defaultValue: 5L, required: true),
            IcebergChange.AddColumn("st.b", DataType.String, defaultValue: "bb"),
        ]);
        Polars.CSharp.Iceberg.AlterTable(t,
        [
            IcebergChange.SetColumnDefault("u", Guid.Parse("f79c3e09-677c-4bbd-a479-3f349cb785e7")),
            IcebergChange.SetColumnDefault("fx", (byte[])[0x01, 0xab]),
            IcebergChange.SetColumnDefault("i", 8),
            IcebergChange.SetColumnDefault("st.b", "cc"),
            IcebergChange.SetColumnDefault("q", null),
        ]);
        Polars.CSharp.Iceberg.ChangeColumnType(t, "fa", DataType.Float64);
        Assert.Equal(Shape(wh.Table("d_spark")), Shape(t));

        // Rows of the id and the required column alone: Spark's insert and ours write every other column's write default
        // (a struct lacking from the rows is null: it has none).
        wh.Spark("INSERT INTO local.db.d_spark (id, q) VALUES (2, 6)");
        using (DataFrame rows = DataFrame.From<IdQ>([new(2, 6)])) rows.WriteIceberg(t);
        string[] spark = SparkRows(wh, "d_spark");
        Assert.Equal(spark, SparkRows(wh, "d_ours"));
        Assert.Contains(spark, static r => r.StartsWith("""{"id":2,"u":"f79c3e09-677c-4bbd-a479-3f349cb785e7","fx":"Aas=","bo":true,"i":8,""", StringComparison.Ordinal));
        // Without q's write default, rows lacking it are refused by both.
        Assert.Contains("CANNOT_FIND_DATA", wh.Spark("E:INSERT INTO local.db.d_spark (id) VALUES (3)")[0][0]);
        using DataFrame lacking = DataFrame.From<IdOnly>([new(3)]);
        Assert.Contains("lack the column 'q'", Assert.Throws<IcebergException>(() => lacking.WriteIceberg(t)).Message);
    }

    [IcebergSparkFact]
    public void Defaults_of_types_Spark_cannot_read_and_version_2_are_as_Javas()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("j",
            """JCREATE:{"name": "{n}", "schema": {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]}, "spec": []}""",
            "ALTER TABLE {t} SET TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO {t} VALUES (1)",
            """JCREATE:{"name": "v2_{n}", "schema": {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]}, "spec": []}""")]);
        List<string[]> java = wh.Spark(
            Java("""{"add": "tm", "type": "time", "default": "03:04:05.5"}""", """{"add": "tn", "type": "timestamp_ns", "default": "2024-01-02T03:04:05.1234567"}""").Replace("{n}", "j_spark"),
            "E:" + Java("""{"add": "c", "type": "int", "default": 7}""").Replace("{n}", "v2_j_spark"),
            Java("""{"add": "c", "type": "int"}""").Replace("{n}", "v2_j_spark"),
            Java("""{"set": "c", "type": "int", "default": 8}""").Replace("{n}", "v2_j_spark"));
        Assert.Contains("Invalid schema for v2", java[0][0]);
        string t = wh.Table("j_ours"), v2 = wh.Table("v2_j_ours");
        Polars.CSharp.Iceberg.AlterTable(t,
        [
            IcebergChange.AddColumn("tm", DataType.Time, defaultValue: new TimeOnly(3, 4, 5, 500)),
            IcebergChange.AddColumn("tn", DataType.Datetime(TimeUnit.Nanoseconds), defaultValue: new DateTime(2024, 1, 2, 3, 4, 5).AddTicks(1_234_567)),
        ]);
        Assert.Contains("which tables of format version 3 have",
            Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.AddColumns(v2, [new("c", DataType.Int32, Default: 7)])).Message);
        Polars.CSharp.Iceberg.AddColumns(v2, [new("c", DataType.Int32)]);
        Polars.CSharp.Iceberg.SetColumnDefault(v2, "c", 8);
        Assert.Equal(Shape(wh.Table("j_spark")), Shape(t));
        Assert.Equal(Shape(wh.Table("v2_j_spark")), Shape(v2));

        // Java reads the row written before with the initial defaults, and ours written without the columns with the same
        // values (in its files); a version 2 table's write default is written too (as Spark writes it).
        using (DataFrame rows = DataFrame.From<IdOnly>([new(2)])) rows.WriteIceberg(t);
        using (DataFrame rows = DataFrame.From<IdOnly>([new(2)])) rows.WriteIceberg(v2);
        wh.Spark("INSERT INTO local.db.v2_j_spark (id) VALUES (2)");
        java = wh.Spark("JREAD:j_spark", "JREAD:j_ours", "Q:SELECT to_json(struct(*)) FROM local.db.v2_j_ours ORDER BY id", "Q:SELECT to_json(struct(*)) FROM local.db.v2_j_spark ORDER BY id");
        Assert.Equal(["1\t03:04:05.500\t1704164645123456700"], java[0]);
        Assert.Equal(["1\t03:04:05.500\t1704164645123456700", "2\t03:04:05.500\t1704164645123456700"], java[1]);
        Assert.Equal(["""{"id":2,"c":8}"""], java[2]);
        Assert.Equal(java[3], java[2]);
    }

    private sealed record Source(long id, string s);

    private sealed record WithC(long id, string s, int? c);

    [IcebergSparkFact]
    public void Appends_merges_updates_and_partitions_take_write_defaults_as_Spark_takes_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("w",
            "CREATE TABLE {t} (id bigint, s string) USING iceberg TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO {t} VALUES (1, 'a')",
            Java("""{"add": "c", "type": "int", "default": 7}""", """{"add": "q", "type": "long", "default": 5, "required": true}""",
                """{"add": "pd", "type": "string", "default": "p0"}"""),
            Java("""{"set": "c", "type": "int", "default": 8}"""),
            "ALTER TABLE {t} ADD PARTITION FIELD pd")]);
        wh.Spark(
            "INSERT INTO local.db.w_spark (id, s) VALUES (2, 'b')",
            "INSERT INTO local.db.w_spark (id, s, c) VALUES (3, 'c', NULL)",
            "MERGE INTO local.db.w_spark t USING (SELECT 4 AS id, 'd' AS s UNION ALL SELECT 1, 'x') src ON t.id = src.id WHEN NOT MATCHED THEN INSERT (id, s) VALUES (src.id, src.s)",
            "MERGE INTO local.db.w_spark t USING (SELECT 5 AS id, 'e' AS s) src ON t.id = src.id WHEN NOT MATCHED THEN INSERT (id, s) VALUES (src.id, src.s)",
            "UPDATE local.db.w_spark SET s = 'A' WHERE id = 1");
        string t = wh.Table("w_ours");
        using (DataFrame rows = DataFrame.From<Source>([new(2, "b")])) rows.WriteIceberg(t);
        using (DataFrame rows = DataFrame.From<WithC>([new(3, "c", null)])) rows.WriteIceberg(t);
        using (DataFrame source = DataFrame.From<Source>([new(4, "d"), new(1, "x")]))
            source.MergeIceberg(t, ["id"]).WhenNotMatchedInsert(set: static s => s.Set("id", m => m.Source("id")).Set("s", m => m.Source("s"))).Execute();
        using (DataFrame source = DataFrame.From<Source>([new(5, "e")]))
            source.MergeIceberg(t, ["id"]).WhenNotMatchedInsert(set: static s => s.Set("id", m => m.Source("id")).Set("s", m => m.Source("s"))).Execute();
        Polars.CSharp.Iceberg.Update(t, Col("id") == 1, new Dictionary<string, Expr> { ["s"] = Lit("A") });

        string[] spark = SparkRows(wh, "w_spark");
        Assert.Equal(
        [
            """{"id":1,"s":"A","c":7,"q":5,"pd":"p0"}""", """{"id":2,"s":"b","c":8,"q":5,"pd":"p0"}""", """{"id":3,"s":"c","c":null,"q":5,"pd":"p0"}""",
            """{"id":4,"s":"d","c":8,"q":5,"pd":"p0"}""", """{"id":5,"s":"e","c":8,"q":5,"pd":"p0"}""",
        ], spark);
        Assert.Equal(spark, SparkRows(wh, "w_ours"));
        // The rows written land in the default's partition, as Spark's.
        static string[] Partitions(Warehouse wh, string table) => [.. wh.Spark($"Q:SELECT DISTINCT to_json(partition) FROM local.db.{table}.files")[0].Order(StringComparer.Ordinal)];
        Assert.Equal(Partitions(wh, "w_spark"), Partitions(wh, "w_ours"));
    }

    private sealed record OnlyA(int a);

    private sealed record SourceA(long id, OnlyA st);

    private sealed record Reordered(string b, int a);

    private sealed record SourceReordered(long id, Reordered st);

    [IcebergSparkFact]
    public void Merges_of_source_structs_lacking_a_field_are_refused_as_Spark_refuses_them_and_other_orders_taken_by_name()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("m",
            "CREATE TABLE {t} (id bigint, st struct<a:int,b:string>) USING iceberg TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO {t} VALUES (1, named_struct('a', 1, 'b', 'x')), (5, named_struct('a', 5, 'b', 'y'))",
            Java("""{"set": "st.b", "type": "string", "default": "dd"}"""))]);
        const string Upsert = "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *";
        string t = wh.Table("m_ours");
        // Lacking a field (with a write default too): refused by both.
        Assert.Contains("CANNOT_FIND_DATA", wh.Spark($"E:MERGE INTO local.db.m_spark t USING (SELECT 1L AS id, named_struct('a', 10) AS st) s {Upsert}")[0][0]);
        using (DataFrame source = DataFrame.From<SourceA>([new(1, new(10))]))
            Assert.Contains("lacks the struct field 'st.b'", Assert.Throws<IcebergException>(() => source.MergeIceberg(t, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute()).Message);
        // Its fields in another order: taken by name.
        List<string[]> reordered = wh.Spark($"E:MERGE INTO local.db.m_spark t USING (SELECT 5L AS id, named_struct('b', 'z', 'a', 50) AS st) s {Upsert}");
        using (DataFrame source = DataFrame.From<SourceReordered>([new(5, new("z", 50))])) source.MergeIceberg(t, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Assert.Equal(["OK"], reordered[0]);
        Assert.Equal(SparkRows(wh, "m_spark"), SparkRows(wh, "m_ours"));
    }

    private sealed record ElementP(int p);

    private sealed record ElementQP(int q, int p);

    private sealed record SourceCollectionsP(long id, List<ElementP> l, Dictionary<string, ElementP> m);

    private sealed record SourceCollectionsQP(long id, List<ElementQP?>? l, Dictionary<string, ElementQP?> m);

    [IcebergSparkFact]
    public void Merges_of_structs_inside_lists_and_maps_are_refused_lacking_a_field_and_taken_by_name_in_another_order_as_Spark_takes_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("c",
            "CREATE TABLE {t} (id bigint, l array<struct<p:int,q:int>>, m map<string,struct<p:int,q:int>>) USING iceberg TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO {t} VALUES (1, array(named_struct('p', 1, 'q', 2)), map('k', named_struct('p', 1, 'q', 2))), "
            + "(5, array(named_struct('p', 5, 'q', 6)), map('k', named_struct('p', 5, 'q', 6)))")]);
        const string Upsert = "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *";
        string t = wh.Table("c_ours");
        // Elements lacking a field: refused by both (Spark's MERGE WITH SCHEMA EVOLUTION fails on Iceberg: nothing to compare with evolution).
        Assert.Contains("CANNOT_FIND_DATA", wh.Spark("E:MERGE INTO local.db.c_spark t USING (SELECT 1L AS id, array(named_struct('p', 10)) AS l, "
                                                     + $"map('k', named_struct('p', 10)) AS m) s {Upsert}")[0][0]);
        using (DataFrame source = DataFrame.From<SourceCollectionsP>([new(1, [new(10)], new() { ["k"] = new(10) })]))
            Assert.Contains("lacks the struct field 'l[].q'", Assert.Throws<IcebergException>(() => source.MergeIceberg(t, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute()).Message);
        // Their fields in another order: taken by name.
        List<string[]> reordered = wh.Spark("E:MERGE INTO local.db.c_spark t USING (SELECT * FROM VALUES (5L, array(named_struct('q', 60, 'p', 50), null), "
                                            + "map('k', named_struct('q', 60, 'p', 50), 'j', null)), (6L, null, map('k', named_struct('q', 80, 'p', 70))) "
                                            + $"AS v(id, l, m)) s {Upsert}");
        using (DataFrame source = DataFrame.From<SourceCollectionsQP>(
                   [new(5, [new(60, 50), null], new() { ["k"] = new(60, 50), ["j"] = null }), new(6, null, new() { ["k"] = new(80, 70) })]))
            source.MergeIceberg(t, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Assert.Equal(["OK"], reordered[0]);
        Assert.Equal(SparkRows(wh, "c_spark"), SparkRows(wh, "c_ours"));
    }

    private sealed record Inner(int a);

    private sealed record WithStruct(long id, Inner? st);

    [IcebergSparkFact]
    public void Struct_fields_the_rows_lack_take_their_write_defaults_where_Spark_refuses_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("n",
            "CREATE TABLE {t} (id bigint, st struct<a:int>) USING iceberg TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO {t} VALUES (1, named_struct('a', 1))",
            Java("""{"add": "b", "parent": "st", "type": "string", "default": "bb"}"""),
            Java("""{"set": "st.b", "type": "string", "default": "cc"}"""))]);
        // Spark refuses rows whose struct lacks the field; we fill its write default in, as the spec has writers do.
        Assert.Contains("STRUCT_MISSING_FIELDS", wh.Spark("E:INSERT INTO local.db.n_spark SELECT 2, named_struct('a', 2)")[0][0]);
        string t = wh.Table("n_ours");
        Assert.Equal(Shape(wh.Table("n_spark")), Shape(t));
        using (DataFrame rows = DataFrame.From<WithStruct>([new(2, new(2)), new(3, null)])) rows.WriteIceberg(t);
        Assert.Equal(["""{"id":1,"st":{"a":1,"b":"bb"}}""", """{"id":2,"st":{"a":2,"b":"cc"}}""", """{"id":3}"""], SparkRows(wh, "n_ours"));
    }
}
