using System.Text.Json;
using Apache.Arrow;
using Kaminari.Sazanami.Variants;
using Polars.CSharp;
using static Polars.CSharp.Polars;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;
using Field = Polars.CSharp.Field;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Format version 3's types by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12 (a Hadoop catalog over the
/// warehouse) and, for what Spark cannot read (nanosecond timestamps, CRS other than OGC:CRS84, edges other than
/// spherical, Avro geometries), Iceberg's Java generic reader: variants written from JSON texts are the bytes Spark's
/// parse_json writes and Spark reads them; Spark's variants (nested, shredded, Avro) are read and written again by us
/// and read back by Spark; geometries and geographies are written as Spark writes them and read both ways; nanosecond
/// timestamps are read by Java as written and partitioned as Java partitions them; unknown columns are read null.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergV3TypesTests
{
    private static readonly Dictionary<string, string> V3 = new() { ["format-version"] = "3" };

    private static DataType VariantType => DataType.Extension("arrow.parquet.variant", DataType.Struct(new Field("metadata", DataType.Binary), new Field("value", DataType.Binary)));

    private static DataType GeoType(string metadata) => DataType.Extension("geoarrow.wkb", DataType.Binary, metadata);

    /// <summary>A table's columns, by name and engine type.</summary>
    private static (string, DataType)[] Columns(params (string, DataType)[] columns) => [.. columns];

    private sealed record Id(int id);

    private static byte[] Bytes(IArrowArray array, int row) => array switch
    {
        BinaryViewArray v => v.GetBytes(row).ToArray(),
        BinaryArray b => b.GetBytes(row).ToArray(),
        LargeBinaryArray l => l.GetBytes(row).ToArray(),
        _ => throw new InvalidOperationException(array.GetType().Name),
    };

    /// <summary>A variant column as we read it: <c>id:metadata hex:value hex</c> (a null as <c>id:-</c>), by id.</summary>
    private static string[] OurVariants(string table, string column = "v")
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        RecordBatch batch = sorted.ToArrow();
        int[] ids = sorted["id"].Cast(DataType.Int32).ToArray<int>();
        var v = (StructArray)batch.Column(column);
        return [.. ids.Select((id, i) => v.IsNull(i) ? $"{id}:-" : $"{id}:{Convert.ToHexStringLower(Bytes(v.Fields[0], i))}:{Convert.ToHexStringLower(Bytes(v.Fields[1], i))}")];
    }

    /// <summary>A variant column as Spark renders it: <c>id:to_json</c>, by id.</summary>
    private static string[] SparkJson(Warehouse wh, string table, string expression = "v") =>
        wh.Spark($"Q:SELECT concat_ws(':', CAST(id AS STRING), coalesce(to_json({expression}), '-')) FROM local.db.{table} ORDER BY id")[0];

    // JSON texts both write alike (none with a key past U+DFFF: Spark orders those fields by UTF-16, the specification by UTF-8 bytes).
    private static readonly string[] Texts =
    [
        """{"b":1,"a":[1.5,2e3,"x",null]}""", "12345678901234567890", "-0.0", "\"s\"", "null", """{"nested":{"k":[true,false]},"e":{}}""",
        "\"" + new string('y', 80) + "\"", "[" + string.Join(",", Enumerable.Range(0, 300)) + "]",
    ];

    private sealed record Text(int id, string? v);

    [IcebergSparkFact]
    public void Json_texts_are_written_as_the_variants_Spark_parse_json_writes_and_Spark_reads_them()
    {
        using var wh = new Warehouse();
        wh.Spark("CREATE TABLE local.db.v_spark (id int, v variant) USING iceberg TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO local.db.v_spark VALUES " + string.Join(", ", Texts.Select((t, i) => $"({i}, parse_json('{t}'))")) + $", ({Texts.Length}, NULL)");
        string ours = wh.Table("v_ours");
        Polars.CSharp.Iceberg.CreateTable(ours, Columns(("id", DataType.Int32), ("v", VariantType)), properties: V3);
        using (DataFrame texts = DataFrame.From<Text>([.. Texts.Select((t, i) => new Text(i, t)), new Text(Texts.Length, null)])) texts.WriteIceberg(ours);

        // The same bytes (ours read from both tables), the same JSON (Spark reads both).
        Assert.Equal(OurVariants(wh.Table("v_spark")), OurVariants(ours));
        Assert.Equal(SparkJson(wh, "v_spark"), SparkJson(wh, "v_ours"));
        // Counted as Spark counts a variant: values and nulls, no size and no bounds.
        Assert.Equal(VariantMetrics(wh.Table("v_spark")), VariantMetrics(ours));
    }

    /// <summary>The variant column's (id 2) metrics over the table's data files: value and null counts, whether any file has a size or bounds for it.</summary>
    private static string VariantMetrics(string table)
    {
        var fs = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(table);
        var m = Metadata(table);
        var entries = Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!))
            .SelectMany(f => Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ManifestReader.ReadEntries(fs, f with { Path = Relative(m, f.Path) })).ToList();
        long values = entries.Sum(static e => e.ValueCounts.Where(static c => c.Id == 2).Sum(static c => c.Value));
        long nulls = entries.Sum(static e => e.NullValueCounts.Where(static c => c.Id == 2).Sum(static c => c.Value));
        bool sized = entries.Any(static e => e.ColumnSizes.Any(static c => c.Id == 2)), bounded = entries.Any(static e => e.LowerBounds.Any(static c => c.Id == 2));
        return $"values {values} nulls {nulls} size {sized} bounds {bounded}";
    }

    [IcebergSparkFact]
    public void Spark_variants_nested_shredded_and_in_Avro_are_written_again_by_us_and_read_back_by_Spark()
    {
        using var wh = new Warehouse();
        wh.Spark(
            "CREATE TABLE local.db.vn (id int, s struct<k: int, w: variant>, l array<variant>, m map<string, variant>) USING iceberg TBLPROPERTIES ('format-version'='3')",
            """INSERT INTO local.db.vn SELECT 1, named_struct('k', 1, 'w', parse_json('{"x":1}')), array(parse_json('1'), parse_json('"a"')), map('k', parse_json('[1]'))""",
            "INSERT INTO local.db.vn SELECT 2, named_struct('k', 2, 'w', NULL), array(), map()",
            "CREATE TABLE local.db.vs (id int, v variant) USING iceberg TBLPROPERTIES ('format-version'='3', 'write.parquet.shred-variants'='true')",
            """INSERT INTO local.db.vs SELECT cast(id AS int), parse_json(concat('{"a":', id, ',"b":"s', id, '"}')) FROM range(0, 20)""",
            """INSERT INTO local.db.vs SELECT cast(id AS int), parse_json(concat('{"a":"text', id, '"}')) FROM range(20, 25)""",
            "CREATE TABLE local.db.va (id int, v variant) USING iceberg TBLPROPERTIES ('format-version'='3', 'write.format.default'='avro')",
            """INSERT INTO local.db.va VALUES (1, parse_json('{"a":[1,{"b":2.5}]}')), (2, NULL)""");
        string[] nested = wh.Spark("Q:SELECT concat_ws(':', CAST(id AS STRING), coalesce(to_json(s.w), '-'), to_json(transform(l, e -> to_json(e))), to_json(map_values(transform_values(m, (k, x) -> to_json(x))))) FROM local.db.vn ORDER BY id")[0];
        string[] shredded = SparkJson(wh, "vs"), avro = SparkJson(wh, "va");

        using (DataFrame read = DataFrame.ReadIceberg(wh.Table("vn"))) read.WriteIceberg(wh.Table("vn_ours"), properties: V3);
        // Compaction rewrites Spark's shredded files as variants unshredded (the values the same).
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("vs"));
        using (DataFrame read = DataFrame.ReadIceberg(wh.Table("va")))
            read.WriteIceberg(wh.Table("va_ours"), properties: new Dictionary<string, string> { ["format-version"] = "3", ["write.format.default"] = "avro" });

        Assert.Equal(nested, wh.Spark("Q:SELECT concat_ws(':', CAST(id AS STRING), coalesce(to_json(s.w), '-'), to_json(transform(l, e -> to_json(e))), to_json(map_values(transform_values(m, (k, x) -> to_json(x))))) FROM local.db.vn_ours ORDER BY id")[0]);
        Assert.Equal(shredded, SparkJson(wh, "vs"));
        Assert.Equal(avro, SparkJson(wh, "va_ours"));
        Assert.Equal(OurVariants(wh.Table("va")), OurVariants(wh.Table("va_ours")));
    }

    private sealed record Wkb(int id, byte[]? g, byte[]? gg);

    private static readonly string[] Shapes =
    [
        "0101000000000000000000F03F0000000000000040",                                                        // POINT (1 2)
        "010200000002000000000000000000F03F00000000000000400000000000002440000000000000F0BF",                // LINESTRING (1 2, 10 -1)
        "01E9030000000000000000F03F00000000000000400000000000000840",                                        // POINT Z (1 2 3)
    ];

    [IcebergSparkFact]
    public void Geometries_and_geographies_are_written_as_Spark_writes_them_and_read_both_ways()
    {
        using var wh = new Warehouse();
        wh.Spark("CREATE TABLE local.db.g_spark (id int, g geometry(4326), gg geography(4326)) USING iceberg TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO local.db.g_spark VALUES " + string.Join(", ", Shapes.Select((s, i) => $"({i}, st_setsrid(st_geomfromwkb(X'{s}'), 4326), st_geogfromwkb(X'{s}'))")) + $", ({Shapes.Length}, NULL, NULL)");
        string ours = wh.Table("g_ours");
        Polars.CSharp.Iceberg.CreateTable(ours, Columns(("id", DataType.Int32), ("g", GeoType("{}")), ("gg", GeoType("""{"edges":"spherical"}"""))), properties: V3);
        using (DataFrame df = DataFrame.From<Wkb>([.. Shapes.Select((s, i) => new Wkb(i, Convert.FromHexString(s), Convert.FromHexString(s))), new Wkb(Shapes.Length, null, null)]))
            df.WriteIceberg(ours);

        // Spark's types (4326 is OGC:CRS84), and each reads the other's values as its own.
        Assert.Equal(Metadata(wh.Table("g_spark")).CurrentSchema.Fields.Select(static f => f.Type.ToString()), Metadata(ours).CurrentSchema.Fields.Select(static f => f.Type.ToString()));
        string Spark(string table) => string.Join("|", wh.Spark($"Q:SELECT concat_ws(':', CAST(id AS STRING), coalesce(hex(st_asbinary(g)), '-'), coalesce(hex(st_asbinary(gg)), '-'), coalesce(CAST(st_srid(g) AS STRING), '-')) FROM local.db.{table} ORDER BY id")[0]);
        Assert.Equal(Spark("g_spark"), Spark("g_ours"));
        Assert.Equal(Ours(wh.Table("g_spark")), Ours(ours));
        Assert.Equal(string.Join("|", Shapes.Select((s, i) => $"{i}:{s}:{s}").Append($"{Shapes.Length}:-:-")), Ours(ours));

        static string Ours(string table)
        {
            using DataFrame read = DataFrame.ReadIceberg(table);
            RecordBatch b = read.Sort(Col("id")).ToArrow();
            int[] ids = read.Sort(Col("id"))["id"].ToArray<int>();
            string Hex(string column, int i) => b.Column(column).IsNull(i) ? "-" : Convert.ToHexString(Bytes(b.Column(column), i));
            return string.Join("|", ids.Select((id, i) => $"{id}:{Hex("g", i)}:{Hex("gg", i)}"));
        }
    }

    private sealed record Nanos(int id, long ts, long tz);

    [IcebergSparkFact]
    public void Java_reads_our_nanoseconds_partitions_them_as_we_do_and_reads_what_Spark_cannot()
    {
        using var wh = new Warehouse();
        Nanos[] rows =
        [
            new(1, 1767323045123456789, 1767323045123456789), new(2, -1, -1), new(3, -1500, -1500), new(4, 1510871468000001001, 1510871468000001001),
            new(5, -9214560000000000000, long.MaxValue), new(6, 0, -999),
        ];
        string Partitioned(string name, params IcebergPartitionField[] spec)
        {
            string table = wh.Table(name);
            using DataFrame raw = DataFrame.From<Nanos>(rows);
            using DataFrame df = raw.Lazy().Select(Col("id"), Col("ts").Cast(DataType.Datetime(TimeUnit.Nanoseconds)), Col("tz").Cast(DataType.Datetime(TimeUnit.Nanoseconds, "UTC"))).Collect();
            df.WriteIceberg(table, partitionBy: spec, properties: V3);
            return table;
        }
        string a = Partitioned("ns_a", IcebergPartitionField.Identity("ts"), IcebergPartitionField.Year("ts"), IcebergPartitionField.Hour("tz"), IcebergPartitionField.Bucket("tz", 4));
        string b = Partitioned("ns_b", IcebergPartitionField.Identity("tz"), IcebergPartitionField.Month("tz"), IcebergPartitionField.Day("ts"), IcebergPartitionField.Bucket("ts", 16));
        string keys(string name) => "JKEYS:" + JsonSerializerless(name, rows);
        List<string[]> java = wh.Spark("JREAD:ns_a", keys("ns_a"), keys("ns_b"));
        // Java's generic reader: every nanosecond as written (an identity-partitioned column it gives as the partition's long).
        Assert.Equal(rows.Select(static r => $"{r.id}\t{r.ts}\t{r.tz}").Order(StringComparer.Ordinal), java[0]);
        Assert.Equal(java[1].Order(StringComparer.Ordinal), FilePaths(a));
        Assert.Equal(java[2].Order(StringComparer.Ordinal), FilePaths(b));

        // Geometries of another CRS and geographies of other edges, and unknown columns: Java reads ours.
        string geo = wh.Table("geo");
        using (DataFrame df = DataFrame.From<Wkb>([new(1, Convert.FromHexString(Shapes[0]), Convert.FromHexString(Shapes[1])), new(2, null, Convert.FromHexString(Shapes[2]))]))
        using (DataFrame tagged = df.Lazy().Select(Col("id"), Col("g").Ext.To(GeoType("""{"crs":"4326","crs_type":"srid"}""")),
                   Col("gg").Ext.To(GeoType("""{"crs":"OGC:CRS84","edges":"vincenty"}"""))).Collect())
            tagged.WriteIceberg(geo, properties: V3);
        string avro = wh.Table("geo_avro");
        using (DataFrame read = DataFrame.ReadIceberg(geo)) read.WriteIceberg(avro, properties: new Dictionary<string, string> { ["format-version"] = "3", ["write.format.default"] = "avro" });
        string unknown = wh.Table("un");
        Polars.CSharp.Iceberg.CreateTable(unknown, Columns(("id", DataType.Int32), ("u", DataType.Null)), properties: V3);
        using (DataFrame ids = DataFrame.From<Id>([new(1), new(2)])) ids.WriteIceberg(unknown);
        java = wh.Spark("JREAD:geo", "JREAD:geo_avro", "JREAD:un", "Q:SELECT concat_ws(':', CAST(id AS STRING), coalesce(CAST(u AS STRING), '-')) FROM local.db.un ORDER BY id");
        string[] expected = [$"1\t{Shapes[0].ToLowerInvariant()}\t{Shapes[1].ToLowerInvariant()}", $"2\t\t{Shapes[2].ToLowerInvariant()}"];
        Assert.Equal(expected, java[0]);
        Assert.Equal(expected, java[1]);
        Assert.Equal(["1\t", "2\t"], java[2]);
        Assert.Equal(["1:-", "2:-"], java[3]);
        Assert.Equal(["geometry(srid:4326)", "geography(OGC:CRS84, vincenty)"], Metadata(geo).CurrentSchema.Fields.Skip(1).Select(static f => f.Type.ToString()));
    }

    /// <summary>The JKEYS request of a table's rows (written by hand: the tests use no reflection serializer).</summary>
    private static string JsonSerializerless(string name, Nanos[] rows)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream))
        {
            w.WriteStartObject();
            w.WriteString("name", name);
            w.WriteStartArray("rows");
            foreach (Nanos r in rows)
            {
                w.WriteStartObject();
                w.WriteNumber("id", r.id);
                w.WriteNumber("ts", r.ts);
                w.WriteNumber("tz", r.tz);
                w.WriteEndObject();
            }
            w.WriteEndArray();
            w.WriteEndObject();
        }
        return System.Text.Encoding.UTF8.GetString(stream.ToArray());
    }

    /// <summary>The partition directories of a table's data files (one row per file here), sorted.</summary>
    private static string[] FilePaths(string table) =>
        [.. Directory.EnumerateFiles(Path.Combine(table, "data"), "*.parquet", SearchOption.AllDirectories)
            .Select(f => Path.GetRelativePath(Path.Combine(table, "data"), Path.GetDirectoryName(f)!).Replace('\\', '/')).Order(StringComparer.Ordinal)];
}
