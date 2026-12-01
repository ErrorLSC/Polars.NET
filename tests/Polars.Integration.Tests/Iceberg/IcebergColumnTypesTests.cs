using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Columns against Spark 4.1 + Iceberg 1.12 (a Hadoop catalog over the warehouse): fixed and uuid columns written by
/// either engine read alike (files, bounds, partition paths), struct fields written by name, and equality deletes by a
/// key below a struct (written through Iceberg's Java API) that leave out the rows Spark leaves out, a null struct
/// above the key apart from a null key.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergColumnTypesTests
{
    private const string Uuid1 = "8c5e2f1a-0b3c-4d5e-8f60-718293a4b5c6";
    private const string Uuid2 = "0e3b9d14-3a1f-4c55-9a7e-2f6b1c0d9e81";

    private static string Create(string name, string fields, string spec = "[]") => $$$"""
        JCREATE:{"name": "{{{name}}}", "schema": {"type": "struct", "schema-id": 0, "fields": [{{{fields}}}]}, "spec": {{{spec}}}}
        """;

    private const string FixedUuid = """
        {"id": 1, "name": "id", "required": false, "type": "long"}, {"id": 2, "name": "f", "required": false, "type": "fixed[4]"},
        {"id": 3, "name": "u", "required": false, "type": "uuid"}
        """;

    private sealed record Text(long id, byte[]? f, string? u);

    private static string[] SparkRows(IcebergTwins.Warehouse wh, string table, string columns) =>
        [.. wh.Spark($"Q:SELECT concat_ws(':', CAST(id AS STRING), {columns}) FROM local.db.{table}")[0].Order(StringComparer.Ordinal)];

    /// <summary>Each data file's bounds of the fixed and uuid columns (hex), and its partition values, in order.</summary>
    private static string[] Bounds(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = IcebergTwins.Metadata(table);
        return [.. ManifestReader.ReadList(fs, IcebergTwins.Relative(m, m.CurrentSnapshot!.ManifestList!))
            .SelectMany(l => ManifestReader.ReadEntries(fs, l with { Path = IcebergTwins.Relative(m, l.Path) }))
            .Select(e => string.Join(" ", e.LowerBounds.Concat(e.UpperBounds).Where(b => b.Id is 2 or 3).Select(b => $"{b.Id}={Convert.ToHexString(b.Value)}"))
                         + " | " + string.Join(",", e.Partition.Select(v => v is byte[] b ? Convert.ToHexString(b) : v?.ToString() ?? "null")))
            .Order(StringComparer.Ordinal)];
    }

    private static string[] PartitionDirectories(string table) =>
        [.. Directory.EnumerateDirectories(Path.Combine(table, "data"), "*", SearchOption.AllDirectories).Select(d => Path.GetRelativePath(table, d)).Order(StringComparer.Ordinal)];

    [IcebergSparkFact]
    public void Fixed_and_uuid_columns_written_by_either_engine_read_alike()
    {
        using var wh = new IcebergTwins.Warehouse();
        string spec = """[["identity", "u", 0], ["bucket", "f", 4]]""";
        wh.Spark(
            Create("plain_spark", FixedUuid), Create("plain_ours", FixedUuid), Create("parts_spark", FixedUuid, spec), Create("parts_ours", FixedUuid, spec),
            // One file per partition, as ours (two tasks would split the unpartitioned rows).
            $"INSERT INTO local.db.plain_spark SELECT /*+ REPARTITION(1) */ * FROM VALUES (1L, X'01020304', '{Uuid1}'), (2L, X'05060708', '{Uuid2.ToUpperInvariant()}'), (3L, CAST(NULL AS BINARY), CAST(NULL AS STRING)) AS v(id, f, u)",
            $"INSERT INTO local.db.parts_spark SELECT /*+ REPARTITION(1) */ * FROM VALUES (1L, X'01020304', '{Uuid1}'), (2L, X'05060708', '{Uuid2.ToUpperInvariant()}'), (3L, CAST(NULL AS BINARY), CAST(NULL AS STRING)) AS v(id, f, u)");
        foreach (string table in (string[])["plain_ours", "parts_ours"])
        {
            using DataFrame rows = DataFrame.From<Text>([new(1, [1, 2, 3, 4], Uuid1), new(2, [5, 6, 7, 8], Uuid2.ToUpperInvariant()), new(3, null, null)]);
            rows.WriteIceberg(wh.Table(table));
        }

        string[] expected = [$"1:01020304:{Uuid1}", $"2:05060708:{Uuid2}", "3"];
        foreach (string table in (string[])["plain_spark", "plain_ours", "parts_spark", "parts_ours"])
            Assert.Equal(expected, SparkRows(wh, table, "hex(f), u"));
        Assert.Equal(Bounds(wh.Table("plain_spark")), Bounds(wh.Table("plain_ours")));
        Assert.Equal(Bounds(wh.Table("parts_spark")), Bounds(wh.Table("parts_ours")));
        Assert.Equal(PartitionDirectories(wh.Table("parts_spark")), PartitionDirectories(wh.Table("parts_ours")));
        // The columns' Parquet types as Spark writes them: fixed_len_byte_array(4), and (16) annotated UUID.
        static string[] FixedUuidColumns(string table)
        {
            string file = Directory.EnumerateFiles(Path.Combine(table, "data"), "*.parquet", SearchOption.AllDirectories).Order(StringComparer.Ordinal).First();
            using JsonDocument schema = IcebergOracles.Pyiceberg("parquet_schema.py", file);
            return [.. schema.RootElement.GetProperty("columns").EnumerateArray().Select(c => c.GetString()!).Where(c => !c.Contains(" id", StringComparison.Ordinal))];
        }
        Assert.Equal(["optional fixed_len_byte_array(4) field_id=2 f", "optional fixed_len_byte_array(16) field_id=3 u (UUID)"], FixedUuidColumns(wh.Table("plain_spark")));
        Assert.Equal(FixedUuidColumns(wh.Table("plain_spark")), FixedUuidColumns(wh.Table("plain_ours")));
        // Pruned by the uuid's partition in Spark: one file read.
        Assert.Equal([$"1:01020304:{Uuid1}"], wh.Spark($"Q:SELECT concat_ws(':', CAST(id AS STRING), hex(f), u) FROM local.db.parts_ours WHERE u = '{Uuid1}'")[0]);

        // Each engine reads and changes the other's: our reader reads Spark's files as ours; a copy-on-write delete and an
        // update of ours rewrite Spark's files, an insert of Spark's adds to ours.
        static string[] Ours(string table)
        {
            using DataFrame read = DataFrame.ReadIceberg(table);
            using DataFrame text = read.Select(Col("id"), Col("f").Bin.Encode(TransferEncoding.Hex).Alias("f"), Col("u").Bin.Encode(TransferEncoding.Hex).Alias("u")).Sort(Col("id"));
            return [.. Enumerable.Range(0, (int)text.Height).Select(i => $"{text["id"].ToArray<long>()[i]}:{text["f"].ToArray<string>()[i]}:{text["u"].ToArray<string>()[i]}")];
        }
        Assert.Equal(Ours(wh.Table("parts_spark")), Ours(wh.Table("parts_ours")));
        Polars.CSharp.Iceberg.Delete(wh.Table("parts_spark"), Col("id") == 1);
        Polars.CSharp.Iceberg.Update(wh.Table("plain_spark"), Col("id") == 3, new Dictionary<string, Expr> { ["u"] = Lit(Uuid1) });
        wh.Spark($"INSERT INTO local.db.parts_ours VALUES (4, X'0A0B0C0D', '{Uuid2}')");
        Assert.Equal([$"2:05060708:{Uuid2}", "3"], SparkRows(wh, "parts_spark", "hex(f), u"));
        Assert.Equal([$"1:01020304:{Uuid1}", $"2:05060708:{Uuid2}", $"3:{Uuid1}"], SparkRows(wh, "plain_spark", "hex(f), u"));
        Assert.Equal([$"1:01020304:{Uuid1}", $"2:05060708:{Uuid2}", "3", $"4:0A0B0C0D:{Uuid2}"], SparkRows(wh, "parts_ours", "hex(f), u"));
    }

    private sealed record S(string b, int a);

    private sealed record L(string y, int x);

    private sealed record Given(long id, S? s, List<L>? l);

    [IcebergSparkFact]
    public void Struct_fields_written_by_name_read_as_Spark_writes_them()
    {
        using var wh = new IcebergTwins.Warehouse();
        wh.Spark(
            "CREATE TABLE local.db.st (id bigint, s struct<a:int,b:string,c:double>, l array<struct<x:int,y:string>>) USING iceberg TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO local.db.st VALUES (1, named_struct('a', 1, 'b', 'x', 'c', CAST(NULL AS DOUBLE)), array(named_struct('x', 7, 'y', 'q')))");
        using (DataFrame rows = DataFrame.From<Given>([new(2, new("y", 2), [new("r", 8), new("s", 9)]), new(3, null, null)])) rows.WriteIceberg(wh.Table("st"));

        Assert.Equal(["1:{\"a\":1,\"b\":\"x\"}:[{\"x\":7,\"y\":\"q\"}]", "2:{\"a\":2,\"b\":\"y\"}:[{\"x\":8,\"y\":\"r\"},{\"x\":9,\"y\":\"s\"}]", "3"],
            SparkRows(wh, "st", "to_json(s), to_json(l)"));
    }

    [IcebergSparkFact]
    public void Equality_deletes_by_a_key_below_a_struct_leave_out_the_rows_the_spec_says()
    {
        using var wh = new IcebergTwins.Warehouse();
        // Deletes written through Iceberg's Java API by a key one struct down and two structs down. Deletes of key values
        // from tables without null structs Spark reads as we do. Java's library is no reference beyond them: a null key
        // in a delete file deletes every row (Spark 4.1 + Iceberg 1.12), and rows of a null struct are deleted by the key
        // of the row before. The spec rules there: a null struct implies a null key ("if a parent struct column is null
        // it implies the leaf column is null"), and a null key deletes the rows whose key is null.
        wh.Spark(
            "CREATE TABLE local.db.whole (id bigint, s struct<t:struct<k:int>>) USING iceberg TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO local.db.whole VALUES (1, named_struct('t', named_struct('k', 1))), (2, named_struct('t', named_struct('k', CAST(NULL AS INT)))), (3, named_struct('t', named_struct('k', 3)))",
            "CREATE TABLE local.db.one (id bigint, s struct<k:int,v:string>) USING iceberg TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO local.db.one VALUES (1, named_struct('k', 1, 'v', 'a')), (2, NULL), (3, named_struct('k', CAST(NULL AS INT), 'v', 'c')), (4, named_struct('k', 2, 'v', 'd')), (5, NULL)",
            "CREATE TABLE local.db.two (id bigint, s struct<t:struct<k:int>>) USING iceberg TBLPROPERTIES ('format-version'='2')",
            "INSERT INTO local.db.two VALUES (1, named_struct('t', named_struct('k', 1))), (2, NULL), (3, named_struct('t', CAST(NULL AS struct<k:int>))), "
            + "(4, named_struct('t', named_struct('k', CAST(NULL AS INT)))), (5, named_struct('t', named_struct('k', 2)))",
            """JEQDELETE:{"name": "whole", "columns": ["s.t.k"], "rows": [{"s.t.k": 1}]}""",
            """JEQDELETE:{"name": "one", "columns": ["s.k"], "rows": [{"s.k": 1}]}""",
            """JEQDELETE:{"name": "two", "columns": ["s.t.k"], "rows": [{"s.t.k": 2}]}""",
            // Avro data files: a null struct's fields are read from the file as the reader fills them.
            "CREATE TABLE local.db.avro (id bigint, s struct<k:int,v:string>) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.format.default'='avro')",
            "INSERT INTO local.db.avro VALUES (1, named_struct('k', 1, 'v', 'a')), (2, NULL), (3, named_struct('k', CAST(NULL AS INT), 'v', 'c')), (4, named_struct('k', 2, 'v', 'd'))",
            """JEQDELETE:{"name": "avro", "columns": ["s.k"], "rows": [{"s.k": null}]}""");
        string[] Ours(string table)
        {
            using DataFrame read = DataFrame.ReadIceberg(wh.Table(table));
            return [.. read["id"].ToArray<long>().Order().Select(i => i.ToString(System.Globalization.CultureInfo.InvariantCulture))];
        }

        Assert.Equal(["2", "3"], wh.Spark("Q:SELECT CAST(id AS STRING) FROM local.db.whole")[0].Order());
        Assert.Equal(["2", "3"], Ours("whole"));
        wh.Spark("""JEQDELETE:{"name": "whole", "columns": ["s.t.k"], "rows": [{"s.t.k": null}]}""");
        Assert.Equal(["3"], Ours("whole"));
        // A key value deletes only the rows that have it (not those whose struct is null).
        Assert.Equal(["2", "3", "4", "5"], Ours("one"));
        Assert.Equal(["1", "2", "3", "4"], Ours("two"));
        // A null key deletes the rows whose key is null: its struct there with a null key, or a struct above it null.
        wh.Spark("""JEQDELETE:{"name": "one", "columns": ["s.k"], "rows": [{"s.k": null}]}""");
        Assert.Equal(["4"], Ours("one"));
        Assert.Equal(["1", "4"], Ours("avro"));
        // A null struct in a delete row is a null key too.
        wh.Spark("""JEQDELETE:{"name": "two", "columns": ["s.t.k"], "rows": [{"s.t": null}]}""");
        Assert.Equal(["1"], Ours("two"));
    }
}
