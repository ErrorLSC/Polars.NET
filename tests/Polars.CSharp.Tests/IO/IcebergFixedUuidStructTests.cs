using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Writes of Iceberg columns the engine has no type for: fixed (binaries of the column's length) and uuid (16 bytes,
/// or the canonical text), and struct columns whose fields come by name in another order or with optional ones
/// missing, at any depth; read back by our reader. (Against Spark: the integration tests.)
/// </summary>
public class IcebergFixedUuidStructTests
{
    private const string Uuid1 = "8c5e2f1a-0b3c-4d5e-8f60-718293a4b5c6";
    private const string Uuid2 = "0e3b9d14-3a1f-4c55-9a7e-2f6b1c0d9e81";

    private sealed record Text(long id, byte[] f, string u);

    private sealed record Bytes(long id, byte[] f, byte[] u);

    private sealed record Number(long id, long u);

    private sealed record OnlyId(long id);

    private static byte[] UuidBytes(string text) => Convert.FromHexString(text.Replace("-", ""));

    /// <summary>A table at a path made from its first metadata file, as a catalog writes one (format version 2, no snapshot).</summary>
    private static string Table(TempDirectory dir, string fields, string partitionFields = "", int lastPartitionId = 999, string properties = "")
    {
        string table = Path.Combine(dir.Path, "t");
        Directory.CreateDirectory(Path.Combine(table, "metadata"));
        File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"), $$"""
            {"format-version": 2, "table-uuid": "4f1d7a52-7f1e-4d0e-9a51-6b8e3d1f2c10", "location": "{{table}}", "last-sequence-number": 0,
             "last-updated-ms": 1, "last-column-id": 20, "current-schema-id": 0,
             "schemas": [{"type": "struct", "schema-id": 0, "fields": [{{fields}}]}],
             "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": [{{partitionFields}}]}], "last-partition-id": {{lastPartitionId}},
             "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "properties": {{{properties}}},
             "current-snapshot-id": -1, "refs": {}, "snapshots": [], "snapshot-log": [], "metadata-log": []}
            """);
        File.WriteAllText(Path.Combine(table, "metadata", "version-hint.text"), "1");
        return table;
    }

    private const string FixedUuid = """
        {"id": 1, "name": "id", "required": false, "type": "long"}, {"id": 2, "name": "f", "required": false, "type": "fixed[4]"},
        {"id": 3, "name": "u", "required": false, "type": "uuid"}
        """;

    /// <summary>The rows as id:hex(f):hex(u), by id.</summary>
    private static string[] Rows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        long[] ids = sorted["id"].ToArray<long>();
        byte[][] fs = sorted["f"].ToArray<byte[]>(), us = sorted["u"].ToArray<byte[]>();
        using DataFrame nulls = sorted.Select(Col("f").IsNull().Alias("f"), Col("u").IsNull().Alias("u"));
        bool[] fNull = nulls["f"].ToArray<bool>(), uNull = nulls["u"].ToArray<bool>();
        return [.. ids.Select((id, i) => $"{id}:{(fNull[i] ? "null" : Convert.ToHexString(fs[i]))}:{(uNull[i] ? "null" : Convert.ToHexString(us[i]))}")];
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("avro")]
    public void Fixed_and_uuid_columns_take_binaries_and_uuid_text(string format)
    {
        using var dir = new TempDirectory("iceberg-fixed-uuid-");
        string table = Table(dir, FixedUuid, properties: $"\"write.format.default\": \"{format}\"");
        using (DataFrame rows = DataFrame.From<Text>([new(1, [1, 2, 3, 4], Uuid1), new(2, [5, 6, 7, 8], Uuid2.ToUpperInvariant()), new(3, null, null)]))
            rows.WriteIceberg(table);
        using (DataFrame rows = DataFrame.From<Bytes>([new(4, [9, 9, 9, 9], UuidBytes(Uuid2))])) rows.WriteIceberg(table);
        // Rows without the columns: their nulls written as the columns' type (a file of binaries would not read with the others).
        using (DataFrame rows = DataFrame.From<OnlyId>([new(5)])) rows.WriteIceberg(table);

        Assert.Equal(["1:01020304:" + Convert.ToHexString(UuidBytes(Uuid1)), "2:05060708:" + Convert.ToHexString(UuidBytes(Uuid2)), "3:null:null",
            "4:09090909:" + Convert.ToHexString(UuidBytes(Uuid2)), "5:null:null"], Rows(table));
        if (format == "parquet")
        {
            // Bounds as their bytes (Spark's layout of the files: the integration tests).
            TableMetadata m = MetadataFiles.Load(new LocalFileSystem(table)).Metadata;
            var fs = new LocalFileSystem(table);
            ContentFile first = ManifestReader.ReadList(fs, m.Snapshots[0].ManifestList!).SelectMany(l => ManifestReader.ReadEntries(fs, l)).Single();
            Assert.Equal(Convert.ToHexString([1, 2, 3, 4]), Convert.ToHexString(first.LowerBounds.Single(b => b.Id == 2).Value));
            Assert.Equal(Convert.ToHexString([5, 6, 7, 8]), Convert.ToHexString(first.UpperBounds.Single(b => b.Id == 2).Value));
            Assert.Equal(Convert.ToHexString(UuidBytes(Uuid2)), Convert.ToHexString(first.LowerBounds.Single(b => b.Id == 3).Value));
        }
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("avro")]
    public void Fixed_and_uuid_columns_write_their_write_defaults_where_rows_lack_them(string format)
    {
        // Write defaults as Java writes them (a version 2 table takes them): hexadecimal bytes, a uuid's text.
        using var dir = new TempDirectory("iceberg-fixed-uuid-");
        string table = Table(dir, FixedUuid.Replace("\"type\": \"fixed[4]\"}", "\"type\": \"fixed[4]\", \"write-default\": \"0A0B0C0D\"}")
                .Replace("\"type\": \"uuid\"}", $"\"type\": \"uuid\", \"write-default\": \"{Uuid1}\"}}"),
            properties: $"\"write.format.default\": \"{format}\"");
        using (DataFrame rows = DataFrame.From<OnlyId>([new(1)])) rows.WriteIceberg(table);
        Assert.Equal(["1:0A0B0C0D:" + Convert.ToHexString(UuidBytes(Uuid1))], Rows(table));
    }

    [Fact]
    public void Values_that_do_not_fit_are_refused_naming_the_column_and_the_value()
    {
        using var dir = new TempDirectory("iceberg-fixed-uuid-");
        string table = Table(dir, FixedUuid);
        using (DataFrame rows = DataFrame.From<Text>([new(1, [1, 2], Uuid1)]))
        {
            var e = Assert.Throws<IcebergException>(() => rows.WriteIceberg(table));
            Assert.Equal($"The column 'f' has a value of 2 bytes (0x0102); every value must have 4 bytes: the table at {table} cannot take it.", e.Message);
        }
        foreach (string bad in (string[])["8c5e2f1a0b3c4d5e8f60718293a4b5c6", "{8c5e2f1a-0b3c-4d5e-8f60-718293a4b5c6}", "nope"])
        {
            using DataFrame rows = DataFrame.From<Text>([new(1, [1, 2, 3, 4], bad)]);
            var e = Assert.Throws<IcebergException>(() => rows.WriteIceberg(table));
            Assert.StartsWith($"The column 'u' has the value '{bad}', which is not a UUID", e.Message);
        }
        using (DataFrame rows = DataFrame.From<Bytes>([new(1, [1, 2, 3, 4], [1, 2, 3])]))
            Assert.Contains("The column 'u' has the value of 3 bytes (0x010203), which is not a UUID", Assert.Throws<IcebergException>(() => rows.WriteIceberg(table)).Message);
        using (DataFrame rows = DataFrame.From<Number>([new(1, 7)]))
            Assert.Contains("which takes binaries of 16 bytes or text", Assert.Throws<IcebergException>(() => rows.WriteIceberg(table)).Message);
        Assert.Empty(MetadataFiles.Load(new LocalFileSystem(table)).Metadata.Snapshots);
    }

    [Fact]
    public void Partitions_by_a_uuid_and_a_fixeds_bucket_and_row_level_changes_rewrite_the_columns()
    {
        using var dir = new TempDirectory("iceberg-fixed-uuid-");
        string table = Table(dir, FixedUuid, """
            {"source-id": 3, "field-id": 1000, "name": "u", "transform": "identity"}, {"source-id": 2, "field-id": 1001, "name": "f_bucket", "transform": "bucket[4]"}
            """, 1001, "\"write.update.mode\": \"copy-on-write\", \"write.merge.mode\": \"merge-on-read\"");
        using (DataFrame rows = DataFrame.From<Text>([new(1, [1, 2, 3, 4], Uuid1), new(2, [5, 6, 7, 8], Uuid1), new(3, [1, 2, 3, 4], Uuid2)]))
            rows.WriteIceberg(table);
        string[] dirs = [.. Directory.EnumerateDirectories(Path.Combine(table, "data")).Select(Path.GetFileName).Order()!];
        Assert.Equal([$"u={Uuid2}", $"u={Uuid1}"], dirs);

        Iceberg.Delete(table, Col("id") == 2);
        Iceberg.Update(table, Col("id") == 3, new Dictionary<string, Expr> { ["u"] = Lit(Uuid1) });
        using (DataFrame source = DataFrame.From<Text>([new(1, [4, 4, 4, 4], Uuid2), new(9, [9, 9, 9, 9], Uuid2)]))
            source.MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();

        string u1 = Convert.ToHexString(UuidBytes(Uuid1)), u2 = Convert.ToHexString(UuidBytes(Uuid2));
        Assert.Equal([$"1:04040404:{u2}", $"3:01020304:{u1}", $"9:09090909:{u2}"], Rows(table));
    }

    private const string Nested = """
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "s", "required": false, "type": {"type": "struct", "fields": [
          {"id": 5, "name": "a", "required": true, "type": "int"}, {"id": 6, "name": "b", "required": false, "type": "string"},
          {"id": 7, "name": "c", "required": false, "type": "double"}]}},
        {"id": 3, "name": "l", "required": false, "type": {"type": "list", "element-id": 8, "element-required": false, "element": {"type": "struct", "fields": [
          {"id": 9, "name": "x", "required": false, "type": "int"}, {"id": 10, "name": "y", "required": false, "type": "string"}]}}},
        {"id": 4, "name": "m", "required": false, "type": {"type": "map", "key-id": 11, "key": "string", "value-id": 12, "value-required": false, "value": {"type": "struct", "fields": [
          {"id": 13, "name": "p", "required": false, "type": "int"}, {"id": 14, "name": "q", "required": false, "type": "long"}]}}}
        """;

    private sealed record S(string b, int a);

    private sealed record L(string y, int x);

    private sealed record Given(long id, S s, List<L> l);

    private sealed record Extra(long id, SExtra s);

    private sealed record SExtra(int a, string d);

    private sealed record Missing(long id, SMissing s);

    private sealed record SMissing(string b);

    [Fact]
    public void Struct_fields_are_taken_by_name_at_any_depth_and_optional_ones_missing_are_null()
    {
        using var dir = new TempDirectory("iceberg-struct-names-");
        string table = Table(dir, Nested);
        using (DataFrame rows = DataFrame.From<Given>([new(1, new("x", 1), [new("q", 7), new("r", 8)]), new(2, null, null)])) rows.WriteIceberg(table);

        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        Assert.Equal(["id", "s", "l", "m"], sorted.Columns);
        using DataFrame s = sorted.Select(Col("s").Struct.Field("a"), Col("s").Struct.Field("b"), Col("s").Struct.Field("c"));
        Assert.Equal([1, (int?)null], s["a"].ToArray<int?>());
        Assert.Equal(["x", null], s["b"].ToArray<string>());
        Assert.Equal([null, (double?)null], s["c"].ToArray<double?>());
        using DataFrame l = sorted.Select(Col("l").List.Eval(Element().Struct.Field("x")).Alias("x"), Col("l").List.Eval(Element().Struct.Field("y")).Alias("y"));
        Assert.Equal([7, 8], l["x"].ToArray<List<int?>>()[0]!);
        Assert.Equal(["q", "r"], l["y"].ToArray<List<string>>()[0]!);

        using (DataFrame extra = DataFrame.From<Extra>([new(3, new(1, "z"))]))
            Assert.Equal($"The struct column 's' has a field 'd' the table's lacks (its fields: a, b, c).", Assert.Throws<IcebergException>(() => extra.WriteIceberg(table)).Message);
        using (DataFrame missing = DataFrame.From<Missing>([new(3, new("z"))]))
            Assert.Equal("The struct column 's' lacks the field 'a', which the table requires and has no write default to fill in (its fields: a, b, c).",
                Assert.Throws<IcebergException>(() => missing.WriteIceberg(table)).Message);
    }
}
