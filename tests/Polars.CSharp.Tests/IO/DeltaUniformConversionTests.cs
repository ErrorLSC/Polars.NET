#nullable enable
using System.Text.Json;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Delta.Uniform;
using Kaminari.Seseragi.Lakehouse.Engine;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Delta commits of UniForm Iceberg tables converted to Iceberg metadata, as Delta Spark's converter converts them for
/// Unity Catalog (here with the catalog's pointer kept by the test): after each conversion the Iceberg table reads the
/// rows the Delta table reads, its snapshots carry the Delta versions as sequence numbers, and its files their Delta
/// row ids. The oracle is the Delta table itself; the layout facts are from Spark's own tables (probe, 2026-12-04).
/// </summary>
public class DeltaUniformConversionTests
{
    private sealed record Row(int Id, string S, long N, double? X, decimal Price, string P);

    private static Dictionary<string, string> V3(bool deletionVectors = true) => new()
    {
        ["delta.enableIcebergCompatV3"] = "true",
        ["delta.universalFormat.enabledFormats"] = "iceberg",
        ["delta.enableDeletionVectors"] = deletionVectors ? "true" : "false",
    };

    private static void InTable(string name, Action<string> body)
    {
        // A space in the location: catalogs give it percent-encoded (file:///…%20…), Hadoop writes it decoded.
        string path = Path.Combine(Path.GetTempPath(), $"delta uniform_{name}_{Guid.NewGuid():N}");
        try
        {
            body(path);
        }
        finally
        {
            if (Directory.Exists(path)) Directory.Delete(path, true);
        }
    }

    private static Row[] Rows(int from, int count, string partition) =>
        [.. Enumerable.Range(from, count).Select(i => new Row(i, $"s{i}", i * 1000L, i % 3 == 0 ? null : i / 2.0, i + 0.25m, partition))];

    private static void Append(string path, Row[] rows)
    {
        using DataFrame df = DataFrame.From(rows);
        df.WriteDelta(path, mode: DeltaSaveMode.Append);
    }

    /// <summary>Converts version <paramref name="version"/> of the table onto the pointer <paramref name="last"/>, as a catalog commit does.</summary>
    private static UniformConversion.Result Convert(string path, long version, UniformIcebergMetadata? last)
    {
        var fs = new LocalFileSystem(path);
        List<DeltaAction> actions = ActionParser.ParseFile(fs, LogFile.CommitPath(version))!;
        Snapshot snapshot = Snapshot.Load(fs, version);
        long timestamp = actions.OfType<CommitInfoAction>().First().InCommitTimestamp ?? actions.OfType<CommitInfoAction>().First().Timestamp ?? 0;
        return DualMode.Sync(UniformConversion.ConvertAsync(
            fs, new Uri(path).AbsoluteUri, last, new UniformConversion.Commit(version, actions), snapshot.Metadata, RowTracking.HighWaterMark(snapshot.DomainMetadata),
            timestamp, (v, async, ct) => ActionParser.ParseFileAsync(fs, LogFile.CommitPath(v), async, ct),
            (_, _) => ValueTask.FromResult<IReadOnlyList<AddAction>?>(snapshot.Files), async: false, default));
    }

    /// <summary>Converts every version from <paramref name="from"/> to the latest, one at a time; returns the last pointer.</summary>
    private static UniformIcebergMetadata ConvertEach(string path, long from, UniformIcebergMetadata? last)
    {
        long latest = Snapshot.Load(new LocalFileSystem(path)).Version;
        for (long v = from; v <= latest; v++) last = Convert(path, v, last).Metadata;
        return last!;
    }

    private static string LocalPath(UniformIcebergMetadata pointer) => new Uri(pointer.MetadataLocation.Replace("file:/", "file:///")).LocalPath;

    private static void AssertSameRows(string path, UniformIcebergMetadata pointer)
    {
        using DataFrame delta = DataFrame.ReadDelta(path).Sort("Id");
        using DataFrame iceberg = LazyFrame.ScanIceberg(LocalPath(pointer)).Collect().Sort("Id");
        Assert.True(delta.Equals(iceberg), $"delta:\n{delta}\niceberg:\n{iceberg}");
    }

    private static JsonDocument Metadata(UniformIcebergMetadata pointer) => JsonDocument.Parse(File.ReadAllText(LocalPath(pointer)));

    [Fact]
    public void EachCommit_ConvertedInTurn_ReadsAsTheDeltaTable()
    {
        InTable("each", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: V3());
            UniformIcebergMetadata pointer = Convert(path, 0, null).Metadata;
            Assert.EndsWith(".metadata.json", pointer.MetadataLocation);
            Assert.Contains("/metadata/00000-", pointer.MetadataLocation);
            Assert.StartsWith("file:/", pointer.MetadataLocation);
            Assert.False(pointer.MetadataLocation.StartsWith("file://", StringComparison.Ordinal));

            Append(path, Rows(0, 10, "a"));                                     // v1 append
            Append(path, Rows(10, 10, "b c%d:e"));                              // v2 append, a partition value to escape
            Delta.Delete(path, Col("Id") == 3);                                 // v3 deletion vector
            Delta.Delete(path, Col("P") == "b c%d:e");                          // v4 whole files removed
            Delta.Update(path, Col("Id") == 5, new Dictionary<string, Expr> { ["S"] = Lit("u") }); // v5 vector + new file
            Append(path, Rows(20, 5, "b c%d:e"));                               // v6
            Delta.Delete(path, Col("Id") == 21);                                // v7 vector in the escaped partition
            pointer = ConvertEach(path, 1, pointer);
            AssertSameRows(path, pointer);
            // Files named as Hadoop names them (as Delta Spark's converter does): one slash after the scheme, decoded.
            Assert.StartsWith($"file:{path}/metadata/", pointer.MetadataLocation);
            using (DataFrame files = LazyFrame.ScanIceberg(LocalPath(pointer), includePathColumn: "_file").Collect())
            {
                for (int i = 0; i < files.Height; i++)
                {
                    string file = (string)files["_file"][i]!;
                    Assert.True(file.StartsWith($"file:{path}/", StringComparison.Ordinal), file);
                }
            }

            using JsonDocument m = Metadata(pointer);
            JsonElement root = m.RootElement;
            Assert.Equal(3, root.GetProperty("format-version").GetInt32());
            Assert.Equal(7, root.GetProperty("last-sequence-number").GetInt64());
            long[] sequences = [.. root.GetProperty("snapshots").EnumerateArray().Select(s => s.GetProperty("sequence-number").GetInt64())];
            Assert.Equal([1L, 2, 3, 4, 5, 6, 7], sequences);
            // Delta's converter's operations: a vector only is a delete, a vector with a new file an overwrite.
            string[] operations = [.. root.GetProperty("snapshots").EnumerateArray().Select(s => s.GetProperty("summary").GetProperty("operation").GetString()!)];
            Assert.Equal(["append", "append", "delete", "delete", "overwrite", "append", "delete"], operations);
            JsonElement v3 = root.GetProperty("snapshots")[2].GetProperty("summary");
            Assert.Equal("1", v3.GetProperty("added-delete-files").GetString());
            JsonElement v4 = root.GetProperty("snapshots")[3].GetProperty("summary");
            Assert.Equal("10", v4.GetProperty("deleted-records").GetString()); // whole files removed
            Assert.Contains(Snapshot.Load(new LocalFileSystem(path)).Files, f => f.DeletionVector is not null);
            JsonElement properties = root.GetProperty("properties");
            Assert.Equal("7", properties.GetProperty("delta-version").GetString());
            Assert.Equal("6", properties.GetProperty("base-delta-version").GetString());
            Assert.Equal("-1", properties.GetProperty("delta-timestamp").GetString());
            long mark = RowTracking.HighWaterMark(Snapshot.Load(new LocalFileSystem(path)).DomainMetadata)!.Value;
            Assert.Equal(mark.ToString(), properties.GetProperty("delta-high-water-mark").GetString());
            Assert.True(root.GetProperty("next-row-id").GetInt64() >= mark + 1);
            Assert.Equal(7, root.GetProperty("metadata-log").GetArrayLength());
        });
    }

    [Fact]
    public void Version0_HasNoSnapshot_AndSparksMarks()
    {
        InTable("v0", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: V3());
            using JsonDocument m = Metadata(Convert(path, 0, null).Metadata);
            JsonElement root = m.RootElement;
            Assert.Equal(0, root.GetProperty("last-sequence-number").GetInt64());
            Assert.Equal(1, root.GetProperty("next-row-id").GetInt64());
            Assert.False(root.TryGetProperty("current-snapshot-id", out JsonElement current) && current.ValueKind == JsonValueKind.Number && current.GetInt64() >= 0);
            JsonElement properties = root.GetProperty("properties");
            Assert.Equal("0", properties.GetProperty("delta-version").GetString());
            Assert.Equal("0", properties.GetProperty("delta-high-water-mark").GetString());
            Assert.Equal("zstd", properties.GetProperty("write.parquet.compression-codec").GetString());
            Assert.False(properties.TryGetProperty("base-delta-version", out _));
            string mapping = properties.GetProperty("schema.name-mapping.default").GetString()!;
            Assert.Contains("\"names\" : [ \"Price\" ]", mapping);
            JsonElement spec = root.GetProperty("partition-specs")[0].GetProperty("fields")[0];
            Assert.Equal(1000, spec.GetProperty("field-id").GetInt32());
            Assert.Equal("P", spec.GetProperty("name").GetString());
            Assert.Equal("identity", spec.GetProperty("transform").GetString());
        });
    }

    [Fact]
    public void CommitsSinceTheLastConversion_AreReplayed()
    {
        InTable("gap", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: V3());
            UniformIcebergMetadata first = Convert(path, 0, null).Metadata;
            Append(path, Rows(0, 10, "a"));
            Delta.Delete(path, Col("Id") == 4);
            Append(path, Rows(10, 3, "b"));
            UniformIcebergMetadata pointer = Convert(path, 3, first).Metadata;
            Assert.Contains("/metadata/00001-", pointer.MetadataLocation);
            Assert.Equal(0, pointer.BaseConvertedDeltaVersion);
            AssertSameRows(path, pointer);
            using JsonDocument m = Metadata(pointer);
            Assert.Equal([1L, 2, 3], m.RootElement.GetProperty("snapshots").EnumerateArray().Select(s => s.GetProperty("sequence-number").GetInt64()));
        });
    }

    [Fact]
    public void WithoutReadableMetadata_TheTableIsMadeAnew()
    {
        InTable("rebuild", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: V3());
            UniformIcebergMetadata first = Convert(path, 0, null).Metadata;
            Append(path, Rows(0, 10, "a"));
            Append(path, Rows(10, 10, "b"));
            Delta.Delete(path, Col("Id") == 12);

            // No pointer at all.
            UniformIcebergMetadata fresh = Convert(path, 3, null).Metadata;
            AssertSameRows(path, fresh);
            using (JsonDocument m = Metadata(fresh)) Assert.Single(m.RootElement.GetProperty("snapshots").EnumerateArray());

            // A pointer to metadata that is gone, and to metadata that is not metadata.
            File.Delete(LocalPath(first));
            AssertSameRows(path, Convert(path, 3, first).Metadata);
            UniformIcebergMetadata broken = first with { MetadataLocation = first.MetadataLocation.Replace("00000-", "00009-") };
            File.WriteAllText(LocalPath(broken), "{ not metadata");
            UniformIcebergMetadata again = Convert(path, 3, broken).Metadata;
            Assert.Contains("/metadata/00010-", again.MetadataLocation);
            AssertSameRows(path, again);
        });
    }

    [Fact]
    public void DataFiles_KeepTheirDeltaRowIds()
    {
        InTable("rowids", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: V3());
            UniformIcebergMetadata pointer = Convert(path, 0, null).Metadata;
            Append(path, Rows(0, 4, "a"));
            Append(path, Rows(4, 3, "a"));
            pointer = ConvertEach(path, 1, pointer);
            using DataFrame lineage = LazyFrame.ScanIceberg(LocalPath(pointer), includeRowLineage: true).Collect();
            using DataFrame sorted = lineage.Sort("Id");
            string[] lines = System.Text.Encoding.UTF8.GetString(sorted.Select(Col("Id"), Col("_row_id"), Col("_last_updated_sequence_number"))
                .WriteJsonMemory(JsonFormat.JsonLines)).Split('\n', StringSplitOptions.RemoveEmptyEntries);
            // Delta's row ids (base row id + position) and default commit versions.
            Assert.Equal([.. Enumerable.Range(0, 7).Select(i => $$"""{"Id":{{i}},"_row_id":{{i}},"_last_updated_sequence_number":{{(i < 4 ? 1 : 2)}}}""")], lines);
        });
    }

    [Fact]
    public void ASchemaChange_IsANewSchema_WithoutASnapshot()
    {
        InTable("schema", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: V3());
            UniformIcebergMetadata pointer = Convert(path, 0, null).Metadata;
            Append(path, Rows(0, 3, "a"));
            Delta.AddColumns(path, [new DeltaNewColumn("Extra", DataType.String, Comment: "added")]);
            pointer = ConvertEach(path, 1, pointer);
            using JsonDocument m = Metadata(pointer);
            JsonElement root = m.RootElement;
            Assert.Equal(1, root.GetProperty("current-schema-id").GetInt32());
            Assert.Equal(2, root.GetProperty("last-sequence-number").GetInt64());
            Assert.Single(root.GetProperty("snapshots").EnumerateArray());
            JsonElement extra = root.GetProperty("schemas")[1].GetProperty("fields").EnumerateArray().Last();
            Assert.Equal("Extra", extra.GetProperty("name").GetString());
            Assert.Equal("added", extra.GetProperty("doc").GetString());
            AssertSameRows(path, pointer);
        });
    }

    [Fact]
    public void RowsInVersion0_AreRefused()
    {
        InTable("rows0", path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Row>(), partitionBy: ["P"], properties: V3());
            Append(path, Rows(0, 3, "a"));
            // A version 0 with rows (as CREATE TABLE AS SELECT writes one): version 1's files as version 0's.
            var fs = new LocalFileSystem(path);
            Snapshot snapshot = Snapshot.Load(fs);
            var e = Assert.Throws<DeltaException>(() => DualMode.Sync(UniformConversion.ConvertAsync(
                fs, path, null, new UniformConversion.Commit(0, ActionParser.ParseFile(fs, LogFile.CommitPath(1))!), snapshot.Metadata, 2, 0,
                (_, _, _) => ValueTask.FromResult<List<DeltaAction>?>(null), null, async: false, default)));
            Assert.Contains("without rows", e.Message);
            Assert.False(Directory.Exists(Path.Combine(path, "metadata")) && Directory.EnumerateFiles(Path.Combine(path, "metadata")).Any());
        });
    }
}
