using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Table metadata JSON as the writer writes it: a commit over every format-version-2 table of the corpus changes only
/// what it commits (every other member as the file had it), and a new table's first file is the one Spark writes for
/// the same definition.
/// </summary>
public sealed class IcebergMetadataWriterTests
{
    /// <summary>The Spark-written tables of format version 2, and the files of their metadata.</summary>
    public static TheoryData<string> SparkV2Tables() =>
        [.. IcebergCorpus.TableNames.Where(t => !IcebergCorpus.IsPyiceberg(t) && Current(t).Metadata.FormatVersion == 2)];

    private static (TableMetadata Metadata, string File) Current(string table)
    {
        var (metadata, path) = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table));
        return (metadata, path);
    }

    /// <summary>A metadata file's JSON, decompressed (a GZIP table's files are).</summary>
    private static byte[] Text(string table, string path)
    {
        using NativeBufferWriter text = MetadataFiles.Read(IcebergCorpus.Storage(table), path)!;
        return text.WrittenSpan.ToArray();
    }

    private static readonly string[] Changed =
        ["last-sequence-number", "last-updated-ms", "current-snapshot-id", "refs", "snapshots", "snapshot-log", "metadata-log"];

    [Theory]
    [MemberData(nameof(SparkV2Tables))]
    public void A_commit_changes_what_it_commits_and_keeps_every_other_member_as_it_was(string table)
    {
        var (before, file) = Current(table);
        byte[] original = Text(table, file);
        Snapshot added = NewSnapshot(before);

        using NativeBufferWriter written = MetadataJson.Commit(original, MetadataCommit.Of(added, before, "/wh/t/metadata/v9.metadata.json", 123), 100);
        TableMetadata after = MetadataParser.Parse(written.WrittenSpan);

        using JsonDocument was = JsonDocument.Parse(original), now = JsonDocument.Parse(written.WrittenMemory);
        string[] names = [.. was.RootElement.EnumerateObject().Select(m => m.Name)];
        Assert.Equal(names.Union(Changed), now.RootElement.EnumerateObject().Select(m => m.Name));
        foreach (JsonProperty member in was.RootElement.EnumerateObject().Where(m => !Changed.Contains(m.Name)))
            Assert.Equal(member.Value.GetRawText(), now.RootElement.GetProperty(member.Name).GetRawText());

        Assert.Equal((added.SnapshotId, added.SequenceNumber, added.TimestampMs), (after.CurrentSnapshotId, after.LastSequenceNumber, after.LastUpdatedMs));
        Assert.Equal([.. before.Snapshots.Select(s => s.SnapshotId), added.SnapshotId], after.Snapshots.Select(s => s.SnapshotId));
        Assert.Equal(added, after.Snapshots[^1] with { Summary = added.Summary });
        Assert.Equal(added.Summary.OrderBy(p => p.Key), after.Snapshots[^1].Summary.OrderBy(p => p.Key));
        Assert.Equal(added.SnapshotId, after.Refs["main"].SnapshotId);
        Assert.Equal(before.Refs.Values.Where(r => r.Name != "main"), after.Refs.Values.Where(r => r.Name != "main"));
        Assert.Equal(before.Refs.GetValueOrDefault("main") is { } main ? main with { SnapshotId = added.SnapshotId } : after.Refs["main"], after.Refs["main"]);
        Assert.Equal([.. before.SnapshotLog, new(added.TimestampMs, added.SnapshotId)], after.SnapshotLog);
        Assert.Equal([.. before.MetadataLog, new(123, "/wh/t/metadata/v9.metadata.json")], after.MetadataLog);
        // The old snapshots' objects are copied as they were.
        for (int i = 0; i < before.Snapshots.Count; i++)
            Assert.Equal(was.RootElement.GetProperty("snapshots")[i].GetRawText(), now.RootElement.GetProperty("snapshots")[i].GetRawText());
    }

    [Fact]
    public void The_metadata_log_keeps_the_newest_entries_the_table_keeps()
    {
        var (before, file) = Current("travel_v2");
        Assert.True(before.MetadataLog.Count >= 3);
        byte[] original = Text("travel_v2", file);

        using NativeBufferWriter two = MetadataJson.Commit(original, MetadataCommit.Of(NewSnapshot(before), before, "/p", 1), 2);
        using NativeBufferWriter none = MetadataJson.Commit(original, MetadataCommit.Of(NewSnapshot(before), before, "/p", 1), 0);

        Assert.Equal([before.MetadataLog[^1], new(1, "/p")], MetadataParser.Parse(two.WrittenSpan).MetadataLog);
        Assert.Equal([new(1, "/p")], MetadataParser.Parse(none.WrittenSpan).MetadataLog); // at least one, as Java keeps
    }

    [Fact]
    public void Members_an_older_writer_left_out_are_added_and_main_keeps_its_retention()
    {
        byte[] original = """
            {"format-version": 2, "table-uuid": "u", "location": "/wh/t", "last-updated-ms": 5, "last-column-id": 1, "current-schema-id": 0,
             "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "a", "required": false, "type": "long"}]}],
             "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999, "future-member": {"x": [1, 2]}}
            """u8.ToArray();
        TableMetadata before = MetadataParser.Parse(original);
        Snapshot added = NewSnapshot(before);

        using NativeBufferWriter written = MetadataJson.Commit(original, MetadataCommit.Of(added, before, "/wh/t/metadata/v1.metadata.json", 5), 100);
        TableMetadata after = MetadataParser.Parse(written.WrittenSpan);

        Assert.Equal(added.SnapshotId, after.Refs["main"].SnapshotId);
        Assert.Equal([new(added.TimestampMs, added.SnapshotId)], after.SnapshotLog);
        Assert.Equal([new(5, "/wh/t/metadata/v1.metadata.json")], after.MetadataLog);
        // The first metadata file of a table its first commit makes: no file before it in the log.
        using (NativeBufferWriter first = MetadataJson.Commit(original, MetadataCommit.Of(added, before, null, 0), 100))
            Assert.Empty(MetadataParser.Parse(first.WrittenSpan).MetadataLog);
        using JsonDocument now = JsonDocument.Parse(written.WrittenMemory);
        Assert.Equal("""{"x": [1, 2]}""", now.RootElement.GetProperty("future-member").GetRawText());

        byte[] retained = """
            {"format-version": 2, "location": "/wh/t", "last-updated-ms": 5, "last-column-id": 1, "current-schema-id": 0,
             "schemas": [{"type": "struct", "schema-id": 0, "fields": []}], "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}],
             "refs": {"main": {"snapshot-id": 7, "type": "branch", "min-snapshots-to-keep": 3}, "t": {"snapshot-id": 7, "type": "tag"}},
             "current-snapshot-id": 7, "snapshots": [{"snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 5, "summary": {"operation": "append"}, "manifest-list": "m"}]}
            """u8.ToArray();
        using NativeBufferWriter kept = MetadataJson.Commit(retained, MetadataCommit.Of(added with { ParentSnapshotId = 7, SequenceNumber = 2 }, MetadataParser.Parse(retained), "/p", 5), 100);
        TableMetadata refs = MetadataParser.Parse(kept.WrittenSpan);
        Assert.Equal(new SnapshotRef("main", added.SnapshotId, false, 3, null, null), refs.Refs["main"]);
        Assert.Equal(new SnapshotRef("t", 7, true, null, null, null), refs.Refs["t"]);
    }

    [Theory]
    [MemberData(nameof(SparkV2Tables))]
    public void A_new_tables_first_file_is_the_one_Spark_wrote_for_its_definition(string table)
    {
        string first = Path.GetFileName(Directory.GetFiles(Path.Combine(IcebergCorpus.Root, "warehouse", "db", table, "metadata"), "v1.*metadata.json").Single());
        byte[] spark = Text(table, $"metadata/{first}");
        TableMetadata m = MetadataParser.Parse(spark);
        Assert.Null(m.CurrentSnapshotId);

        using NativeBufferWriter written = MetadataJson.Create(new NewTableMetadata(
            m.TableUuid!, m.Location, m.CurrentSchema, m.LastColumnId, m.Spec(m.DefaultSpecId),
            m.SortOrders.First(o => o.OrderId == m.DefaultSortOrderId), m.Properties, m.LastUpdatedMs));

        using JsonDocument expected = JsonDocument.Parse(spark), actual = JsonDocument.Parse(written.WrittenMemory);
        Assert.Equal(expected.RootElement.EnumerateObject().Select(p => p.Name), actual.RootElement.EnumerateObject().Select(p => p.Name));
        foreach (JsonProperty member in expected.RootElement.EnumerateObject())
            Assert.True(JsonElement.DeepEquals(member.Value, actual.RootElement.GetProperty(member.Name)), $"{member.Name}: {member.Value} vs {actual.RootElement.GetProperty(member.Name)}");
    }

    private static Snapshot NewSnapshot(TableMetadata before) => new(
        SnapshotId: 4242424242424242L, ParentSnapshotId: before.CurrentSnapshotId, SequenceNumber: before.LastSequenceNumber + 1,
        TimestampMs: before.LastUpdatedMs + 10, ManifestList: "/wh/t/metadata/snap-4242424242424242-1-x.avro", Manifests: null,
        Summary: new Dictionary<string, string> { ["added-records"] = "3", ["operation"] = "append", ["total-records"] = "9" },
        SchemaId: before.CurrentSchemaId, FirstRowId: null, AddedRows: null);
}
