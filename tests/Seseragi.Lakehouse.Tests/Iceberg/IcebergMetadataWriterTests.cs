using System.Text;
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

    /// <summary>Changes that touch every member a commit writes.</summary>
    private static readonly TableUpdate[] Everything =
    [
        new TableUpdate.UpgradeFormatVersion(3),
        new TableUpdate.AddSchema(new IcebergSchema(1, new IcebergStruct([new(2, "b", false, IcebergPrimitive.Int)]), []), 2), new TableUpdate.SetCurrentSchema(TableUpdate.LastAdded),
        new TableUpdate.AddSpec(new PartitionSpec(1, [new([2], 1000, "b", MetadataParser.ParseTransform("identity"))])), new TableUpdate.SetDefaultSpec(TableUpdate.LastAdded),
        new TableUpdate.AddSortOrder(new SortOrder(1, [new([2], MetadataParser.ParseTransform("identity"), true, false)])), new TableUpdate.SetDefaultSortOrder(TableUpdate.LastAdded),
        new TableUpdate.SetProperties(new Dictionary<string, string> { ["n"] = "1", ["q"] = "2" }), new TableUpdate.RemoveProperties(["o", "q"]),
        new TableUpdate.RemoveSnapshots((HashSet<long>)[1]),
        new TableUpdate.AddSnapshot(new Snapshot(4, 3, 4, 9, "m", null, new Dictionary<string, string> { ["operation"] = "append" }, 1, 7, 5)),
        new TableUpdate.SetRef(new SnapshotRef("main", 4, false, null, null, null)), new TableUpdate.RemoveRef("t"),
    ];

    // The bytes a commit writes: an original, the changes (the file before it "p", of 5 ms, made at 9 ms, two entries of the log kept), the metadata.
    public static TheoryData<string, string, string> Bytes => new()
    {
        // Every member there: each rewritten where it was.
        {
            """
            {"metadata-log":[{"m":1}, {"m":2}],"partition-statistics":[{"snapshot-id":1},{"snapshot-id":2}],"statistics":[{"snapshot-id":1}, {"snapshot-id":3}],
             "snapshot-log":[{"snapshot-id":2},{"snapshot-id":1},{"snapshot-id":3, "x": 1}],"snapshots":[{"snapshot-id":1,"k":0},{"snapshot-id":2},{"snapshot-id":3}],"refs":{"t":{"snapshot-id":1},"u":{"snapshot-id": 2}},
             "current-snapshot-id":3,"properties":{"o":"1","k": "2"},"default-sort-order-id":0,"sort-orders":[{"o": 0}],"default-spec-id":0,"last-partition-id":999,
             "partition-specs":[{"p": 0}],"current-schema-id":0,"schemas":[{"s": 0}],"last-column-id":1,"last-updated-ms":5,"last-sequence-number":3,"next-row-id":7,
             "other":{"x": [1]},"format-version":2}
            """, "everything", """{"metadata-log":[{"m":2},{"timestamp-ms":5,"metadata-file":"p"}],"partition-statistics":[{"snapshot-id":2}],"statistics":[{"snapshot-id":3}],"snapshot-log":[{"snapshot-id":3, "x": 1},{"timestamp-ms":9,"snapshot-id":4}],"snapshots":[{"snapshot-id":2},{"snapshot-id":3},{"sequence-number":4,"snapshot-id":4,"parent-snapshot-id":3,"timestamp-ms":9,"summary":{"operation":"append"},"manifest-list":"m","schema-id":1,"first-row-id":7,"added-rows":5}],"refs":{"u":{"snapshot-id": 2},"main":{"snapshot-id":4,"type":"branch"}},"current-snapshot-id":4,"properties":{"k":"2","n":"1"},"default-sort-order-id":1,"sort-orders":[{"o": 0},{"order-id":1,"fields":[{"transform":"identity","source-id":2,"direction":"desc","null-order":"nulls-last"}]}],"default-spec-id":1,"last-partition-id":1000,"partition-specs":[{"p": 0},{"spec-id":1,"fields":[{"name":"b","transform":"identity","source-id":2,"field-id":1000}]}],"current-schema-id":1,"schemas":[{"s": 0},{"type":"struct","schema-id":1,"fields":[{"id":2,"name":"b","required":false,"type":"int"}]}],"last-column-id":2,"last-updated-ms":9,"last-sequence-number":4,"next-row-id":12,"other":{"x": [1]},"format-version":3}"""
        },
        // None there: those a commit adds something to come after the others, in this order; those it only changes stay out.
        { """{"a": 1}""", "everything", """{"a":1,"last-sequence-number":4,"last-updated-ms":9,"current-snapshot-id":4,"next-row-id":5,"refs":{"main":{"snapshot-id":4,"type":"branch"}},"snapshots":[{"sequence-number":4,"snapshot-id":4,"parent-snapshot-id":3,"timestamp-ms":9,"summary":{"operation":"append"},"manifest-list":"m","schema-id":1,"first-row-id":7,"added-rows":5}],"snapshot-log":[{"timestamp-ms":9,"snapshot-id":4}],"metadata-log":[{"timestamp-ms":5,"metadata-file":"p"}],"properties":{"n":"1"},"sort-orders":[{"order-id":1,"fields":[{"transform":"identity","source-id":2,"direction":"desc","null-order":"nulls-last"}]}],"default-sort-order-id":1}""" },
        { """{"a": 1}""", "removals", """{"a":1,"last-updated-ms":9,"metadata-log":[{"timestamp-ms":5,"metadata-file":"p"}],"properties":{}}""" },
        { """{"a": 1}""", "ids only", """{"a":1,"last-updated-ms":9,"metadata-log":[{"timestamp-ms":5,"metadata-file":"p"}],"default-sort-order-id":0}""" },
        // Numbers raised without a snapshot, never lowered.
        { """{"last-sequence-number":3,"next-row-id":7}""", "raises", """{"last-sequence-number":6,"next-row-id":9,"last-updated-ms":9,"metadata-log":[{"timestamp-ms":5,"metadata-file":"p"}]}""" },
        // main as a file without refs implies it.
        { """{"current-snapshot-id":3}""", "a branch", """{"current-snapshot-id":3,"last-updated-ms":9,"refs":{"main":{"snapshot-id":3,"type":"branch"},"b":{"snapshot-id":3,"type":"branch","min-snapshots-to-keep":2}},"metadata-log":[{"timestamp-ms":5,"metadata-file":"p"}]}""" },
    };

    [Theory]
    [MemberData(nameof(Bytes))]
    public void A_commit_writes_these_bytes(string original, string change, string expected)
    {
        TableUpdate[] updates = change switch
        {
            "everything" => Everything,
            "removals" => [new TableUpdate.RemoveSnapshots((HashSet<long>)[1]), new TableUpdate.RemoveProperties(["o"])],
            "ids only" => [new TableUpdate.SetCurrentSchema(0), new TableUpdate.SetDefaultSpec(0), new TableUpdate.SetDefaultSortOrder(0)],
            "raises" => [new TableUpdate.SetLastSequenceNumber(6), new TableUpdate.RaiseNextRowId(5), new TableUpdate.RaiseNextRowId(9)],
            _ => [new TableUpdate.SetRef(new SnapshotRef("b", 3, false, 2, null, null))],
        };

        using NativeBufferWriter written = MetadataJson.Commit(Encoding.UTF8.GetBytes(original), new MetadataCommit(new TableChange(updates, []), "p", 5, 9), 2);

        Assert.Equal(expected, Encoding.UTF8.GetString(written.WrittenSpan));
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
