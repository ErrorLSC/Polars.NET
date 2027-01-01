using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Branches and tags in the kernel: the rules of Java's <c>ManageSnapshots</c> (Iceberg 1.12 sources) and of Spark 4.1's
/// <c>ALTER TABLE … BRANCH|TAG</c> statements and snapshot procedures as the 2026-12-02 probes showed them (refs JSON,
/// retention kept or replaced, refusals, the snapshot log of main, the empty snapshot of a branch on a table without
/// one), and what a commit writes (the metadata file, the REST updates and requirements).
/// </summary>
public sealed class IcebergRefsTests
{
    private static string Snap(long id, long? parent, long ms) =>
        $$"""{"sequence-number":{{id}},"snapshot-id":{{id}},{{(parent is long p ? $"\"parent-snapshot-id\":{p}," : "")}}"timestamp-ms":{{ms}},"summary":{"operation":"append"},"manifest-list":"/t/metadata/snap-{{id}}.avro","schema-id":0}""";

    /// <summary>
    /// 1 ← 2 ← 3 (main), 2 ← 4 (dev, keeps 2 snapshots), 3 ← 5 (ahead); tag t at 1 (kept 9 ms); the snapshot log 1, 2, 3.
    /// </summary>
    private static readonly byte[] Base = Encoding.UTF8.GetBytes($$$"""
        {"format-version":2,"table-uuid":"u","location":"/t","last-sequence-number":5,"last-updated-ms":5000,"last-column-id":1,"current-schema-id":0,
         "schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],"default-spec-id":0,
         "partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],
         "properties":{},"current-snapshot-id":3,
         "refs":{"main":{"snapshot-id":3,"type":"branch"},"dev":{"snapshot-id":4,"type":"branch","min-snapshots-to-keep":2},
                 "ahead":{"snapshot-id":5,"type":"branch"},"t":{"snapshot-id":1,"type":"tag","max-ref-age-ms":9}},
         "snapshots":[{{{Snap(1, null, 1000)}}},{{{Snap(2, 1, 2000)}}},{{{Snap(3, 2, 3000)}}},{{{Snap(4, 2, 4000)}}},{{{Snap(5, 3, 5000)}}}],
         "snapshot-log":[{"timestamp-ms":1000,"snapshot-id":1},{"timestamp-ms":2000,"snapshot-id":2},{"timestamp-ms":3000,"snapshot-id":3}],
         "metadata-log":[]}
        """);

    private static readonly TableMetadata M = MetadataParser.Parse(Base);

    private static TableChange? Apply(TableMetadata m, params TableEdit[] edits) => TableEditor.Apply(m, edits, "at /t");

    private static TableChange? Apply(params TableEdit[] edits) => Apply(M, edits);

    private static string Refused(params TableEdit[] edits) => Refused(M, edits);

    private static string Refused(TableMetadata m, params TableEdit[] edits)
    {
        string message = Assert.Throws<IcebergException>(() => Apply(m, edits)).Message;
        Assert.StartsWith("The table at /t was not changed: ", message);
        return message;
    }

    /// <summary>The metadata file a change committed on <see cref="Base"/> at 9000 ms makes, and its metadata.</summary>
    private static (string Json, TableMetadata Metadata) Commit(TableChange change, byte[]? on = null)
    {
        using NativeBufferWriter json = MetadataJson.Commit(on ?? Base, new MetadataCommit(change, "/t/metadata/v1.metadata.json", 5000, 9000), 100);
        return (Encoding.UTF8.GetString(json.WrittenSpan), MetadataParser.Parse(json.WrittenSpan));
    }

    private static string RefJson(string metadata, string name)
    {
        using JsonDocument d = JsonDocument.Parse(metadata);
        return d.RootElement.GetProperty("refs").GetProperty(name).GetRawText();
    }

    private static string Json(Action<Utf8JsonWriter> write)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream)) write(w);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    private static string Updates(TableChange change, TableMetadata m) => Json(w =>
    {
        w.WriteStartArray();
        RestUpdates.Write(w, change.Updates, m);
        w.WriteEndArray();
    });

    private static string Requirements(TableChange change) => Json(w =>
    {
        w.WriteStartArray();
        foreach (TableRequirement r in change.Requirements) RestUpdates.Requirement(w, r);
        w.WriteEndArray();
    });

    private static readonly RefRetention None = new();

    /// <summary>Every ref of <see cref="Base"/> as seen (sorted), then those a change makes.</summary>
    private static readonly RefRequirement[] Seen = [new("ahead", 5), new("dev", 4), new("main", 3), new("t", 1)];

    private static List<SnapshotLogEntry> Log(params (long Ms, long Id)[] added) => [new(1000, 1), new(2000, 2), new(3000, 3), .. added.Select(static a => new SnapshotLogEntry(a.Ms, a.Id))];

    [Fact]
    public void Branches_and_tags_are_made_as_Java_writes_them_and_main_stays()
    {
        TableChange change = Apply(new TableEdit.CreateBranch("b", null, None),
            new TableEdit.CreateBranch("b2", 1, new RefRetention(2, 259_200_000, 604_800_000)),
            new TableEdit.CreateTag("t2", null, 2_592_000_000))!;

        Assert.Equal([new RefRequirement("ahead", 5), new RefRequirement("dev", 4), new RefRequirement("main", 3), new RefRequirement("t", 1),
            new RefRequirement("b", null), new RefRequirement("b2", null), new RefRequirement("t2", null)], change.Requirements);
        var (json, m) = Commit(change);
        Assert.Equal("""{"snapshot-id":3,"type":"branch"}""", RefJson(json, "b"));
        Assert.Equal("""{"snapshot-id":1,"type":"branch","min-snapshots-to-keep":2,"max-snapshot-age-ms":259200000,"max-ref-age-ms":604800000}""", RefJson(json, "b2"));
        Assert.Equal("""{"snapshot-id":3,"type":"tag","max-ref-age-ms":2592000000}""", RefJson(json, "t2"));
        // The refs it did not touch as they were, main's snapshot and the snapshot log too.
        Assert.Equal("""{"snapshot-id":4,"type":"branch","min-snapshots-to-keep":2}""", RefJson(json, "dev"));
        Assert.Equal((3L, 5L, 5), (m.CurrentSnapshotId!.Value, m.LastSequenceNumber, m.Snapshots.Count));
        Assert.Equal(Log(), m.SnapshotLog);
        Assert.Equal(["main", "dev", "ahead", "t", "b", "b2", "t2"], m.Refs.Keys);
    }

    [Fact]
    public void A_ref_is_made_only_under_a_free_name_and_at_a_snapshot_the_table_keeps()
    {
        // Branches and tags share their names (Java: "Ref b1 already exists"); names compare with regard to case.
        Assert.Contains("it has a tag 't' already", Refused(new TableEdit.CreateBranch("t", null, None)));
        Assert.Contains("it has a branch 'dev' already", Refused(new TableEdit.CreateTag("dev", null, null)));
        Assert.Contains("it has a branch 'main' already", Refused(new TableEdit.CreateTag("main", null, null)));
        Assert.Equal(new SnapshotRef("DEV", 3, false, null, null, null), Assert.Single(Apply(new TableEdit.CreateBranch("DEV", null, None))!.Updates.OfType<TableUpdate.SetRef>()).Ref);
        Assert.Null(Apply(new TableEdit.CreateBranch("dev", 1, None, IfNotExists: true), new TableEdit.CreateTag("t", 2, null, IfNotExists: true)));
        Assert.Contains("it keeps no snapshot 12345", Refused(new TableEdit.CreateBranch("x", 12345, None)));
        Assert.Contains("it keeps no snapshot 12345", Refused(new TableEdit.CreateTag("x", 12345, null)));
        // Java's SnapshotRef.Builder: a tag keeps no snapshots of its own; every retention is more than 0.
        Assert.Contains("'t' is a tag", Refused(new TableEdit.SetRetention("t", new RefRetention(MinSnapshotsToKeep: 2))));
        Assert.Contains("'t' is a tag", Refused(new TableEdit.SetRetention("t", new RefRetention(MaxSnapshotAgeMs: 2))));
        Assert.Contains("minSnapshotsToKeep of 'x' is 0", Refused(new TableEdit.CreateBranch("x", null, new RefRetention(MinSnapshotsToKeep: 0))));
        Assert.Contains("maxSnapshotAge of 'x' is -1 ms", Refused(new TableEdit.CreateBranch("x", null, new RefRetention(MaxSnapshotAgeMs: -1))));
        Assert.Contains("maxRefAge of 'x' is 0 ms", Refused(new TableEdit.CreateTag("x", null, 0)));
    }

    [Fact]
    public void A_branch_on_a_table_without_a_snapshot_gets_an_empty_one_and_main_stays_unset()
    {
        using NativeBufferWriter created = MetadataJson.Create(new NewTableMetadata("u", "/t", new IcebergSchema(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []),
            1, new PartitionSpec(0, []), new SortOrder(0, []), new Dictionary<string, string>(), 1));
        byte[] empty = created.WrittenSpan.ToArray();
        TableMetadata m = MetadataParser.Parse(empty);
        TableEdit[] edits = [new TableEdit.CreateBranch("b", null, None)];
        Assert.True(TableEditor.NeedsEmptySnapshot(m, edits));
        Assert.False(TableEditor.NeedsEmptySnapshot(M, edits));
        Assert.False(TableEditor.NeedsEmptySnapshot(m, [new TableEdit.CreateBranch("b", 1, None)]));
        Assert.True(TableEditor.NeedsEmptySnapshot(m, [new TableEdit.ReplaceBranch("b", null, None, OrCreate: true)]));
        // Java's empty fast append: no parent, sequence 1, nothing added, every total 0.
        var snapshot = new Snapshot(77, null, 1, 50, "/t/metadata/snap-77-1-x.avro", null, SnapshotSummary.Of(null, new SnapshotChange(), [], [], 0, 0, 0), 0, null, null);
        Assert.Equal(
            ["changed-partition-count=0", "manifests-created=0", "manifests-kept=0", "manifests-replaced=0", "operation=append", "total-data-files=0",
             "total-delete-files=0", "total-equality-deletes=0", "total-files-size=0", "total-position-deletes=0", "total-records=0"],
            snapshot.Summary.Select(static p => $"{p.Key}={p.Value}").Order(StringComparer.Ordinal));

        TableChange change = TableEditor.Apply(m, edits, "at /t", snapshot)!;
        Assert.Equal([new TableUpdate.AddSnapshot(snapshot), new TableUpdate.SetRef(new SnapshotRef("b", 77, false, null, null, null))], change.Updates);
        Assert.Equal([new RefRequirement("b", null)], change.Requirements);
        var (json, after) = Commit(change, empty);
        Assert.Null(after.CurrentSnapshotId);
        Assert.Equal(["b"], after.Refs.Keys);
        Assert.Empty(after.SnapshotLog);
        Assert.Equal((1L, 77L), (after.LastSequenceNumber, Assert.Single(after.Snapshots).SnapshotId));
        using (JsonDocument d = JsonDocument.Parse(json)) Assert.Equal(-1, d.RootElement.GetProperty("current-snapshot-id").GetInt64());
        // Not used: not added (the branch is there already, or made at a snapshot given).
        Assert.Null(TableEditor.Apply(after, [new TableEdit.CreateBranch("b", null, None, IfNotExists: true)], "at /t", snapshot with { SnapshotId = 78 }));
        // A tag needs a snapshot (Java: "main has no snapshot").
        Assert.Contains("it has no current snapshot for the tag 'v' to name", Refused(after, new TableEdit.CreateTag("v", null, null)));
        Assert.Equal([new TableUpdate.SetRef(new SnapshotRef("v", 77, true, null, null, null))], Apply(after, new TableEdit.CreateTag("v", 77, null))!.Updates);
    }

    [Fact]
    public void Main_implied_by_a_writer_that_left_refs_out_stays_when_other_refs_change()
    {
        // An older writer's metadata: a current snapshot, no refs member (the parser implies main); a tag made, then main dropped
        // from the refs by no one: main is written with it.
        string text = Encoding.UTF8.GetString(Base);
        int refs = text.IndexOf("\"refs\"", StringComparison.Ordinal), snapshots = text.IndexOf("\"snapshots\"", StringComparison.Ordinal);
        byte[] old = Encoding.UTF8.GetBytes(text[..refs] + text[snapshots..]);
        TableMetadata m = MetadataParser.Parse(old);
        Assert.Equal(["main"], m.Refs.Keys);
        var (json, after) = Commit(Apply(m, new TableEdit.CreateTag("v1", 1, null))!, old);
        Assert.Equal("""{"snapshot-id":3,"type":"branch"}""", RefJson(json, "main"));
        Assert.Equal(["main", "v1"], after.Refs.Keys);
        Assert.Equal(Log(), after.SnapshotLog); // main not set: no entry
        // Set by the change: as set.
        (json, _) = Commit(Apply(m, new TableEdit.RollbackTo(2))!, old);
        Assert.Equal("""{"snapshot-id":2,"type":"branch"}""", RefJson(json, "main"));
    }

    [Fact]
    public void Javas_metadata_of_a_branch_on_a_table_without_a_snapshot_reads_as_no_current_snapshot()
    {
        // As Spark 4.1 + Iceberg 1.12 wrote it (probe 2026-12-02): current-snapshot-id -1, the branch alone in refs.
        TableMetadata m = MetadataParser.Parse("""
            {"format-version":2,"table-uuid":"u","location":"/t","last-sequence-number":1,"last-updated-ms":2,"last-column-id":1,"current-schema-id":0,
             "schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],"default-spec-id":0,
             "partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,"current-snapshot-id":-1,
             "refs":{"empty_b":{"snapshot-id":7,"type":"branch"}},
             "snapshots":[{"sequence-number":1,"snapshot-id":7,"timestamp-ms":1,"summary":{"operation":"append","total-records":"0"},"manifest-list":"/t/m.avro","schema-id":0}],
             "snapshot-log":[]}
            """u8);
        Assert.Null(m.CurrentSnapshotId);
        Assert.Equal(["empty_b"], m.Refs.Keys);
    }

    [Fact]
    public void Replacing_moves_a_ref_and_keeps_the_retention_not_given()
    {
        var (json, _) = Commit(Apply(new TableEdit.ReplaceBranch("dev", 1, None), new TableEdit.ReplaceTag("t", null, null))!);
        Assert.Equal("""{"snapshot-id":1,"type":"branch","min-snapshots-to-keep":2}""", RefJson(json, "dev"));
        Assert.Equal("""{"snapshot-id":3,"type":"tag","max-ref-age-ms":9}""", RefJson(json, "t"));
        (json, _) = Commit(Apply(new TableEdit.ReplaceBranch("dev", null, new RefRetention(MaxRefAgeMs: 86_400_000)), new TableEdit.ReplaceTag("t", 2, 5))!);
        Assert.Equal("""{"snapshot-id":3,"type":"branch","min-snapshots-to-keep":2,"max-ref-age-ms":86400000}""", RefJson(json, "dev"));
        Assert.Equal("""{"snapshot-id":2,"type":"tag","max-ref-age-ms":5}""", RefJson(json, "t"));

        Assert.Contains("it has no branch 'nope' (CreateBranch makes one)", Refused(new TableEdit.ReplaceBranch("nope", 1, None)));
        Assert.Contains("it has no tag 'nope'", Refused(new TableEdit.ReplaceTag("nope", 1, null)));
        Assert.Contains("'t' is a tag, not a branch", Refused(new TableEdit.ReplaceBranch("t", 1, None)));
        Assert.Contains("'dev' is a branch, not a tag", Refused(new TableEdit.ReplaceTag("dev", 1, null)));
        Assert.Equal([new TableUpdate.SetRef(new SnapshotRef("nope", 1, false, 3, null, null)), new TableUpdate.SetRef(new SnapshotRef("v", 3, true, null, null, null))],
            Apply(new TableEdit.ReplaceBranch("nope", 1, new RefRetention(3), OrCreate: true), new TableEdit.ReplaceTag("v", null, null, OrCreate: true))!.Updates);
        // Pointing a ref at its own snapshot changes nothing: no commit.
        Assert.Null(Apply(new TableEdit.ReplaceBranch("dev", 4, None)));
    }

    [Fact]
    public void Main_moved_makes_its_snapshot_current_with_an_entry_of_the_snapshot_log_at_the_commits_time()
    {
        // REPLACE BRANCH main: any snapshot (Spark allows it).
        var (_, m) = Commit(Apply(new TableEdit.ReplaceBranch("main", 4, None))!);
        Assert.Equal(4L, m.CurrentSnapshotId);
        Assert.Equal(Log((9000, 4)), m.SnapshotLog);
        // A retention of main alone: main set again, so Java logs it again (the same snapshot).
        (_, m) = Commit(Apply(new TableEdit.SetRetention("main", new RefRetention(MinSnapshotsToKeep: 3)))!);
        Assert.Equal((3L, new SnapshotRef("main", 3, false, 3, null, null)), (m.CurrentSnapshotId!.Value, m.Refs["main"]));
        Assert.Equal(Log((9000, 3)), m.SnapshotLog);
        // Another branch moved: neither.
        (_, m) = Commit(Apply(new TableEdit.ReplaceBranch("dev", 5, None))!);
        Assert.Equal(3L, m.CurrentSnapshotId);
        Assert.Equal(Log(), m.SnapshotLog);
    }

    [Fact]
    public void Dropping_removes_the_ref_of_its_kind_and_never_main()
    {
        TableChange change = Apply(new TableEdit.DropBranch("dev"), new TableEdit.DropTag("t"))!;
        Assert.Equal([new TableUpdate.RemoveRef("dev"), new TableUpdate.RemoveRef("t")], change.Updates);
        Assert.Equal(Seen, change.Requirements);
        var (json, m) = Commit(change);
        Assert.Equal(["main", "ahead"], m.Refs.Keys);
        Assert.Equal(5, m.Snapshots.Count); // the snapshots stay until expiry
        Assert.DoesNotContain("\"dev\"", json);

        Assert.Contains("the main branch is never dropped", Refused(new TableEdit.DropBranch("main")));
        Assert.Contains("'t' is a tag, not a branch", Refused(new TableEdit.DropBranch("t")));
        Assert.Contains("'dev' is a branch, not a tag", Refused(new TableEdit.DropTag("dev")));
        Assert.Contains("it has no branch 'nope' to drop", Refused(new TableEdit.DropBranch("nope")));
        Assert.Contains("it has no tag 'nope' to drop", Refused(new TableEdit.DropTag("nope")));
        Assert.Null(Apply(new TableEdit.DropBranch("nope", IfExists: true), new TableEdit.DropTag("nope", IfExists: true)));
        Assert.Throws<ArgumentException>(() => MetadataJson.Commit(Base, new MetadataCommit(new TableChange([new TableUpdate.RemoveRef("main")], []), null, 1, 2), 100));
    }

    [Fact]
    public void Renaming_a_branch_keeps_its_snapshot_and_retention()
    {
        TableChange change = Apply(new TableEdit.RenameBranch("dev", "dev2"))!;
        Assert.Equal([new TableUpdate.RemoveRef("dev"), new TableUpdate.SetRef(new SnapshotRef("dev2", 4, false, 2, null, null))], change.Updates);
        Assert.Equal([.. Seen, new RefRequirement("dev2", null)], change.Requirements);
        var (json, _) = Commit(change);
        Assert.Equal("""{"snapshot-id":4,"type":"branch","min-snapshots-to-keep":2}""", RefJson(json, "dev2"));

        Assert.Contains("the main branch is never renamed", Refused(new TableEdit.RenameBranch("main", "m2")));
        Assert.Contains("it has a tag 't' already", Refused(new TableEdit.RenameBranch("dev", "t")));
        Assert.Contains("'t' is a tag, not a branch", Refused(new TableEdit.RenameBranch("t", "t2")));
        Assert.Contains("it has no branch 'nope' to rename", Refused(new TableEdit.RenameBranch("nope", "x")));
    }

    [Fact]
    public void Edits_of_refs_apply_in_turn_and_commit_only_what_they_change()
    {
        // Made, renamed and given a retention: one ref set.
        Assert.Equal([new TableUpdate.SetRef(new SnapshotRef("y", 3, false, 3, null, null))],
            Apply(new TableEdit.CreateBranch("x", null, None), new TableEdit.RenameBranch("x", "y"), new TableEdit.SetRetention("y", new RefRetention(3)))!.Updates);
        // Made and dropped (Java's createBranch + removeBranch): nothing.
        Assert.Null(Apply(new TableEdit.CreateBranch("q", null, None), new TableEdit.DropBranch("q")));
        // Dropped and made again elsewhere: set (its old retention gone).
        Assert.Equal([new TableUpdate.SetRef(new SnapshotRef("dev", 1, false, null, null, null))],
            Apply(new TableEdit.DropBranch("dev"), new TableEdit.CreateBranch("dev", 1, None))!.Updates);
        // With a schema change in the same commit: both, each with its requirements.
        TableChange mixed = Apply(new TableEdit.AddColumn("c", IcebergPrimitive.String), new TableEdit.CreateTag("v1", null, null))!;
        Assert.Equal(["AddSchema", "SetCurrentSchema", "SetRef"], mixed.Updates.Select(static u => u.GetType().Name));
        Assert.Equal([new CurrentSchemaRequirement(0), new LastColumnIdRequirement(1), .. Seen, new RefRequirement("v1", null)], mixed.Requirements);
    }

    [Fact]
    public void A_branch_fast_forwards_only_to_a_descendant_of_its_snapshot()
    {
        var (_, m) = Commit(Apply(new TableEdit.FastForward("main", "ahead"))!);
        Assert.Equal(5L, m.CurrentSnapshotId);
        Assert.Equal(Log((9000, 5)), m.SnapshotLog);
        // From an ancestor two back; a missing branch made at the ref's snapshot (Spark's fast_forward('newbr', 'main')).
        Assert.Equal([new TableUpdate.SetRef(new SnapshotRef("old", 3, false, null, null, null))],
            Apply(new TableEdit.CreateBranch("old", 1, None), new TableEdit.FastForward("old", "main"))!.Updates);
        Assert.Equal([new TableUpdate.SetRef(new SnapshotRef("newbr", 3, false, null, null, null))], Apply(new TableEdit.FastForward("newbr", "main"))!.Updates);
        // To a tag; the retention kept.
        Assert.Equal([new TableUpdate.SetRef(new SnapshotRef("b", 1, false, 4, null, null))],
            Apply(new TableEdit.CreateBranch("b", 1, new RefRetention(4)), new TableEdit.FastForward("b", "t"))!.Updates);
        Assert.Null(Apply(new TableEdit.FastForward("main", "main")));

        Assert.Contains("'main' is not an ancestor of 'dev'", Refused(new TableEdit.FastForward("main", "dev")));
        Assert.Contains("'dev' is not an ancestor of 'main'", Refused(new TableEdit.FastForward("dev", "main")));
        Assert.Contains("it has no branch or tag 'nope' to fast-forward 'dev' to", Refused(new TableEdit.FastForward("dev", "nope")));
        Assert.Contains("'t' is a tag, not a branch", Refused(new TableEdit.FastForward("t", "dev")));
    }

    [Fact]
    public void Rollbacks_go_to_an_ancestor_of_the_current_snapshot()
    {
        var (_, m) = Commit(Apply(new TableEdit.RollbackTo(1))!);
        Assert.Equal(1L, m.CurrentSnapshotId);
        Assert.Equal(Log((9000, 1)), m.SnapshotLog);
        Assert.Null(Apply(new TableEdit.RollbackTo(3))); // the current one: nothing changes
        Assert.Contains("snapshot 4 is not an ancestor of the current snapshot", Refused(new TableEdit.RollbackTo(4)));
        Assert.Contains("it keeps no snapshot 12345", Refused(new TableEdit.RollbackTo(12345)));

        // Java's findLatestAncestorOlderThan: the newest ancestor (the current one too) made strictly before the time.
        Assert.Equal(2, Main(Apply(new TableEdit.RollbackToTime(2500))!));
        Assert.Equal(1, Main(Apply(new TableEdit.RollbackToTime(2000))!));
        Assert.Null(Apply(new TableEdit.RollbackToTime(3001)));
        Assert.Contains("no ancestor of the current snapshot was made before 1970-01-01T00:00:01.0000000+00:00", Refused(new TableEdit.RollbackToTime(1000)));
        // Snapshot 4 (4000 ms) is not an ancestor: never chosen.
        Assert.Null(Apply(new TableEdit.RollbackToTime(4500)));

        static long Main(TableChange change) => change.Updates.OfType<TableUpdate.SetRef>().Single(static s => s.Ref.Name == "main").Ref.SnapshotId;
    }

    [Fact]
    public void Any_snapshot_or_a_refs_snapshot_is_made_current()
    {
        var (_, m) = Commit(Apply(new TableEdit.SetCurrentSnapshot(4, null))!);
        Assert.Equal(4L, m.CurrentSnapshotId);
        Assert.Equal(Log((9000, 4)), m.SnapshotLog);
        Assert.Equal(new SnapshotRef("main", 1, false, null, null, null), Assert.Single(Apply(new TableEdit.SetCurrentSnapshot(null, "t"))!.Updates.OfType<TableUpdate.SetRef>()).Ref);
        Assert.Null(Apply(new TableEdit.SetCurrentSnapshot(3, null)));
        Assert.Contains("it has no branch or tag 'nope'", Refused(new TableEdit.SetCurrentSnapshot(null, "nope")));
        Assert.Contains("it keeps no snapshot 12345", Refused(new TableEdit.SetCurrentSnapshot(12345, null)));
    }

    [Fact]
    public void A_REST_commit_of_refs_sends_what_Java_sends()
    {
        TableChange change = Apply(new TableEdit.RenameBranch("dev", "dev2"), new TableEdit.CreateTag("v", 1, 2_592_000_000), new TableEdit.DropTag("t"))!;
        // Java's bodies (probe 2026-12-02): removals first, a ref with the retention it has.
        Assert.Equal("""
            [{"action":"remove-snapshot-ref","ref-name":"dev"},{"action":"remove-snapshot-ref","ref-name":"t"},{"action":"set-snapshot-ref","ref-name":"dev2","snapshot-id":4,"type":"branch","min-snapshots-to-keep":2},{"action":"set-snapshot-ref","ref-name":"v","snapshot-id":1,"type":"tag","max-ref-age-ms":2592000000}]
            """, Updates(change, M));
        // Every ref as seen (Java asserts only the refs it sets; decision D4): a concurrent change of any ref is a 409.
        Assert.Equal("""
            [{"type":"assert-ref-snapshot-id","ref":"ahead","snapshot-id":5},{"type":"assert-ref-snapshot-id","ref":"dev","snapshot-id":4},{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":3},{"type":"assert-ref-snapshot-id","ref":"t","snapshot-id":1},{"type":"assert-ref-snapshot-id","ref":"dev2","snapshot-id":null},{"type":"assert-ref-snapshot-id","ref":"v","snapshot-id":null}]
            """, Requirements(change));
    }

    [Fact]
    public void A_snapshot_written_to_main_keeps_mains_retention_in_the_file_and_over_REST()
    {
        byte[] retained = Encoding.UTF8.GetBytes(Encoding.UTF8.GetString(Base).Replace("""{"snapshot-id":3,"type":"branch"}""", """{"snapshot-id":3,"type":"branch","min-snapshots-to-keep":3}"""));
        TableMetadata m = MetadataParser.Parse(retained);
        var snapshot = new Snapshot(6, 3, 6, 9000, "/t/metadata/snap-6.avro", null, new Dictionary<string, string> { ["operation"] = "append" }, 0, null, null);
        TableChange change = TableChange.Snapshot(snapshot, m);
        // Every ref as seen (decision D4; Java asserts the branch alone): a concurrent commit to another branch, which moves
        // the table's last sequence number past this snapshot's, is a lost race (409) to make again.
        Assert.Equal([new RefRequirement("ahead", 5), new RefRequirement("dev", 4), new RefRequirement("main", 3), new RefRequirement("t", 1)], change.Requirements);
        // Java re-sends main's retention with the snapshot (probe: "min-snapshots-to-keep":3); a catalog sets the ref as sent.
        Assert.EndsWith("""{"action":"set-snapshot-ref","ref-name":"main","snapshot-id":6,"type":"branch","min-snapshots-to-keep":3}]""", Updates(change, m));
        var (json, after) = Commit(change, retained);
        Assert.Equal("""{"snapshot-id":6,"type":"branch","min-snapshots-to-keep":3}""", RefJson(json, "main"));
        Assert.Equal((6L, 6L), (after.CurrentSnapshotId!.Value, after.LastSequenceNumber));
        Assert.Equal(Log((9000, 6)), after.SnapshotLog);
    }
}
