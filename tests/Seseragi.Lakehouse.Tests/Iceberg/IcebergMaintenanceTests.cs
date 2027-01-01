using System.Net;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Table maintenance in the kernel: which snapshots and refs an expiry removes (the rules of Java's library, as Spark
/// 4.1 + Iceberg 1.12 showed them), the metadata a removal writes (logs, statistics, refs), the REST commit it sends,
/// which files are orphans, and what a failed deletion tells.
/// </summary>
public sealed class IcebergMaintenanceTests
{
    private const long Now = 100_000;

    private static readonly IcebergSchema Schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);

    private static Snapshot At(long id, long? parent, long timestamp) =>
        new(id, parent, id, timestamp, $"/t/metadata/snap-{id}.avro", null, new Dictionary<string, string> { ["operation"] = "append" }, 0, null, null);

    private static SnapshotRef Branch(string name, long id, int? min = null, long? maxAge = null, long? maxRefAge = null) => new(name, id, false, min, maxAge, maxRefAge);

    private static SnapshotRef Tag(string name, long id, long? maxRefAge = null) => new(name, id, true, null, null, maxRefAge);

    private static TableMetadata Table(Snapshot[] snapshots, SnapshotRef[] refs, Dictionary<string, string>? properties = null) => new()
    {
        FormatVersion = 2, Location = "/t", LastUpdatedMs = 1, LastColumnId = 1, Schemas = [Schema], CurrentSchemaId = 0,
        Specs = [new PartitionSpec(0, [])], DefaultSpecId = 0, Snapshots = snapshots,
        CurrentSnapshotId = refs.FirstOrDefault(r => r.Name == "main")?.SnapshotId,
        Refs = refs.ToDictionary(static r => r.Name), Properties = properties ?? [],
    };

    /// <summary>main: 1 ← 2 ← 3 ← 4 ← 5, one every 10 s up to 50 s.</summary>
    private static Snapshot[] Line => [At(1, null, 10_000), At(2, 1, 20_000), At(3, 2, 30_000), At(4, 3, 40_000), At(5, 4, 50_000)];

    private static long[] Removed(TableMetadata m, TimeSpan? olderThan, int? retainLast) =>
        [.. ExpireSnapshots.Plan(m, Now, olderThan, retainLast).Snapshots.Order()];

    [Fact]
    public void A_branch_keeps_its_newest_snapshots_and_those_younger_than_the_cutoff()
    {
        TableMetadata m = Table(Line, [Branch("main", 5)]);
        Assert.Equal([1, 2, 3, 4], Removed(m, TimeSpan.Zero, 1));
        Assert.Equal([1, 2], Removed(m, TimeSpan.Zero, 3));
        Assert.Equal([1, 2], Removed(m, TimeSpan.FromSeconds(70), 1)); // cutoff 30 s: 3 is not older
        Assert.Equal([], Removed(m, TimeSpan.FromSeconds(95), 1));
        // A gap in the ancestry: older than the first snapshot kept past the minimum, all go.
        Assert.Equal([1, 2, 3], Removed(Table([At(1, null, 10_000), At(2, 1, 60_000), At(3, 2, 20_000), At(4, 3, 70_000), At(5, 4, 80_000)], [Branch("main", 5)]),
            TimeSpan.FromSeconds(50), 1));
    }

    [Fact]
    public void Parents_that_form_a_circle_end_a_branchs_ancestors()
    {
        TableMetadata m = Table([At(1, 2, 10_000), At(2, 1, 20_000)], [Branch("main", 2)]);
        Assert.Equal([2, 1], m.Ancestors(m.CurrentSnapshot).Select(static s => s.SnapshotId));
        Assert.Equal([1], Removed(m, TimeSpan.Zero, 1));
    }

    [Fact]
    public void A_branchs_own_retention_wins_over_the_call_and_the_table()
    {
        TableMetadata ownMinimum = Table(Line, [Branch("main", 5, min: 2)]);
        Assert.Equal([1, 2, 3], Removed(ownMinimum, TimeSpan.Zero, 4)); // main keeps 2, though 4 were asked for
        TableMetadata ownAge = Table(Line, [Branch("main", 5, maxAge: 65_000)]); // cutoff 35 s
        Assert.Equal([1, 2, 3], Removed(ownAge, TimeSpan.Zero, 1));
        TableMetadata properties = Table(Line, [Branch("main", 5)],
            new() { ["history.expire.max-snapshot-age-ms"] = "75000", ["history.expire.min-snapshots-to-keep"] = "1" }); // cutoff 25 s
        Assert.Equal([1, 2], Removed(properties, null, null));
        Assert.Equal([1, 2, 3, 4], Removed(properties, TimeSpan.Zero, null)); // the call's age over the table's
        Assert.Equal([1, 2, 3], Removed(Table(Line, [Branch("main", 5)], new() { ["history.expire.min-snapshots-to-keep"] = "2" }), TimeSpan.Zero, null));
        // Five days by default: nothing here is that old.
        Assert.Equal([], Removed(Table(Line, [Branch("main", 5)]), null, null));
    }

    [Fact]
    public void Tags_keep_their_snapshots_and_refs_past_their_age_go_but_main()
    {
        Snapshot[] snapshots = [.. Line, At(6, 3, 55_000), At(7, 6, 60_000)]; // branch b: 6, 7 off 3
        TableMetadata m = Table(snapshots, [Branch("main", 5), Tag("t", 2), Branch("b", 7, min: 2), Tag("old", 1, maxRefAge: 50_000)]);
        ExpiryPlan plan = ExpireSnapshots.Plan(m, Now, TimeSpan.Zero, 1);
        Assert.Equal(["old"], plan.Refs);
        Assert.Equal([1, 3, 4], plan.Snapshots.Order());
        // The table's max-ref-age-ms takes every ref but main (and a ref's own age wins over it).
        TableMetadata aged = Table(snapshots, [Branch("main", 1), Tag("t", 2), Branch("b", 7), Tag("own", 2, maxRefAge: 90_000)],
            new() { ["history.expire.max-ref-age-ms"] = "35000" });
        ExpiryPlan agedPlan = ExpireSnapshots.Plan(aged, Now, TimeSpan.Zero, 1);
        Assert.Equal(["t", "b"], agedPlan.Refs);
        Assert.Equal([3, 4, 5, 6, 7], agedPlan.Snapshots.Order());
        // A ref to a snapshot the table no longer has goes.
        Assert.Equal(["lost"], ExpireSnapshots.Plan(Table(Line, [Branch("main", 5), Tag("lost", 99)]), Now, TimeSpan.Zero, 1).Refs);
    }

    [Fact]
    public void Snapshots_no_ref_reaches_go_once_older_than_the_cutoff()
    {
        Snapshot[] snapshots = [At(1, null, 10_000), At(2, 1, 20_000), At(3, 1, 30_000), At(4, 1, 95_000), At(5, 1, 99_000)]; // main at 5; 2, 3, 4 off 1
        TableMetadata m = Table(snapshots, [Branch("main", 5)]);
        Assert.Equal([1, 2, 3, 4], Removed(m, TimeSpan.Zero, 1));
        Assert.Equal([1, 2, 3], Removed(m, TimeSpan.FromSeconds(10), 1)); // 4 is younger than 90 s
        Assert.Equal([2, 3], Removed(m, TimeSpan.FromSeconds(10), 2));
    }

    [Fact]
    public void Arguments_out_of_range_are_refused()
    {
        TableMetadata m = Table(Line, [Branch("main", 5)]);
        Assert.Contains("at least its newest snapshot", Assert.Throws<ArgumentOutOfRangeException>(() => ExpireSnapshots.Plan(m, Now, null, 0)).Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => ExpireSnapshots.Plan(m, Now, TimeSpan.FromSeconds(-1), null));
        Assert.Contains("24 hours", Assert.Throws<ArgumentOutOfRangeException>(() => OrphanFiles.Checked(TimeSpan.FromHours(23))).Message);
        Assert.Equal(TimeSpan.FromDays(3), OrphanFiles.Checked(null));
        Assert.Equal(TimeSpan.FromHours(24), OrphanFiles.Checked(TimeSpan.FromHours(24)));
        // Java's Boolean.parseBoolean: only "true" in any case enables it; anything else (untrimmed) disables it.
        foreach (string off in (string[])["FALSE", "0", "no", " true", ""])
        {
            var noGc = Table(Line, [Branch("main", 5)], new() { ["gc.enabled"] = off });
            Assert.Contains($"gc.enabled is '{off}', which is not true", Assert.Throws<IcebergException>(() => ExpireSnapshots.RefuseWithoutGc(noGc, "at /t", "Snapshots of")).Message);
        }
        ExpireSnapshots.RefuseWithoutGc(Table(Line, [Branch("main", 5)], new() { ["gc.enabled"] = "True" }), "at /t", "Snapshots of");
        ExpireSnapshots.RefuseWithoutGc(m, "at /t", "Snapshots of"); // not set: true
    }

    /// <summary>A metadata file with five snapshots (main at 5, tag t at 2, branch b at 4), its logs, statistics of 2 and 5, and members this kernel does not model.</summary>
    private static ReadOnlySpan<byte> Original => """
        {"format-version": 2, "table-uuid": "u", "location": "/t", "last-sequence-number": 5, "last-updated-ms": 50000, "last-column-id": 1,
         "current-schema-id": 0, "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]}],
         "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999, "default-sort-order-id": 0,
         "sort-orders": [{"order-id": 0, "fields": []}], "properties": {"k": "v"}, "current-snapshot-id": 5,
         "refs": {"main": {"snapshot-id": 5, "type": "branch", "min-snapshots-to-keep": 2}, "t": {"snapshot-id": 2, "type": "tag"}, "b": {"snapshot-id": 4, "type": "branch"}},
         "snapshots": [
           {"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 10000, "summary": {"operation": "append"}, "manifest-list": "/t/metadata/snap-1.avro", "schema-id": 0},
           {"snapshot-id": 2, "parent-snapshot-id": 1, "sequence-number": 2, "timestamp-ms": 20000, "summary": {"operation": "append"}, "manifest-list": "/t/metadata/snap-2.avro", "schema-id": 0},
           {"snapshot-id": 3, "parent-snapshot-id": 2, "sequence-number": 3, "timestamp-ms": 30000, "summary": {"operation": "append"}, "manifest-list": "/t/metadata/snap-3.avro", "schema-id": 0},
           {"snapshot-id": 4, "parent-snapshot-id": 3, "sequence-number": 4, "timestamp-ms": 40000, "summary": {"operation": "append"}, "manifest-list": "/t/metadata/snap-4.avro", "schema-id": 0},
           {"snapshot-id": 5, "parent-snapshot-id": 3, "sequence-number": 5, "timestamp-ms": 50000, "summary": {"operation": "append"}, "manifest-list": "/t/metadata/snap-5.avro", "schema-id": 0}],
         "statistics": [{"snapshot-id": 2, "statistics-path": "/t/metadata/2.stats", "file-size-in-bytes": 9, "file-footer-size-in-bytes": 1, "blob-metadata": []},
                        {"snapshot-id": 5, "statistics-path": "/t/metadata/5.stats", "file-size-in-bytes": 9, "file-footer-size-in-bytes": 1, "blob-metadata": []}],
         "partition-statistics": [{"snapshot-id": 3, "statistics-path": "/t/metadata/p3.parquet", "file-size-in-bytes": 9}],
         "snapshot-log": [{"timestamp-ms": 10000, "snapshot-id": 1}, {"timestamp-ms": 20000, "snapshot-id": 2}, {"timestamp-ms": 30000, "snapshot-id": 3},
                          {"timestamp-ms": 50000, "snapshot-id": 5}],
         "metadata-log": [{"timestamp-ms": 1, "metadata-file": "/t/metadata/v1.metadata.json"}],
         "encryption-keys": [{"key-id": "k1"}]}
        """u8;

    [Fact]
    public void A_removal_writes_the_snapshots_refs_logs_and_statistics_without_what_it_removes()
    {
        byte[] original = [.. Original];
        var change = new TableChange([new TableUpdate.RemoveRef("b"), new TableUpdate.RemoveSnapshots((HashSet<long>)[1, 3, 4])], []);
        using NativeBufferWriter written = MetadataJson.Commit(original, new MetadataCommit(change, "/t/metadata/v2.metadata.json", 50_000, 60_000), 100);
        TableMetadata after = MetadataParser.Parse(written.WrittenSpan);

        Assert.Equal([2L, 5L], after.Snapshots.Select(static s => s.SnapshotId));
        Assert.Equal(["main", "t"], after.Refs.Keys.Order(StringComparer.Ordinal));
        Assert.Equal(2, after.Refs["main"].MinSnapshotsToKeep);
        // The log keeps the entries after the last removed one (2 goes too, though kept).
        Assert.Equal([5L], after.SnapshotLog.Select(static e => e.SnapshotId));
        Assert.Equal([new StatisticsFile(2, "/t/metadata/2.stats", false), new StatisticsFile(5, "/t/metadata/5.stats", false)], after.Statistics);
        Assert.Equal((5L, 5L, 60_000L), (after.CurrentSnapshotId!.Value, after.LastSequenceNumber, after.LastUpdatedMs));
        Assert.Equal(["/t/metadata/v1.metadata.json", "/t/metadata/v2.metadata.json"], after.MetadataLog.Select(static e => e.MetadataFile));
        using JsonDocument now = JsonDocument.Parse(written.WrittenMemory);
        Assert.Equal("""[{"key-id": "k1"}]""", now.RootElement.GetProperty("encryption-keys").GetRawText());
        Assert.Equal(0, now.RootElement.GetProperty("partition-statistics").GetArrayLength());

        var main = new TableChange([new TableUpdate.RemoveRef("main")], []);
        Assert.Throws<ArgumentException>(() => MetadataJson.Commit(original, new MetadataCommit(main, null, 1, 2), 100));
    }

    [Fact]
    public void A_removal_from_a_version_1_file_adds_no_member_of_later_versions()
    {
        ReadOnlySpan<byte> v1 = """
            {"format-version": 1, "table-uuid": "u", "location": "/t", "last-updated-ms": 2, "last-column-id": 1,
             "schema": {"type": "struct", "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]},
             "partition-spec": [], "properties": {}, "current-snapshot-id": 2,
             "snapshots": [{"snapshot-id": 1, "timestamp-ms": 1, "summary": {"operation": "append"}, "manifest-list": "/t/metadata/snap-1.avro"},
                           {"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 2, "summary": {"operation": "append"}, "manifest-list": "/t/metadata/snap-2.avro"}],
             "snapshot-log": [{"timestamp-ms": 1, "snapshot-id": 1}, {"timestamp-ms": 2, "snapshot-id": 2}]}
            """u8;
        var change = new TableChange([new TableUpdate.RemoveSnapshots((HashSet<long>)[1])], []);
        using NativeBufferWriter written = MetadataJson.Commit(v1, new MetadataCommit(change, "/t/metadata/v2.metadata.json", 2, 3), 100);
        using JsonDocument now = JsonDocument.Parse(written.WrittenMemory);
        string[] names = [.. now.RootElement.EnumerateObject().Select(static p => p.Name)];
        Assert.DoesNotContain("last-sequence-number", names);
        Assert.DoesNotContain("refs", names);
        TableMetadata after = MetadataParser.Parse(written.WrittenSpan);
        Assert.Equal((1, 2L), (after.FormatVersion, after.Snapshots.Single().SnapshotId));
        Assert.Equal([2L], after.SnapshotLog.Select(static e => e.SnapshotId));
    }

    [Fact]
    public void The_metadata_files_a_commits_log_leaves_out_are_the_oldest()
    {
        TableMetadata m = Table(Line, [Branch("main", 5)]) with { MetadataLog = [new(1, "/t/metadata/v1.metadata.json"), new(2, "/t/metadata/v2.metadata.json")] };
        Assert.Equal(["/t/metadata/v1.metadata.json"], MetadataJson.LeftOutOfLog(m, "/t/metadata/v3.metadata.json", 2));
        Assert.Equal(["/t/metadata/v1.metadata.json", "/t/metadata/v2.metadata.json"], MetadataJson.LeftOutOfLog(m, "/t/metadata/v3.metadata.json", 1));
        Assert.Empty(MetadataJson.LeftOutOfLog(m, "/t/metadata/v3.metadata.json", 100));
    }

    private sealed class Server(Func<string, (HttpStatusCode, string)> answer) : HttpMessageHandler
    {
        public List<string> Commits { get; } = [];

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string path = request.RequestUri!.AbsolutePath;
            if (path.StartsWith("/v1/config", StringComparison.Ordinal))
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("""{"defaults": {}, "overrides": {}}""") };
            if (request.Method == HttpMethod.Post) Commits.Add(new StreamReader(request.Content!.ReadAsStream(cancellationToken)).ReadToEnd());
            var (status, body) = answer(request.Method.Method);
            return new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));
    }

    [Fact]
    public void A_removal_through_a_catalog_requires_every_ref_as_seen_and_sends_Javas_updates()
    {
        string loaded = $$"""{"metadata-location": "/t/metadata/00002-x.metadata.json", "metadata": {{Encoding.UTF8.GetString(Original)}}}""";
        bool conflict = true;
        var server = new Server(method => method == "GET" ? (HttpStatusCode.OK, loaded)
            : conflict ? (HttpStatusCode.Conflict, """{"error": {"message": "Requirement failed", "type": "CommitFailedException", "code": 409}}""") : (HttpStatusCode.OK, loaded));
        var client = new IcebergRestClient("http://rest.test", null, null, new HttpClient(server), new(1, TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(2)));
        using var target = new RestTarget(client, ["db"], "t", client.LoadTable(["db"], "t"));
        TableMetadata m = target.Metadata;
        var change = new TableChange([new TableUpdate.RemoveRef("b"), new TableUpdate.RemoveSnapshots((SortedSet<long>)[1, 3, 5])],
            [.. m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal).Select(static r => new RefRequirement(r.Name, r.SnapshotId))]);

        Assert.False(target.TryCommit(change)); // 409: another writer committed first
        conflict = false;
        Assert.True(target.TryCommit(change));

        using JsonDocument body = JsonDocument.Parse(server.Commits[^1]);
        Assert.Equal(
            """[{"type":"assert-table-uuid","uuid":"u"},{"type":"assert-ref-snapshot-id","ref":"b","snapshot-id":4},{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":5},{"type":"assert-ref-snapshot-id","ref":"t","snapshot-id":2}]""",
            body.RootElement.GetProperty("requirements").GetRawText());
        Assert.Equal(
            """[{"action":"remove-snapshot-ref","ref-name":"b"},{"action":"remove-snapshots","snapshot-ids":[1]},{"action":"remove-snapshots","snapshot-ids":[3]},{"action":"remove-snapshots","snapshot-ids":[5]},{"action":"remove-statistics","snapshot-id":5},{"action":"remove-partition-statistics","snapshot-id":3}]""",
            body.RootElement.GetProperty("updates").GetRawText());
    }

    [Fact]
    public void Hidden_paths_are_those_Java_passes_over()
    {
        HashSet<string> hiddenPartitions = ["_p"];
        Assert.True(OrphanFiles.Hidden("data/_temporary/x.parquet", hiddenPartitions));
        Assert.True(OrphanFiles.Hidden("data/.hidden.parquet", hiddenPartitions));
        Assert.True(OrphanFiles.Hidden("_x", hiddenPartitions));
        Assert.True(OrphanFiles.Hidden("data/_q=1/f.parquet", hiddenPartitions));
        Assert.True(OrphanFiles.Hidden("data/._p=1/f.parquet", hiddenPartitions));
        Assert.False(OrphanFiles.Hidden("data/_p=1/f.parquet", hiddenPartitions));
        Assert.False(OrphanFiles.Hidden("data/p=_x/f_1.parquet", hiddenPartitions));
        Assert.False(OrphanFiles.Hidden("metadata/v1.metadata.json", hiddenPartitions));
    }

    [Fact]
    public async Task Orphans_compare_equal_schemes_alike_and_refuse_a_path_reached_in_another_bucket()
    {
        string dir = Directory.CreateTempSubdirectory("iceberg-orphans-").FullName;
        try
        {
            foreach (string rel in (string[])["metadata/a.stats", "metadata/b.stats", "data/orphan.parquet", "data/young.parquet", "metadata/v3.metadata.json", "metadata/version-hint.text"])
            {
                string path = Path.Combine(dir, rel);
                Directory.CreateDirectory(Path.GetDirectoryName(path)!);
                await File.WriteAllTextAsync(path, "x");
                if (!rel.Contains("young", StringComparison.Ordinal)) File.SetLastWriteTimeUtc(path, DateTime.UtcNow.AddDays(-10));
            }
            var fs = new LocalFileSystem(dir);
            long cutoff = DateTimeOffset.UtcNow.AddDays(-3).ToUnixTimeMilliseconds();
            TableMetadata m = Table([], []) with
            {
                Location = "s3://b/t", Statistics = [new(1, "s3a://b/t/metadata/a.stats", false), new(1, "s3n://b/t/metadata/b.stats", true)],
                MetadataLog = [new(1, "s3://b/t/metadata/v3.metadata.json")],
            };
            List<string> orphans = await OrphanFiles.FindAsync(m, "t", "s3://b/t/metadata/v4.metadata.json", fs, fs, cutoff, async: true, default);
            Assert.Equal(["s3://b/t/data/orphan.parquet"], orphans);

            TableMetadata elsewhere = m with { Statistics = [new(1, "s3://other/t/metadata/a.stats", false)] };
            var refused = await Assert.ThrowsAsync<IcebergException>(async () =>
                await OrphanFiles.FindAsync(elsewhere, "t", "s3://b/t/metadata/v4.metadata.json", fs, fs, cutoff, async: false, default));
            Assert.Contains("'s3://other'", refused.Message);
            Assert.Contains("no orphan file is removed", refused.Message);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task A_deletion_that_fails_tells_which_files_are_left_and_what_to_do()
    {
        string dir = Directory.CreateTempSubdirectory("iceberg-delete-").FullName;
        try
        {
            var fs = new LocalFileSystem(dir);
            await File.WriteAllTextAsync(Path.Combine(dir, "a"), "x");
            // A file already gone is fine; one out of reach is told.
            await ExpireSnapshots.DeleteAsync(["/t/a", "/t/gone"], f => (fs, f[3..]), "at /t", "done", async: true, default);
            Assert.False(File.Exists(Path.Combine(dir, "a")));
            var e = await Assert.ThrowsAsync<IcebergException>(async () =>
                await ExpireSnapshots.DeleteAsync(["/t/x", "/elsewhere/y"], f => f.StartsWith("/t/", StringComparison.Ordinal) ? (fs, f[3..]) : null, "at /t",
                    "The snapshots of the table at /t expired", async: false, default));
            Assert.StartsWith("The snapshots of the table at /t expired, but 1 of the 2 files to delete could not be deleted ('/elsewhere/y': it lies outside", e.Message);
            Assert.Contains("orphan files of the table at /t now", e.Message);
            // Every file is tried, though deletions fail.
            var failing = new FailingDeletes(fs);
            var all = await Assert.ThrowsAsync<IcebergException>(async () =>
                await ExpireSnapshots.DeleteAsync(["/t/p", "/t/q"], f => (failing, f[3..]), "at /t", "Done", async: true, default));
            Assert.StartsWith("Done, but 2 of the 2 files to delete could not be deleted ('/t/p': refused; '/t/q': refused)", all.Message);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    /// <summary>A snapshot whose manifests are listed inline, none (nothing to read).</summary>
    private static Snapshot Bare(long id, long? parent, long timestamp) => At(id, parent, timestamp) with { ManifestList = null, Manifests = [] };

    /// <summary>A table as a target: its commits recorded, the first <paramref name="lost"/> of them lost to another writer, after which it reads as <paramref name="then"/>.</summary>
    private sealed class Target(TableMetadata first, TableMetadata then, int lost) : ICommitTarget
    {
        public List<TableChange> Commits { get; } = [];

        public string Name => "at /t";

        public TableMetadata Metadata { get; private set; } = first;

        public ValueTask<bool> TryCommitAsync(TableChange change, bool async)
        {
            Commits.Add(change);
            return ValueTask.FromResult(Commits.Count > lost);
        }

        public ValueTask RefreshAsync(bool async, CancellationToken cancellationToken)
        {
            Metadata = then;
            return ValueTask.CompletedTask;
        }

        public void Dispose()
        {
        }
    }

    [Fact]
    public async Task An_expiry_another_writer_overtook_is_planned_again_and_keeps_what_the_writer_tagged()
    {
        Snapshot[] snapshots = [Bare(1, null, 10_000), Bare(2, 1, 20_000), Bare(3, 2, 30_000)];
        TableMetadata first = Table(snapshots, [Branch("main", 3)], new() { ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2" }) with
        {
            Statistics = [new(1, "/t/metadata/1.stats", false), new(2, "/t/metadata/2.stats", false), new(2, "/t/metadata/p2.parquet", true)],
        };
        // Meanwhile another writer tagged snapshot 2.
        TableMetadata then = first with { Refs = new Dictionary<string, SnapshotRef> { ["main"] = Branch("main", 3), ["kept"] = Tag("kept", 2) } };
        var target = new Target(first, then, lost: 1);
        List<string> deleted = [];

        // Every file to delete is out of reach here: told after the commit.
        var told = await Assert.ThrowsAsync<IcebergException>(async () => await ExpireSnapshots.RunAsync(target, new LocalFileSystem(Path.GetTempPath()), f =>
        {
            deleted.Add(f);
            return null;
        }, Now, TimeSpan.Zero, 1, async: true, default));

        Assert.Equal(2, target.Commits.Count);
        Assert.Equal([1L, 2L], target.Commits[0].RemovedSnapshots.Order());
        Assert.Equal([new RefRequirement("main", 3)], target.Commits[0].Requirements);
        Assert.Equal([1L], target.Commits[1].RemovedSnapshots);
        Assert.Equal([new RefRequirement("kept", 2), new RefRequirement("main", 3)], target.Commits[1].Requirements);
        // The removed snapshot's statistics file is deleted, the kept one's are not.
        Assert.Equal(["/t/metadata/1.stats"], deleted);
        Assert.Contains("expired, but 1 of the 1 files to delete could not be deleted ('/t/metadata/1.stats'", told.Message);
    }

    [Theory]
    [InlineData("0", "1", 1)]
    [InlineData("2", "1", 3)]
    [InlineData("-3", "1", 1)] // a negative number of retries as none
    [InlineData("1", "-5", 2)] // a negative wait as none
    public async Task An_expiry_that_loses_every_attempt_the_table_allows_is_refused(string retries, string wait, int attempts)
    {
        Snapshot[] snapshots = [Bare(1, null, 10_000), Bare(2, 1, 20_000)];
        TableMetadata m = Table(snapshots, [Branch("main", 2)],
            new() { ["commit.retry.num-retries"] = retries, ["commit.retry.min-wait-ms"] = wait, ["commit.retry.max-wait-ms"] = "2" });
        var target = new Target(m, m, lost: int.MaxValue);
        var refused = await Assert.ThrowsAsync<IcebergException>(async () =>
            await ExpireSnapshots.RunAsync(target, new LocalFileSystem(Path.GetTempPath()), static _ => null, Now, TimeSpan.Zero, 1, async: true, default));
        Assert.Equal($"The expiry of snapshots of the table at /t failed {attempts} times: other writers committed first each time.", refused.Message);
        Assert.Equal(attempts, target.Commits.Count);
    }

    /// <summary>Reads through a store, cancelling a token once a read of <paramref name="file"/> is done.</summary>
    private sealed class CancellingReads(IWritableFileSystem inner, string file, CancellationTokenSource cancel) : ForwardingFileSystem(inner)
    {
        public override async ValueTask<bool> TryReadAllAsync(string path, System.Buffers.IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
        {
            bool read = await base.TryReadAllAsync(path, into, async, CancellationToken.None);
            if (path.EndsWith(file, StringComparison.Ordinal)) await cancel.CancelAsync();
            return read;
        }
    }

    [Fact]
    public async Task An_expiry_cancelled_after_reading_the_manifests_commits_nothing()
    {
        string dir = Directory.CreateTempSubdirectory("iceberg-expire-cancel-").FullName;
        try
        {
            var fs = new LocalFileSystem(dir);
            ManifestWriter.WriteList(fs, "snap-1.avro", 1, null, 1, []);
            // Only the removed snapshot has a list, read last: the cancellation lands after every read.
            Snapshot[] snapshots = [At(1, null, 10_000) with { ManifestList = Path.Combine(dir, "snap-1.avro") }, Bare(2, 1, 20_000)];
            var target = new Target(Table(snapshots, [Branch("main", 2)]), Table(snapshots, [Branch("main", 2)]), lost: 0);
            using var cancel = new CancellationTokenSource();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await ExpireSnapshots.RunAsync(target, new CancellingReads(fs, "snap-1.avro", cancel), _ => null, Now, TimeSpan.Zero, 1, async: true, cancel.Token));
            Assert.True(cancel.IsCancellationRequested);
            Assert.Empty(target.Commits);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    /// <summary>A store whose deletes fail (with an error that is not an I/O error, as an object store's).</summary>
    private sealed class FailingDeletes(IWritableFileSystem inner) : ForwardingFileSystem(inner)
    {
        public override ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("refused");
    }

    [Fact]
    public void A_commit_stands_when_deleting_the_metadata_files_its_log_left_out_fails_and_its_log_names_the_file_read()
    {
        string dir = Directory.CreateTempSubdirectory("iceberg-after-commit-").FullName;
        try
        {
            var local = new LocalFileSystem(dir);
            PathTables.Create(local, new NewTableMetadata("u", dir, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []),
                new Dictionary<string, string> { ["write.metadata.delete-after-commit.enabled"] = "true", ["write.metadata.previous-versions-max"] = "1" }, 1), dir);
            // The first metadata file compressed, as a table whose metadata codec is gzip names it.
            string plain = Path.Combine(dir, "metadata", "v1.metadata.json");
            using (FileStream gz = File.Create(Path.Combine(dir, "metadata", "v1.gz.metadata.json")))
            using (var zip = new System.IO.Compression.GZipStream(gz, System.IO.Compression.CompressionLevel.Fastest))
                zip.Write(File.ReadAllBytes(plain));
            File.Delete(plain);

            var failing = new FailingDeletes(local);
            for (long id = 1; id <= 3; id++)
            {
                using PathTable table = PathTables.Load(local, dir)!;
                if (id == 1) Assert.Equal("metadata/v1.gz.metadata.json", table.File);
                if (id == 2) Assert.Equal([$"{dir}/metadata/v1.gz.metadata.json"], table.Metadata.MetadataLog.Select(static e => e.MetadataFile));
                using var target = new PathTarget(failing, table, dir);
                Assert.True(target.TryCommit(At(id, id == 1 ? null : id - 1, 1000 * id)));
            }
            using PathTable last = PathTables.Load(local, dir)!;
            Assert.Equal(3, last.Metadata.Snapshots.Count);
            Assert.Equal([$"{dir}/metadata/v3.metadata.json"], last.Metadata.MetadataLog.Select(static e => e.MetadataFile));
            Assert.True(File.Exists(Path.Combine(dir, "metadata", "v1.gz.metadata.json"))); // its deletion failed

            // Deletes that work delete the file the log leaves out.
            using PathTable again = PathTables.Load(local, dir)!;
            using var working = new PathTarget(local, again, dir);
            Assert.True(working.TryCommit(At(4, 3, 4000)));
            Assert.False(File.Exists(Path.Combine(dir, "metadata", "v3.metadata.json")));
            using PathTable v5 = PathTables.Load(local, dir)!;
            Assert.Equal(5, v5.Version);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }
}
