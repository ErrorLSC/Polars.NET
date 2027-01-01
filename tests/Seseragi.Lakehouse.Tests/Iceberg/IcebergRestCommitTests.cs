using System.Net;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Commits through an Iceberg REST catalog against a scripted server: the requests (requirements and updates as Java's
/// REST client sends them, a staged table's creating commit, a create's request), and what each answer means: 409 a
/// commit another writer beat (made again), 5xx or no answer a commit that may have taken (its files kept), other
/// refusals a commit that did not (its files removed).
/// </summary>
public sealed class IcebergRestCommitTests
{
    private const string Uri = "http://rest.test";

    private static readonly RetrySettings Fast = new(2, TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(2));

    private sealed record Seen(string Method, string Path, string Body, string? Delegation);

    private sealed class Server(Func<Seen, (HttpStatusCode Status, string Body)> answer) : HttpMessageHandler
    {
        public List<Seen> Requests { get; } = [];

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string body = request.Content is null ? "" : new StreamReader(request.Content.ReadAsStream(cancellationToken)).ReadToEnd();
            var seen = new Seen(request.Method.Method, request.RequestUri!.PathAndQuery, body,
                request.Headers.TryGetValues("X-Iceberg-Access-Delegation", out var v) ? v.Single() : null);
            lock (Requests) Requests.Add(seen);
            var (status, text) = seen.Path.StartsWith("/v1/config", StringComparison.Ordinal) ? (HttpStatusCode.OK, """{"defaults": {}, "overrides": {}}""") : answer(seen);
            return new HttpResponseMessage(status) { Content = new StringContent(text, Encoding.UTF8, "application/json") };
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));
    }

    private static readonly IcebergSchema Schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);

    /// <summary>A table's metadata as a catalog sends it: at <paramref name="location"/>, with snapshots <paramref name="snapshots"/>.</summary>
    private static string Table(string location, string uuid = "6f9b07f6-5c4d-4e8e-9a83-2a1c3f5b7d11", params long[] snapshots)
    {
        using NativeBufferWriter created = MetadataJson.Create(new NewTableMetadata(uuid, location, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string> { ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2" }, 1));
        string json = Encoding.UTF8.GetString(created.WrittenSpan);
        if (snapshots.Length > 0)
        {
            string list = string.Join(",", snapshots.Select((s, i) =>
                $$"""{"snapshot-id": {{s}}, {{(i > 0 ? $"\"parent-snapshot-id\": {snapshots[i - 1]}, " : "")}}"sequence-number": {{i + 1}}, "timestamp-ms": 1, "summary": {"operation": "append"}, "manifest-list": "{{location}}/metadata/none-{{s}}.avro"}"""));
            json = json.Replace("\"current-snapshot-id\":-1", $"\"current-snapshot-id\":{snapshots[^1]}").Replace("\"snapshots\":[]", $"\"snapshots\":[{list}]")
                .Replace("\"last-sequence-number\":0", $"\"last-sequence-number\":{snapshots.Length}");
        }
        return $$"""{"metadata-location": "{{location}}/metadata/00000-x.metadata.json", "metadata": {{json}}}""";
    }

    private static (IcebergRestClient Client, Server Server) Make(Func<Seen, (HttpStatusCode, string)> answer)
    {
        var server = new Server(answer);
        return (new IcebergRestClient(Uri, null, null, new HttpClient(server), Fast), server);
    }

    private static Snapshot NewSnapshot(long id, long? parent, long sequence) =>
        new(id, parent, sequence, 5, "s3://b/t/metadata/snap.avro", null, new Dictionary<string, string> { ["operation"] = "append", ["added-data-files"] = "1" }, 0, null, null);

    [Fact]
    public void A_commit_requires_the_tables_uuid_and_main_at_its_parent_and_adds_the_snapshot()
    {
        var (client, server) = Make(r => r.Method == "POST" ? (HttpStatusCode.OK, Table("s3://b/t", snapshots: [7])) : (HttpStatusCode.OK, Table("s3://b/t")));
        var target = new RestTarget(client, ["db"], "t", client.LoadTable(["db"], "t"));

        Assert.True(target.TryCommit(NewSnapshot(7, null, 1)));

        Seen commit = server.Requests.Single(r => r.Method == "POST");
        Assert.Equal("/v1/namespaces/db/tables/t", commit.Path);
        using JsonDocument body = JsonDocument.Parse(commit.Body);
        Assert.Equal("""[{"type":"assert-table-uuid","uuid":"6f9b07f6-5c4d-4e8e-9a83-2a1c3f5b7d11"},{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":null}]""",
            body.RootElement.GetProperty("requirements").GetRawText());
        JsonElement[] updates = [.. body.RootElement.GetProperty("updates").EnumerateArray()];
        Assert.Equal(["add-snapshot", "set-snapshot-ref"], updates.Select(u => u.GetProperty("action").GetString()));
        Assert.Equal(7, updates[0].GetProperty("snapshot").GetProperty("snapshot-id").GetInt64());
        // Java's members, in its order (Iceberg 1.12 REST client, 2026-12-02 probe).
        Assert.Equal("""{"action":"set-snapshot-ref","ref-name":"main","snapshot-id":7,"type":"branch"}""", updates[1].GetRawText());
        Assert.Equal(7, target.Metadata.CurrentSnapshotId); // the table as the catalog committed it
    }

    [Theory]
    [InlineData(HttpStatusCode.Conflict, "lost")]
    [InlineData(HttpStatusCode.InternalServerError, "unknown")]
    [InlineData(HttpStatusCode.BadGateway, "unknown")]
    [InlineData(HttpStatusCode.ServiceUnavailable, "unknown")]
    [InlineData(HttpStatusCode.GatewayTimeout, "unknown")]
    [InlineData(HttpStatusCode.BadRequest, "refused")]
    [InlineData(HttpStatusCode.Forbidden, "refused")]
    [InlineData(HttpStatusCode.NotFound, "gone")]
    public void What_a_commits_answer_means(HttpStatusCode status, string meaning)
    {
        var (client, _) = Make(r => r.Method == "POST" ? (status, """{"error": {"message": "no", "type": "X", "code": 1}}""") : (HttpStatusCode.OK, Table("s3://b/t", snapshots: [3])));
        var target = new RestTarget(client, ["db"], "t", client.LoadTable(["db"], "t"));
        Snapshot next = NewSnapshot(8, 3, 2);

        switch (meaning)
        {
            case "lost": Assert.False(target.TryCommit(next)); break;
            case "unknown": Assert.Contains("is not known", Assert.Throws<IcebergCommitStateUnknownException>(() => target.TryCommit(next)).Message); break;
            case "refused": Assert.IsNotType<IcebergCommitStateUnknownException>(Assert.ThrowsAny<CatalogException>(() => target.TryCommit(next))); break;
            default: Assert.Throws<IcebergTableNotFoundException>(() => target.TryCommit(next)); break;
        }
    }

    [Fact]
    public void A_commit_whose_state_is_unknown_keeps_its_files_and_one_refused_removes_them()
    {
        foreach (var (status, kept) in (ReadOnlySpan<(HttpStatusCode, bool)>)[(HttpStatusCode.InternalServerError, true), (HttpStatusCode.BadRequest, false)])
        {
            using var dir = new TempDirectory("iceberg-rest-commit-");
            var (client, _) = Make(r => r.Method == "POST" ? (status, """{"error": {"message": "no", "type": "X", "code": 1}}""") : (HttpStatusCode.OK, Table(dir.Path)));
            var target = new RestTarget(client, ["db"], "t", client.LoadTable(["db"], "t"));
            var fs = new LocalFileSystem(dir.Path);
            ContentFile file = new()
            {
                Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.Data, FilePath = $"{dir.Path}/data/a.parquet",
                FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = 1, FileSizeInBytes = 10,
            };

            Assert.ThrowsAny<Exception>(() => new AppendFiles([file]).Commit(target, fs, TableLocations.Of(target.Metadata)));

            string[] written = Directory.Exists(Path.Combine(dir.Path, "metadata")) ? Directory.GetFiles(Path.Combine(dir.Path, "metadata"), "*.avro") : [];
            Assert.Equal(kept ? 2 : 0, written.Length); // the manifest and the list
        }
    }

    [Fact]
    public void A_staged_tables_first_commit_asserts_its_creation_and_sends_its_definition()
    {
        var (client, server) = Make(r => r.Method == "POST" && r.Path.EndsWith("/tables", StringComparison.Ordinal)
            ? (HttpStatusCode.OK, Table("s3://b/t").Replace("\"metadata-location\": \"s3://b/t/metadata/00000-x.metadata.json\"", "\"metadata-location\": null"))
            : r.Method == "POST" ? (HttpStatusCode.OK, Table("s3://b/t", snapshots: [9])) : (HttpStatusCode.NotFound, "{}"));
        IcebergRestTable staged = client.CreateTable(["db"], "t", Schema, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string> { ["k"] = "v" }, null, stage: true);
        Assert.Null(staged.MetadataLocation);
        using (JsonDocument create = JsonDocument.Parse(server.Requests.Single(r => r.Path.EndsWith("/tables", StringComparison.Ordinal)).Body))
        {
            Assert.True(create.RootElement.GetProperty("stage-create").GetBoolean());
            Assert.Equal(["name", "schema", "partition-spec", "write-order", "stage-create", "properties"], create.RootElement.EnumerateObject().Select(p => p.Name));
        }
        Assert.Equal("vended-credentials", server.Requests.Single(r => r.Path.EndsWith("/tables", StringComparison.Ordinal)).Delegation);

        var target = new StagedTarget(client, ["db"], "t", staged);
        Assert.True(target.TryCommit(NewSnapshot(9, null, 1)));

        using JsonDocument body = JsonDocument.Parse(server.Requests.Single(r => r.Path == "/v1/namespaces/db/tables/t").Body);
        Assert.Equal("""[{"type":"assert-create"}]""", body.RootElement.GetProperty("requirements").GetRawText());
        Assert.Equal(
            """[{"action":"assign-uuid","uuid":"6f9b07f6-5c4d-4e8e-9a83-2a1c3f5b7d11"},{"action":"upgrade-format-version","format-version":2},{"action":"add-schema","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]},"last-column-id":1},{"action":"set-current-schema","schema-id":-1},{"action":"add-spec","spec":{"spec-id":0,"fields":[]}},{"action":"set-default-spec","spec-id":-1},{"action":"add-sort-order","sort-order":{"order-id":0,"fields":[]}},{"action":"set-default-sort-order","sort-order-id":-1},{"action":"set-location","location":"s3://b/t"},{"action":"set-properties","updates":{"commit.retry.min-wait-ms":"1","commit.retry.max-wait-ms":"2"}},{"action":"add-snapshot","snapshot":{"sequence-number":1,"snapshot-id":9,"timestamp-ms":5,"summary":{"operation":"append","added-data-files":"1"},"manifest-list":"s3://b/t/metadata/snap.avro","schema-id":0}},{"action":"set-snapshot-ref","ref-name":"main","snapshot-id":9,"type":"branch"}]""",
            body.RootElement.GetProperty("updates").GetRawText());
        Assert.Equal(9, target.Metadata.CurrentSnapshotId);
    }

    [Fact]
    public void A_snapshot_staged_by_write_audit_publish_is_added_alone()
    {
        // A table's: the snapshot added, no ref set (Java's stageOnly); the refs required as seen (D4: Java sends the uuid alone).
        var (client, server) = Make(r => r.Method == "POST" ? (HttpStatusCode.OK, Table("s3://b/t", snapshots: [7, 8])) : (HttpStatusCode.OK, Table("s3://b/t", snapshots: [7])));
        var target = new RestTarget(client, ["db"], "t", client.LoadTable(["db"], "t"));
        Assert.True(target.TryCommit(TableChange.Staged(NewSnapshot(8, 7, 2), target.Metadata)));
        using (JsonDocument body = JsonDocument.Parse(server.Requests.Single(r => r.Method == "POST").Body))
        {
            Assert.Equal("""[{"type":"assert-table-uuid","uuid":"6f9b07f6-5c4d-4e8e-9a83-2a1c3f5b7d11"},{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":7}]""",
                body.RootElement.GetProperty("requirements").GetRawText());
            Assert.Equal(["add-snapshot"], body.RootElement.GetProperty("updates").EnumerateArray().Select(u => u.GetProperty("action").GetString()));
        }

        // A table a staged write makes: created with the snapshot, and no main.
        var (client2, server2) = Make(r => r.Method == "POST" && r.Path.EndsWith("/tables", StringComparison.Ordinal)
            ? (HttpStatusCode.OK, Table("s3://b/t").Replace("\"metadata-location\": \"s3://b/t/metadata/00000-x.metadata.json\"", "\"metadata-location\": null"))
            : r.Method == "POST" ? (HttpStatusCode.OK, Table("s3://b/t")) : (HttpStatusCode.NotFound, "{}"));
        IcebergRestTable staged = client2.CreateTable(["db"], "t", Schema, new PartitionSpec(0, []), new SortOrder(0, []), new Dictionary<string, string>(), null, stage: true);
        var made = new StagedTarget(client2, ["db"], "t", staged);
        Assert.True(made.TryCommit(TableChange.Staged(NewSnapshot(9, null, 1), made.Metadata)));
        using JsonDocument create = JsonDocument.Parse(server2.Requests.Single(r => r.Path == "/v1/namespaces/db/tables/t").Body);
        Assert.Equal("add-snapshot", create.RootElement.GetProperty("updates").EnumerateArray().Last().GetProperty("action").GetString());
    }

    [Fact]
    public void A_staged_table_another_writer_made_first_is_refused()
    {
        var (client, _) = Make(r => r.Method == "POST" ? (HttpStatusCode.Conflict, """{"error": {"message": "exists", "type": "CommitFailedException", "code": 409}}""")
            : (HttpStatusCode.NotFound, "{}"));
        var target = new StagedTarget(client, ["db"], "t", new IcebergRestTable("db.t", null, MetadataParser.Parse(Encoding.UTF8.GetBytes(
            JsonDocument.Parse(Table("s3://b/t")).RootElement.GetProperty("metadata").GetRawText())), Empty, [], false));

        Assert.Contains("made a table db.t while this write created it", Assert.Throws<IcebergException>(() => target.TryCommit(NewSnapshot(1, null, 1))).Message);
        Assert.Contains("made a table", Assert.Throws<IcebergException>(() => DualMode.Sync(target.CommitCreateAsync(async: false))).Message);
    }

    private static readonly System.Collections.Frozen.FrozenDictionary<string, string> Empty = System.Collections.Frozen.FrozenDictionary<string, string>.Empty;
}
