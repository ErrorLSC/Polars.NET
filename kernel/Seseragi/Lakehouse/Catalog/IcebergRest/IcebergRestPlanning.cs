using System.Net;
using System.Text.Json;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;

/// <summary>
/// An answer of a REST catalog's scan planning (<c>planTableScan</c>, <c>fetchPlanningResult</c>,
/// <c>fetchScanTasks</c>): its status (<c>completed</c>, <c>submitted</c>, <c>failed</c>, <c>cancelled</c>; a task fetch is
/// <c>completed</c>), the plan's id, the tasks it holds, the plan tasks still to fetch, the credentials vended for the
/// files, and the error of a failed plan.
/// </summary>
internal sealed record IcebergPlanAnswer(string Status, string? PlanId, List<ScanTask> Tasks, string[] PlanTasks, IcebergStorageCredential[] Credentials,
    string? Error);

internal sealed partial class IcebergRestClient
{
    private const string PlanTableScanEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan";
    private const string FetchPlanningResultEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
    private const string CancelPlanningEndpoint = "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
    private const string FetchScanTasksEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks";

    private static readonly byte[][] PlanNames = JsonFields.Names("status", "plan-id", "storage-credentials", "error");

    /// <summary>Asks the catalog to plan a scan of a table (the request's members written by <paramref name="request"/>).</summary>
    /// <exception cref="CatalogException">The catalog does not plan scans, refused, or could not be reached.</exception>
    public IcebergPlanAnswer PlanTableScan(string[] ns, string table, TableMetadata metadata, Action<Utf8JsonWriter> request) =>
        DualMode.Sync(PlanTableScanAsync(ns, table, metadata, request, async: false, default));

    /// <inheritdoc cref="PlanTableScan"/>
    public async ValueTask<IcebergPlanAnswer> PlanTableScanAsync(string[] ns, string table, TableMetadata metadata, Action<Utf8JsonWriter> request, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, PlanTableScanEndpoint, "scan planning (the table asks for it: scan-planning-mode=server)").ConfigureAwait(false);
        using var body = CatalogJson.Write(request);
        using HttpAnswer answer = await SendAsync(async, cancellationToken, HttpMethod.Post, $"{TableUrl(session, ns, table)}/plan", body.WrittenMemory).ConfigureAwait(false);
        return ReadPlan(answer.Body, metadata, "completed");
    }

    /// <summary>The result of an asynchronous plan.</summary>
    /// <exception cref="CatalogException">The catalog does not serve it, refused (a plan it no longer knows: 404), or could not be reached.</exception>
    public IcebergPlanAnswer FetchPlanningResult(string[] ns, string table, TableMetadata metadata, string planId) =>
        DualMode.Sync(FetchPlanningResultAsync(ns, table, metadata, planId, async: false, default));

    /// <inheritdoc cref="FetchPlanningResult"/>
    public async ValueTask<IcebergPlanAnswer> FetchPlanningResultAsync(string[] ns, string table, TableMetadata metadata, string planId, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, FetchPlanningResultEndpoint, "the results of asynchronous scan planning").ConfigureAwait(false);
        using HttpAnswer answer = await SendAsync(async, cancellationToken, HttpMethod.Get, $"{TableUrl(session, ns, table)}/plan/{Uri.EscapeDataString(planId)}").ConfigureAwait(false);
        return ReadPlan(answer.Body, metadata, "completed");
    }

    /// <summary>The tasks of a plan task.</summary>
    /// <exception cref="CatalogException">The catalog does not serve it, refused, or could not be reached.</exception>
    public IcebergPlanAnswer FetchScanTasks(string[] ns, string table, TableMetadata metadata, string planTask) =>
        DualMode.Sync(FetchScanTasksAsync(ns, table, metadata, planTask, async: false, default));

    /// <inheritdoc cref="FetchScanTasks"/>
    public async ValueTask<IcebergPlanAnswer> FetchScanTasksAsync(string[] ns, string table, TableMetadata metadata, string planTask, bool async, CancellationToken cancellationToken)
    {
        Session session = await RequireAsync(async, cancellationToken, FetchScanTasksEndpoint, "the scan tasks of a plan").ConfigureAwait(false);
        using var body = CatalogJson.Write(w => w.WriteString("plan-task", planTask));
        using HttpAnswer answer = await SendAsync(async, cancellationToken, HttpMethod.Post, $"{TableUrl(session, ns, table)}/tasks", body.WrittenMemory).ConfigureAwait(false);
        return ReadPlan(answer.Body, metadata, "completed");
    }

    /// <summary>Cancels a plan (its state released on the server); a plan the server no longer knows is no error.</summary>
    /// <exception cref="CatalogException">The catalog refused otherwise or could not be reached.</exception>
    public void CancelPlanning(string[] ns, string table, string planId) =>
        DualMode.Sync(CancelPlanningAsync(ns, table, planId, async: false, default));

    /// <inheritdoc cref="CancelPlanning"/>
    public async ValueTask CancelPlanningAsync(string[] ns, string table, string planId, bool async, CancellationToken cancellationToken)
    {
        Session session = await CurrentAsync(async, cancellationToken).ConfigureAwait(false);
        if (!session.Endpoints.Contains(CancelPlanningEndpoint)) return;
        try
        {
            using HttpAnswer answer = await SendAsync(async, cancellationToken, HttpMethod.Delete, $"{TableUrl(session, ns, table)}/plan/{Uri.EscapeDataString(planId)}").ConfigureAwait(false);
        }
        catch (CatalogException e) when (e is not CatalogAuthorizationException && e.StatusCode == HttpStatusCode.NotFound)
        {
        }
    }

    private static string TableUrl(Session session, string[] ns, string table) =>
        $"{session.Base}/namespaces/{Path(session, ns, nameof(ns))}/tables/{Name(table)}";

    private static IcebergPlanAnswer ReadPlan(ReadOnlySpan<byte> s, TableMetadata metadata, string defaultStatus)
    {
        JsonSlot root = CatalogJson.Root(s);
        Span<JsonSlot> f = stackalloc JsonSlot[PlanNames.Length];
        CatalogJson.Fields(s, root, PlanNames, f);
        string status = CatalogJson.Str(s, f[0]) ?? defaultStatus;
        string? error = null;
        if (CatalogJson.IsObject(f[3]))
        {
            Span<JsonSlot> e = stackalloc JsonSlot[ErrorModelNames.Length];
            CatalogJson.Fields(s, f[3], ErrorModelNames, e);
            error = $"{CatalogJson.Str(s, e[1]) ?? "error"}: {CatalogJson.Str(s, e[0]) ?? "(no message)"}";
        }
        (List<ScanTask> tasks, string[] planTasks) = status == "completed" ? PlannedTasks.Read(s, root, metadata) : ([], []);
        return new IcebergPlanAnswer(status, CatalogJson.Str(s, f[1]), tasks, planTasks, StorageCredentials(s, f[2]), error);
    }
}

/// <summary>
/// A table's scans planned by its REST catalog (server-side planning): a plan asked for (with the snapshot, and the
/// filter as an Iceberg expression where it can be written), waited for while the catalog plans it asynchronously
/// (asked again after a pause growing to a second, for an hour at most), then its plan tasks fetched (those of each
/// fetch in turn); a plan left before all its tasks are fetched (a failure on the way) is cancelled. Credentials the
/// catalog vends with an answer are handed to <paramref name="credentials"/>.
/// </summary>
internal sealed class IcebergRestPlanner(IcebergRestClient client, string[] ns, string table, Action<IcebergStorageCredential[]>? credentials) : IRemotePlanner
{
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(1), LongestWait = TimeSpan.FromHours(1);

    private readonly object _lock = new();
    private (TableMetadata Metadata, long Snapshot, bool OwnSchema, IReadOnlyList<ScanTask> Tasks)? _everyFile;

    /// <inheritdoc/>
    /// <remarks>The plan of every file of a snapshot is kept (a scan asks for it to learn its first file, then reads it).</remarks>
    public async ValueTask<IReadOnlyList<ScanTask>> PlanAsync(TableMetadata metadata, long snapshotId, bool useSnapshotSchema, ScalarExpr? filter, bool async,
        CancellationToken cancellationToken)
    {
        if (filter is not null) return await AskAsync(metadata, snapshotId, useSnapshotSchema, filter, async, cancellationToken).ConfigureAwait(false);
        lock (_lock)
        {
            if (_everyFile is { } kept && ReferenceEquals(kept.Metadata, metadata) && kept.Snapshot == snapshotId && kept.OwnSchema == useSnapshotSchema)
                return kept.Tasks;
        }
        IReadOnlyList<ScanTask> tasks = await AskAsync(metadata, snapshotId, useSnapshotSchema, null, async, cancellationToken).ConfigureAwait(false);
        lock (_lock) _everyFile = (metadata, snapshotId, useSnapshotSchema, tasks);
        return tasks;
    }

    private async ValueTask<List<ScanTask>> AskAsync(TableMetadata metadata, long snapshotId, bool useSnapshotSchema, ScalarExpr? filter, bool async,
        CancellationToken cancellationToken)
    {
        IcebergSchema schema = useSnapshotSchema && metadata.FindSnapshot(snapshotId)?.SchemaId is int id ? metadata.Schema(id) : metadata.CurrentSchema;
        Action<Utf8JsonWriter>? expression = filter is null ? null : IcebergExpressions.Of(filter, schema);
        IcebergPlanAnswer answer = await client.PlanTableScanAsync(ns, table, metadata, w =>
        {
            w.WriteNumber("snapshot-id", snapshotId);
            if (useSnapshotSchema) w.WriteBoolean("use-snapshot-schema", true);
            if (expression is not null)
            {
                w.WritePropertyName("filter");
                expression(w);
            }
        }, async, cancellationToken).ConfigureAwait(false);
        string name = $"{string.Join('.', ns)}.{table}";
        string? planId = answer.PlanId;
        bool settled = false;
        try
        {
            Offer(answer);
            DateTimeOffset started = DateTimeOffset.UtcNow;
            TimeSpan pause = TimeSpan.FromMilliseconds(10);
            while (answer.Status == "submitted")
            {
                if (planId is null) throw new IcebergException($"The catalog planning the scan of {name} answered 'submitted' without a plan id.");
                if (DateTimeOffset.UtcNow - started > LongestWait)
                    throw new IcebergException($"The catalog did not finish planning the scan of {name} (plan {planId}) within {LongestWait.TotalMinutes} minutes.");
                await DualMode.Delay(pause, async, cancellationToken).ConfigureAwait(false);
                pause = TimeSpan.FromTicks(Math.Min(pause.Ticks * 2, LongestPause.Ticks));
                answer = await client.FetchPlanningResultAsync(ns, table, metadata, planId, async, cancellationToken).ConfigureAwait(false);
                Offer(answer);
            }
            if (answer.Status == "failed")
            {
                settled = true;
                throw new IcebergException($"The catalog failed to plan the scan of {name}: {answer.Error ?? "no reason given"}.");
            }
            if (answer.Status != "completed")
            {
                settled = true;
                throw new IcebergException($"The catalog's plan of the scan of {name} is {answer.Status}{(planId is null ? "" : $" (plan {planId})")}.");
            }
            List<ScanTask> tasks = [.. answer.Tasks];
            var pending = new Queue<string>(answer.PlanTasks);
            while (pending.TryDequeue(out string? planTask))
            {
                IcebergPlanAnswer more = await client.FetchScanTasksAsync(ns, table, metadata, planTask, async, cancellationToken).ConfigureAwait(false);
                Offer(more);
                tasks.AddRange(more.Tasks);
                foreach (string next in more.PlanTasks) pending.Enqueue(next);
            }
            settled = true;
            return tasks;
        }
        finally
        {
            // A plan given up before its tasks were all fetched (a failure, a cancellation) holds state on the server: released
            // (as far as it can be), whatever cancelled the wait.
            if (!settled && planId is not null)
            {
                try
                {
                    await client.CancelPlanningAsync(ns, table, planId, async, CancellationToken.None).ConfigureAwait(false);
                }
                catch (CatalogException)
                {
                }
            }
        }
    }

    private void Offer(IcebergPlanAnswer answer)
    {
        if (answer.Credentials.Length > 0) credentials?.Invoke(answer.Credentials);
    }
}
