using System.Text.Json;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;

/// <summary>
/// A table of an Iceberg REST catalog as a commit target: a change is committed as Java's REST client commits one,
/// requiring the table's UUID and the state the change was made for (<c>assert-table-uuid</c>, then its requirements:
/// for a snapshot its branch at its parent, for a change of refs every ref as it was seen, for a schema or spec change the current ones and the last ids assigned),
/// then its updates (a snapshot added; refs set (with their retention) or removed, snapshots removed with their statistics;
/// schemas, specs and properties); a failed requirement (409) is another writer's commit first, and the table is loaded again.
/// </summary>
internal sealed class RestTarget(IcebergRestClient client, string[] ns, string table, IcebergRestTable loaded) : ICommitTarget
{
    /// <summary>The table as the catalog last sent it (its settings and vended credentials too).</summary>
    public IcebergRestTable Current { get; private set; } = loaded;

    public string Name => Current.Name;

    public TableMetadata Metadata => Current.Metadata;

    public async ValueTask<bool> TryCommitAsync(TableChange change, bool async)
    {
        TableMetadata m = Current.Metadata;
        IcebergRestTable? committed = await client.CommitTableAsync(ns, table, w =>
        {
            if (m.TableUuid is { } uuid)
            {
                w.WriteStartObject();
                w.WriteString("type", "assert-table-uuid");
                w.WriteString("uuid", uuid);
                w.WriteEndObject();
            }
            foreach (TableRequirement required in change.Requirements) RestUpdates.Requirement(w, required);
        }, w => RestUpdates.Write(w, change, m), async, CancellationToken.None).ConfigureAwait(false);
        if (committed is null) return false;
        Current = committed;
        return true;
    }

    public async ValueTask RefreshAsync(bool async, CancellationToken cancellationToken) =>
        Current = await client.LoadTableAsync(ns, table, async, cancellationToken).ConfigureAwait(false);

    public void Dispose()
    {
    }
}

/// <summary>
/// A table staged by a catalog (created with <c>stage-create</c>, not yet the catalog's) as a commit target: its first
/// commit makes it, as Java's REST client commits a create transaction: requiring that no table of the name exists
/// (<c>assert-create</c>) and sending the table's whole definition with the snapshot.
/// </summary>
internal sealed class StagedTarget(IcebergRestClient client, string[] ns, string table, IcebergRestTable staged) : ICommitTarget
{
    /// <summary>The table as the catalog last sent it: staged, then committed.</summary>
    public IcebergRestTable Current { get; private set; } = staged;

    public string Name => Current.Name;

    public TableMetadata Metadata => Current.Metadata;

    /// <summary>Makes the table with no snapshot (nothing was written).</summary>
    /// <exception cref="IcebergException">Another writer made a table of the name meanwhile.</exception>
    public void CommitCreate() => DualMode.Sync(CommitCreateAsync(async: false));

    /// <inheritdoc cref="CommitCreate"/>
    public ValueTask CommitCreateAsync(bool async) => CommitAsync(null, async);

    /// <exception cref="IcebergException">Another writer made a table of the name meanwhile.</exception>
    /// <exception cref="InvalidOperationException">The change is not one snapshot (a staged table is made by its first: of
    /// main, or staged by write-audit-publish).</exception>
    public async ValueTask<bool> TryCommitAsync(TableChange change, bool async)
    {
        (Snapshot snapshot, bool main) = change.Updates switch
        {
            [TableUpdate.AddSnapshot { Snapshot: var s }, TableUpdate.SetRef { Ref.Name: "main" }] => (s, true),
            [TableUpdate.AddSnapshot { Snapshot: var s }] => (s, false),
            _ => throw new InvalidOperationException("A staged table is made by a snapshot of main, or one staged, alone."),
        };
        await CommitAsync(snapshot, async, main).ConfigureAwait(false);
        return true;
    }

    private async ValueTask CommitAsync(Snapshot? snapshot, bool async, bool main = true)
    {
        TableMetadata m = Current.Metadata;
        IcebergRestTable? committed = await client.CommitTableAsync(ns, table, static w =>
        {
            w.WriteStartObject();
            w.WriteString("type", "assert-create");
            w.WriteEndObject();
        }, w =>
        {
            Update(w, "assign-uuid", () => w.WriteString("uuid", m.TableUuid ?? throw new IcebergException($"The catalog staged {Name} without a UUID.")));
            Update(w, "upgrade-format-version", () => w.WriteNumber("format-version", m.FormatVersion));
            Update(w, "add-schema", () =>
            {
                w.WritePropertyName("schema");
                MetadataJson.WriteSchema(w, m.CurrentSchema);
                w.WriteNumber("last-column-id", m.LastColumnId);
            });
            Update(w, "set-current-schema", () => w.WriteNumber("schema-id", -1));
            Update(w, "add-spec", () =>
            {
                w.WritePropertyName("spec");
                MetadataJson.WriteSpec(w, m.Spec(m.DefaultSpecId));
            });
            Update(w, "set-default-spec", () => w.WriteNumber("spec-id", -1));
            Update(w, "add-sort-order", () =>
            {
                w.WritePropertyName("sort-order");
                MetadataJson.WriteSortOrder(w, m.SortOrders.FirstOrDefault(o => o.OrderId == m.DefaultSortOrderId) ?? new SortOrder(0, []));
            });
            Update(w, "set-default-sort-order", () => w.WriteNumber("sort-order-id", -1));
            Update(w, "set-location", () => w.WriteString("location", m.Location));
            Update(w, "set-properties", () =>
            {
                w.WriteStartObject("updates");
                foreach (var (key, value) in m.Properties) w.WriteString(key, value);
                w.WriteEndObject();
            });
            if (snapshot is not null) RestUpdates.Snapshot(w, snapshot, main);
        }, async, CancellationToken.None).ConfigureAwait(false);
        Current = committed ?? throw new IcebergException($"Another writer made a table {Name} while this write created it; write to it again.");
    }

    private static void Update(Utf8JsonWriter w, string action, Action body)
    {
        w.WriteStartObject();
        w.WriteString("action", action);
        body();
        w.WriteEndObject();
    }

    /// <exception cref="InvalidOperationException">Always: a staged table's first commit is never lost to another (it fails).</exception>
    public ValueTask RefreshAsync(bool async, CancellationToken cancellationToken) =>
        throw new InvalidOperationException("A staged table is not read again.");

    public void Dispose()
    {
    }
}

/// <summary>The updates of a commit, as Java's REST client sends them.</summary>
internal static class RestUpdates
{
    /// <summary>
    /// The updates of <paramref name="change"/> made on <paramref name="m"/>: as Java's client expires snapshots, the refs
    /// removed, then each snapshot removed by itself, then the statistics files of those that had them.
    /// </summary>
    public static void Write(Utf8JsonWriter w, TableChange change, TableMetadata m)
    {
        foreach (TableUpdate update in change.Updates)
        {
            switch (update)
            {
                case TableUpdate.AddSnapshot added:
                    AddSnapshot(w, added.Snapshot);
                    break;
                case TableUpdate.SetRef set:
                    SetRef(w, set.Ref);
                    break;
                case TableUpdate.RemoveRef removed:
                    w.WriteStartObject();
                    w.WriteString("action", "remove-snapshot-ref");
                    w.WriteString("ref-name", removed.Name);
                    w.WriteEndObject();
                    break;
                case TableUpdate.RemoveSnapshots removed:
                    foreach (long id in removed.SnapshotIds)
                    {
                        w.WriteStartObject();
                        w.WriteString("action", "remove-snapshots");
                        w.WriteStartArray("snapshot-ids");
                        w.WriteNumberValue(id);
                        w.WriteEndArray();
                        w.WriteEndObject();
                    }
                    foreach (StatisticsFile stats in m.Statistics.Where(s => removed.SnapshotIds.Contains(s.SnapshotId)).OrderBy(static s => s.Partition))
                    {
                        w.WriteStartObject();
                        w.WriteString("action", stats.Partition ? "remove-partition-statistics" : "remove-statistics");
                        w.WriteNumber("snapshot-id", stats.SnapshotId);
                        w.WriteEndObject();
                    }
                    break;
                case TableUpdate.AddSchema schema:
                    w.WriteStartObject();
                    w.WriteString("action", "add-schema");
                    w.WritePropertyName("schema");
                    MetadataJson.WriteSchema(w, schema.Schema);
                    w.WriteNumber("last-column-id", schema.LastColumnId);
                    w.WriteEndObject();
                    break;
                case TableUpdate.SetCurrentSchema current:
                    w.WriteStartObject();
                    w.WriteString("action", "set-current-schema");
                    w.WriteNumber("schema-id", current.SchemaId);
                    w.WriteEndObject();
                    break;
                case TableUpdate.AddSpec spec:
                    w.WriteStartObject();
                    w.WriteString("action", "add-spec");
                    w.WritePropertyName("spec");
                    MetadataJson.WriteSpec(w, spec.Spec);
                    w.WriteEndObject();
                    break;
                case TableUpdate.SetDefaultSpec spec:
                    w.WriteStartObject();
                    w.WriteString("action", "set-default-spec");
                    w.WriteNumber("spec-id", spec.SpecId);
                    w.WriteEndObject();
                    break;
                case TableUpdate.AddSortOrder order:
                    w.WriteStartObject();
                    w.WriteString("action", "add-sort-order");
                    w.WritePropertyName("sort-order");
                    MetadataJson.WriteSortOrder(w, order.Order);
                    w.WriteEndObject();
                    break;
                case TableUpdate.SetDefaultSortOrder order:
                    w.WriteStartObject();
                    w.WriteString("action", "set-default-sort-order");
                    w.WriteNumber("sort-order-id", order.OrderId);
                    w.WriteEndObject();
                    break;
                case TableUpdate.SetProperties set:
                    w.WriteStartObject();
                    w.WriteString("action", "set-properties");
                    w.WriteStartObject("updates");
                    foreach (var (key, value) in set.Updates) w.WriteString(key, value);
                    w.WriteEndObject();
                    w.WriteEndObject();
                    break;
                case TableUpdate.RemoveProperties unset:
                    w.WriteStartObject();
                    w.WriteString("action", "remove-properties");
                    w.WriteStartArray("removals");
                    foreach (string key in unset.Removals) w.WriteStringValue(key);
                    w.WriteEndArray();
                    w.WriteEndObject();
                    break;
                case TableUpdate.UpgradeFormatVersion upgrade:
                    w.WriteStartObject();
                    w.WriteString("action", "upgrade-format-version");
                    w.WriteNumber("format-version", upgrade.FormatVersion);
                    w.WriteEndObject();
                    break;
                default:
                    throw new InvalidOperationException($"The update {update.GetType().Name} is not one a REST commit sends.");
            }
        }
    }

    /// <summary>A requirement, as Java's REST client asserts it.</summary>
    public static void Requirement(Utf8JsonWriter w, TableRequirement required)
    {
        w.WriteStartObject();
        switch (required)
        {
            case RefRequirement r:
                w.WriteString("type", "assert-ref-snapshot-id");
                w.WriteString("ref", r.Ref);
                if (r.SnapshotId is long id) w.WriteNumber("snapshot-id", id);
                else w.WriteNull("snapshot-id");
                break;
            case CurrentSchemaRequirement r:
                w.WriteString("type", "assert-current-schema-id");
                w.WriteNumber("current-schema-id", r.SchemaId);
                break;
            case LastColumnIdRequirement r:
                w.WriteString("type", "assert-last-assigned-field-id");
                w.WriteNumber("last-assigned-field-id", r.LastColumnId);
                break;
            case DefaultSpecRequirement r:
                w.WriteString("type", "assert-default-spec-id");
                w.WriteNumber("default-spec-id", r.SpecId);
                break;
            case LastPartitionIdRequirement r:
                w.WriteString("type", "assert-last-assigned-partition-id");
                w.WriteNumber("last-assigned-partition-id", r.LastPartitionId);
                break;
            case DefaultSortOrderRequirement r:
                w.WriteString("type", "assert-default-sort-order-id");
                w.WriteNumber("default-sort-order-id", r.OrderId);
                break;
            default:
                throw new InvalidOperationException($"The requirement {required.GetType().Name} is not one a REST commit sends.");
        }
        w.WriteEndObject();
    }

    /// <summary>A snapshot added and (<paramref name="main"/>) made <c>main</c>'s (of a new table: no retention), or staged.</summary>
    public static void Snapshot(Utf8JsonWriter w, Snapshot snapshot, bool main = true)
    {
        AddSnapshot(w, snapshot);
        if (main) SetRef(w, new SnapshotRef("main", snapshot.SnapshotId, false, null, null, null));
    }

    private static void AddSnapshot(Utf8JsonWriter w, Snapshot snapshot)
    {
        w.WriteStartObject();
        w.WriteString("action", "add-snapshot");
        w.WritePropertyName("snapshot");
        MetadataJson.WriteSnapshot(w, snapshot);
        w.WriteEndObject();
    }

    /// <summary>A ref set, as Java sends it: its name, snapshot, type and the retention it has.</summary>
    private static void SetRef(Utf8JsonWriter w, SnapshotRef r)
    {
        w.WriteStartObject();
        w.WriteString("action", "set-snapshot-ref");
        w.WriteString("ref-name", r.Name);
        MetadataJson.WriteRefMembers(w, r);
        w.WriteEndObject();
    }
}
