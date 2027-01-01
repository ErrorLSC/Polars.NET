using System.Text.Json;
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
        }, w => RestUpdates.Write(w, change.Updates, m), async, CancellationToken.None).ConfigureAwait(false);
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
    public ValueTask CommitCreateAsync(bool async) => CommitAsync([], async);

    /// <exception cref="IcebergException">Another writer made a table of the name meanwhile.</exception>
    /// <exception cref="InvalidOperationException">The change is not one snapshot (a staged table is made by its first: of
    /// main, or staged by write-audit-publish).</exception>
    public async ValueTask<bool> TryCommitAsync(TableChange change, bool async)
    {
        if (change.Updates is not ([TableUpdate.AddSnapshot] or [TableUpdate.AddSnapshot, TableUpdate.SetRef { Ref.Name: "main" }]))
            throw new InvalidOperationException("A staged table is made by a snapshot of main, or one staged, alone.");
        await CommitAsync(change.Updates, async).ConfigureAwait(false);
        return true;
    }

    /// <summary>Makes the table: its definition as staged, then <paramref name="first"/>.</summary>
    private async ValueTask CommitAsync(IReadOnlyList<TableUpdate> first, bool async)
    {
        TableMetadata m = Current.Metadata;
        IcebergRestTable? committed = await client.CommitTableAsync(ns, table, static w =>
        {
            w.WriteStartObject();
            w.WriteString("type", "assert-create");
            w.WriteEndObject();
        }, w =>
        {
            RestUpdates.Update(w, "assign-uuid", () => w.WriteString("uuid", m.TableUuid ?? throw new IcebergException($"The catalog staged {Name} without a UUID.")));
            RestUpdates.Write(w,
            [
                new TableUpdate.UpgradeFormatVersion(m.FormatVersion),
                new TableUpdate.AddSchema(m.CurrentSchema, m.LastColumnId), new TableUpdate.SetCurrentSchema(TableUpdate.LastAdded),
                new TableUpdate.AddSpec(m.Spec(m.DefaultSpecId)), new TableUpdate.SetDefaultSpec(TableUpdate.LastAdded),
                new TableUpdate.AddSortOrder(m.SortOrders.FirstOrDefault(o => o.OrderId == m.DefaultSortOrderId) ?? new SortOrder(0, [])),
                new TableUpdate.SetDefaultSortOrder(TableUpdate.LastAdded),
            ], m);
            RestUpdates.Update(w, "set-location", () => w.WriteString("location", m.Location));
            RestUpdates.Write(w, [new TableUpdate.SetProperties(m.Properties), .. first], m);
        }, async, CancellationToken.None).ConfigureAwait(false);
        Current = committed ?? throw new IcebergException($"Another writer made a table {Name} while this write created it; write to it again.");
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
    /// <paramref name="updates"/> made on <paramref name="m"/>: as Java's client expires snapshots, the refs removed, then
    /// each snapshot removed by itself, then the statistics files of those that had them.
    /// </summary>
    public static void Write(Utf8JsonWriter w, IReadOnlyList<TableUpdate> updates, TableMetadata m)
    {
        foreach (TableUpdate update in updates)
        {
            switch (update)
            {
                case TableUpdate.AddSnapshot added:
                    Update(w, "add-snapshot", () =>
                    {
                        w.WritePropertyName("snapshot");
                        MetadataJson.WriteSnapshot(w, added.Snapshot);
                    });
                    break;
                case TableUpdate.SetRef set:
                    // As Java sends it: the ref's name, snapshot, type and the retention it has.
                    Update(w, "set-snapshot-ref", () =>
                    {
                        w.WriteString("ref-name", set.Ref.Name);
                        MetadataJson.WriteRefMembers(w, set.Ref);
                    });
                    break;
                case TableUpdate.RemoveRef removed:
                    Update(w, "remove-snapshot-ref", () => w.WriteString("ref-name", removed.Name));
                    break;
                case TableUpdate.RemoveSnapshots removed:
                    foreach (long id in removed.SnapshotIds)
                    {
                        Update(w, "remove-snapshots", () =>
                        {
                            w.WriteStartArray("snapshot-ids");
                            w.WriteNumberValue(id);
                            w.WriteEndArray();
                        });
                    }
                    foreach (StatisticsFile stats in m.Statistics.Where(s => removed.SnapshotIds.Contains(s.SnapshotId)).OrderBy(static s => s.Partition))
                        Update(w, stats.Partition ? "remove-partition-statistics" : "remove-statistics", () => w.WriteNumber("snapshot-id", stats.SnapshotId));
                    break;
                case TableUpdate.AddSchema schema:
                    Update(w, "add-schema", () =>
                    {
                        w.WritePropertyName("schema");
                        MetadataJson.WriteSchema(w, schema.Schema);
                        w.WriteNumber("last-column-id", schema.LastColumnId);
                    });
                    break;
                case TableUpdate.SetCurrentSchema current:
                    Update(w, "set-current-schema", () => w.WriteNumber("schema-id", current.SchemaId));
                    break;
                case TableUpdate.AddSpec spec:
                    Update(w, "add-spec", () =>
                    {
                        w.WritePropertyName("spec");
                        MetadataJson.WriteSpec(w, spec.Spec);
                    });
                    break;
                case TableUpdate.SetDefaultSpec spec:
                    Update(w, "set-default-spec", () => w.WriteNumber("spec-id", spec.SpecId));
                    break;
                case TableUpdate.AddSortOrder order:
                    Update(w, "add-sort-order", () =>
                    {
                        w.WritePropertyName("sort-order");
                        MetadataJson.WriteSortOrder(w, order.Order);
                    });
                    break;
                case TableUpdate.SetDefaultSortOrder order:
                    Update(w, "set-default-sort-order", () => w.WriteNumber("sort-order-id", order.OrderId));
                    break;
                case TableUpdate.SetProperties set:
                    Update(w, "set-properties", () =>
                    {
                        w.WriteStartObject("updates");
                        foreach (var (key, value) in set.Updates) w.WriteString(key, value);
                        w.WriteEndObject();
                    });
                    break;
                case TableUpdate.RemoveProperties unset:
                    Update(w, "remove-properties", () =>
                    {
                        w.WriteStartArray("removals");
                        foreach (string key in unset.Removals) w.WriteStringValue(key);
                        w.WriteEndArray();
                    });
                    break;
                case TableUpdate.UpgradeFormatVersion upgrade:
                    Update(w, "upgrade-format-version", () => w.WriteNumber("format-version", upgrade.FormatVersion));
                    break;
                default:
                    throw new InvalidOperationException($"The update {update.GetType().Name} is not one a REST commit sends.");
            }
        }
    }

    /// <summary>One update: its action, then the members <paramref name="body"/> writes.</summary>
    public static void Update(Utf8JsonWriter w, string action, Action body)
    {
        w.WriteStartObject();
        w.WriteString("action", action);
        body();
        w.WriteEndObject();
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
}
