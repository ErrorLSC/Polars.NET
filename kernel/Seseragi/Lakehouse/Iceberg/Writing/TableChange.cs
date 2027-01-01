using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A change a commit makes to a table's metadata (the REST spec's table updates, as far as this kernel makes them).</summary>
internal abstract record TableUpdate
{
    private protected TableUpdate()
    {
    }

    /// <summary>Adds a snapshot (its sequence number the table's new last one); a <see cref="SetRef"/> names it.</summary>
    public sealed record AddSnapshot(Snapshot Snapshot) : TableUpdate;

    /// <summary>
    /// Points a branch or a tag at a snapshot (made, or replaced), with its retention as given (null members: not set).
    /// <c>main</c> set makes its snapshot the table's current one, with an entry in the snapshot log.
    /// </summary>
    public sealed record SetRef(SnapshotRef Ref) : TableUpdate;

    /// <summary>
    /// Removes snapshots, with their entries in the snapshot log (the log keeps only the entries after the last entry of
    /// a removed one, as Java's library cuts it) and their statistics files' entries.
    /// </summary>
    public sealed record RemoveSnapshots(IReadOnlySet<long> SnapshotIds) : TableUpdate;

    /// <summary>Removes a branch or a tag (never <c>main</c>).</summary>
    public sealed record RemoveRef(string Name) : TableUpdate;

    /// <summary>Adds a schema (its id one no schema of the table has), and raises the table's last column id to <paramref name="LastColumnId"/>.</summary>
    public sealed record AddSchema(IcebergSchema Schema, int LastColumnId) : TableUpdate;

    /// <summary>Makes a schema the current one: by its id, or <see cref="LastAdded"/> for the schema this change added.</summary>
    public sealed record SetCurrentSchema(int SchemaId) : TableUpdate;

    /// <summary>Adds a partition spec (its id one no spec of the table has); the last partition id rises to its fields'.</summary>
    public sealed record AddSpec(PartitionSpec Spec) : TableUpdate;

    /// <summary>Makes a partition spec the default one: by its id, or <see cref="LastAdded"/> for the spec this change added.</summary>
    public sealed record SetDefaultSpec(int SpecId) : TableUpdate;

    /// <summary>Adds a sort order (its id one no order of the table has; id 0 only for the unsorted order).</summary>
    public sealed record AddSortOrder(SortOrder Order) : TableUpdate;

    /// <summary>Makes a sort order the default one: by its id, or <see cref="LastAdded"/> for the order this change added.</summary>
    public sealed record SetDefaultSortOrder(int OrderId) : TableUpdate;

    /// <summary>Sets table properties (added, or their values replaced).</summary>
    public sealed record SetProperties(IReadOnlyDictionary<string, string> Updates) : TableUpdate;

    /// <summary>Removes table properties.</summary>
    public sealed record RemoveProperties(IReadOnlyList<string> Removals) : TableUpdate;

    /// <summary>
    /// Raises the table's format version (never lowers it); to 3 the table's row lineage starts (<c>next-row-id</c> 0;
    /// the snapshots before it keep none).
    /// </summary>
    public sealed record UpgradeFormatVersion(int FormatVersion) : TableUpdate;

    /// <summary>
    /// Sets the table's last sequence number without a snapshot (never lowers it): a Delta table's Iceberg metadata takes
    /// each Delta version as a sequence number, those of Delta commits that add no snapshot too, as Delta's converter does.
    /// Not a REST update: only for metadata files this kernel writes itself.
    /// </summary>
    public sealed record SetLastSequenceNumber(long SequenceNumber) : TableUpdate;

    /// <summary>
    /// Raises the table's next row id (format version 3) to at least <paramref name="NextRowId"/>, after the row ids a
    /// snapshot of the same change assigns: a Delta table's Iceberg metadata keeps it above Delta's row id high water
    /// mark. Not a REST update: only for metadata files this kernel writes itself.
    /// </summary>
    public sealed record RaiseNextRowId(long NextRowId) : TableUpdate;

    /// <summary>The id that names the schema, spec or sort order added by the same change (the REST spec's <c>-1</c>).</summary>
    public const int LastAdded = -1;
}

/// <summary>
/// What a commit requires of the table: the state its changes were made for. A catalog refuses the commit when the table
/// is no longer in it (another writer committed first); a commit to a path is made on the metadata file read, so it holds
/// by itself.
/// </summary>
internal abstract record TableRequirement
{
    private protected TableRequirement()
    {
    }
}

/// <summary>A named ref at its snapshot (null: no such ref) (<c>assert-ref-snapshot-id</c>).</summary>
internal sealed record RefRequirement(string Ref, long? SnapshotId) : TableRequirement;

/// <summary>The current schema's id (<c>assert-current-schema-id</c>).</summary>
internal sealed record CurrentSchemaRequirement(int SchemaId) : TableRequirement;

/// <summary>The last column id assigned (<c>assert-last-assigned-field-id</c>): no column added meanwhile.</summary>
internal sealed record LastColumnIdRequirement(int LastColumnId) : TableRequirement;

/// <summary>The default partition spec's id (<c>assert-default-spec-id</c>).</summary>
internal sealed record DefaultSpecRequirement(int SpecId) : TableRequirement;

/// <summary>The last partition field id assigned (<c>assert-last-assigned-partition-id</c>).</summary>
internal sealed record LastPartitionIdRequirement(int LastPartitionId) : TableRequirement;

/// <summary>The default sort order's id (<c>assert-default-sort-order-id</c>).</summary>
internal sealed record DefaultSortOrderRequirement(int OrderId) : TableRequirement;

/// <summary>What a commit changes in a table's metadata, and the state it requires of the table.</summary>
/// <param name="Updates">The changes, in order.</param>
/// <param name="Requirements">The state the changes were made for.</param>
internal sealed record TableChange(IReadOnlyList<TableUpdate> Updates, IReadOnlyList<TableRequirement> Requirements)
{
    /// <summary>
    /// A new snapshot made <paramref name="branch"/>'s (its retention as <paramref name="m"/> has it; a branch it lacks made),
    /// required to be made on <paramref name="m"/>'s refs as they are (<see cref="RefsAsSeen"/>).
    /// </summary>
    /// <param name="snapshot">The snapshot.</param>
    /// <param name="m">The metadata the snapshot was made on.</param>
    /// <param name="branch">The branch.</param>
    public static TableChange Snapshot(Snapshot snapshot, TableMetadata m, string branch = "main") =>
        new([new TableUpdate.AddSnapshot(snapshot), Moved(m, branch, snapshot.SnapshotId)], RefsAsSeen(m, branch));

    /// <summary>
    /// A new snapshot staged (write-audit-publish): added to the table, no ref moved to it; required to be made on
    /// <paramref name="m"/>'s refs as they are (<see cref="RefsAsSeen"/>: its parent is <paramref name="branch"/>'s snapshot).
    /// </summary>
    public static TableChange Staged(Snapshot snapshot, TableMetadata m, string branch = "main") =>
        new([new TableUpdate.AddSnapshot(snapshot)], RefsAsSeen(m, branch));

    /// <summary>
    /// Every ref of <paramref name="m"/> at its snapshot (sorted by name), and <paramref name="branch"/> missing when the
    /// table lacks it: a commit made on <paramref name="m"/> requires them so (a concurrent commit to any ref, which moves
    /// the table's sequence number on, is another writer's first).
    /// </summary>
    public static List<RefRequirement> RefsAsSeen(TableMetadata m, string branch) =>
    [
        .. m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal).Select(static r => new RefRequirement(r.Name, r.SnapshotId)),
        .. m.Refs.ContainsKey(branch) ? (RefRequirement[])[] : [new RefRequirement(branch, null)],
    ];

    /// <summary><paramref name="branch"/> of <paramref name="m"/> moved to <paramref name="snapshotId"/> (its retention kept), or made there.</summary>
    public static TableUpdate.SetRef Moved(TableMetadata m, string branch, long snapshotId) =>
        new(m.Refs.TryGetValue(branch, out SnapshotRef? r) ? r with { SnapshotId = snapshotId } : new SnapshotRef(branch, snapshotId, false, null, null, null));

    /// <summary>The snapshot this change adds, or null.</summary>
    public Snapshot? Added => Updates.OfType<TableUpdate.AddSnapshot>().LastOrDefault()?.Snapshot;

    /// <summary>Each property this change sets (its value) or removes (null), its last update counting, in the order the change names them.</summary>
    public Dictionary<string, string?> PropertyChanges
    {
        get
        {
            Dictionary<string, string?> changes = new(StringComparer.Ordinal);
            foreach (TableUpdate update in Updates)
            {
                if (update is TableUpdate.SetProperties set)
                    foreach ((string key, string value) in set.Updates) changes[key] = value;
                else if (update is TableUpdate.RemoveProperties removed)
                    foreach (string key in removed.Removals) changes[key] = null;
            }
            return changes;
        }
    }

    /// <summary>The table's properties as this change leaves <paramref name="before"/>.</summary>
    public IReadOnlyDictionary<string, string> PropertiesAfter(IReadOnlyDictionary<string, string> before)
    {
        Dictionary<string, string?> changes = PropertyChanges;
        if (changes.Count == 0) return before;
        Dictionary<string, string> after = new(before, StringComparer.Ordinal);
        foreach ((string key, string? value) in changes)
        {
            if (value is null) after.Remove(key);
            else after[key] = value;
        }
        return after;
    }

    /// <summary>The snapshots this change removes.</summary>
    public IEnumerable<long> RemovedSnapshots => Updates.OfType<TableUpdate.RemoveSnapshots>().SelectMany(static r => r.SnapshotIds);

    /// <summary>
    /// The refs as this change leaves those it sets or removes, in the order it first names them: each one's last
    /// <see cref="TableUpdate.SetRef"/>, or null when its last update removes it.
    /// </summary>
    public IReadOnlyList<(string Name, SnapshotRef? Ref)> RefChanges
    {
        get
        {
            List<string> order = [];
            Dictionary<string, SnapshotRef?> last = new(StringComparer.Ordinal);
            foreach (TableUpdate update in Updates)
            {
                (string name, SnapshotRef? r) = update switch
                {
                    TableUpdate.SetRef set => (set.Ref.Name, set.Ref),
                    TableUpdate.RemoveRef removed => (removed.Name, (SnapshotRef?)null),
                    _ => (null!, null),
                };
                if (name is null) continue;
                if (!last.ContainsKey(name)) order.Add(name);
                last[name] = r;
            }
            return [.. order.Select(n => (n, last[n]))];
        }
    }

    /// <summary>
    /// <paramref name="m"/> with the schemas as this change leaves them (a schema it adds there and current, or the one
    /// it makes current); every other member as it is. For writing data by the schema the commit will make current.
    /// </summary>
    public TableMetadata WithSchema(TableMetadata m)
    {
        if (Updates.OfType<TableUpdate.AddSchema>().LastOrDefault() is { } added)
            return m with { Schemas = [.. m.Schemas, added.Schema], CurrentSchemaId = added.Schema.SchemaId, LastColumnId = Math.Max(m.LastColumnId, added.LastColumnId) };
        return Updates.OfType<TableUpdate.SetCurrentSchema>().LastOrDefault() is { SchemaId: >= 0 } current ? m with { CurrentSchemaId = current.SchemaId } : m;
    }
}
