using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A change a commit makes to a table's metadata (the REST spec's table updates, as far as this kernel makes them).</summary>
internal abstract record TableUpdate
{
    private protected TableUpdate()
    {
    }

    /// <summary>Adds a snapshot and makes it <c>main</c>'s (its sequence number the table's new last one).</summary>
    public sealed record AddSnapshot(Snapshot Snapshot) : TableUpdate;

    /// <summary>
    /// Removes snapshots, with their entries in the snapshot log (the log keeps only the entries after the last entry of
    /// a removed one, as Java's library cuts it) and their statistics files' entries.
    /// </summary>
    public sealed record RemoveSnapshots(IReadOnlySet<long> SnapshotIds) : TableUpdate;

    /// <summary>Removes a branch or a tag (never <c>main</c>).</summary>
    public sealed record RemoveRef(string Name) : TableUpdate;
}

/// <summary>
/// The state a commit's changes were made for: each named ref at its snapshot (null: no such ref). A catalog refuses
/// the commit when the table no longer is in it (another writer committed first); a commit to a path is made on the
/// metadata file read, so it holds by itself.
/// </summary>
internal readonly record struct RefRequirement(string Ref, long? SnapshotId);

/// <summary>What a commit changes in a table's metadata, and the state it requires of the table.</summary>
/// <param name="Updates">The changes, in order.</param>
/// <param name="Requirements">The refs as the changes were made for them.</param>
internal sealed record TableChange(IReadOnlyList<TableUpdate> Updates, IReadOnlyList<RefRequirement> Requirements)
{
    /// <summary>A new snapshot made <c>main</c>'s, required to be made on <paramref name="parent"/> (main's snapshot now).</summary>
    public static TableChange Snapshot(Snapshot snapshot, long? parent) => new([new TableUpdate.AddSnapshot(snapshot)], [new RefRequirement("main", parent)]);

    /// <summary>The snapshot this change adds, or null.</summary>
    public Snapshot? Added => Updates.OfType<TableUpdate.AddSnapshot>().LastOrDefault()?.Snapshot;

    /// <summary>The snapshots this change removes.</summary>
    public IEnumerable<long> RemovedSnapshots => Updates.OfType<TableUpdate.RemoveSnapshots>().SelectMany(static r => r.SnapshotIds);

    /// <summary>The refs this change removes.</summary>
    public IEnumerable<string> RemovedRefs => Updates.OfType<TableUpdate.RemoveRef>().Select(static r => r.Name);
}
