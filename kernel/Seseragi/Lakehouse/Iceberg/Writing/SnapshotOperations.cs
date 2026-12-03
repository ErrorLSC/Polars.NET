using System.Collections.Frozen;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>How much a row-level change checks of what other writers committed meanwhile (<c>write.OPERATION.isolation-level</c>).</summary>
internal enum IsolationLevel
{
    /// <summary>The default: data files added meanwhile that may hold rows the change is for conflict with it.</summary>
    Serializable,

    /// <summary>Only the files the change read or deletes from being gone conflicts.</summary>
    Snapshot,
}

/// <summary>The isolation levels of a table's row-level operations.</summary>
internal static class Isolation
{
    /// <summary>
    /// The isolation level of <paramref name="operation"/> (<c>delete</c>, <c>update</c>, <c>merge</c>):
    /// <c>write.OPERATION.isolation-level</c>, <c>snapshot</c> or (anything else, the default) serializable.
    /// </summary>
    public static IsolationLevel Of(IReadOnlyDictionary<string, string> properties, string operation) =>
        properties.TryGetValue($"write.{operation}.isolation-level", out string? level) && string.Equals(level.Trim(), "snapshot", StringComparison.OrdinalIgnoreCase)
            ? IsolationLevel.Snapshot
            : IsolationLevel.Serializable;
}

/// <summary>
/// A change to a table committed as one snapshot, one of the operations of Iceberg's Java library: each tells which
/// files it adds and which it removes (on the table as each attempt of the commit finds it), and what another writer's
/// commit meanwhile makes a conflict. <see cref="Commit"/> makes the snapshot (<see cref="SnapshotProducer"/>).
/// </summary>
internal abstract class SnapshotOperation
{
    /// <summary>What the snapshot changes, as the producer commits it, for the table as <paramref name="m"/> describes it.</summary>
    internal abstract SnapshotChange Change(TableMetadata m);

    /// <summary>A schema change committed with the snapshot (a write that evolves the schema); null: none.</summary>
    public TableChange? SchemaChange { get; init; }

    /// <summary>The branch the snapshot is committed to (<see cref="SnapshotChange.Branch"/>).</summary>
    public string Branch { get; init; } = "main";

    /// <summary>The id of write-audit-publish the snapshot is staged under (<see cref="SnapshotChange.WapId"/>); null: committed to <see cref="Branch"/>.</summary>
    public string? WapId { get; init; }

    /// <summary>Commits the operation to <paramref name="target"/>; see <see cref="SnapshotProducer.Commit(ICommitTarget, IWritableFileSystem, TableLocations, SnapshotChange)"/>.</summary>
    /// <param name="target">The table, as the operation was made on.</param>
    /// <param name="files">The storage of the table's files, rooted at <see cref="TableLocations.Root"/>.</param>
    /// <param name="locations">Where the table's new files go.</param>
    /// <exception cref="IcebergCommitConflictException">Another writer's commit conflicts with the operation: it is to be
    /// made again on the table as it is now.</exception>
    public Snapshot Commit(ICommitTarget target, IWritableFileSystem files, TableLocations locations) =>
        SnapshotProducer.Commit(target, files, locations, Change(target.Metadata) with { SchemaChange = SchemaChange, Branch = Branch, WapId = WapId });

    /// <inheritdoc cref="Commit"/>
    public ValueTask<Snapshot> CommitAsync(ICommitTarget target, IWritableFileSystem files, TableLocations locations, bool async,
        CancellationToken cancellationToken) =>
        SnapshotProducer.CommitAsync(target, files, locations, Change(target.Metadata) with { SchemaChange = SchemaChange, Branch = Branch, WapId = WapId }, async, cancellationToken);

    /// <summary>
    /// With serializable isolation, whether a data file another writer added may hold a row the operation is for, by the
    /// engine's filter <paramref name="filter"/> (Java's conflict detection filter; every file without one); null with
    /// snapshot isolation (none does).
    /// </summary>
    private protected static Func<ContentFile, bool>? Conflicts(TableMetadata m, ScalarExpr? filter, IsolationLevel isolation)
    {
        if (isolation == IsolationLevel.Snapshot) return null;
        DataFileSkipping? skipping = filter is null ? null : DataFileSkipping.Create(m, m.CurrentSchema, filter);
        return skipping is null ? static _ => true : skipping.MightMatch;
    }
}

/// <summary>Adds data files (Java's <c>AppendFiles</c>): operation <c>append</c>; nothing conflicts.</summary>
internal sealed class AppendFiles(IReadOnlyList<ContentFile> files) : SnapshotOperation
{
    internal override SnapshotChange Change(TableMetadata m) => new() { Added = files };
}

/// <summary>
/// Replaces data files with others (Java's <c>OverwriteFiles</c>), operation <c>overwrite</c>: the files the change
/// read and wrote again or removed (<see cref="Removed"/>), or every live file (<see cref="RemovesEveryFile"/>, a whole
/// overwrite); with a <see cref="RowFilter"/> (an overwrite by a predicate), the delete files of the partitions it takes
/// whole too. A commit after another writer's conflicts when a file it removes is gone, when that writer added delete
/// files (rows of the files it read may have been deleted meanwhile), or with serializable isolation when it added a
/// data file that may hold rows the change is for.
/// </summary>
internal sealed class OverwriteFiles : SnapshotOperation
{
    /// <summary>The data files added (the rows written, the files written again).</summary>
    public IReadOnlyList<ContentFile> Added { get; init; } = [];

    /// <summary>The data files the change read and removes (paths as the manifests name them).</summary>
    public IReadOnlySet<string> Removed { get; init; } = FrozenSet<string>.Empty;

    /// <summary>Every live data file is removed, whatever the table holds when the commit is made (nothing is checked).</summary>
    public bool RemovesEveryFile { get; init; }

    /// <summary>The predicate the rows replaced are chosen by, for the delete files of the partitions it takes whole; null: none go.</summary>
    public RowFilter? RowFilter { get; init; }

    /// <summary>The snapshot the change was made on.</summary>
    public long? BaseSnapshotId { get; init; }

    /// <summary>The engine's filter of the rows replaced: what a data file another writer added is checked against.</summary>
    public ScalarExpr? ConflictDetectionFilter { get; init; }

    public IsolationLevel Isolation { get; init; }

    internal override SnapshotChange Change(TableMetadata m)
    {
        if (RemovesEveryFile)
            return new SnapshotChange { Operation = "overwrite", Added = Added, Removes = static _ => true, RemovesDeletes = Deletes(RowFilter) };
        IReadOnlySet<string> removed = Removed;
        return new SnapshotChange
        {
            Operation = "overwrite",
            Added = Added,
            Removes = removed.Count == 0 ? null : f => removed.Contains(f.FilePath),
            RemovesDeletes = Deletes(RowFilter),
            Required = removed,
            BaseSnapshotId = BaseSnapshotId,
            ConflictsWith = Conflicts(m, ConflictDetectionFilter, Isolation),
        };
    }

    internal static Func<ContentFile, bool>? Deletes(RowFilter? filter) => filter is null ? null : filter.TakesPartitionOf;
}

/// <summary>
/// Removes data files every row of which a predicate deletes, without reading them (Java's <c>DeleteFiles</c> by a row
/// filter), operation <c>delete</c>: the files chosen by their partition values and metrics, and the delete files of the
/// partitions the predicate takes whole. Conflicts as <see cref="OverwriteFiles"/>'s.
/// </summary>
internal sealed class DeleteFiles : SnapshotOperation
{
    /// <summary>The data files removed (paths as the manifests name them).</summary>
    public required IReadOnlySet<string> Removed { get; init; }

    /// <summary>The predicate, for the delete files of the partitions it takes whole; null: none go.</summary>
    public RowFilter? RowFilter { get; init; }

    /// <inheritdoc cref="OverwriteFiles.BaseSnapshotId"/>
    public long? BaseSnapshotId { get; init; }

    /// <summary>The engine's filter of the rows deleted: what a data file another writer added is checked against.</summary>
    public ScalarExpr? ConflictDetectionFilter { get; init; }

    public IsolationLevel Isolation { get; init; }

    internal override SnapshotChange Change(TableMetadata m)
    {
        IReadOnlySet<string> removed = Removed;
        return new SnapshotChange
        {
            Operation = "delete",
            Removes = f => removed.Contains(f.FilePath),
            RemovesDeletes = OverwriteFiles.Deletes(RowFilter),
            Required = removed,
            BaseSnapshotId = BaseSnapshotId,
            ConflictsWith = Conflicts(m, ConflictDetectionFilter, Isolation),
        };
    }
}

/// <summary>
/// Replaces the partitions the files added fall into (Java's <c>ReplacePartitions</c>), operation <c>overwrite</c> with
/// <c>replace-partitions</c>: the data and delete files of the table's partitioning <paramref name="spec"/> in those
/// partitions (an unpartitioned table's every file), chosen on the table as each attempt of the commit finds it; nothing
/// conflicts.
/// </summary>
internal sealed class ReplacePartitions(IReadOnlyList<ContentFile> files, PartitionSpec spec) : SnapshotOperation
{
    internal override SnapshotChange Change(TableMetadata m)
    {
        if (spec.Fields.Count == 0)
            return new SnapshotChange { Operation = "overwrite", Added = files, Removes = static _ => true, RemovesDeletes = static _ => true, ReplacePartitions = true };
        HashSet<string> partitions = [.. files.Select(static f => PartitionKeys.TupleKey(f.Partition))];
        bool Replaced(ContentFile f) => f.SpecId == spec.SpecId && partitions.Contains(PartitionKeys.TupleKey(f.Partition));
        return new SnapshotChange { Operation = "overwrite", Added = files, ReplacePartitions = true, Removes = Replaced, RemovesDeletes = Replaced };
    }
}

/// <summary>What a row-level change was asked as, which sets the checks of its <see cref="RowDelta"/>.</summary>
internal enum RowLevelCommand
{
    /// <summary>A delete: the data files deleted from must still be there (and, serializable, no data file added may hold rows it is for).</summary>
    Delete,

    /// <summary>An update: as a delete's, and the delete files it replaces must still be there, and no delete file added may apply to rows it is for.</summary>
    Update,

    /// <summary>A merge: checked as an update.</summary>
    Merge,
}

/// <summary>
/// Adds delete files (and data files) and removes delete files whose rows the added ones hold again (Java's
/// <c>RowDelta</c>): operation <c>delete</c> when it adds delete files only, <c>overwrite</c> otherwise. A commit after
/// another writer's conflicts, as Spark's commits of <see cref="RowLevelCommand"/> check it, when a data file the
/// delete files delete from is gone, or with serializable isolation when a data file added may hold rows the change is
/// for; delete files another writer added (or removed) meanwhile do not conflict with a delete, but do with an update or
/// a merge (one of those it replaces gone, or one added in a partition that may hold rows it is for).
/// </summary>
internal sealed class RowDelta : SnapshotOperation
{
    /// <summary>The data files added.</summary>
    public IReadOnlyList<ContentFile> AddedRows { get; init; } = [];

    /// <summary>The delete files added (each of its data files' partition spec and partition).</summary>
    public IReadOnlyList<ContentFile> AddedDeletes { get; init; } = [];

    /// <summary>
    /// The delete files removed (<see cref="DeletionVectorFiles.Key"/>: a deletion vector by its Puffin file and offset):
    /// those whose rows the added ones hold again; one gone meanwhile is not looked for.
    /// </summary>
    public IReadOnlySet<string> RemovedDeletes { get; init; } = FrozenSet<string>.Empty;

    /// <summary>The data files the delete files delete rows of (paths as the manifests name them).</summary>
    public IReadOnlySet<string> ReferencedDataFiles { get; init; } = FrozenSet<string>.Empty;

    public RowLevelCommand Command { get; init; }

    /// <inheritdoc cref="OverwriteFiles.BaseSnapshotId"/>
    public long? BaseSnapshotId { get; init; }

    /// <summary>The engine's filter of the rows changed: what a data file another writer added is checked against.</summary>
    public ScalarExpr? ConflictDetectionFilter { get; init; }

    public IsolationLevel Isolation { get; init; }

    internal override SnapshotChange Change(TableMetadata m)
    {
        IReadOnlySet<string> removedDeletes = RemovedDeletes;
        bool strict = Command != RowLevelCommand.Delete;
        return new SnapshotChange
        {
            Added = AddedRows,
            AddedDeletes = AddedDeletes,
            RemovesDeletes = removedDeletes.Count == 0 ? null : d => removedDeletes.Contains(DeletionVectorFiles.Key(d)),
            RequiredDeletes = strict ? removedDeletes : null,
            ConflictsWithDeletes = strict ? DeletesConflict(m, ConflictDetectionFilter) : null,
            MustExist = ReferencedDataFiles,
            VectorsFor = AddedDeletes.Any(DeletionVectorFiles.IsVector)
                ? AddedDeletes.Where(DeletionVectorFiles.IsVector).Select(static d => d.ReferencedDataFile!).ToHashSet(StringComparer.Ordinal)
                : null,
            BaseSnapshotId = BaseSnapshotId,
            ConflictsWith = Conflicts(m, ConflictDetectionFilter, Isolation),
        };
    }

    /// <summary>
    /// Whether a delete file another writer added may apply to rows the change is for: by its partition values against
    /// the engine's filter (a position delete file's metrics are of paths and positions, not the table's columns); every
    /// delete file without a filter.
    /// </summary>
    private static Func<ContentFile, bool> DeletesConflict(TableMetadata m, ScalarExpr? filter)
    {
        DataFileSkipping? skipping = filter is null ? null : DataFileSkipping.Create(m, m.CurrentSchema, filter);
        if (skipping is null) return static _ => true;
        return d => skipping.MightMatch(d with
        {
            Content = FileContent.Data, ColumnSizes = [], ValueCounts = [], NullValueCounts = [], NanValueCounts = [], LowerBounds = [], UpperBounds = [],
        });
    }
}
