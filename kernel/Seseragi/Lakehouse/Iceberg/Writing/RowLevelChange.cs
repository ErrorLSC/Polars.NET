using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// A delete, an update or a merge of rows, made on one snapshot: the snapshot operations it may end in, each with what
/// another writer's commit is checked against.
/// </summary>
/// <param name="Table">The table's metadata.</param>
/// <param name="Command">What the change was asked as; <c>write.COMMAND.isolation-level</c> says how strictly it is checked.</param>
/// <param name="BaseSnapshotId">The snapshot whose rows were read; null: the table had none.</param>
/// <param name="Filter">The engine's filter of the rows changed, as it was pushed into a scan; null: every file may hold one.</param>
internal sealed record RowLevelChange(TableMetadata Table, RowLevelCommand Command, long? BaseSnapshotId, ScalarExpr? Filter)
{
    /// <summary>The branch whose rows are changed.</summary>
    public string Branch { get; init; } = "main";

    /// <summary>The write-audit-publish id the snapshot is staged under; null: committed to <see cref="Branch"/>.</summary>
    public string? WapId { get; init; }

    /// <summary>A schema change committed with the rows; null: none.</summary>
    public TableChange? SchemaChange { get; init; }

    private IsolationLevel Isolation => Writing.Isolation.Of(Table.Properties, Name(Command));

    /// <summary>
    /// Whether the table's changes of a kind are merge-on-read (<c>write.COMMAND.mode</c>: deleted rows in delete files,
    /// the data files left) rather than copy-on-write, the default.
    /// </summary>
    /// <param name="m">The table's metadata.</param>
    /// <param name="command">The kind.</param>
    /// <param name="location">The table, as the message names it.</param>
    /// <exception cref="IcebergException">The property names neither mode.</exception>
    public static bool IsMergeOnRead(TableMetadata m, RowLevelCommand command, string location)
    {
        string property = $"write.{Name(command)}.mode";
        if (!m.Properties.TryGetValue(property, out string? mode)) return false;
        return mode.Trim().ToLowerInvariant() switch
        {
            "copy-on-write" => false,
            "merge-on-read" => true,
            _ => throw new IcebergException($"The table at {location} has {property} '{mode}', which is no mode: set it to copy-on-write or merge-on-read."),
        };
    }

    /// <summary>Rows added alone: no row that was there is changed.</summary>
    public AppendFiles Append(IReadOnlyList<ContentFile> added) => new(added) { SchemaChange = SchemaChange, Branch = Branch, WapId = WapId };

    /// <summary>Data files written again without the rows changed, or removed, and the files with the new rows.</summary>
    /// <param name="added">The data files written.</param>
    /// <param name="removed">The data files that go (paths as the manifests name them).</param>
    /// <param name="rows">The predicate the rows were chosen by, for the delete files of the partitions it takes whole; null: none go.</param>
    public OverwriteFiles Overwrite(IReadOnlyList<ContentFile> added, IReadOnlySet<string> removed, RowFilter? rows = null) => new()
    {
        Added = added, Removed = removed, RowFilter = rows, BaseSnapshotId = BaseSnapshotId, ConflictDetectionFilter = Filter, Isolation = Isolation,
        SchemaChange = SchemaChange, Branch = Branch, WapId = WapId,
    };

    /// <summary>Data files removed whose every row goes: nothing is written.</summary>
    /// <inheritdoc cref="Overwrite"/>
    public DeleteFiles Remove(IReadOnlySet<string> removed, RowFilter? rows) => new()
    {
        Removed = removed, RowFilter = rows, BaseSnapshotId = BaseSnapshotId, ConflictDetectionFilter = Filter, Isolation = Isolation,
        SchemaChange = SchemaChange, Branch = Branch, WapId = WapId,
    };

    /// <summary>Rows deleted by delete files, the data files left, and the files with the new rows.</summary>
    public RowDelta Delta(IReadOnlyList<ContentFile> added, DeletedRowFiles deletes) => new()
    {
        AddedRows = added, AddedDeletes = deletes.Files, RemovedDeletes = deletes.Replaced, ReferencedDataFiles = deletes.DataFiles, Command = Command,
        BaseSnapshotId = BaseSnapshotId, ConflictDetectionFilter = Filter, Isolation = Isolation, SchemaChange = SchemaChange, Branch = Branch, WapId = WapId,
    };

    private static string Name(RowLevelCommand command) => command switch
    {
        RowLevelCommand.Update => "update",
        RowLevelCommand.Merge => "merge",
        _ => "delete",
    };
}
