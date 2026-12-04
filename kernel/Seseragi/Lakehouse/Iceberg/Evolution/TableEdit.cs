using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;

/// <summary>
/// A change to a table's schema, partition spec, sort order, properties or refs (branches and tags), as Spark's <c>ALTER
/// TABLE</c> statements and snapshot procedures make them. A
/// column is named by its dotted path through structs, a list's element as <c>element</c> and a map's key and value as
/// <c>key</c> and <c>value</c> (<c>l.element.p</c>, <c>m.value.q</c>), exactly (names compare with regard to case).
/// </summary>
internal abstract record TableEdit
{
    private protected TableEdit()
    {
    }

    /// <summary>Adds a column at <paramref name="Path"/> (its parent a struct), at the end of its struct, first, or after a sibling.</summary>
    /// <param name="Path">The new column's path: its parent's, then its name.</param>
    /// <param name="Type">Its type (field ids inside it are assigned anew; nested fields optional).</param>
    /// <param name="Doc">Its comment, or null.</param>
    /// <param name="After">The sibling it comes after, or null.</param>
    /// <param name="First">Whether it comes first in its struct.</param>
    /// <param name="Default">
    /// Its default value (<see cref="DefaultValues.Json"/>), or null: both its initial default (the rows written before read
    /// it) and its write default (writers fill it in where rows lack the column), as Java's <c>addColumn</c> with a default
    /// sets them; format version 3.
    /// </param>
    /// <param name="Required">Whether it is required (only with a default, which the rows written before read).</param>
    public sealed record AddColumn(string Path, IcebergType Type, string? Doc = null, string? After = null, bool First = false, object? Default = null,
        bool Required = false) : TableEdit;

    /// <summary>
    /// Sets a column's write default (<see cref="DefaultValues.Json"/>; null removes it), the value writers fill in where
    /// rows lack the column; its initial default stays (Java's <c>updateColumnDefault</c>).
    /// </summary>
    public sealed record SetColumnDefault(string Path, object? Value) : TableEdit;

    /// <summary>Renames a column (a struct's field).</summary>
    public sealed record RenameColumn(string Path, string NewName) : TableEdit;

    /// <summary>Drops a column (a struct's field, and everything inside it); a missing one is passed over when <paramref name="IfExists"/>.</summary>
    public sealed record DropColumn(string Path, bool IfExists = false) : TableEdit;

    /// <summary>Widens a column's primitive type (int to long, float to double, a decimal's precision).</summary>
    public sealed record ChangeColumnType(string Path, IcebergPrimitive Type) : TableEdit;

    /// <summary>Makes a required column (or list element, or map value) optional.</summary>
    public sealed record DropNotNull(string Path) : TableEdit;

    /// <summary>Sets a column's comment.</summary>
    public sealed record SetComment(string Path, string Doc) : TableEdit;

    /// <summary>Moves a column within its struct: after a sibling, or first (<paramref name="After"/> null).</summary>
    public sealed record MoveColumn(string Path, string? After) : TableEdit;

    /// <summary>Partitions the table by a transform of a column too (a new default spec), named as Spark names it unless named.</summary>
    public sealed record AddPartitionField(string Column, Transform Transform, string? Name = null) : TableEdit;

    /// <summary>Stops partitioning by a partition field (a new default spec without it).</summary>
    public sealed record DropPartitionField(string Name) : TableEdit;

    /// <summary>Replaces a partition field by another (dropped, then added).</summary>
    public sealed record ReplacePartitionField(string Name, string Column, Transform Transform, string? NewName = null) : TableEdit;

    /// <summary>
    /// Makes the table's sort order one of <paramref name="Fields"/> (Spark's <c>WRITE ORDERED BY</c>; none: unsorted, its
    /// <c>WRITE UNORDERED</c>): the table's order that sorts alike made default again, else a new order.
    /// </summary>
    public sealed record SetSortOrder(IReadOnlyList<Writing.NewSortField> Fields) : TableEdit;

    /// <summary>Sets table properties.</summary>
    public sealed record SetProperties(IReadOnlyDictionary<string, string> Properties) : TableEdit;

    /// <summary>Removes table properties; a missing one is passed over when <paramref name="IfExists"/>.</summary>
    public sealed record UnsetProperties(IReadOnlyList<string> Keys, bool IfExists = false) : TableEdit;

    /// <summary>
    /// Raises the table's format version to <paramref name="FormatVersion"/> (2 or 3; Spark's <c>SET TBLPROPERTIES
    /// ('format-version'='3')</c>): no data is rewritten; from 3 on every new snapshot assigns row ids, the snapshots
    /// before keep none. Never lowered; the version the table has already changes nothing.
    /// </summary>
    public sealed record UpgradeFormatVersion(int FormatVersion) : TableEdit;

    // ------------------------------------------------------------------ branches and tags (refs)

    /// <summary>
    /// Makes a branch at <paramref name="SnapshotId"/> (null: <c>main</c>'s snapshot; a table of none gets an empty
    /// snapshot for it, as Java's library makes one); a ref of the name there already is refused, or passed over when
    /// <paramref name="IfNotExists"/> (Spark's <c>CREATE BRANCH</c>).
    /// </summary>
    public sealed record CreateBranch(string Name, long? SnapshotId, RefRetention Retention, bool IfNotExists = false) : TableEdit;

    /// <summary>Makes a tag at <paramref name="SnapshotId"/> (null: <c>main</c>'s), kept to <paramref name="MaxRefAgeMs"/> (Spark's <c>CREATE TAG</c>).</summary>
    public sealed record CreateTag(string Name, long? SnapshotId, long? MaxRefAgeMs, bool IfNotExists = false) : TableEdit;

    /// <summary>
    /// Points a branch at <paramref name="SnapshotId"/> (null: <c>main</c>'s), its retention as given where given, else
    /// as it was; a missing branch is made when <paramref name="OrCreate"/> (Spark's <c>[CREATE OR] REPLACE BRANCH</c>).
    /// </summary>
    public sealed record ReplaceBranch(string Name, long? SnapshotId, RefRetention Retention, bool OrCreate = false) : TableEdit;

    /// <summary>Points a tag at <paramref name="SnapshotId"/> (null: <c>main</c>'s) (Spark's <c>[CREATE OR] REPLACE TAG</c>).</summary>
    public sealed record ReplaceTag(string Name, long? SnapshotId, long? MaxRefAgeMs, bool OrCreate = false) : TableEdit;

    /// <summary>Removes a branch (never <c>main</c>); a missing one is passed over when <paramref name="IfExists"/>.</summary>
    public sealed record DropBranch(string Name, bool IfExists = false) : TableEdit;

    /// <summary>Removes a tag; a missing one is passed over when <paramref name="IfExists"/>.</summary>
    public sealed record DropTag(string Name, bool IfExists = false) : TableEdit;

    /// <summary>Renames a branch (never <c>main</c>), its snapshot and retention kept (Java's <c>renameBranch</c>).</summary>
    public sealed record RenameBranch(string Name, string NewName) : TableEdit;

    /// <summary>Sets the retention of a branch or a tag (a tag's only its age), members not given kept.</summary>
    public sealed record SetRetention(string Name, RefRetention Retention) : TableEdit;

    /// <summary>
    /// Moves <paramref name="Branch"/> to the snapshot of <paramref name="To"/> (a branch or a tag), which must descend
    /// from it; a missing branch is made there (Spark's <c>fast_forward</c>).
    /// </summary>
    public sealed record FastForward(string Branch, string To) : TableEdit;

    /// <summary>Makes an ancestor of the current snapshot the current one (Spark's <c>rollback_to_snapshot</c>).</summary>
    public sealed record RollbackTo(long SnapshotId) : TableEdit;

    /// <summary>
    /// Makes the newest ancestor of the current snapshot (itself too) made before <paramref name="TimestampMs"/> the current
    /// one (Spark's <c>rollback_to_timestamp</c>).
    /// </summary>
    public sealed record RollbackToTime(long TimestampMs) : TableEdit;

    /// <summary>Makes any snapshot of the table, or a ref's, the current one (Spark's <c>set_current_snapshot</c>).</summary>
    public sealed record SetCurrentSnapshot(long? SnapshotId, string? Ref) : TableEdit;
}

/// <summary>
/// A ref's retention: the fewest snapshots a branch keeps, the age its snapshots are kept to, the age the ref is kept to
/// (milliseconds); null members are not set (a replace keeps the ref's own).
/// </summary>
internal sealed record RefRetention(int? MinSnapshotsToKeep = null, long? MaxSnapshotAgeMs = null, long? MaxRefAgeMs = null);
