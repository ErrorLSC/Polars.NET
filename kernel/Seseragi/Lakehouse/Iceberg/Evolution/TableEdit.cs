using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;

/// <summary>
/// A change to a table's schema, partition spec, sort order or properties, as Spark's <c>ALTER TABLE</c> statements make them. A
/// column is named by its dotted path through structs, a list's element as <c>element</c> and a map's key and value as
/// <c>key</c> and <c>value</c> (<c>l.element.p</c>, <c>m.value.q</c>), exactly (names compare with regard to case).
/// </summary>
internal abstract record TableEdit
{
    private protected TableEdit()
    {
    }

    /// <summary>Adds an optional column at <paramref name="Path"/> (its parent a struct), at the end of its struct, first, or after a sibling.</summary>
    /// <param name="Path">The new column's path: its parent's, then its name.</param>
    /// <param name="Type">Its type (field ids inside it are assigned anew; nested fields optional).</param>
    /// <param name="Doc">Its comment, or null.</param>
    /// <param name="After">The sibling it comes after, or null.</param>
    /// <param name="First">Whether it comes first in its struct.</param>
    public sealed record AddColumn(string Path, IcebergType Type, string? Doc = null, string? After = null, bool First = false) : TableEdit;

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
}
