using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The rows a change replaces or deletes by a predicate (Java's row filter), as far as files' partition values tell:
/// a partition holding no row the predicate leaves is taken whole, and Java's library removes the delete files of such
/// partitions with the data files (their rows are gone either way). The predicate is known by the engine's filter of
/// its negation (the rows it leaves), as the engine pushed that into a scan of the table.
/// </summary>
internal sealed class RowFilter
{
    private readonly DataFileSkipping? _leaves; // null: the filter takes every row

    private RowFilter(DataFileSkipping? leaves) => _leaves = leaves;

    /// <summary>A filter of every row (a whole overwrite): every partition is taken whole.</summary>
    public static RowFilter Everything { get; } = new(null);

    /// <summary>
    /// The filter whose negation the engine pushed as <paramref name="negation"/>; null (no partition taken whole) when
    /// the engine pushed none, or nothing of it bears on the table's columns.
    /// </summary>
    public static RowFilter? Of(TableMetadata m, ScalarExpr? negation) =>
        negation is not null && DataFileSkipping.Create(m, m.CurrentSchema, negation) is { } leaves ? new RowFilter(leaves) : null;

    /// <summary>Whether the file's partition (of its spec) holds no row the filter leaves, by its partition values alone.</summary>
    public bool TakesPartitionOf(ContentFile file) => _leaves is null || !_leaves.MightMatch(file with
    {
        Content = FileContent.Data, ColumnSizes = [], ValueCounts = [], NullValueCounts = [], NanValueCounts = [], LowerBounds = [], UpperBounds = [],
    });
}
