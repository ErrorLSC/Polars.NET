using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Row lineage of the rows a change writes again (format version 3), as Spark (with Iceberg 1.12) writes them: a row
/// carried over unchanged (copy-on-write's rows kept, compaction's) keeps its <c>_row_id</c> and
/// <c>_last_updated_sequence_number</c> as read; an updated row keeps its <c>_row_id</c>, its sequence number null (the
/// commit's, read back); an inserted row has neither (new ids). The rows are read with their lineage
/// (<see cref="PlannedScans.Rows"/>) and written with the two columns (<see cref="IcebergKernelWrite.WriteDataFiles"/>).
/// </summary>
internal static class IcebergRowLineage
{
    /// <summary>Whether the table keeps row lineage (format version 3 or later).</summary>
    public static bool Kept(TableMetadata m) => m.FormatVersion >= RowLineage.FormatVersion;

    /// <summary>
    /// The lineage columns of rows written again: the row id as read; the sequence number as read, null where
    /// <paramref name="modified"/> holds (consumed; null: no row modified). None for a table without lineage.
    /// </summary>
    public static ExprHandle[] Carried(TableMetadata m, ExprHandle? modified = null)
    {
        if (!Kept(m))
        {
            modified?.Dispose();
            return [];
        }
        ExprHandle sequence = modified is null
            ? PolarsWrapper.Col(RowLineage.LastUpdatedColumn)
            : PolarsWrapper.Alias(PolarsWrapper.IfElse(modified, NullLong(), PolarsWrapper.Col(RowLineage.LastUpdatedColumn)), RowLineage.LastUpdatedColumn);
        return [PolarsWrapper.Col(RowLineage.RowIdColumn), sequence];
    }

    /// <summary>The lineage columns of updated rows: the row id as read, the sequence number null. None for a table without lineage.</summary>
    public static ExprHandle[] Updated(TableMetadata m) =>
        Kept(m) ? [PolarsWrapper.Col(RowLineage.RowIdColumn), PolarsWrapper.Alias(NullLong(), RowLineage.LastUpdatedColumn)] : [];

    /// <summary>The lineage columns' names, to select them after the table's columns. None for a table without lineage.</summary>
    public static ExprHandle[] Names(TableMetadata m) =>
        Kept(m) ? [PolarsWrapper.Col(RowLineage.RowIdColumn), PolarsWrapper.Col(RowLineage.LastUpdatedColumn)] : [];

    private static ExprHandle NullLong()
    {
        using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
        return PolarsWrapper.ExprCast(PolarsWrapper.LitNull(), PolarsWrapper.DataTypeExprFromDataType(int64), strict: true, wrapNumerical: false);
    }
}
