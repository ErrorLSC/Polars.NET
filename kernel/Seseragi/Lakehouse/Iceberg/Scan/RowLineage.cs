using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// Row lineage (format version 3, the spec's "Row Lineage"): each row's <c>_row_id</c> and
/// <c>_last_updated_sequence_number</c>. A data file may hold them (rows a writer moved keep theirs); where it holds
/// null, or lacks the columns, a row's id is its file's first row id plus its position in the file, and its sequence
/// number the file's data sequence number; a file without a first row id (written before the table had row lineage)
/// gives both null. A scan reads the file's columns by their ids, and two constants per file (its first row id, and its
/// data sequence number when it has one), which <c>coalesce</c> into the two columns.
/// </summary>
internal static class RowLineage
{
    /// <summary>The row id column (Spark's metadata column of the name).</summary>
    public const string RowIdColumn = "_row_id";

    /// <summary>The field id of <see cref="RowIdColumn"/> in data files.</summary>
    public const int RowIdFieldId = 2147483540;

    /// <summary>The column of the sequence number of the commit that last changed the row.</summary>
    public const string LastUpdatedColumn = "_last_updated_sequence_number";

    /// <summary>The field id of <see cref="LastUpdatedColumn"/> in data files.</summary>
    public const int LastUpdatedFieldId = 2147483539;

    /// <summary>A scan's constant column of each row's data file's first row id (dropped once the columns are made).</summary>
    public const string FirstRowIdColumn = "__iceberg_first_row_id";

    /// <summary>A scan's constant column of each row's data file's data sequence number (null with no first row id).</summary>
    public const string DataSequenceColumn = "__iceberg_data_sequence_number";

    /// <summary>The format version that has row lineage.</summary>
    public const int FormatVersion = 3;

    /// <summary>The two columns as data files hold them: optional longs, by their field ids.</summary>
    public static Field[] FileFields =>
    [
        ArrowFieldIds.With(new Field(RowIdColumn, Int64Type.Default, nullable: true), RowIdFieldId),
        ArrowFieldIds.With(new Field(LastUpdatedColumn, Int64Type.Default, nullable: true), LastUpdatedFieldId),
    ];

    /// <summary>
    /// The schema a data file of rows moved (rewritten, updated, compacted) is written by: <paramref name="schema"/>'s
    /// columns, then the two lineage columns (optional longs, by their ids), as Iceberg's Java library writes such files.
    /// </summary>
    public static IcebergSchema WithColumns(IcebergSchema schema) => new(schema.SchemaId, new IcebergStruct(
    [
        .. schema.Fields,
        new IcebergField(RowIdFieldId, RowIdColumn, false, IcebergPrimitive.Long),
        new IcebergField(LastUpdatedFieldId, LastUpdatedColumn, false, IcebergPrimitive.Long),
    ]), schema.IdentifierFieldIds);

    /// <summary>The scan's two constant columns of each data file (<see cref="Constants"/>).</summary>
    public static Field[] ConstantFields =>
    [
        new(FirstRowIdColumn, Int64Type.Default, nullable: true),
        new(DataSequenceColumn, Int64Type.Default, nullable: true),
    ];

    /// <summary>A data file's constants: its first row id, and its data sequence number when it has a first row id.</summary>
    public static void Constants(Dictionary<string, object?> values, ContentFile file)
    {
        values[FirstRowIdColumn] = file.FirstRowId;
        values[DataSequenceColumn] = file.FirstRowId is null ? null : file.DataSequenceNumber;
    }

    /// <summary>
    /// Checks that a table's rows have lineage to read: format version 3 or later, no column of the lineage columns'
    /// names (or the scan's constants').
    /// </summary>
    /// <exception cref="IcebergException">The table is of an earlier format version, or has a column of one of those names.</exception>
    public static void Check(TableMetadata m, IcebergSchema schema, string table)
    {
        if (m.FormatVersion < FormatVersion)
            throw new IcebergException($"The table {table} is of format version {m.FormatVersion}: its rows have no lineage (_row_id, "
                                       + $"_last_updated_sequence_number), which tables of format version {FormatVersion} keep. Read it without row lineage, "
                                       + "or upgrade it to format version 3 (Iceberg.AlterTable with IcebergChange.UpgradeFormatVersion).");
        foreach (string name in (string[])[RowIdColumn, LastUpdatedColumn, FirstRowIdColumn, DataSequenceColumn])
        {
            if (schema.Fields.Any(f => f.Name == name))
                throw new IcebergException($"The table {table} has a column named '{name}', which row lineage reads into: rename it to read the row lineage.");
        }
    }
}
