using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

/// <summary>The types of partition values: what a transform gives of its source column's type.</summary>
internal static class PartitionTypes
{
    /// <summary>The partition tuple of a spec over a schema: each field optional, of its transform's result type.</summary>
    public static IcebergStruct PartitionType(PartitionSpec spec, IcebergSchema schema) =>
        new([.. spec.Fields.Select(f => new IcebergField(f.FieldId, f.Name, false, ResultType(f, schema)))]);

    /// <summary>
    /// The partition tuple of a spec of the table, as Java binds the table's specs to its current schema: each field of
    /// its transform's result type over the current schema (a widened source widens its identity and truncate values);
    /// a field whose source column the current schema dropped, over the last schema that has it (Java binds that field
    /// to unknown; the values are kept here).
    /// </summary>
    public static IcebergStruct PartitionType(PartitionSpec spec, TableMetadata metadata) =>
        new([.. spec.Fields.Select(f => new IcebergField(f.FieldId, f.Name, false, ResultType(f, metadata)))]);

    /// <summary>The type a partition field's values have in the table (see <see cref="PartitionType(PartitionSpec, TableMetadata)"/>).</summary>
    public static IcebergPrimitive ResultType(PartitionField field, TableMetadata metadata) => ResultType(field, metadata.PartitionSource(field.SourceIds[0]));

    /// <summary>The type a partition field's values have (the spec's transform result types).</summary>
    public static IcebergPrimitive ResultType(PartitionField field, IcebergSchema schema) => ResultType(field, schema.FindField(field.SourceIds[0]));

    private static IcebergPrimitive ResultType(PartitionField field, IcebergField? column)
    {
        IcebergPrimitive source = column?.Type as IcebergPrimitive
            ?? throw new IcebergException($"The source of partition field '{field.Name}' is not a primitive column of the schema.");
        return field.Transform.Kind switch
        {
            TransformKind.Identity or TransformKind.Truncate or TransformKind.Void => source,
            TransformKind.Bucket or TransformKind.Year or TransformKind.Month or TransformKind.Hour => IcebergPrimitive.Int,
            TransformKind.Day => IcebergPrimitive.Date,
            _ => throw new IcebergException($"The partition field '{field.Name}' has the transform {field.Transform.Text}, which this writer does not apply."),
        };
    }
}
