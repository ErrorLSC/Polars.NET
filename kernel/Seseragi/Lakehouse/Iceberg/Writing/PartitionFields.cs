using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>Partition fields given to a table, new or there already, checked as Iceberg's Java library checks them.</summary>
internal static class PartitionFields
{
    /// <summary>The source column of a partition field to add, once the field is one the spec can take.</summary>
    /// <param name="schema">The schema the column is one of.</param>
    /// <param name="fields">The fields the spec has.</param>
    /// <param name="added">Those of them that the same change adds (of a new table: all).</param>
    /// <param name="column">The source column (dotted for a struct's field).</param>
    /// <param name="transform">The transform, one this kernel knows.</param>
    /// <param name="name">The field's name.</param>
    /// <param name="table">What messages begin with ("The table at X was not changed: "; empty for a new table).</param>
    /// <exception cref="IcebergException">The column is not in the schema (or inside a list or map), the transform does not
    /// apply to its type or partitions it already, or the name is missing, taken or another column's.</exception>
    public static IcebergField Check(IcebergSchema schema, IReadOnlyList<PartitionField> fields, IReadOnlyList<PartitionField> added,
        string column, Transform transform, string name, string table)
    {
        IcebergField source = NewTables.Find(schema, column)
            ?? throw Error($"The partition source column '{column}' is not a column of the table (nor a field of one of its structs).");
        if (source.Type is not IcebergPrimitive primitive || !NewTables.Applies(transform.Kind, primitive.Kind))
            throw Error($"The transform {transform.Text} does not apply to the column '{column}' of type {source.Type}.");
        if (transform.Kind != TransformKind.Void && fields.FirstOrDefault(p => p.SourceId == source.Id && p.Transform.Same(transform)) is { } twin)
            throw Error($"The table is partitioned by {transform.Text} of '{column}' already (the partition field '{twin.Name}').");
        // Of the time transforms of a column one is enough: the finer one keeps apart what the coarser one does. Java looks
        // for a second one only among the fields one change adds (BaseUpdatePartitionSpec): a table partitioned by day may
        // go on by hour with the day field still there, as its older files have it.
        if (transform.IsTime && added.FirstOrDefault(p => p.SourceId == source.Id && p.Transform.IsTime) is { } other)
            throw Error($"The column '{column}' is partitioned by {other.Transform.Text} in the same change; a second time transform ({transform.Text}) of it is "
                        + "redundant: give the finer one alone.");
        if (string.IsNullOrWhiteSpace(name)) throw Error($"The partition field of '{column}' has no name.");
        if (fields.Any(p => p.Name == name)) throw Error($"The table has a partition field '{name}' already; give the new one another name.");
        // A name may be a column's only for the identity of that column (readers would not tell them apart).
        if (NewTables.Find(schema, name) is { } named && !(named.Id == source.Id && transform.Kind == TransformKind.Identity))
            throw Error($"The partition field '{name}' is named as a column of the table; give it another name.");
        return source;

        IcebergException Error(string message) => new(table + message);
    }
}
