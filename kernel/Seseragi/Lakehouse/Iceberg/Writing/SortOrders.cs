using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A sort field a table is to have: its source column (dotted for a struct's field), transform, direction and null order.</summary>
/// <param name="Column">The source column.</param>
/// <param name="Transform">The transform, as the spec writes it (<c>identity</c>, <c>truncate[4]</c>, <c>day</c>, ...).</param>
/// <param name="Descending">Whether the values sort in descending order.</param>
/// <param name="NullsFirst">Whether nulls come before the values.</param>
internal sealed record NewSortField(string Column, string Transform, bool Descending, bool NullsFirst);

/// <summary>
/// Sort orders as this kernel makes and applies them: fields checked against their sources as Iceberg's Java library
/// checks them (<c>SortOrder.checkCompatibility</c>), orders compared and numbered as its <c>TableMetadata</c> does
/// (an order equal to one the table has is that order; a new one gets the next id; the unsorted order is id 0).
/// </summary>
internal static class SortOrders
{
    /// <summary>The fields of a sort order of <paramref name="fields"/> over <paramref name="schema"/>, in order (none: unsorted).</summary>
    /// <param name="schema">The schema the columns are columns of.</param>
    /// <param name="fields">The fields.</param>
    /// <param name="table">The table as messages name it, with what is refused ("The table at X was not changed: ").</param>
    /// <exception cref="IcebergException">A column is not one of the schema's (through structs), not primitive, a transform
    /// is not a sort transform or does not apply to its column's type.</exception>
    public static SortField[] Fields(IcebergSchema schema, IReadOnlyList<NewSortField> fields, string table)
    {
        var result = new SortField[fields.Count];
        for (int i = 0; i < fields.Count; i++)
        {
            NewSortField field = fields[i];
            IcebergField source = NewTables.Find(schema, field.Column)
                ?? throw new IcebergException($"{table}the sort column '{field.Column}' is not a column of the table (nor a field of one of its structs).");
            Transform transform = MetadataParser.ParseTransform(field.Transform);
            if (transform.Kind is TransformKind.Unknown or TransformKind.Void)
                throw new IcebergException($"{table}'{field.Transform}' is not a sort transform: use identity, bucket[N], truncate[W], year, month, day or hour.");
            if (source.Type is not IcebergPrimitive primitive)
                throw new IcebergException($"{table}the column '{field.Column}' is a {source.Type.TypeName}: a table is sorted by primitive columns "
                                           + "(a struct's field as 'struct.field').");
            if (!NewTables.Applies(transform.Kind, primitive.Kind))
                throw new IcebergException($"{table}the transform {transform.Text} does not apply to the column '{field.Column}' of type {primitive}.");
            result[i] = new SortField([source.Id], transform, field.Descending, field.NullsFirst);
        }
        return result;
    }

    /// <summary>A new table's sort order of <paramref name="fields"/> (<see cref="Fields"/>): id 1, as Java's library numbers it; unsorted (none): id 0.</summary>
    public static SortOrder New(IcebergSchema schema, IReadOnlyList<NewSortField> fields, string table) =>
        fields.Count == 0 ? new SortOrder(0, []) : new SortOrder(1, Fields(schema, fields, table));

    /// <summary>The table's default sort order (unsorted when it lists none of that id).</summary>
    public static SortOrder Default(TableMetadata m) => m.SortOrders.FirstOrDefault(o => o.OrderId == m.DefaultSortOrderId) ?? new SortOrder(0, []);

    /// <summary>Whether two orders sort alike: the same fields (sources, transforms, directions, null orders) in the same order; ids aside.</summary>
    public static bool Same(IReadOnlyList<SortField> a, IReadOnlyList<SortField> b) =>
        a.Count == b.Count && a.Zip(b).All(static p => p.First.SourceIds.SequenceEqual(p.Second.SourceIds) && p.First.Transform.Text == p.Second.Transform.Text
            && p.First.Descending == p.Second.Descending && p.First.NullsFirst == p.Second.NullsFirst);

    /// <summary>
    /// The updates that make an order of <paramref name="fields"/> the table's default: none when it is already; the
    /// order the table has that sorts alike made default; else a new order (the next id, at least 1; the unsorted one
    /// as id 0) added and made default.
    /// </summary>
    public static IReadOnlyList<TableUpdate> Updates(TableMetadata m, IReadOnlyList<SortField> fields)
    {
        if (Same(Default(m).Fields, fields) && (fields.Count > 0 || m.SortOrders.Any(o => o.OrderId == m.DefaultSortOrderId))) return [];
        if (m.SortOrders.FirstOrDefault(o => Same(o.Fields, fields)) is { } earlier) return [new TableUpdate.SetDefaultSortOrder(earlier.OrderId)];
        // Java's numbering: the next id after the table's highest, from 1; the unsorted order is always 0.
        int id = fields.Count == 0 ? 0 : Math.Max(1, m.SortOrders.Select(static o => o.OrderId).DefaultIfEmpty(0).Max() + 1);
        return [new TableUpdate.AddSortOrder(new SortOrder(id, fields)), new TableUpdate.SetDefaultSortOrder(TableUpdate.LastAdded)];
    }

    /// <summary>
    /// Whether this kernel's writers sort rows by <paramref name="order"/> over <paramref name="schema"/>: a sorted order
    /// whose every field is an identity, bucket, truncate or time transform of a primitive column reached through structs.
    /// Others (an unknown transform, a source gone; tables other writers made) are written unsorted.
    /// </summary>
    public static bool Applies(SortOrder order, IcebergSchema schema) =>
        order.Fields.Count > 0 && order.Fields.All(f => f.SourceIds.Count == 1
            && f.Transform.Kind is TransformKind.Identity or TransformKind.Bucket or TransformKind.Truncate or TransformKind.Year or TransformKind.Month
                or TransformKind.Day or TransformKind.Hour
            && schema.PathTo(f.SourceIds[0]) is [.., (_, { Type: IcebergPrimitive p })] && NewTables.Applies(f.Transform.Kind, p.Kind));
}
