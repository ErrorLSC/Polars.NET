using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A partition field a new table is to have: its source column (dotted for a struct's field), transform and name.</summary>
/// <param name="Column">The source column.</param>
/// <param name="Transform">The transform, as the spec writes it (<c>identity</c>, <c>bucket[16]</c>, <c>day</c>, ...).</param>
/// <param name="Name">The partition field's name.</param>
internal sealed record NewPartitionField(string Column, string Transform, string Name);

/// <summary>
/// The schema and partition spec of a new table: field ids assigned as Iceberg's Java library assigns them to a new
/// table, partition fields checked against their sources as it checks them.
/// </summary>
internal static class NewTables
{
    /// <summary>
    /// The schema of id 0 with fresh field ids in <paramref name="draft"/>'s shape (its ids are ignored), and the highest
    /// id given: Java's order, every field of a struct numbered before the types of its fields are entered; a list's
    /// element, a map's key then value, before their types.
    /// </summary>
    public static (IcebergSchema Schema, int LastColumnId) AssignIds(IcebergStruct draft)
    {
        int next = 0;
        // Geospatial types with Iceberg's defaults written out (geometry(OGC:CRS84), as Java writes a new table's).
        IcebergStruct numbered = Struct((IcebergStruct)IcebergGeo.WithDefaults(draft));
        return (new IcebergSchema(0, numbered, []), next);

        IcebergStruct Struct(IcebergStruct s)
        {
            int[] ids = [.. s.Fields.Select(_ => ++next)];
            return new IcebergStruct([.. s.Fields.Select((f, i) => f with { Id = ids[i], Type = Type(f.Type) })]);
        }

        IcebergType Type(IcebergType type)
        {
            switch (type)
            {
                case IcebergStruct s:
                    return Struct(s);
                case IcebergList l:
                {
                    int element = ++next;
                    return new IcebergList(element, l.ElementRequired, Type(l.Element));
                }
                case IcebergMap m:
                {
                    int key = ++next, value = ++next;
                    return new IcebergMap(key, Type(m.Key), value, m.ValueRequired, Type(m.Value));
                }
                default:
                    return type;
            }
        }
    }

    /// <summary>The partition spec of id 0 of <paramref name="fields"/> over <paramref name="schema"/>, field ids from 1000.</summary>
    /// <exception cref="IcebergException">A source column is not in the schema (or inside a list or map), a transform is not
    /// one of the spec's or does not apply to its source's type, a name is repeated or names another column.</exception>
    public static PartitionSpec Spec(IcebergSchema schema, IReadOnlyList<NewPartitionField> fields)
    {
        var result = new PartitionField[fields.Count];
        HashSet<string> names = new(StringComparer.Ordinal);
        HashSet<(int, string)> seen = [];
        for (int i = 0; i < fields.Count; i++)
        {
            NewPartitionField field = fields[i];
            IcebergField source = Find(schema, field.Column)
                ?? throw new IcebergException($"The partition source column '{field.Column}' is not a column of the table (nor a field of one of its structs).");
            Transform transform = MetadataParser.ParseTransform(field.Transform);
            if (transform.Kind == TransformKind.Unknown)
                throw new IcebergException($"'{field.Transform}' is not a partition transform: use identity, bucket[N], truncate[W], year, month, day, hour or void.");
            if (source.Type is not IcebergPrimitive primitive || !Applies(transform.Kind, primitive.Kind))
                throw new IcebergException($"The transform {transform.Text} does not apply to the column '{field.Column}' of type {source.Type}.");
            if (string.IsNullOrWhiteSpace(field.Name)) throw new IcebergException($"The partition field of '{field.Column}' has no name.");
            if (!names.Add(field.Name)) throw new IcebergException($"Two partition fields are named '{field.Name}'.");
            // A name may be a column's only for the identity of that column (Java's rule: readers would not tell them apart).
            if (Find(schema, field.Name) is { } named && !(named.Id == source.Id && transform.Kind == TransformKind.Identity))
                throw new IcebergException($"The partition field '{field.Name}' is named as a column of the table; give it another name.");
            if (transform.Kind != TransformKind.Void && !seen.Add((source.Id, Canonical(transform))))
                throw new IcebergException($"The column '{field.Column}' is partitioned twice by {transform.Text}.");
            // One time transform per column (Java's redundant partitions: a day already holds its hours' rows apart by day).
            if (transform.Kind is TransformKind.Year or TransformKind.Month or TransformKind.Day or TransformKind.Hour
                && result[..i].FirstOrDefault(p => p.SourceIds[0] == source.Id && p.Transform.Kind is TransformKind.Year or TransformKind.Month
                    or TransformKind.Day or TransformKind.Hour) is { } other)
                throw new IcebergException($"The column '{field.Column}' is partitioned by {other.Transform.Text} already; a second time transform "
                                           + $"({transform.Text}) of it is redundant.");
            result[i] = new PartitionField([source.Id], PartitionSpec.FirstFieldId + i, field.Name, transform);
        }
        return new PartitionSpec(0, result);

        // The transforms the same partition: a year of a date and of a timestamp are both "year".
        static string Canonical(Transform t) => t.Kind is TransformKind.Bucket or TransformKind.Truncate
            ? $"{t.Kind}[{t.Parameter.ToString(CultureInfo.InvariantCulture)}]"
            : t.Kind.ToString();
    }

    /// <summary>The field at a dotted path through structs (a name with a dot is tried whole first, as Java does).</summary>
    internal static IcebergField? Find(IcebergSchema schema, string path)
    {
        return Under(schema.Fields, path);

        static IcebergField? Under(IReadOnlyList<IcebergField> fields, string path)
        {
            if (fields.FirstOrDefault(f => f.Name == path) is { } whole) return whole;
            for (int dot = path.IndexOf('.'); dot > 0; dot = path.IndexOf('.', dot + 1))
            {
                if (fields.FirstOrDefault(f => f.Name == path[..dot]) is { Type: IcebergStruct s } && Under(s.Fields, path[(dot + 1)..]) is { } inner)
                    return inner;
            }
            return null;
        }
    }

    /// <summary>Whether a transform applies to a source type (the spec's table of transforms).</summary>
    internal static bool Applies(TransformKind transform, PrimitiveKind type) => transform switch
    {
        TransformKind.Identity => type is not (PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography or PrimitiveKind.Unknown),
        TransformKind.Void => true,
        TransformKind.Bucket => type is PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.Decimal or PrimitiveKind.Date or PrimitiveKind.Time
            or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs
            or PrimitiveKind.String or PrimitiveKind.Uuid or PrimitiveKind.Fixed or PrimitiveKind.Binary,
        TransformKind.Truncate => type is PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.Decimal or PrimitiveKind.String or PrimitiveKind.Binary,
        TransformKind.Year or TransformKind.Month or TransformKind.Day => type is PrimitiveKind.Date or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz
            or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs,
        TransformKind.Hour => type is PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs,
        _ => false,
    };
}
