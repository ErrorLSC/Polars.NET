using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The ORC type attributes of an Iceberg table's data files, as Iceberg's Java library writes them
/// (<c>ORCSchemaUtil.convert</c>, checked against the files of Spark 4.1 + Iceberg 1.12): every field, list element and
/// map key and value with its <c>iceberg.id</c> and <c>iceberg.required</c> (<c>true</c>/<c>false</c>); longs with
/// <c>iceberg.long-type</c> <c>LONG</c>, times (LONG microseconds) with <c>TIME</c>; binaries with
/// <c>iceberg.binary-type</c> <c>BINARY</c>, uuids <c>UUID</c>, fixed <c>FIXED</c> and <c>iceberg.length</c>; timestamps
/// with <c>iceberg.timestamp-unit</c> <c>MICROS</c> (nanosecond ones <c>NANOS</c>). They travel as the fields' metadata
/// (<see cref="OrcWriteSchema.AttributePrefix"/>), which the ORC writer writes as the types' attributes.
/// </summary>
internal static class IcebergOrcSchema
{
    /// <summary>
    /// <paramref name="schema"/> (the columns written, in the order of <paramref name="table"/>'s fields) with each
    /// field's attributes as metadata.
    /// </summary>
    /// <exception cref="IcebergException">A column of a type Iceberg does not write to ORC files (variant, geometry, geography).</exception>
    public static Schema Annotate(Schema schema, IcebergSchema table)
    {
        List<Field> fields = [.. schema.FieldsList];
        for (int i = 0; i < fields.Count && i < table.Fields.Count; i++)
        {
            IcebergField f = table.Fields[i];
            fields[i] = With(fields[i], f.Type, f.Id, f.Required, f.Name);
        }
        return new Schema(fields, schema.HasMetadata ? schema.Metadata : null);
    }

    /// <summary>Refuses a table with a column Iceberg does not write to ORC files, before anything is written.</summary>
    /// <exception cref="IcebergException">A variant, geometry or geography column, at any depth.</exception>
    public static void Check(IcebergSchema table)
    {
        foreach (IcebergField f in table.Fields) Check(f.Type, f.Name);

        static void Check(IcebergType type, string path)
        {
            switch (type)
            {
                case IcebergStruct s:
                    foreach (IcebergField f in s.Fields) Check(f.Type, $"{path}.{f.Name}");
                    break;
                case IcebergList l:
                    Check(l.Element, path + ".element");
                    break;
                case IcebergMap m:
                    Check(m.Key, path + ".key");
                    Check(m.Value, path + ".value");
                    break;
                default:
                    _ = Attributes(type, 0, false, path).Count();
                    break;
            }
        }
    }

    private static Field With(Field field, IcebergType type, int id, bool required, string path)
    {
        IArrowType arrow = (type, field.DataType) switch
        {
            (IcebergStruct s, StructType st) => new StructType(
                [.. st.Fields.Select((child, i) => i < s.Fields.Count ? With(child, s.Fields[i].Type, s.Fields[i].Id, s.Fields[i].Required, $"{path}.{s.Fields[i].Name}") : child)]),
            (IcebergList l, ListType lt) => new ListType(With(lt.ValueField, l.Element, l.ElementId, l.ElementRequired, path + ".element")),
            (IcebergList l, LargeListType lt) => new LargeListType(With(lt.ValueField, l.Element, l.ElementId, l.ElementRequired, path + ".element")),
            (IcebergMap m, MapType mt) => new MapType(
                With(mt.KeyField, m.Key, m.KeyId, true, path + ".key"), With(mt.ValueField, m.Value, m.ValueId, m.ValueRequired, path + ".value"), mt.KeySorted),
            _ => field.DataType,
        };
        Dictionary<string, string> metadata = field.HasMetadata ? new(field.Metadata) : [];
        foreach (var (name, value) in Attributes(type, id, required, path))
            metadata[OrcWriteSchema.AttributePrefix + name] = value;
        return new Field(field.Name, arrow, field.IsNullable, metadata);
    }

    /// <summary>The attributes of a field's ORC type.</summary>
    /// <exception cref="IcebergException">A type Iceberg does not write to ORC files.</exception>
    internal static IEnumerable<(string Name, string Value)> Attributes(IcebergType type, int id, bool required, string path)
    {
        yield return ("iceberg.id", id.ToString(CultureInfo.InvariantCulture));
        yield return ("iceberg.required", required ? "true" : "false");
        if (type is not IcebergPrimitive p) yield break;
        switch (p.Kind)
        {
            case PrimitiveKind.Long:
                yield return ("iceberg.long-type", "LONG");
                break;
            case PrimitiveKind.Time:
                yield return ("iceberg.long-type", "TIME");
                break;
            case PrimitiveKind.Binary:
                yield return ("iceberg.binary-type", "BINARY");
                break;
            case PrimitiveKind.Uuid:
                yield return ("iceberg.binary-type", "UUID");
                break;
            case PrimitiveKind.Fixed:
                yield return ("iceberg.binary-type", "FIXED");
                yield return ("iceberg.length", p.Length.ToString(CultureInfo.InvariantCulture));
                break;
            case PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz:
                yield return ("iceberg.timestamp-unit", "MICROS");
                break;
            case PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs:
                yield return ("iceberg.timestamp-unit", "NANOS");
                break;
            case PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography:
                throw new IcebergException($"The column '{path}' is a {p}, which Iceberg does not write to ORC data files: "
                                           + "set the table's write.format.default to parquet to write it.");
        }
    }
}
