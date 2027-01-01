using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Geo;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>What a table's data files hold of its columns, and the Arrow schema they are written with.</summary>
internal static class WriterSchema
{
    /// <summary>
    /// The columns a table's data files hold: its schema without its top-level columns of the unknown type (always null,
    /// never stored: Iceberg's format version 3 leaves them out of data files).
    /// </summary>
    /// <exception cref="IcebergException">An unknown column inside a struct, list or map (not written yet).</exception>
    public static IcebergSchema Columns(IcebergSchema schema)
    {
        foreach (IcebergField f in schema.Fields)
        {
            if (f.Type is not IcebergPrimitive && HoldsUnknown(f.Type))
                throw new IcebergException($"The table's column '{f.Name}' holds a field of the unknown type inside it, which this writer does not write yet.");
        }
        return schema.Fields.Any(static f => f.Type is IcebergPrimitive { Kind: PrimitiveKind.Unknown })
            ? schema with { Struct = new IcebergStruct([.. schema.Fields.Where(static f => f.Type is not IcebergPrimitive { Kind: PrimitiveKind.Unknown })]) }
            : schema;

        static bool HoldsUnknown(IcebergType type) => type switch
        {
            IcebergPrimitive p => p.Kind == PrimitiveKind.Unknown,
            IcebergStruct s => s.Fields.Any(f => HoldsUnknown(f.Type)),
            IcebergList l => HoldsUnknown(l.Element),
            IcebergMap m => HoldsUnknown(m.Key) || HoldsUnknown(m.Value),
            _ => false,
        };
    }

    /// <summary>
    /// The schema the data files are written with: the rows' (the table's columns, in its order), each field with its
    /// id and required-ness, at any depth (struct fields, list elements, map keys and values).
    /// </summary>
    public static Schema Of(Schema exported, IcebergSchema table)
    {
        List<Field> fields = [.. exported.FieldsList];
        for (int i = 0; i < fields.Count && i < table.Fields.Count; i++)
            fields[i] = With(fields[i], table.Fields[i].Type, table.Fields[i].Id, table.Fields[i].Required);
        return new Schema(fields, null);

        static Field With(Field field, IcebergType type, int id, bool required)
        {
            IArrowType arrow = (type, field.DataType) switch
            {
                (IcebergStruct s, StructType st) => new StructType(
                    [.. st.Fields.Select((child, i) => i < s.Fields.Count ? With(child, s.Fields[i].Type, s.Fields[i].Id, s.Fields[i].Required) : child)]),
                (IcebergList l, ListType lt) => new ListType(With(lt.ValueField, l.Element, l.ElementId, l.ElementRequired)),
                (IcebergList l, LargeListType lt) => new LargeListType(With(lt.ValueField, l.Element, l.ElementId, l.ElementRequired)),
                (IcebergMap m, MapType mt) => new MapType(
                    With(mt.KeyField, m.Key, m.KeyId, true), With(mt.ValueField, m.Value, m.ValueId, m.ValueRequired), mt.KeySorted),
                // An unshredded variant's metadata and value are required (as Spark writes them; the engine says nullable).
                (IcebergPrimitive { Kind: PrimitiveKind.Variant }, StructType vt) => new StructType(
                    [.. vt.Fields.Select(static c => c.Name is "metadata" or "value" ? new Field(c.Name, c.DataType, false, c.HasMetadata ? c.Metadata : null) : c)]),
                _ => field.DataType,
            };
            Dictionary<string, string>? metadata = field.HasMetadata ? new(field.Metadata) : null;
            // A uuid's 16 bytes are written as Parquet's UUID (as Spark writes them).
            if (type is IcebergPrimitive { Kind: PrimitiveKind.Uuid } && arrow is FixedSizeBinaryType { ByteWidth: 16 } && ArrowTypes.IsFixedBinary(arrow))
                (metadata ??= [])["ARROW:extension:name"] = "arrow.uuid";
            // Variants and geospatial values as the table's type says (whatever the rows' extension said): VARIANT,
            // GEOMETRY or GEOGRAPHY with the table's CRS and edges.
            if (type is IcebergPrimitive { Kind: PrimitiveKind.Variant })
            {
                (metadata ??= [])["ARROW:extension:name"] = "arrow.parquet.variant";
                metadata.Remove("ARROW:extension:metadata");
            }
            else if (type is IcebergPrimitive { Kind: PrimitiveKind.Geometry or PrimitiveKind.Geography } geo)
            {
                (metadata ??= [])["ARROW:extension:name"] = GeoArrowWkb.ExtensionName;
                metadata["ARROW:extension:metadata"] = IcebergGeo.ExtensionMetadata(geo);
            }
            return ArrowFieldIds.With(new Field(field.Name, arrow, !required, metadata), id);
        }
    }
}
