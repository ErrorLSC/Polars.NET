using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Geo;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// The Arrow schema a table's rows are read in: each field (struct fields, list elements, map keys and values) with
/// its Iceberg id (<see cref="ArrowFieldIds.MetadataKey"/>), so that data files are matched by id. Types: boolean,
/// int32, int64, float32, float64, decimal128, date32, time64(us), timestamp(us or ns; UTC with a zone), utf8, binary,
/// fixed-size binary (fixed, and uuid: 16 bytes), struct, list, map; variants as <c>struct&lt;metadata, value&gt;</c>
/// tagged <c>arrow.parquet.variant</c>, geometry and geography as binary tagged <c>geoarrow.wkb</c> (with their CRS and, a
/// geography, its edges); unknown as null.
/// </summary>
internal static class IcebergArrow
{
    /// <summary>The Arrow schema of <paramref name="schema"/>.</summary>
    public static Apache.Arrow.Schema Schema(IcebergSchema schema) => new([.. schema.Fields.Select(Field)], null);

    /// <summary>The Arrow field of an Iceberg field (nullable unless required).</summary>
    public static Field Field(IcebergField field) => Make(field.Name, field.Type, !field.Required, field.Id);

    private static Field Make(string name, IcebergType type, bool nullable, int id)
    {
        Dictionary<string, string> metadata = new(StringComparer.Ordinal) { [ArrowFieldIds.MetadataKey] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) };
        IArrowType arrow = type switch
        {
            IcebergStruct s => new StructType([.. s.Fields.Select(Field)]),
            IcebergList l => new ListType(Make("element", l.Element, !l.ElementRequired, l.ElementId)),
            IcebergMap m => new MapType(Make("key", m.Key, false, m.KeyId), Make("value", m.Value, !m.ValueRequired, m.ValueId)),
            IcebergPrimitive p => Primitive(p, metadata),
            _ => throw new IcebergException($"Unknown Iceberg type {type}."),
        };
        return new Field(name, arrow, nullable, metadata);
    }

    private static IArrowType Primitive(IcebergPrimitive p, Dictionary<string, string> metadata)
    {
        switch (p.Kind)
        {
            case PrimitiveKind.Variant:
                metadata[GeoArrowWkb.NameKey] = "arrow.parquet.variant";
                return new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true)]);
            case PrimitiveKind.Geometry or PrimitiveKind.Geography:
                // The CRS and (a geography's) edges as GeoArrow names them, so that the column says what it holds.
                metadata[GeoArrowWkb.NameKey] = GeoArrowWkb.ExtensionName;
                metadata[GeoArrowWkb.MetadataKey] = IcebergGeo.ExtensionMetadata(p);
                return BinaryType.Default;
        }
        return Plain(p);
    }

    /// <summary>The Arrow type of a primitive type that needs no extension metadata.</summary>
    internal static IArrowType Plain(IcebergPrimitive p) => p.Kind switch
    {
        PrimitiveKind.Boolean => BooleanType.Default,
        PrimitiveKind.Int => Int32Type.Default,
        PrimitiveKind.Long => Int64Type.Default,
        PrimitiveKind.Float => FloatType.Default,
        PrimitiveKind.Double => DoubleType.Default,
        PrimitiveKind.Decimal => new Decimal128Type(p.Precision, p.Scale),
        PrimitiveKind.Date => Date32Type.Default,
        PrimitiveKind.Time => new Time64Type(TimeUnit.Microsecond),
        PrimitiveKind.Timestamp => new TimestampType(TimeUnit.Microsecond, (string?)null),
        PrimitiveKind.TimestampTz => new TimestampType(TimeUnit.Microsecond, "UTC"),
        PrimitiveKind.TimestampNs => new TimestampType(TimeUnit.Nanosecond, (string?)null),
        PrimitiveKind.TimestampTzNs => new TimestampType(TimeUnit.Nanosecond, "UTC"),
        PrimitiveKind.String => StringType.Default,
        PrimitiveKind.Binary => BinaryType.Default,
        PrimitiveKind.Uuid => new FixedSizeBinaryType(16),
        PrimitiveKind.Fixed => new FixedSizeBinaryType(p.Length),
        PrimitiveKind.Unknown => NullType.Default,
        _ => throw new IcebergException($"Unknown Iceberg type {p}."),
    };
}
