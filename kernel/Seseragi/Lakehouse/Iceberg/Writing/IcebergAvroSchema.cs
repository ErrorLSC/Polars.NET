using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The Avro schema an Iceberg table's data files are written with, as Iceberg's Java library writes it
/// (<c>AvroSchemaUtil.convert</c>, checked against Spark 4.1 + Iceberg 1.12's files): a record named <c>table</c>; each
/// field with its <c>field-id</c>, an optional one as <c>["null", T]</c> with the default null; a struct as a record
/// named <c>r</c> and its field's id; a list as an array with its <c>element-id</c>; a map with string keys as an Avro
/// map with its <c>key-id</c> and <c>value-id</c>, any other map as an array (<c>logicalType: map</c>) of records named
/// <c>k</c>id<c>_v</c>id with the fields <c>key</c> and <c>value</c>; dates as <c>date</c>, times as <c>time-micros</c>,
/// timestamps as <c>timestamp-micros</c> (nanosecond ones <c>timestamp-nanos</c>) with <c>adjust-to-utc</c>, decimals as the smallest <c>fixed</c> named
/// <c>decimal_P_S</c>, uuids as <c>fixed(16)</c> named <c>uuid_fixed</c>, fixed as <c>fixed_L</c>; variants as records of
/// <c>metadata</c> and <c>value</c> bytes (<c>logicalType: variant</c>), geometries and geographies as well-known binary bytes.
/// </summary>
internal static class IcebergAvroSchema
{
    /// <summary>The Avro schema of data files of <paramref name="schema"/>.</summary>
    /// <exception cref="IcebergException">A type this writer does not write to Avro data files.</exception>
    public static AvroRecordSchema Of(IcebergSchema schema) => Of(schema.Struct, "table");

    /// <summary>The Avro schema of records of <paramref name="type"/>, the root record named <paramref name="name"/> (a manifest's <c>manifest_entry</c>).</summary>
    /// <exception cref="IcebergException">A type this writer does not write to Avro files.</exception>
    public static AvroRecordSchema Of(IcebergStruct type, string name)
    {
        Dictionary<string, AvroSchema> named = new(StringComparer.Ordinal); // one instance per name: the JSON writes it once
        return AvroSchema.Record(name, [.. type.Fields.Select(f => Field(f, named))]);
    }

    private static AvroField Field(IcebergField field, Dictionary<string, AvroSchema> named)
    {
        AvroSchema type = Type(field.Type, field.Id, field.Name, named);
        return field.Required ? AvroField.Required(field.Name, type, field.Id, doc: field.Doc) : AvroField.Optional(field.Name, type, field.Id, doc: field.Doc);
    }

    private static AvroSchema Type(IcebergType type, int id, string where, Dictionary<string, AvroSchema> named) => type switch
    {
        IcebergStruct s => AvroSchema.Record($"r{id}", [.. s.Fields.Select(f => Field(f, named))]),
        IcebergList l => AvroSchema.Array(Value(l.Element, l.ElementRequired, l.ElementId, where + "[]", named), elementId: l.ElementId),
        IcebergMap { Key: IcebergPrimitive { Kind: PrimitiveKind.String } } m =>
            AvroSchema.Map(Value(m.Value, m.ValueRequired, m.ValueId, where + ".value", named), keyId: m.KeyId, valueId: m.ValueId),
        IcebergMap m => ArrayMap(m, where, named),
        // A variant: a record r<id> of its metadata and value bytes (no field ids), logicalType variant, as Spark writes it.
        IcebergPrimitive { Kind: PrimitiveKind.Variant } => AvroSchema.Record($"r{id}", [AvroField.Required("metadata", AvroSchema.Bytes), AvroField.Required("value", AvroSchema.Bytes)],
            properties: [("logicalType", "\"variant\"")]),
        IcebergPrimitive p => Primitive(p, where, named),
        _ => throw new IcebergException($"The column '{where}' is of type {type}, which this writer does not write to Avro data files."),
    };

    /// <summary>
    /// A map whose keys are not strings: an array (<c>logicalType: map</c>) of records <c>k</c>id<c>_v</c>id of a
    /// <c>key</c> and a <c>value</c>, the value optional (<c>["null", T]</c>, default null) unless required.
    /// </summary>
    private static AvroArraySchema ArrayMap(IcebergMap m, string where, Dictionary<string, AvroSchema> named)
    {
        AvroSchema key = Type(m.Key, m.KeyId, where + ".key", named), value = Type(m.Value, m.ValueId, where + ".value", named);
        var entries = AvroSchema.Record($"k{m.KeyId}_v{m.ValueId}",
            [AvroField.Required("key", key, m.KeyId), m.ValueRequired ? AvroField.Required("value", value, m.ValueId) : AvroField.Optional("value", value, m.ValueId)]);
        return new AvroArraySchema(entries) { Logical = AvroLogicalKind.Map };
    }

    /// <summary>A list's element or a map's value: <c>["null", T]</c> unless required.</summary>
    private static AvroSchema Value(IcebergType type, bool required, int id, string where, Dictionary<string, AvroSchema> named)
    {
        AvroSchema value = Type(type, id, where, named);
        return required ? value : AvroSchema.Nullable(value);
    }

    private static AvroSchema Primitive(IcebergPrimitive p, string where, Dictionary<string, AvroSchema> named) => p.Kind switch
    {
        PrimitiveKind.Boolean => AvroSchema.Boolean,
        PrimitiveKind.Int => AvroSchema.Int,
        PrimitiveKind.Long => AvroSchema.Long,
        PrimitiveKind.Float => AvroSchema.Float,
        PrimitiveKind.Double => AvroSchema.Double,
        PrimitiveKind.String => AvroSchema.String,
        PrimitiveKind.Binary => AvroSchema.Bytes,
        PrimitiveKind.Geometry or PrimitiveKind.Geography => AvroSchema.Bytes, // well-known binary (the spec's Avro form)
        PrimitiveKind.Date => AvroSchema.Date,
        PrimitiveKind.Time => AvroSchema.TimeMicros,
        PrimitiveKind.Timestamp => AvroSchema.TimestampMicros(adjustToUtc: false),
        PrimitiveKind.TimestampTz => AvroSchema.TimestampMicros(adjustToUtc: true),
        PrimitiveKind.TimestampNs => AvroSchema.TimestampNanos(adjustToUtc: false),
        PrimitiveKind.TimestampTzNs => AvroSchema.TimestampNanos(adjustToUtc: true),
        PrimitiveKind.Decimal => Named($"decimal_{p.Precision}_{p.Scale}", name => AvroSchema.DecimalFixed(name, p.Precision, p.Scale), named),
        PrimitiveKind.Uuid => Named("uuid_fixed", static name => AvroSchema.UuidFixed(name), named),
        PrimitiveKind.Fixed => Named($"fixed_{p.Length}", name => AvroSchema.Fixed(name, p.Length), named),
        _ => throw new IcebergException($"The column '{where}' is of type {p}, which this writer does not write to Avro data files."),
    };

    private static AvroSchema Named(string name, Func<string, AvroSchema> make, Dictionary<string, AvroSchema> named) =>
        named.TryGetValue(name, out AvroSchema? known) ? known : named[name] = make(name);
}
