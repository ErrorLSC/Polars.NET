using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari.Seseragi.Lakehouse.Delta.Schema;

/// <summary>
/// The Arrow types a table's columns are read in: strings and binaries as views, a TIMESTAMP as an instant (microseconds, UTC), a TIMESTAMP_NTZ as a time without a zone,
/// decimals in 128 bits.
/// </summary>
internal static class DeltaArrow
{
    /// <summary>The Arrow type of a column's; null for one Arrow has no type for, or this kernel none yet (a variant, a struct without fields), at any depth.</summary>
    public static IArrowType? TypeOf(DeltaType type) => type switch
    {
        PrimitiveType p => p.Name switch
        {
            PrimitiveType.Boolean => BooleanType.Default,
            PrimitiveType.Byte => Int8Type.Default,
            PrimitiveType.Short => Int16Type.Default,
            PrimitiveType.Integer => Int32Type.Default,
            PrimitiveType.Long => Int64Type.Default,
            PrimitiveType.Float => FloatType.Default,
            PrimitiveType.Double => DoubleType.Default,
            PrimitiveType.String => StringViewType.Default,
            PrimitiveType.Binary => BinaryViewType.Default,
            PrimitiveType.Date => Date32Type.Default,
            PrimitiveType.Timestamp => new TimestampType(TimeUnit.Microsecond, "UTC"),
            PrimitiveType.TimestampNtz => new TimestampType(TimeUnit.Microsecond, (string?)null),
            _ => null,
        },
        DecimalType d => new Decimal128Type(d.Precision, d.Scale),
        StructType s when s.Fields.Select(static f => TypeOf(f.Type)).ToArray() is { Length: > 0 } fields && fields.All(static f => f is not null) =>
            new Apache.Arrow.Types.StructType([.. s.Fields.Select((f, i) => new Field(f.Name, fields[i], f.Nullable))]),
        ArrayType a when TypeOf(a.ElementType) is { } element => new ListType(new Field("element", element, a.ContainsNull)),
        MapType m when TypeOf(m.KeyType) is { } key && TypeOf(m.ValueType) is { } value =>
            new Apache.Arrow.Types.MapType(new Field("key", key, false), new Field("value", value, m.ValueContainsNull)),
        _ => null,
    };

    /// <summary>
    /// The columns, of which some may be in other types than the table's, with the ids column mapping gives them and the struct fields in them
    /// (<see cref="ArrowFieldIds.MetadataKey"/>), by their names.
    /// </summary>
    public static Apache.Arrow.Schema WithIds(Apache.Arrow.Schema columns, StructType table) => new([.. columns.FieldsList.Select(c => WithIds(c, table))], columns.Metadata);

    private static Field WithIds(Field field, StructType within) => within.Field(field.Name) is { } own
        ? ArrowFieldIds.With(ArrowFields.Retyped(field, WithIds(field.DataType, own.Type)), own.FieldId)
        : field;

    private static IArrowType WithIds(IArrowType type, DeltaType own) => (type, own) switch
    {
        (Apache.Arrow.Types.StructType x, StructType y) => new Apache.Arrow.Types.StructType([.. x.Fields.Select(f => WithIds(f, y))]),
        (Apache.Arrow.Types.MapType x, MapType y) => new Apache.Arrow.Types.MapType(Inside(x.KeyField, y.KeyType), Inside(x.ValueField, y.ValueType), x.KeySorted),
        (ListType x, ArrayType y) => new ListType(Inside(x.ValueField, y.ElementType)),
        (LargeListType x, ArrayType y) => new LargeListType(Inside(x.ValueField, y.ElementType)),
        _ => type,
    };

    private static Field Inside(Field field, DeltaType own) => ArrowFields.Retyped(field, WithIds(field.DataType, own));

    /// <summary>
    /// The ids of the table's columns by the names data files have them under (<see cref="StructField.PhysicalName"/>): how a table that maps its columns by name is read by their ids.
    /// </summary>
    public static Seseragi.Files.NameMapping NamesInFiles(StructType table)
    {
        return new(Fields(table));

        static Seseragi.Files.MappedField[] Fields(StructType s) => [.. s.Fields.Select(static f => new Seseragi.Files.MappedField(f.FieldId, [f.PhysicalName], Below(f.Type)))];

        static Seseragi.Files.MappedField[]? Below(DeltaType type) => type switch
        {
            StructType s => Fields(s),
            ArrayType a => [new(null, ["element"], Below(a.ElementType))],
            MapType m => [new(null, ["key"], Below(m.KeyType)), new(null, ["value"], Below(m.ValueType))],
            _ => null,
        };
    }
}
