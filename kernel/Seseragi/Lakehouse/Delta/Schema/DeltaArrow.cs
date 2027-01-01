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

    /// <summary>The type of a column that holds the values of a query's: unsigned numbers are held one size up.</summary>
    /// <param name="type">The type of the values.</param>
    /// <param name="column">The column, for messages.</param>
    /// <exception cref="DeltaException">No type of Delta's holds them.</exception>
    public static DeltaType Of(Kaminari.Samidare.IR.LogicalType type, string column)
    {
        if (type.IsEnum) return new PrimitiveType(PrimitiveType.String);
        return Kaminari.Samidare.IR.LogicalTypes.tryArrow(type)?.Value is { } arrow ? Of(arrow, column)
            : throw new DeltaException($"The column '{column}' is of the type {type.Display}, which no type of a Delta table holds.");
    }

    private static DeltaType Of(IArrowType type, string column)
    {
        return type switch
        {
            BooleanType => Plain(PrimitiveType.Boolean),
            Int8Type => Plain(PrimitiveType.Byte),
            Int16Type or UInt8Type => Plain(PrimitiveType.Short),
            Int32Type or UInt16Type => Plain(PrimitiveType.Integer),
            Int64Type or UInt32Type => Plain(PrimitiveType.Long),
            HalfFloatType or FloatType => Plain(PrimitiveType.Float),
            DoubleType => Plain(PrimitiveType.Double),
            StringType or StringViewType or LargeStringType => Plain(PrimitiveType.String),
            BinaryType or BinaryViewType or LargeBinaryType => Plain(PrimitiveType.Binary),
            Date32Type => Plain(PrimitiveType.Date),
            TimestampType { Timezone: null or "" } => Plain(PrimitiveType.TimestampNtz),
            TimestampType => Plain(PrimitiveType.Timestamp),
            Decimal32Type d => new DecimalType(d.Precision, d.Scale),
            Decimal64Type d => new DecimalType(d.Precision, d.Scale),
            Decimal128Type d => new DecimalType(d.Precision, d.Scale),
            Decimal256Type => throw Refused($"a DECIMAL of more than 38 digits", $"CAST({column} AS DECIMAL(38, 2))"),
            ListType l => new ArrayType(Of(l.ValueDataType, column), containsNull: true),
            LargeListType l => new ArrayType(Of(l.ValueDataType, column), containsNull: true),
            FixedSizeListType l => new ArrayType(Of(l.ValueDataType, column), containsNull: true),
            Apache.Arrow.Types.MapType m => new MapType(Of(m.KeyField.DataType, column), Of(m.ValueField.DataType, column), valueContainsNull: true),
            Apache.Arrow.Types.StructType s => new StructType([.. s.Fields.Select(f => new StructField { Name = f.Name, Type = Of(f.DataType, $"{column}.{f.Name}") })]),
            UInt64Type => throw Refused("a UBIGINT", $"CAST({column} AS DECIMAL(20, 0)), or AS BIGINT"),
            Time32Type or Time64Type => throw Refused("a TIME", $"CAST({column} AS VARCHAR)"),
            DurationType or IntervalType => throw Refused("an INTERVAL", $"CAST({column} AS VARCHAR), or its seconds: epoch({column})"),
            _ when ArrowTypes.IsUuid(type) => throw Refused("a UUID", $"CAST({column} AS VARCHAR)"),
            _ => throw new DeltaException($"The column '{column}' is of the type {ArrowTypes.Describe(type)}, which no type of a Delta table holds."),
        };

        static DeltaType Plain(string name) => new PrimitiveType(name);

        DeltaException Refused(string what, string instead) => new($"The column '{column}' is {what}, which no type of a Delta table holds. Write {instead}.");
    }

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
