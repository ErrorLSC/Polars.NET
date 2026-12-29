using Apache.Arrow;
using Apache.Arrow.Types;

namespace Kaminari.Sazanami.Arrow.TypeSystem;

/// <summary>Comparisons of Arrow types.</summary>
internal static class ArrowTypes
{
    /// <summary>
    /// Whether two Arrow types hold their values the same way: the type and its parameters, struct fields by name and
    /// order; the nullability of nested fields is not compared.
    /// </summary>
    public static bool SameType(IArrowType a, IArrowType b) => (a, b) switch
    {
        (StructType x, StructType y) => x.Fields.Count == y.Fields.Count && x.Fields.Zip(y.Fields).All(p => p.First.Name == p.Second.Name && SameType(p.First.DataType, p.Second.DataType)),
        (ListType x, ListType y) => SameType(x.ValueDataType, y.ValueDataType),
        (LargeListType x, LargeListType y) => SameType(x.ValueDataType, y.ValueDataType),
        (ListViewType x, ListViewType y) => SameType(x.ValueDataType, y.ValueDataType),
        (LargeListViewType x, LargeListViewType y) => SameType(x.ValueDataType, y.ValueDataType),
        (FixedSizeListType x, FixedSizeListType y) => x.ListSize == y.ListSize && SameType(x.ValueDataType, y.ValueDataType),
        (MapType x, MapType y) => SameType(x.KeyField.DataType, y.KeyField.DataType) && SameType(x.ValueField.DataType, y.ValueField.DataType),
        (RunEndEncodedType x, RunEndEncodedType y) => SameType(x.RunEndsDataType, y.RunEndsDataType) && SameType(x.ValuesDataType, y.ValuesDataType),
        (DictionaryType x, DictionaryType y) => SameType(x.IndexType, y.IndexType) && SameType(x.ValueType, y.ValueType),
        (TimestampType x, TimestampType y) => x.Unit == y.Unit && (x.Timezone ?? "") == (y.Timezone ?? ""),
        (Time32Type x, Time32Type y) => x.Unit == y.Unit,
        (Time64Type x, Time64Type y) => x.Unit == y.Unit,
        (DurationType x, DurationType y) => x.Unit == y.Unit,
        (IntervalType x, IntervalType y) => x.Unit == y.Unit,
        (Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type, _) =>
            a.TypeId == b.TypeId && DecimalParameters(a) == DecimalParameters(b),
        (FixedSizeBinaryType x, FixedSizeBinaryType y) => a.TypeId == b.TypeId && x.ByteWidth == y.ByteWidth,
        _ => a.TypeId == b.TypeId,
    };

    /// <summary>A type as messages show it: <c>int32</c>, <c>decimal128(10, 2)</c>, <c>timestamp[us, UTC]</c>, <c>struct&lt;a: int64&gt;</c>.</summary>
    public static string Describe(IArrowType type) => type switch
    {
        TimestampType t => string.IsNullOrEmpty(t.Timezone) ? $"timestamp[{Unit(t.Unit)}]" : $"timestamp[{Unit(t.Unit)}, {t.Timezone}]",
        Time32Type t => $"time32[{Unit(t.Unit)}]",
        Time64Type t => $"time64[{Unit(t.Unit)}]",
        DurationType t => $"duration[{Unit(t.Unit)}]",
        Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type => $"{type.Name}({DecimalParameters(type).Precision}, {DecimalParameters(type).Scale})",
        FixedSizeBinaryType f => $"fixed_size_binary[{f.ByteWidth}]",
        DictionaryType d => $"dictionary<{Describe(d.IndexType)}, {Describe(d.ValueType)}>",
        StructType s => $"struct<{string.Join(", ", s.Fields.Select(f => $"{f.Name}: {Describe(f.DataType)}"))}>",
        ListType l => $"list<{Describe(l.ValueDataType)}>",
        LargeListType l => $"large_list<{Describe(l.ValueDataType)}>",
        FixedSizeListType l => $"fixed_size_list<{Describe(l.ValueDataType)}, {l.ListSize}>",
        MapType m => $"map<{Describe(m.KeyField.DataType)}, {Describe(m.ValueField.DataType)}>",
        _ => type.Name,
    };

    /// <summary>
    /// What a value of a number type must be, as the readers' refusals word it: <c>an Int32 integer</c>, <c>a UInt8
    /// integer</c>, <c>a Float64 number</c>; the type's name for any other type.
    /// </summary>
    public static string ValueLabel(IArrowType type) => type switch
    {
        Int8Type => "an Int8 integer",
        Int16Type => "an Int16 integer",
        Int32Type => "an Int32 integer",
        Int64Type => "an Int64 integer",
        UInt8Type => "a UInt8 integer",
        UInt16Type => "a UInt16 integer",
        UInt32Type => "a UInt32 integer",
        UInt64Type => "a UInt64 integer",
        HalfFloatType => "a Float16 number",
        FloatType => "a Float32 number",
        DoubleType => "a Float64 number",
        _ => type.Name,
    };

    /// <summary>Nanoseconds in one <paramref name="unit"/>: 1 000 000 000 in a second, 1 in a nanosecond.</summary>
    public static long NanosPerUnit(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => 1_000_000_000,
        TimeUnit.Millisecond => 1_000_000,
        TimeUnit.Microsecond => 1_000,
        _ => 1,
    };

    /// <summary>How many of <paramref name="unit"/> make a second: 1 for seconds, 1 000 000 000 for nanoseconds.</summary>
    public static long UnitsPerSecond(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => 1,
        TimeUnit.Millisecond => 1_000,
        TimeUnit.Microsecond => 1_000_000,
        _ => 1_000_000_000,
    };

    private static string Unit(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => "s",
        TimeUnit.Millisecond => "ms",
        TimeUnit.Microsecond => "us",
        _ => "ns",
    };

    /// <summary>
    /// Whether a type is a fixed-size binary. Asked of the class (<c>is FixedSizeBinaryType</c>), every decimal is one: Arrow's types of them derive from it.
    /// </summary>
    public static bool IsFixedBinary(IArrowType type) => type.TypeId == ArrowTypeId.FixedSizedBinary;

    /// <summary>Whether a type is one of 16 fixed bytes, which are taken for UUIDs, big end first, as Arrow's extension and every file format store them.</summary>
    public static bool IsUuid(IArrowType type) => IsFixedBinary(type) && ((FixedSizeBinaryType)type).ByteWidth == 16;

    /// <summary>The precision and scale of a decimal type.</summary>
    public static (int Precision, int Scale) DecimalParameters(IArrowType type) => type switch
    {
        Decimal32Type d => (d.Precision, d.Scale),
        Decimal64Type d => (d.Precision, d.Scale),
        Decimal128Type d => (d.Precision, d.Scale),
        Decimal256Type d => (d.Precision, d.Scale),
        _ => throw new ArgumentException($"{type.Name} is not a decimal type.", nameof(type)),
    };

    /// <summary>
    /// The type with its decimals of 32 and 64 bits, those inside lists, maps and structs too, as decimals of 128 bits of the same digits
    /// (a dictionary of them as its values): the same object where it has none.
    /// </summary>
    public static IArrowType WithWideDecimals(IArrowType type)
    {
        return type switch
        {
            Decimal32Type or Decimal64Type when DecimalParameters(type) is var (precision, scale) => new Decimal128Type(precision, scale),
            DictionaryType d => WithWideDecimals(d.ValueType) is var values && ReferenceEquals(values, d.ValueType) ? type : values,
            ListType l => Wide(l.ValueField) is var item && ReferenceEquals(item, l.ValueField) ? type : new ListType(item),
            LargeListType l => Wide(l.ValueField) is var item && ReferenceEquals(item, l.ValueField) ? type : new LargeListType(item),
            FixedSizeListType l => Wide(l.ValueField) is var item && ReferenceEquals(item, l.ValueField) ? type : new FixedSizeListType(item, l.ListSize),
            MapType m => (Wide(m.KeyField), Wide(m.ValueField)) is var (key, value) && ReferenceEquals(key, m.KeyField) && ReferenceEquals(value, m.ValueField) ? type : new MapType(key, value, m.KeySorted),
            StructType s => (Field[])[.. s.Fields.Select(Wide)] is var fields && fields.Zip(s.Fields).All(static f => ReferenceEquals(f.First, f.Second)) ? type : new StructType(fields),
            _ => type,
        };

        static Field Wide(Field field) => WithWideDecimals(field.DataType) is var wide && ReferenceEquals(wide, field.DataType) ? field : new(field.Name, wide, field.IsNullable, field.Metadata);
    }

    /// <summary>
    /// The item field of a list of any layout (list, large list, list view, large list view, fixed-size list); null for
    /// any other type, maps included.
    /// </summary>
    public static Field? ListItem(IArrowType type) => type switch
    {
        ListType l => l.ValueField,
        LargeListType l => l.ValueField,
        ListViewType l => l.ValueField,
        LargeListViewType l => l.ValueField,
        FixedSizeListType l => l.ValueField,
        _ => null,
    };
}
