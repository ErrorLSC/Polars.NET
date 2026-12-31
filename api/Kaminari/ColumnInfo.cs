using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;

namespace Kaminari;

/// <summary>
/// What a column is, not its values: its name, its type, whether it may be null. A column of single values has a <see cref="Type"/>; one of records has <see cref="Fields"/>, one of lists an
/// <see cref="Item"/>, one of maps a <see cref="Key"/> and an <see cref="Item"/>, each of them described the same way.
/// </summary>
public sealed class ColumnInfo : IEquatable<ColumnInfo>
{
    // The type of a single value as text, with all that tells it from another; null for a nested one.
    private readonly string? _value;

    // The items a list of fixed length has; else null.
    private readonly int? _length;

    private ColumnInfo(string name, bool isNullable, IArrowType arrowType, Type? type = null, string? value = null, TableSchema? fields = null, ColumnInfo? key = null, ColumnInfo? item = null, int? length = null) =>
        (Name, IsNullable, ArrowType, Type, _value, Fields, Key, Item, _length) = (name, isNullable, arrowType, type, value, fields, key, item, length);

    /// <summary>The column's name; of the items of a list <c>item</c>, of a map <c>key</c> and <c>value</c>.</summary>
    public string Name { get; }

    /// <summary>Whether a row may have no value. Text and equality tell it of value types alone, whose nulls need a member of another type (<c>int?</c>); a <c>string</c> member reads a null as it is.</summary>
    public bool IsNullable { get; }

    // Whether the type is written with a `?`: a nullable value type.
    private bool IsNullableValue => IsNullable && Type is { IsValueType: true };

    /// <summary>The type to the detail: a decimal's precision and scale, a time's unit and zone, and how the values are stored.</summary>
    public IArrowType ArrowType { get; }

    /// <summary>The .NET type of a single value, not as a nullable one (<see cref="IsNullable"/> says that); null where the column is nested: a record of your own reads it.</summary>
    public Type? Type { get; }

    /// <summary>The fields of a column of records; else null.</summary>
    public TableSchema? Fields { get; }

    /// <summary>The items of a column of lists, or the values of one of maps; else null.</summary>
    public ColumnInfo? Item { get; }

    /// <summary>The keys of a column of maps; else null.</summary>
    public ColumnInfo? Key { get; }

    /// <param name="field">The column.</param>
    /// <param name="node">How the .NET type of its values is laid out, which tells what the column does not (a <see cref="Guid"/>, items that are never null); null: there is none.</param>
    internal static ColumnInfo Of(Field field, RowNode? node) => Of(field.Name, node?.Nullable ?? field.IsNullable, field, node);

    private static ColumnInfo Of(string name, bool isNullable, Field field, RowNode? node)
    {
        IArrowType stored = field.DataType, type = stored switch
        {
            DictionaryType dictionary => dictionary.ValueType,
            RunEndEncodedType runs => runs.ValuesDataType,
            _ => stored,
        };
        if (Single(field, type, node) is var (single, value)) return new(name, isNullable, stored, single, value);
        if (type is MapType map)
        {
            // (A dictionary's one child is its entry, of a key and a value.)
            RowNode[] entry = node is { IsMap: true, Children: [{ Children: { Length: 2 } both }] } ? both : [];
            return new(name, isNullable, stored, key: Of("key", false, map.KeyField, entry.ElementAtOrDefault(0)), item: Of("value", (entry.ElementAtOrDefault(1)?.Nullable) ?? map.ValueField.IsNullable, map.ValueField, entry.ElementAtOrDefault(1)));
        }
        if (ArrowTypes.ListItem(type) is { } item)
        {
            RowNode? of = node?.Children is [var only] ? only : null;
            return new(name, isNullable, stored, item: Of("item", of?.Nullable ?? item.IsNullable, item, of), length: type is FixedSizeListType { ListSize: var size } ? size : null);
        }
        if (type is StructType record) return new(name, isNullable, stored, fields: new(new Schema(record.Fields, null), node?.Children.Length == record.Fields.Count ? node.Children : null));
        return new(name, isNullable, stored, typeof(object), type.Name);
    }

    // The .NET type of single values and its text; null for a nested type, and for one no .NET type is known of.
    private static (Type, string)? Single(Field field, IArrowType type, RowNode? node)
    {
        if (node?.IsGuid == true) return (typeof(Guid), "Guid");
        string? extension = field.Metadata?.GetValueOrDefault(GeoArrowWkb.NameKey);
        if (extension == "arrow.parquet.variant") return (typeof(Variant), "variant");
        if (extension == GeoArrowWkb.ExtensionName) return (typeof(Wkb), "geometry");
        if (WideIntegers.KindOf(field) is { } wide) return wide == WideIntegers.Unsigned ? (typeof(UInt128), "UInt128") : (typeof(Int128), "Int128");
        return type switch
        {
            BooleanType => (typeof(bool), "bool"),
            Int8Type => (typeof(sbyte), "sbyte"),
            Int16Type => (typeof(short), "short"),
            Int32Type => (typeof(int), "int"),
            Int64Type => (typeof(long), "long"),
            UInt8Type => (typeof(byte), "byte"),
            UInt16Type => (typeof(ushort), "ushort"),
            UInt32Type => (typeof(uint), "uint"),
            UInt64Type => (typeof(ulong), "ulong"),
            HalfFloatType => (typeof(Half), "Half"),
            FloatType => (typeof(float), "float"),
            DoubleType => (typeof(double), "double"),
            Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type when ArrowTypes.DecimalParameters(type) is var (precision, scale) => (typeof(decimal), $"decimal({precision}, {scale})"),
            StringType or LargeStringType or StringViewType => (typeof(string), "string"),
            Date32Type => (typeof(DateOnly), "DateOnly"),
            Date64Type => (typeof(DateTime), "DateTime(day)"),
            TimestampType { Timezone: null or "" } time => (typeof(DateTime), $"DateTime({Unit(time.Unit)})"),
            TimestampType time => (typeof(DateTimeOffset), $"DateTimeOffset({Unit(time.Unit)}, {time.Timezone})"),
            Time32Type time => (typeof(TimeOnly), $"TimeOnly({Unit(time.Unit)})"),
            Time64Type time => (typeof(TimeOnly), $"TimeOnly({Unit(time.Unit)})"),
            DurationType time => (typeof(TimeSpan), $"TimeSpan({Unit(time.Unit)})"),
            _ when ArrowTypes.IsUuid(type) => (typeof(Guid), "Guid"),
            // (Not "byte[]", which is a list of numbers.)
            _ when ArrowTypes.IsFixedBinary(type) => (typeof(byte[]), $"binary({((FixedSizeBinaryType)type).ByteWidth})"),
            BinaryType or LargeBinaryType or BinaryViewType => (typeof(byte[]), "binary"),
            _ => null,
        };

        static string Unit(TimeUnit unit) => unit switch
        {
            TimeUnit.Second => "s",
            TimeUnit.Millisecond => "ms",
            TimeUnit.Microsecond => "us",
            _ => "ns",
        };
    }

    /// <summary>The type as text: <c>decimal(18, 2)?</c>, <c>{ city: string, zip: int? }[]</c>; a <c>?</c> stands after value types alone.</summary>
    internal string TypeText => (this switch
    {
        { Fields: { Count: > 0 } fields } => $"{{ {string.Join(", ", fields)} }}",
        { Fields: not null } => "{ }",
        { Key: { } key, Item: { } value } => $"map<{key.TypeText}, {value.TypeText}>",
        { Item: { } item } => $"{item.TypeText}[{_length}]",
        _ => _value,
    }) + (IsNullableValue ? "?" : "");

    /// <summary>The column's name and type: <c>price: decimal(18, 2)?</c>.</summary>
    public override string ToString() => $"{(IsPlain(Name) ? Name : $"\"{Name.Replace("\"", "\"\"")}\"")}: {TypeText}";

    private static bool IsPlain(string name) => name.Length > 0 && !char.IsAsciiDigit(name[0]) && name.All(static c => c == '_' || char.IsLetterOrDigit(c));

    /// <inheritdoc/>
    public bool Equals(ColumnInfo? other) =>
        other is not null && (ReferenceEquals(this, other)
            || Name == other.Name && IsNullableValue == other.IsNullableValue && _value == other._value && _length == other._length && Fields == other.Fields && Key == other.Key && Item == other.Item);

    /// <inheritdoc/>
    public override bool Equals(object? obj) => Equals(obj as ColumnInfo);

    /// <inheritdoc/>
    public override int GetHashCode() => HashCode.Combine(Name, IsNullableValue, _value, _length, Fields, Key, Item);

    /// <summary>Whether two have the same name and type (<c>int?</c> is another than <c>int</c>), however their values are stored.</summary>
    public static bool operator ==(ColumnInfo? left, ColumnInfo? right) => left is null ? right is null : left.Equals(right);

    /// <summary>Whether two differ in name or type.</summary>
    public static bool operator !=(ColumnInfo? left, ColumnInfo? right) => !(left == right);
}
