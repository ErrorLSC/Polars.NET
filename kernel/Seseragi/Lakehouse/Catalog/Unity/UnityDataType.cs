using System.Text;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Catalog.Unity;

/// <summary>The kinds of column type Unity Catalog accepts.</summary>
public enum UnityTypeKind
{
    /// <summary>boolean</summary>
    Boolean,
    /// <summary>8-bit signed integer</summary>
    Byte,
    /// <summary>16-bit signed integer</summary>
    Short,
    /// <summary>32-bit signed integer</summary>
    Int,
    /// <summary>64-bit signed integer</summary>
    Long,
    /// <summary>32-bit float</summary>
    Float,
    /// <summary>64-bit float</summary>
    Double,
    /// <summary>calendar date</summary>
    Date,
    /// <summary>timestamp with time zone</summary>
    Timestamp,
    /// <summary>timestamp without time zone</summary>
    TimestampNtz,
    /// <summary>UTF-8 string</summary>
    String,
    /// <summary>binary</summary>
    Binary,
    /// <summary>null</summary>
    Null,
    /// <summary>fixed-point decimal</summary>
    Decimal,
    /// <summary>array of one element type</summary>
    Array,
    /// <summary>map from one key type to one value type</summary>
    Map,
    /// <summary>struct of named fields</summary>
    Struct,
}

/// <summary>A named field of a <see cref="UnityDataType"/> struct.</summary>
public readonly record struct UnityField(string Name, UnityDataType Type);

/// <summary>
/// A column type as Unity Catalog describes it. It renders the three forms the REST API asks for:
/// <c>type_name</c>, <c>type_text</c> and <c>type_json</c>.
/// </summary>
public sealed class UnityDataType
{
    /// <summary>The kind of this type.</summary>
    public UnityTypeKind Kind { get; }

    /// <summary>Decimal precision; 0 for other kinds.</summary>
    public int Precision { get; }

    /// <summary>Decimal scale; 0 for other kinds.</summary>
    public int Scale { get; }

    /// <summary>The element type of an array, else null.</summary>
    public UnityDataType? Element { get; }

    /// <summary>The key type of a map, else null.</summary>
    public UnityDataType? Key { get; }

    /// <summary>The value type of a map, else null.</summary>
    public UnityDataType? Value { get; }

    /// <summary>The fields of a struct, else empty.</summary>
    public IReadOnlyList<UnityField> Fields { get; }

    private UnityDataType(
        UnityTypeKind kind,
        int precision = 0,
        int scale = 0,
        UnityDataType? element = null,
        UnityDataType? key = null,
        UnityDataType? value = null,
        IReadOnlyList<UnityField>? fields = null)
    {
        Kind = kind;
        Precision = precision;
        Scale = scale;
        Element = element;
        Key = key;
        Value = value;
        Fields = fields ?? [];
    }

#pragma warning disable CS1591 // the names say it all
    public static UnityDataType Boolean { get; } = new(UnityTypeKind.Boolean);
    public static UnityDataType Byte { get; } = new(UnityTypeKind.Byte);
    public static UnityDataType Short { get; } = new(UnityTypeKind.Short);
    public static UnityDataType Int { get; } = new(UnityTypeKind.Int);
    public static UnityDataType Long { get; } = new(UnityTypeKind.Long);
    public static UnityDataType Float { get; } = new(UnityTypeKind.Float);
    public static UnityDataType Double { get; } = new(UnityTypeKind.Double);
    public static UnityDataType Date { get; } = new(UnityTypeKind.Date);
    public static UnityDataType Timestamp { get; } = new(UnityTypeKind.Timestamp);
    public static UnityDataType TimestampNtz { get; } = new(UnityTypeKind.TimestampNtz);
    public static UnityDataType String { get; } = new(UnityTypeKind.String);
    public static UnityDataType Binary { get; } = new(UnityTypeKind.Binary);
    public static UnityDataType Null { get; } = new(UnityTypeKind.Null);
#pragma warning restore CS1591

    /// <summary>A decimal with the given precision and scale.</summary>
    public static UnityDataType Decimal(int precision, int scale) =>
        new(UnityTypeKind.Decimal, precision: precision, scale: scale);

    /// <summary>An array of <paramref name="element"/>.</summary>
    public static UnityDataType Array(UnityDataType element) =>
        new(UnityTypeKind.Array, element: element ?? throw new ArgumentNullException(nameof(element)));

    /// <summary>A map from <paramref name="key"/> to <paramref name="value"/>.</summary>
    public static UnityDataType Map(UnityDataType key, UnityDataType value) =>
        new(UnityTypeKind.Map,
            key: key ?? throw new ArgumentNullException(nameof(key)),
            value: value ?? throw new ArgumentNullException(nameof(value)));

    /// <summary>A struct of the given fields.</summary>
    public static UnityDataType Struct(IEnumerable<UnityField> fields) =>
        new(UnityTypeKind.Struct, fields: [.. fields ?? throw new ArgumentNullException(nameof(fields))]);

    /// <summary>The <c>type_name</c> form, for example <c>LONG</c> or <c>ARRAY</c>.</summary>
    public string TypeName => Kind switch
    {
        UnityTypeKind.Boolean => "BOOLEAN",
        UnityTypeKind.Byte => "BYTE",
        UnityTypeKind.Short => "SHORT",
        UnityTypeKind.Int => "INT",
        UnityTypeKind.Long => "LONG",
        UnityTypeKind.Float => "FLOAT",
        UnityTypeKind.Double => "DOUBLE",
        UnityTypeKind.Date => "DATE",
        UnityTypeKind.Timestamp => "TIMESTAMP",
        UnityTypeKind.TimestampNtz => "TIMESTAMP_NTZ",
        UnityTypeKind.String => "STRING",
        UnityTypeKind.Binary => "BINARY",
        UnityTypeKind.Null => "NULL",
        UnityTypeKind.Decimal => "DECIMAL",
        UnityTypeKind.Array => "ARRAY",
        UnityTypeKind.Map => "MAP",
        UnityTypeKind.Struct => "STRUCT",
        _ => throw new InvalidOperationException($"Unknown type kind {Kind}."),
    };

    /// <summary>The <c>type_text</c> form, for example <c>bigint</c> or <c>array&lt;string&gt;</c>.</summary>
    public string TypeText
    {
        get
        {
            var sb = new StringBuilder();
            AppendTypeText(sb);
            return sb.ToString();
        }
    }

    private void AppendTypeText(StringBuilder sb)
    {
        switch (Kind)
        {
            case UnityTypeKind.Boolean: sb.Append("boolean"); break;
            case UnityTypeKind.Byte: sb.Append("tinyint"); break;
            case UnityTypeKind.Short: sb.Append("smallint"); break;
            case UnityTypeKind.Int: sb.Append("int"); break;
            case UnityTypeKind.Long: sb.Append("bigint"); break;
            case UnityTypeKind.Float: sb.Append("float"); break;
            case UnityTypeKind.Double: sb.Append("double"); break;
            case UnityTypeKind.Date: sb.Append("date"); break;
            case UnityTypeKind.Timestamp: sb.Append("timestamp"); break;
            case UnityTypeKind.TimestampNtz: sb.Append("timestamp_ntz"); break;
            case UnityTypeKind.String: sb.Append("string"); break;
            case UnityTypeKind.Binary: sb.Append("binary"); break;
            case UnityTypeKind.Null: sb.Append("null"); break;
            case UnityTypeKind.Decimal:
                sb.Append("decimal(").Append(Precision).Append(',').Append(Scale).Append(')');
                break;
            case UnityTypeKind.Array:
                sb.Append("array<");
                Element!.AppendTypeText(sb);
                sb.Append('>');
                break;
            case UnityTypeKind.Map:
                sb.Append("map<");
                Key!.AppendTypeText(sb);
                sb.Append(',');
                Value!.AppendTypeText(sb);
                sb.Append('>');
                break;
            case UnityTypeKind.Struct:
                sb.Append("struct<");
                for (int i = 0; i < Fields.Count; i++)
                {
                    if (i > 0) sb.Append(',');
                    sb.Append(Fields[i].Name).Append(':');
                    Fields[i].Type.AppendTypeText(sb);
                }
                sb.Append('>');
                break;
            default:
                throw new InvalidOperationException($"Unknown type kind {Kind}.");
        }
    }

    /// <summary>
    /// The <c>type_json</c> form of a column of this type: a JSON object with the column name, the type,
    /// <c>nullable</c> and empty <c>metadata</c>, as the service itself produces it (a Delta schema's field: every
    /// field, element and value nullable).
    /// </summary>
    public string ToTypeJson(string columnName) => StructType.FieldJson(new StructField { Name = columnName, Type = ToDeltaType() }, columnName);

    /// <summary>The Delta type of this type (every struct field, array element and map value nullable, as Unity's columns are).</summary>
    internal DeltaType ToDeltaType() => Kind switch
    {
        UnityTypeKind.Boolean => new PrimitiveType(PrimitiveType.Boolean),
        UnityTypeKind.Byte => new PrimitiveType(PrimitiveType.Byte),
        UnityTypeKind.Short => new PrimitiveType(PrimitiveType.Short),
        UnityTypeKind.Int => new PrimitiveType(PrimitiveType.Integer),
        UnityTypeKind.Long => new PrimitiveType(PrimitiveType.Long),
        UnityTypeKind.Float => new PrimitiveType(PrimitiveType.Float),
        UnityTypeKind.Double => new PrimitiveType(PrimitiveType.Double),
        UnityTypeKind.Date => new PrimitiveType(PrimitiveType.Date),
        UnityTypeKind.Timestamp => new PrimitiveType(PrimitiveType.Timestamp),
        UnityTypeKind.TimestampNtz => new PrimitiveType(PrimitiveType.TimestampNtz),
        UnityTypeKind.String => new PrimitiveType(PrimitiveType.String),
        UnityTypeKind.Binary => new PrimitiveType(PrimitiveType.Binary),
        UnityTypeKind.Null => new PrimitiveType("null"),
        UnityTypeKind.Decimal => new DecimalType(Precision, Scale),
        UnityTypeKind.Array => new ArrayType(Element!.ToDeltaType(), containsNull: true),
        UnityTypeKind.Map => new MapType(Key!.ToDeltaType(), Value!.ToDeltaType(), valueContainsNull: true),
        UnityTypeKind.Struct => new StructType([.. Fields.Select(static f => new StructField { Name = f.Name, Type = f.Type.ToDeltaType() })]),
        _ => throw new InvalidOperationException($"Unknown type kind {Kind}."),
    };

    /// <inheritdoc/>
    public override string ToString() => TypeText;
}
