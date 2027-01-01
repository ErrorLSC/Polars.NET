using System.Collections.Frozen;
using System.Text.Json;
using Kaminari.Sazanami.Json;

using Kaminari.Seseragi.Lakehouse.Delta.Actions;

namespace Kaminari.Seseragi.Lakehouse.Delta.Schema;

/// <summary>A data type of the Delta schema.</summary>
public abstract class DeltaType
{
    private protected DeltaType() { }

    /// <summary>The type as the schema JSON writes it when it is a plain name, else a readable rendering.</summary>
    public abstract override string ToString();

    /// <summary>
    /// The fields of structs in the type at any depth, each before those inside it, with the names down to it (<c>element</c>, <c>key</c> and <c>value</c> through arrays and maps).
    /// </summary>
    internal IEnumerable<(string[] Path, StructField Field)> AllFields() => FieldsUnder([]);

    private IEnumerable<(string[] Path, StructField Field)> FieldsUnder(string[] path) => this switch
    {
        StructType s => s.Fields.SelectMany(f => ((string[] Path, StructField Field)[])[([.. path, f.Name], f), .. f.Type.FieldsUnder([.. path, f.Name])]),
        ArrayType a => a.ElementType.FieldsUnder([.. path, "element"]),
        MapType m => [.. m.KeyType.FieldsUnder([.. path, "key"]), .. m.ValueType.FieldsUnder([.. path, "value"])],
        _ => [],
    };

    /// <summary>
    /// The type with its struct's fields as <paramref name="change"/> gives them, those of structs in its arrays and maps too, one after the other as the schema has them (a map's keys before
    /// its values). What is inside a field is for <paramref name="change"/> to change.
    /// </summary>
    internal DeltaType WithFields(Func<StructField, StructField> change) => WithFields([], (_, field) => change(field));

    /// <summary><see cref="WithFields(Func{StructField, StructField})"/>, each field with the names down to it, as <see cref="AllFields"/> gives them.</summary>
    /// <param name="path">The names down to this type.</param>
    /// <param name="change">Gives the field there is to be for one.</param>
    internal DeltaType WithFields(string[] path, Func<string[], StructField, StructField> change) => this switch
    {
        StructType s => new StructType([.. s.Fields.Select(f => change([.. path, f.Name], f))]),
        ArrayType a => new ArrayType(a.ElementType.WithFields([.. path, "element"], change), a.ContainsNull),
        MapType m => new MapType(m.KeyType.WithFields([.. path, "key"], change), m.ValueType.WithFields([.. path, "value"], change), m.ValueContainsNull),
        _ => this,
    };
}

/// <summary>A type written as a bare name: <c>string</c>, <c>long</c>, <c>timestamp_ntz</c> and so on.</summary>
public sealed class PrimitiveType : DeltaType
{
#pragma warning disable CS1591
    public const string String = "string";
    public const string Long = "long";
    public const string Integer = "integer";
    public const string Short = "short";
    public const string Byte = "byte";
    public const string Float = "float";
    public const string Double = "double";
    public const string Boolean = "boolean";
    public const string Binary = "binary";
    public const string Date = "date";
    public const string Timestamp = "timestamp";
    public const string TimestampNtz = "timestamp_ntz";
    public const string Variant = "variant";
#pragma warning restore CS1591

    /// <summary>The type name. A name this kernel does not know is kept as it is.</summary>
    public string Name { get; }

    /// <summary>Creates a primitive type by name.</summary>
    public PrimitiveType(string name) => Name = name;

    /// <inheritdoc/>
    public override string ToString() => Name;
}

/// <summary>A fixed-point decimal.</summary>
public sealed class DecimalType(int precision, int scale) : DeltaType
{
    /// <summary>Total number of digits.</summary>
    public int Precision { get; } = precision;
    /// <summary>Digits after the decimal point.</summary>
    public int Scale { get; } = scale;

    /// <inheritdoc/>
    public override string ToString() => $"decimal({Precision},{Scale})";
}

/// <summary>An array of one element type.</summary>
public sealed class ArrayType(DeltaType elementType, bool containsNull) : DeltaType
{
    /// <summary>The element type.</summary>
    public DeltaType ElementType { get; } = elementType;
    /// <summary>Whether elements may be null.</summary>
    public bool ContainsNull { get; } = containsNull;

    /// <inheritdoc/>
    public override string ToString() => $"array<{ElementType}>";
}

/// <summary>A map from one key type to one value type.</summary>
public sealed class MapType(DeltaType keyType, DeltaType valueType, bool valueContainsNull) : DeltaType
{
    /// <summary>The key type.</summary>
    public DeltaType KeyType { get; } = keyType;
    /// <summary>The value type.</summary>
    public DeltaType ValueType { get; } = valueType;
    /// <summary>Whether values may be null.</summary>
    public bool ValueContainsNull { get; } = valueContainsNull;

    /// <inheritdoc/>
    public override string ToString() => $"map<{KeyType},{ValueType}>";
}

/// <summary>A field of a struct.</summary>
public sealed class StructField
{
    /// <summary>The metadata key holding the physical column name under column mapping.</summary>
    public const string PhysicalNameKey = "delta.columnMapping.physicalName";
    /// <summary>The metadata key holding the column id under column mapping.</summary>
    public const string ColumnIdKey = "delta.columnMapping.id";

    /// <summary>The logical field name.</summary>
    public required string Name { get; init; }
    /// <summary>The field type.</summary>
    public required DeltaType Type { get; init; }
    /// <summary>Whether the field may be null.</summary>
    public bool Nullable { get; init; } = true;
    /// <summary>Field metadata. A string value is kept as it is, any other value as its JSON text.</summary>
    public IReadOnlyDictionary<string, string> Metadata { get; init; } = EmptyMap.Instance;

    /// <summary>
    /// The metadata keys whose values are JSON other than a string (numbers, booleans, objects), so the schema is
    /// written back as it was read. The column mapping id is always a number.
    /// </summary>
    public IReadOnlySet<string> JsonMetadataKeys { get; init; } = EmptySet;

    /// <summary>The same field with the parts given replaced (null: kept); <paramref name="jsonKeys"/> are added to <see cref="JsonMetadataKeys"/>.</summary>
    internal StructField With(string? name = null, DeltaType? type = null, bool? nullable = null, IReadOnlyDictionary<string, string>? metadata = null, string[]? jsonKeys = null) => new()
    {
        Name = name ?? Name, Type = type ?? Type, Nullable = nullable ?? Nullable, Metadata = metadata ?? Metadata,
        JsonMetadataKeys = jsonKeys is null ? JsonMetadataKeys : (HashSet<string>)[.. JsonMetadataKeys, .. jsonKeys],
    };

    private static readonly IReadOnlySet<string> EmptySet = FrozenSet<string>.Empty;

    /// <summary>The column id under column mapping, or null when the field has none.</summary>
    public int? FieldId => Metadata.TryGetValue(ColumnIdKey, out string? id) && int.TryParse(id, out int value) ? value : null;

    /// <summary>The name of the column in the data files: the mapped physical name when there is one, else <see cref="Name"/>.</summary>
    public string PhysicalName => Metadata.TryGetValue(PhysicalNameKey, out string? physical) ? physical : Name;
}

/// <summary>A struct of named fields; also the type of a table schema.</summary>
public sealed class StructType : DeltaType
{
    /// <summary>The fields in order.</summary>
    public IReadOnlyList<StructField> Fields { get; }

    /// <summary>Creates a struct from its fields.</summary>
    public StructType(IReadOnlyList<StructField> fields) => Fields = fields;

    /// <summary>Finds a field by its logical name, or returns null.</summary>
    public StructField? Field(string name)
    {
        foreach (StructField field in Fields)
        {
            if (field.Name == name) return field;
        }
        return null;
    }

    /// <summary>A field by its name: the one of that exact name, else one of that name in another case, else null.</summary>
    internal StructField? FieldInAnyCase(string name) => Field(name) ?? Fields.FirstOrDefault(f => string.Equals(f.Name, name, StringComparison.OrdinalIgnoreCase));

    /// <inheritdoc/>
    public override string ToString() => $"struct<{string.Join(",", Fields.Select(f => $"{f.Name}:{f.Type}"))}>";

    /// <summary>The schema as the JSON of <c>metaData.schemaString</c>.</summary>
    public string ToJson() => JsonText.Write(json => WriteType(json, this));

    /// <summary>
    /// One field as the schema JSON writes it, under <paramref name="name"/> (Spark's <c>CHANGE COLUMN</c> records
    /// the changed field so, with its dotted path as the name).
    /// </summary>
    /// <param name="field">The field.</param>
    /// <param name="name">The name to write.</param>
    /// <param name="typeName">Write the type as its name only (<c>struct</c>, <c>array</c>, <c>map</c> for the nested
    /// ones), as Spark's <c>commitInfo</c> records the columns of some operations.</param>
    internal static string FieldJson(StructField field, string name, bool typeName = false) => JsonText.Write(json => WriteField(json, field, name, typeName));

    private static void WriteField(Utf8JsonWriter json, StructField field, string name, bool typeName = false)
    {
        json.WriteStartObject();
        json.WriteString("name", name);
        json.WritePropertyName("type");
        if (typeName)
        {
            json.WriteStringValue(field.Type switch
            {
                StructType => "struct",
                ArrayType => "array",
                MapType => "map",
                DeltaType primitive => primitive.ToString(),
            });
        }
        else
        {
            WriteType(json, field.Type);
        }
        json.WriteBoolean("nullable", field.Nullable);
        json.WriteStartObject("metadata");
        foreach (var (key, value) in field.Metadata)
        {
            json.WritePropertyName(key);
            if (field.JsonMetadataKeys.Contains(key) || (key == StructField.ColumnIdKey && long.TryParse(value, out _)))
                json.WriteRawValue(value);
            else
                json.WriteStringValue(value);
        }
        json.WriteEndObject();
        json.WriteEndObject();
    }

    private static void WriteType(Utf8JsonWriter json, DeltaType type)
    {
        switch (type)
        {
            case StructType s:
                json.WriteStartObject();
                json.WriteString("type", "struct");
                json.WriteStartArray("fields");
                foreach (StructField field in s.Fields) WriteField(json, field, field.Name);
                json.WriteEndArray();
                json.WriteEndObject();
                break;
            case ArrayType a:
                json.WriteStartObject();
                json.WriteString("type", "array");
                json.WritePropertyName("elementType");
                WriteType(json, a.ElementType);
                json.WriteBoolean("containsNull", a.ContainsNull);
                json.WriteEndObject();
                break;
            case MapType m:
                json.WriteStartObject();
                json.WriteString("type", "map");
                json.WritePropertyName("keyType");
                WriteType(json, m.KeyType);
                json.WritePropertyName("valueType");
                WriteType(json, m.ValueType);
                json.WriteBoolean("valueContainsNull", m.ValueContainsNull);
                json.WriteEndObject();
                break;
            default:
                json.WriteStringValue(type.ToString());
                break;
        }
    }

    /// <summary>Reads a schema from the JSON of <c>metaData.schemaString</c>.</summary>
    /// <exception cref="DeltaException">The text is not a valid schema.</exception>
    public static StructType Parse(string schemaJson)
    {
        try
        {
            return JsonFields.ReadText(schemaJson, static utf8 =>
                ReadType(utf8, JsonFields.Root(utf8)) as StructType ?? throw new DeltaException("The table schema is not a struct."));
        }
        catch (JsonSyntaxException e)
        {
            throw new DeltaException($"The table schema is not valid JSON: {e.Message}", e);
        }
        catch (FormatException e)
        {
            throw new DeltaException($"The table schema is not valid: {e.Message}", e);
        }
    }

    // The members of a type object, and of a field.
    private static readonly byte[][] TypeNames = JsonFields.Names("type", "fields", "elementType", "containsNull", "keyType", "valueType", "valueContainsNull");
    private static readonly byte[][] FieldNames = JsonFields.Names("name", "type", "nullable", "metadata");

    private static DeltaType ReadType(ReadOnlySpan<byte> json, JsonSlot e)
    {
        if (e.Type == JsonTokenType.String)
        {
            string name = JsonFields.String(json, e, "A type name")!;
            if (name.StartsWith("decimal", StringComparison.Ordinal))
            {
                return ReadDecimal(name);
            }
            return new PrimitiveType(name);
        }

        Span<JsonSlot> t = stackalloc JsonSlot[7];
        if (e.Type == JsonTokenType.StartObject) JsonFields.Collect(json, e, TypeNames, t, "A type");
        if (t[0].Type != JsonTokenType.String)
            throw new DeltaException($"Unexpected type in the table schema: {Raw(json, e)}");

        return JsonFields.String(json, t[0], "A type's kind") switch
        {
            "struct" => new StructType(ReadFields(json, Prop(json, e, t[1], "fields"))),
            "array" => new ArrayType(ReadType(json, Prop(json, e, t[2], "elementType")), Flag(t[3])),
            "map" => new MapType(ReadType(json, Prop(json, e, t[4], "keyType")), ReadType(json, Prop(json, e, t[5], "valueType")), Flag(t[6])),
            _ => throw new DeltaException($"Unexpected type in the table schema: {Raw(json, e)}"),
        };

        static StructField[] ReadFields(ReadOnlySpan<byte> json, JsonSlot array)
        {
            JsonSlot[] items = JsonFields.Items(json, array, "The fields of a struct");
            var fields = new StructField[items.Length];
            for (int i = 0; i < items.Length; i++) fields[i] = ReadField(json, items[i]);
            return fields;
        }

        static StructField ReadField(ReadOnlySpan<byte> json, JsonSlot f)
        {
            Span<JsonSlot> m = stackalloc JsonSlot[4];
            JsonFields.Collect(json, f, FieldNames, m, "A field of the table schema");
            IReadOnlyDictionary<string, string> metadata = ReadMetadata(json, m[3], out IReadOnlySet<string> jsonKeys);
            return new StructField
            {
                Name = JsonFields.String(json, Prop(json, f, m[0], "name"), "A field name")!,
                Type = ReadType(json, Prop(json, f, m[1], "type")),
                Nullable = Flag(m[2]),
                Metadata = metadata,
                JsonMetadataKeys = jsonKeys,
            };
        }
    }

    private static DecimalType ReadDecimal(string name)
    {
        // "decimal" alone means decimal(10,0); otherwise "decimal(p,s)" with optional spaces.
        ReadOnlySpan<char> rest = name.AsSpan("decimal".Length).Trim();
        if (rest.Length == 0) return new DecimalType(10, 0);
        if (rest[0] == '(' && rest[^1] == ')')
        {
            rest = rest[1..^1];
            int comma = rest.IndexOf(',');
            if (comma > 0 && int.TryParse(rest[..comma].Trim(), out int precision) && int.TryParse(rest[(comma + 1)..].Trim(), out int scale))
                return new DecimalType(precision, scale);
        }
        throw new DeltaException($"Unexpected decimal type in the table schema: {name}");
    }

    private static string Raw(ReadOnlySpan<byte> json, JsonSlot e) => System.Text.Encoding.UTF8.GetString(JsonFields.Text(json, e));

    private static JsonSlot Prop(ReadOnlySpan<byte> json, JsonSlot owner, JsonSlot value, string name) =>
        value.IsPresent ? value : throw new DeltaException($"The table schema lacks '{name}' in {Raw(json, owner)}");

    // A flag not there, or anything but false, is true.
    private static bool Flag(JsonSlot value) => value.Type != JsonTokenType.False;

    private static IReadOnlyDictionary<string, string> ReadMetadata(ReadOnlySpan<byte> json, JsonSlot m, out IReadOnlySet<string> jsonKeys)
    {
        jsonKeys = FrozenSet<string>.Empty;
        if (m.Type != JsonTokenType.StartObject) return EmptyMap.Instance;

        Dictionary<string, string>? map = null;
        HashSet<string>? keys = null;
        foreach (var (name, value) in JsonFields.Members(json, m, "The metadata of a field"))
        {
            map ??= new Dictionary<string, string>(StringComparer.Ordinal);
            if (value.Type == JsonTokenType.String)
            {
                map[name] = JsonFields.String(json, value, "A metadata value")!;
            }
            else
            {
                map[name] = Raw(json, value);
                (keys ??= new HashSet<string>(StringComparer.Ordinal)).Add(name);
            }
        }
        if (keys is not null) jsonKeys = keys;
        return map ?? EmptyMap.Instance;
    }
}

internal static class EmptyMap
{
    public static readonly IReadOnlyDictionary<string, string> Instance = FrozenDictionary<string, string>.Empty;
    public static readonly IReadOnlyDictionary<string, string?> Nullable = FrozenDictionary<string, string?>.Empty;
}
