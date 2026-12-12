using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using DeltaPrimitive = Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType;

namespace Kaminari.Seseragi.Lakehouse.Delta.Uniform;

/// <summary>
/// A Delta table's schema and partitioning as Iceberg metadata, as Delta's Iceberg converter writes them
/// (<c>IcebergSchemaUtils</c>, <c>DeltaToIcebergConvert</c>): field ids are the column mapping ids, list elements and map
/// keys and values take theirs from <c>delta.columnMapping.nested.ids</c>, names are the logical ones, a column's
/// comment is its doc, and under IcebergCompat 3 a literal column default is its write default. The partition columns
/// are identity fields (ids from 1000 on, named by their columns).
/// </summary>
internal static class UniformSchema
{
    /// <summary>The first partition field id of a spec.</summary>
    private const int FirstPartitionFieldId = 1000;

    /// <summary>The Iceberg schema of <paramref name="metadata"/>'s schema, with id <paramref name="schemaId"/>.</summary>
    /// <exception cref="DeltaException">A field has no column mapping id, or a type or default Iceberg cannot hold.</exception>
    public static IcebergSchema Of(MetadataAction metadata, int schemaId)
    {
        StructType schema = StructType.Parse(metadata.SchemaString);
        bool defaults = IcebergCompat.EnabledVersion(metadata.Configuration) >= 3;
        return new IcebergSchema(schemaId, Struct(schema, defaults), []);
    }

    /// <summary>The highest field id the schema assigns (the column mapping's, nested ids included).</summary>
    public static int LastColumnId(MetadataAction metadata, IcebergSchema schema) =>
        Math.Max(
            metadata.Configuration.TryGetValue("delta.columnMapping.maxColumnId", out string? max) && int.TryParse(max, CultureInfo.InvariantCulture, out int m) ? m : 0,
            MaxId(schema.Struct));

    /// <summary>The identity spec of the table's partition columns (id <paramref name="specId"/>).</summary>
    public static PartitionSpec Spec(MetadataAction metadata, IcebergSchema schema, int specId = 0)
    {
        List<PartitionField> fields = [];
        int fieldId = FirstPartitionFieldId;
        foreach (string column in metadata.PartitionColumns)
        {
            IcebergField source = schema.Fields.FirstOrDefault(f => f.Name.Equals(column, StringComparison.OrdinalIgnoreCase))
                                  ?? throw new DeltaException($"The partition column '{column}' is not a column of the table.");
            fields.Add(new PartitionField([source.Id], fieldId++, source.Name, new Transform(TransformKind.Identity, 0, "identity")));
        }
        return new PartitionSpec(specId, fields);
    }

    /// <summary>Whether two specs partition alike (the same source columns, names and transforms, in order).</summary>
    public static bool SamePartitioning(PartitionSpec a, PartitionSpec b) =>
        a.Fields.Count == b.Fields.Count
        && a.Fields.Zip(b.Fields).All(p => p.First.SourceIds.SequenceEqual(p.Second.SourceIds) && p.First.Name == p.Second.Name
                                           && p.First.Transform.Text == p.Second.Transform.Text);

    /// <summary>
    /// The default name mapping of a schema (Iceberg's <c>MappingUtil.create</c>, the table property
    /// <c>schema.name-mapping.default</c>): each field's id and name, list elements as <c>element</c>, map keys and
    /// values as <c>key</c> and <c>value</c>; in the text Iceberg's <c>NameMappingParser</c> writes (Jackson's pretty
    /// printer), as Delta's converter stores it.
    /// </summary>
    public static string NameMapping(IcebergSchema schema)
    {
        var b = new StringBuilder();
        Fields(b, schema.Fields.Select(static f => (f.Id, f.Name, f.Type)), 0);
        return b.ToString();

        // Jackson's default pretty printer: "[ a, b ]", objects one member a line, two spaces an indent level.
        static void Fields(StringBuilder b, IEnumerable<(int Id, string Name, IcebergType Type)> fields, int level)
        {
            string inner = new(' ', 2 * (level + 1)), outer = new(' ', 2 * level);
            b.Append("[ ");
            bool first = true;
            foreach (var (id, name, type) in fields)
            {
                if (!first) b.Append(", ");
                first = false;
                b.Append("{\n").Append(inner).Append("\"field-id\" : ").Append(id.ToString(CultureInfo.InvariantCulture))
                    .Append(",\n").Append(inner).Append("\"names\" : [ \"")
                    .Append(JsonEncodedText.Encode(name, JavaScriptEncoder.UnsafeRelaxedJsonEscaping).Value).Append("\" ]");
                (int, string, IcebergType)[] children = type switch
                {
                    IcebergStruct st => [.. st.Fields.Select(static f => (f.Id, f.Name, f.Type))],
                    IcebergList l => [(l.ElementId, "element", l.Element)],
                    IcebergMap m => [(m.KeyId, "key", m.Key), (m.ValueId, "value", m.Value)],
                    _ => [],
                };
                if (children.Length > 0)
                {
                    b.Append(",\n").Append(inner).Append("\"fields\" : ");
                    Fields(b, children, level + 1);
                }
                b.Append('\n').Append(outer).Append('}');
            }
            b.Append(first ? "]" : " ]");
        }
    }

    private static IcebergStruct Struct(StructType schema, bool defaults) =>
        new([.. schema.Fields.Select(f => Field(f, defaults))]);

    private static IcebergField Field(StructField field, bool defaults)
    {
        int id = field.FieldId ?? throw new DeltaException($"The column '{field.Name}' has no column mapping id: UniForm Iceberg needs column mapping.");
        IcebergType type = Type(field.Type, field, field.PhysicalName, defaults);
        string? doc = field.Metadata.TryGetValue(AlterTable.CommentKey, out string? comment) ? comment : null;
        string? writeDefault = defaults && field.Metadata.TryGetValue(Constraints.CurrentDefaultKey, out string? text)
            ? DefaultValue(text, field.Type, field.Name)
            : null;
        return new IcebergField(id, field.Name, !field.Nullable, type, doc, WriteDefault: writeDefault);
    }

    private static IcebergType Type(DeltaType type, StructField owner, string path, bool defaults) => type switch
    {
        StructType s => Struct(s, defaults),
        ArrayType a => new IcebergList(NestedId(owner, path + ".element"), !a.ContainsNull, Type(a.ElementType, owner, path + ".element", defaults)),
        MapType m => new IcebergMap(
            NestedId(owner, path + ".key"), Type(m.KeyType, owner, path + ".key", defaults),
            NestedId(owner, path + ".value"), !m.ValueContainsNull, Type(m.ValueType, owner, path + ".value", defaults)),
        DecimalType d => new IcebergPrimitive(PrimitiveKind.Decimal, d.Precision, d.Scale),
        DeltaPrimitive p => p.Name switch
        {
            DeltaPrimitive.String => IcebergPrimitive.String,
            DeltaPrimitive.Long => IcebergPrimitive.Long,
            DeltaPrimitive.Integer or DeltaPrimitive.Short or DeltaPrimitive.Byte => IcebergPrimitive.Int,
            DeltaPrimitive.Float => IcebergPrimitive.Float,
            DeltaPrimitive.Double => IcebergPrimitive.Double,
            DeltaPrimitive.Boolean => IcebergPrimitive.Boolean,
            DeltaPrimitive.Binary => IcebergPrimitive.Binary,
            DeltaPrimitive.Date => IcebergPrimitive.Date,
            DeltaPrimitive.Timestamp => IcebergPrimitive.TimestampTz,
            DeltaPrimitive.TimestampNtz => IcebergPrimitive.Timestamp,
            DeltaPrimitive.Variant => IcebergPrimitive.Variant,
            _ => throw new DeltaException($"The column '{owner.Name}' has type {p.Name}, which Iceberg has no type for."),
        },
        _ => throw new DeltaException($"The column '{owner.Name}' has a type Iceberg has no type for."),
    };

    private static int NestedId(StructField owner, string key) =>
        IcebergCompat.NestedIds(owner).TryGetValue(key, out int id)
            ? id
            : throw new DeltaException($"The column '{owner.Name}' has no nested id for '{key}' (delta.columnMapping.nested.ids): UniForm Iceberg needs them.");

    private static int MaxId(IcebergType type) => type switch
    {
        IcebergStruct s => s.Fields.Count == 0 ? 0 : s.Fields.Max(static f => Math.Max(f.Id, MaxId(f.Type))),
        IcebergList l => Math.Max(l.ElementId, MaxId(l.Element)),
        IcebergMap m => Math.Max(Math.Max(m.KeyId, MaxId(m.Key)), Math.Max(m.ValueId, MaxId(m.Value))),
        _ => 0,
    };

    /// <summary>
    /// A literal column default as an Iceberg single value in JSON (the spec's Appendix D), as Delta's converter reads
    /// it (<c>stringToLiteral</c>): text in quotes, numbers, booleans, <c>X'…'</c> binaries, dates and timestamps in quotes.
    /// </summary>
    /// <exception cref="DeltaException">The default is not a literal of the column's type.</exception>
    internal static string DefaultValue(string text, DeltaType type, string column)
    {
        string t = text.Trim();
        try
        {
            return type switch
            {
                DecimalType d => Json(w => w.WriteStringValue(Decimal(t, d))),
                DeltaPrimitive p => p.Name switch
                {
                    DeltaPrimitive.String => Json(w => w.WriteStringValue(Unquote(t))),
                    DeltaPrimitive.Long => Json(w => w.WriteNumberValue(long.Parse(t.TrimEnd('l', 'L'), CultureInfo.InvariantCulture))),
                    DeltaPrimitive.Integer or DeltaPrimitive.Short or DeltaPrimitive.Byte => Json(w => w.WriteNumberValue(int.Parse(t, CultureInfo.InvariantCulture))),
                    // As Java parses the SQL literal (a 1.5F or 2.5D suffix too) and prints it (Float/Double.toString:
                    // 1.0E10, 2.0, -0.0), the text Delta's converter writes.
                    DeltaPrimitive.Float => DefaultValues.Json(float.Parse(JavaReal(t), NumberStyles.Float, CultureInfo.InvariantCulture), IcebergPrimitive.Float, column),
                    DeltaPrimitive.Double => DefaultValues.Json(double.Parse(JavaReal(t), NumberStyles.Float, CultureInfo.InvariantCulture), IcebergPrimitive.Double, column),
                    // Java's Boolean.valueOf: "true" in any case, every other text false.
                    DeltaPrimitive.Boolean => t.Equals("true", StringComparison.OrdinalIgnoreCase) ? "true" : "false",
                    DeltaPrimitive.Binary => Json(w => w.WriteStringValue(Convert.ToHexString(Binary(t)))),
                    DeltaPrimitive.Date => Json(w => w.WriteStringValue(DateOnly.Parse(Unquote(t), CultureInfo.InvariantCulture).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture))),
                    DeltaPrimitive.Timestamp => Json(w => w.WriteStringValue(Instant(Unquote(t)).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'+00:00'", CultureInfo.InvariantCulture))),
                    DeltaPrimitive.TimestampNtz => Json(w => w.WriteStringValue(Local(Unquote(t)).ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff", CultureInfo.InvariantCulture))),
                    _ => throw new FormatException($"no Iceberg default of type {p.Name}"),
                },
                _ => throw new FormatException("no Iceberg default of a nested type"),
            };
        }
        catch (Exception e) when (e is FormatException or OverflowException or ArgumentException)
        {
            throw new DeltaException($"The default of the column '{column}' ({text}) is not one UniForm Iceberg can hold: {e.Message}", e);
        }

        static string Json(Action<Utf8JsonWriter> write) => JsonText.Write(write);

        // A float literal without its type suffix (1.5F, 2.5D), as Java's Float/Double.parseFloat reads it.
        static string JavaReal(string s) => s.Length > 1 && s[^1] is 'f' or 'F' or 'd' or 'D' ? s[..^1] : s;

        // At the column's scale, all its digits (past .NET's decimal too); more fraction digits are rounded.
        static string Decimal(string s, DecimalType d) =>
            DecimalText.TryParse(s, d.Precision, d.Scale, out Int128 unscaled)
                ? DecimalText.Format(unscaled, d.Scale, strip: false)
                : decimal.Parse(s, NumberStyles.Float, CultureInfo.InvariantCulture).ToString("F" + d.Scale.ToString(CultureInfo.InvariantCulture), CultureInfo.InvariantCulture);

        static string Unquote(string s) =>
            s.Length > 1 && ((s[0] == '\'' && s[^1] == '\'') || (s[0] == '"' && s[^1] == '"'))
                ? Unescape(s[1..^1])
                : throw new FormatException($"text {s} is not in quotes");

        static byte[] Binary(string s)
        {
            if (s.StartsWith('x') || s.StartsWith('X'))
            {
                string hex = Unquote(s[1..]);
                if (hex.Length % 2 == 1) hex = hex[1..] + "00"; // as Delta's converter reads an odd number of digits
                return Convert.FromHexString(hex);
            }
            return Encoding.UTF8.GetBytes(Unquote(s));
        }

        // An offset or Z converts to UTC; a timestamp without a zone is read as UTC, as Delta's converter reads it.
        static DateTime Instant(string s) => Local(s);

        static DateTime Local(string s) => DateTime.Parse(s, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);

    }

    /// <summary>Spark SQL's escapes in a quoted string (<c>\n</c>, <c>\t</c>, <c>\'</c>, <c>\uXXXX</c>, …), as Delta's converter reads them.</summary>
    private static string Unescape(string s)
    {
        if (!s.Contains('\\')) return s;
        var b = new StringBuilder(s.Length);
        for (int i = 0; i < s.Length; i++)
        {
            char c = s[i];
            if (c != '\\' || i + 1 == s.Length)
            {
                b.Append(c);
                continue;
            }
            char n = s[++i];
            switch (n)
            {
                case 'b': b.Append('\b'); break;
                case 't': b.Append('\t'); break;
                case 'n': b.Append('\n'); break;
                case 'r': b.Append('\r'); break;
                case 'Z': b.Append('\u001A'); break;
                case '%': b.Append("\\%"); break;
                case '_': b.Append("\\_"); break;
                case 'u' when i + 4 < s.Length && int.TryParse(s.AsSpan(i + 1, 4), NumberStyles.HexNumber, CultureInfo.InvariantCulture, out int u):
                    b.Append((char)u);
                    i += 4;
                    break;
                default: b.Append(n); break;
            }
        }
        return b.ToString();
    }
}
