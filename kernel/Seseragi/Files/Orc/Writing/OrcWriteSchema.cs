using Apache.Arrow;
using Apache.Arrow.Types;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// A type of the tree an ORC writer writes, in column id order (preorder): its kind, children, field names, decimal
/// precision and scale, attributes, and the Arrow type its values come as.
/// </summary>
internal sealed record OrcWriteNode(OrcTypeKind Kind, IArrowType Type, string Path, int[] Subtypes, string[] FieldNames, int? Precision, int? Scale,
    KeyValuePair<string, string>[] Attributes)
{
    /// <summary>The statistics the column's values take.</summary>
    public OrcStatisticsKind Statistics => Kind switch
    {
        OrcTypeKind.Boolean => OrcStatisticsKind.Boolean,
        OrcTypeKind.Byte or OrcTypeKind.Short or OrcTypeKind.Int or OrcTypeKind.Long => OrcStatisticsKind.Integer,
        OrcTypeKind.Float or OrcTypeKind.Double => OrcStatisticsKind.Double,
        OrcTypeKind.String => OrcStatisticsKind.String,
        OrcTypeKind.Binary => OrcStatisticsKind.Binary,
        OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant => OrcStatisticsKind.Timestamp,
        OrcTypeKind.Decimal => OrcStatisticsKind.Decimal,
        OrcTypeKind.Date => OrcStatisticsKind.Date,
        OrcTypeKind.List or OrcTypeKind.Map => OrcStatisticsKind.Collection,
        _ => OrcStatisticsKind.Plain,
    };
}

/// <summary>
/// The ORC type tree of an Arrow schema: the root a struct of the schema's fields. Booleans, 8- to 64-bit integers,
/// floats and doubles as themselves; strings (any layout, dictionaries of strings too) as STRING; binaries (fixed size
/// too) as BINARY; dates (days) as DATE; timestamps without a zone as TIMESTAMP (the writer's clock, UTC), with one as
/// TIMESTAMP_INSTANT; times of day as LONG microseconds; 128-bit decimals as DECIMAL; lists, maps and structs as
/// themselves. A field's metadata entries <c>ORC:attribute:&lt;name&gt;</c> become the type's attributes (as Iceberg
/// marks field ids). Other types are refused, naming the column.
/// </summary>
internal sealed class OrcWriteSchema
{
    /// <summary>The metadata key prefix of a field's entries that are written as its ORC type's attributes.</summary>
    public const string AttributePrefix = "ORC:attribute:";

    private OrcWriteSchema(List<OrcWriteNode> nodes) => Nodes = nodes;

    /// <summary>The types, by column id.</summary>
    public IReadOnlyList<OrcWriteNode> Nodes { get; }

    /// <summary>Whether a column holds wall-clock timestamps (stripe footers then name the zone they were written in).</summary>
    public bool HasWallClockTimestamps => Nodes.Any(static n => n.Kind == OrcTypeKind.Timestamp);

    /// <summary>The tree of <paramref name="schema"/>.</summary>
    /// <exception cref="NotSupportedException">A column's type is not written to ORC.</exception>
    public static OrcWriteSchema Of(Schema schema)
    {
        List<OrcWriteNode> nodes = [];
        Struct(nodes, new StructType(schema.FieldsList), "", []);
        return new OrcWriteSchema(nodes);
    }

    private static int Add(List<OrcWriteNode> nodes, Field field, string path)
    {
        KeyValuePair<string, string>[] attributes = field.HasMetadata
            ? [.. field.Metadata.Where(static e => e.Key.StartsWith(AttributePrefix, StringComparison.Ordinal))
                .Select(static e => KeyValuePair.Create(e.Key[AttributePrefix.Length..], e.Value)).OrderBy(static e => e.Key, StringComparer.Ordinal)]
            : [];
        IArrowType type = field.DataType;
        switch (type)
        {
            case StructType st:
                return Struct(nodes, st, path, attributes);
            case ListType or LargeListType:
                {
                    int at = Leaf(nodes, OrcTypeKind.List, type, path, attributes);
                    Field items = type is ListType l ? l.ValueField : ((LargeListType)type).ValueField;
                    int child = Add(nodes, items, path + ".item");
                    nodes[at] = nodes[at] with { Subtypes = [child] };
                    return at;
                }
            case MapType map:
                {
                    int at = Leaf(nodes, OrcTypeKind.Map, type, path, attributes);
                    int key = Add(nodes, map.KeyField, path + ".key");
                    int value = Add(nodes, map.ValueField, path + ".value");
                    nodes[at] = nodes[at] with { Subtypes = [key, value] };
                    return at;
                }
            case Decimal128Type d:
                {
                    int at = Leaf(nodes, OrcTypeKind.Decimal, type, path, attributes);
                    nodes[at] = nodes[at] with { Precision = d.Precision, Scale = d.Scale };
                    return at;
                }
            default:
                return Leaf(nodes, Primitive(type, path), type, path, attributes);
        }
    }

    private static int Struct(List<OrcWriteNode> nodes, StructType type, string path, KeyValuePair<string, string>[] attributes)
    {
        int at = Leaf(nodes, OrcTypeKind.Struct, type, path, attributes);
        int[] children = [.. type.Fields.Select(f => Add(nodes, f, path.Length == 0 ? f.Name : $"{path}.{f.Name}"))];
        nodes[at] = nodes[at] with { Subtypes = children, FieldNames = [.. type.Fields.Select(static f => f.Name)] };
        return at;
    }

    private static int Leaf(List<OrcWriteNode> nodes, OrcTypeKind kind, IArrowType type, string path, KeyValuePair<string, string>[] attributes)
    {
        nodes.Add(new OrcWriteNode(kind, type, path, [], [], null, null, attributes));
        return nodes.Count - 1;
    }

    private static OrcTypeKind Primitive(IArrowType type, string path) => type switch
    {
        BooleanType => OrcTypeKind.Boolean,
        Int8Type => OrcTypeKind.Byte,
        Int16Type => OrcTypeKind.Short,
        Int32Type => OrcTypeKind.Int,
        Int64Type => OrcTypeKind.Long,
        FloatType => OrcTypeKind.Float,
        DoubleType => OrcTypeKind.Double,
        StringType or LargeStringType or StringViewType => OrcTypeKind.String,
        DictionaryType { ValueType: StringType or LargeStringType or StringViewType } => OrcTypeKind.String,
        BinaryType or LargeBinaryType or BinaryViewType or FixedSizeBinaryType => OrcTypeKind.Binary,
        DictionaryType { ValueType: BinaryType or LargeBinaryType or BinaryViewType } => OrcTypeKind.Binary,
        Date32Type => OrcTypeKind.Date,
        TimestampType { Timezone: null or "" } => OrcTypeKind.Timestamp,
        TimestampType => OrcTypeKind.TimestampInstant,
        Time32Type or Time64Type => OrcTypeKind.Long,
        _ => throw new NotSupportedException($"Column '{path}' has type {type.Name}, which is not written to ORC files; "
            + "cast it to a type ORC holds (booleans, signed integers, floats, decimal128, strings, binaries, dates, timestamps, times, lists, maps, structs)."),
    };
}
