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

    /// <summary>
    /// The columns (by id) <paramref name="names"/> selects, as ORC Java's <c>orc.bloom.filter.columns</c> does
    /// (<c>OrcUtils.includeColumns</c>): <c>*</c> alone selects every column; otherwise each comma-separated name, trimmed
    /// (empty ones passed over), is a dot-separated path from the root (empty trailing parts dropped) in which each part
    /// is a struct's first field of that name, letter case ignored; a list, map or other non-struct type ends the path (the
    /// parts after it ignored). The column a name reaches is selected with every column below it; names that reach none
    /// select nothing. Backquotes are characters of names, not quotes.
    /// </summary>
    public bool[] ColumnsNamed(string? names)
    {
        bool[] selected = new bool[Nodes.Count];
        if (string.IsNullOrEmpty(names)) return selected;
        if (names == "*")
        {
            System.Array.Fill(selected, true);
            return selected;
        }
        foreach (string name in names.Split(','))
        {
            string trimmed = JavaTrim(name);
            if (trimmed.Length == 0 || Find(trimmed) is not int column) continue;
            for (int c = column, last = Last(column); c <= last; c++) selected[c] = true;
        }
        return selected;

        int? Find(string path)
        {
            string[] parts = path.Split('.');
            int count = parts.Length;
            while (count > 0 && parts[count - 1].Length == 0) count--; // as Java's split drops them
            int at = 0;
            for (int i = 0; i < count && Nodes[at].Kind == OrcTypeKind.Struct; i++)
            {
                OrcWriteNode node = Nodes[at];
                int field = System.Array.FindIndex(node.FieldNames, f => JavaEqualsIgnoreCase(f, parts[i]));
                if (field < 0) return null;
                at = node.Subtypes[field];
            }
            return at;
        }

        // The last column below (or at) a column: the ids of its subtree are consecutive (preorder).
        int Last(int column) => Nodes[column].Subtypes.Length == 0 ? column : Last(Nodes[column].Subtypes[^1]);

        // Java's String.trim: every char up to the space, from both ends.
        static string JavaTrim(string s)
        {
            int start = 0, end = s.Length;
            while (start < end && s[start] <= ' ') start++;
            while (end > start && s[end - 1] <= ' ') end--;
            return s[start..end];
        }

        // Java's String.equalsIgnoreCase: char by char, equal, equal upper case or equal lower case of the upper case.
        static bool JavaEqualsIgnoreCase(string a, string b)
        {
            if (a.Length != b.Length) return false;
            for (int i = 0; i < a.Length; i++)
            {
                char x = a[i], y = b[i];
                if (x == y) continue;
                char ux = char.ToUpperInvariant(x), uy = char.ToUpperInvariant(y);
                if (ux != uy && char.ToLowerInvariant(ux) != char.ToLowerInvariant(uy)) return false;
            }
            return true;
        }
    }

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
        // (Arrow's decimals are fixed-size binaries: those but Decimal128, which has a case of its own above, are refused below.)
        BinaryType or LargeBinaryType or BinaryViewType or FixedSizeBinaryType and not (Decimal32Type or Decimal64Type or Decimal256Type) => OrcTypeKind.Binary,
        DictionaryType { ValueType: BinaryType or LargeBinaryType or BinaryViewType } => OrcTypeKind.Binary,
        Date32Type => OrcTypeKind.Date,
        TimestampType { Timezone: null or "" } => OrcTypeKind.Timestamp,
        TimestampType => OrcTypeKind.TimestampInstant,
        Time32Type or Time64Type => OrcTypeKind.Long,
        _ => throw new NotSupportedException($"Column '{path}' has type {type.Name}, which is not written to ORC files; "
            + "cast it to a type ORC holds (booleans, signed integers, floats, decimal128, strings, binaries, dates, timestamps, times, lists, maps, structs)."),
    };
}
