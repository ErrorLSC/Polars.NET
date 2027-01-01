namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>An Iceberg type (the table spec's "Schemas and Data Types").</summary>
internal abstract record IcebergType
{
    /// <summary>The type as messages name it: <c>struct</c>, <c>list</c>, <c>map</c>, or a primitive whole (<c>decimal(9, 2)</c>).</summary>
    public string TypeName => this switch { IcebergStruct => "struct", IcebergList => "list", IcebergMap => "map", _ => ToString() };

    /// <summary>
    /// The fields inside the type at any depth, each before those inside it, with their dotted paths below
    /// <paramref name="path"/>: a struct's fields, a list's <c>element</c>, a map's <c>key</c> and <c>value</c>.
    /// </summary>
    public IEnumerable<(IcebergField Field, string Path)> Descend(string path = "")
    {
        IEnumerable<IcebergField> fields = this switch
        {
            IcebergStruct s => s.Fields,
            IcebergList l => [l.ElementField],
            IcebergMap m => [m.KeyField, m.ValueField],
            _ => [],
        };
        foreach (IcebergField field in fields)
        {
            string at = path.Length == 0 ? field.Name : $"{path}.{field.Name}";
            yield return (field, at);
            foreach (var inside in field.Type.Descend(at)) yield return inside;
        }
    }
}

/// <summary>The primitive types of Iceberg.</summary>
internal enum PrimitiveKind
{
    Unknown, Boolean, Int, Long, Float, Double, Decimal, Date, Time, Timestamp, TimestampTz, TimestampNs, TimestampTzNs,
    String, Uuid, Fixed, Binary, Variant, Geometry, Geography,
}

/// <summary>A primitive type, with its parameters: a decimal's precision and scale, a fixed's length, a geospatial type's CRS (and edges).</summary>
internal sealed record IcebergPrimitive(PrimitiveKind Kind, int Precision = 0, int Scale = 0, int Length = 0, string? Crs = null, string? Algorithm = null)
    : IcebergType
{
    public static readonly IcebergPrimitive Boolean = new(PrimitiveKind.Boolean), Int = new(PrimitiveKind.Int), Long = new(PrimitiveKind.Long),
        Float = new(PrimitiveKind.Float), Double = new(PrimitiveKind.Double), Date = new(PrimitiveKind.Date), Time = new(PrimitiveKind.Time),
        Timestamp = new(PrimitiveKind.Timestamp), TimestampTz = new(PrimitiveKind.TimestampTz), TimestampNs = new(PrimitiveKind.TimestampNs),
        TimestampTzNs = new(PrimitiveKind.TimestampTzNs), String = new(PrimitiveKind.String), Uuid = new(PrimitiveKind.Uuid),
        Binary = new(PrimitiveKind.Binary), Variant = new(PrimitiveKind.Variant), UnknownType = new(PrimitiveKind.Unknown);

    /// <summary>Whether <paramref name="to"/> is a widening of this type Iceberg allows (int to long, float to double, decimal precision).</summary>
    public bool WidensTo(IcebergPrimitive to) => (Kind, to.Kind) switch
    {
        (PrimitiveKind.Int, PrimitiveKind.Long) or (PrimitiveKind.Float, PrimitiveKind.Double) => true,
        (PrimitiveKind.Decimal, PrimitiveKind.Decimal) => to.Scale == Scale && to.Precision > Precision,
        _ => false,
    };

    /// <summary>The type as the schema JSON names it (<c>decimal(9, 2)</c>, <c>fixed[16]</c>).</summary>
    public override string ToString() => Kind switch
    {
        PrimitiveKind.Decimal => $"decimal({Precision}, {Scale})",
        PrimitiveKind.Fixed => $"fixed[{Length}]",
        PrimitiveKind.Geometry => Crs is null ? "geometry" : $"geometry({Crs})",
        PrimitiveKind.Geography => Crs is null ? "geography" : Algorithm is null ? $"geography({Crs})" : $"geography({Crs}, {Algorithm})",
        PrimitiveKind.TimestampTz => "timestamptz",
        PrimitiveKind.TimestampNs => "timestamp_ns",
        PrimitiveKind.TimestampTzNs => "timestamptz_ns",
        _ => Kind.ToString().ToLowerInvariant(),
    };
}

/// <summary>A struct: its fields, in order.</summary>
internal sealed record IcebergStruct(IReadOnlyList<IcebergField> Fields) : IcebergType
{
    public override string ToString() => $"struct<{string.Join(", ", Fields)}>";
}

/// <summary>A list: its element's id, whether elements are required, and their type.</summary>
internal sealed record IcebergList(int ElementId, bool ElementRequired, IcebergType Element) : IcebergType
{
    /// <summary>The element as a field named <c>element</c> (as Java's <c>ListType.fields()</c> gives it).</summary>
    public IcebergField ElementField => new(ElementId, "element", ElementRequired, Element);

    public override string ToString() => $"list<{Element}>";
}

/// <summary>A map: its key's id and type (keys are always required), its value's id, whether values are required, and their type.</summary>
internal sealed record IcebergMap(int KeyId, IcebergType Key, int ValueId, bool ValueRequired, IcebergType Value) : IcebergType
{
    /// <summary>The key as a (required) field named <c>key</c> (as Java's <c>MapType.fields()</c> gives it).</summary>
    public IcebergField KeyField => new(KeyId, "key", true, Key);

    /// <summary>The value as a field named <c>value</c>.</summary>
    public IcebergField ValueField => new(ValueId, "value", ValueRequired, Value);

    public override string ToString() => $"map<{Key}, {Value}>";
}

/// <summary>
/// A field of a struct: its id, name, whether it is required, its type, its doc, and its defaults as the schema JSON
/// writes them (JSON single values, Appendix D; null when not set).
/// </summary>
internal sealed record IcebergField(int Id, string Name, bool Required, IcebergType Type, string? Doc = null, string? InitialDefault = null,
    string? WriteDefault = null)
{
    public override string ToString() => $"{Id}: {Name}: {(Required ? "required" : "optional")} {Type}";
}

/// <summary>A schema of the table: its id, its fields (a struct), and the fields identifying a row.</summary>
internal sealed record IcebergSchema(int SchemaId, IcebergStruct Struct, IReadOnlyList<int> IdentifierFieldIds)
{
    public IReadOnlyList<IcebergField> Fields => Struct.Fields;

    /// <summary>The field of id <paramref name="id"/> at any depth (through structs, lists and maps); null when none.</summary>
    public IcebergField? FindField(int id) => Find(Struct, id);

    /// <summary>
    /// The dotted path of the field of id <paramref name="id"/> through structs (<c>a.b.c</c>, as Spark names a nested
    /// column); null when no field of a struct has it (inside a list or map, or none).
    /// </summary>
    public string? PathOf(int id) => PathTo(id) is { } path ? string.Join('.', path.Select(static p => p.Field.Name)) : null;

    /// <summary>
    /// The fields from the top level down to that of id <paramref name="id"/> through structs, each with its place in the
    /// one above; null when no field of a struct has it (inside a list or map, or none).
    /// </summary>
    public (int Index, IcebergField Field)[]? PathTo(int id)
    {
        return Under(Struct, id);

        static (int, IcebergField)[]? Under(IcebergStruct s, int id)
        {
            for (int i = 0; i < s.Fields.Count; i++)
            {
                IcebergField f = s.Fields[i];
                if (f.Id == id) return [(i, f)];
                if (f.Type is IcebergStruct inner && Under(inner, id) is { } rest) return [(i, f), .. rest];
            }
            return null;
        }
    }

    private static IcebergField? Find(IcebergType type, int id)
    {
        switch (type)
        {
            case IcebergStruct s:
                foreach (IcebergField f in s.Fields)
                {
                    if (f.Id == id) return f;
                    if (Find(f.Type, id) is { } nested) return nested;
                }
                return null;
            case IcebergList l:
                return l.ElementId == id ? l.ElementField : Find(l.Element, id);
            case IcebergMap m:
                if (m.KeyId == id) return m.KeyField;
                if (m.ValueId == id) return m.ValueField;
                return Find(m.Key, id) ?? Find(m.Value, id);
            default:
                return null;
        }
    }
}
