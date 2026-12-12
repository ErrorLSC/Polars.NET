using System.Text.Json;
using Kaminari.Sazanami.Json;
using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;

namespace Kaminari.Seseragi.Lakehouse.Delta.Schema;

/// <summary>
/// How data of one schema goes into a table of another, as Spark's Delta writer does it: values cast up implicitly,
/// missing nullable columns filled with null, and with schema evolution new columns added (and, on tables with type
/// widening, column types widened). Columns are matched by name at the top level; inside nested columns the shapes
/// must agree.
/// </summary>
public static class SchemaEvolution
{
    /// <summary>The field metadata recording a column's type changes (type widening).</summary>
    public const string TypeChangesKey = "delta.typeChanges";

    /// <summary>One type change a field records (<see cref="TypeChangesKey"/>): of its own type (no field path) or of a type inside its arrays and maps.</summary>
    internal readonly record struct TypeChange(string? FromType, string? ToType, string? FieldPath);

    /// <summary>
    /// The type changes a field records, in order; empty when it records none; null when the record is not a JSON array
    /// of objects (what that means is the caller's to decide).
    /// </summary>
    internal static List<TypeChange>? TypeChanges(StructField field)
    {
        if (!field.Metadata.TryGetValue(TypeChangesKey, out string? json)) return [];
        try
        {
            return JsonFields.ReadText<List<TypeChange>?>(json, static utf8 =>
            {
                JsonSlot root = JsonFields.Root(utf8);
                if (root.Type != JsonTokenType.StartArray) return null;
                List<TypeChange> changes = [];
                Span<JsonSlot> f = stackalloc JsonSlot[3];
                foreach (JsonSlot change in JsonFields.Items(utf8, root, "The type changes"))
                {
                    if (change.Type != JsonTokenType.StartObject) return null;
                    f.Clear();
                    JsonFields.Collect(utf8, change, TypeChangeNames, f, "A type change");
                    changes.Add(new(Text(utf8, f[0]), Text(utf8, f[1]), f[2].IsPresent ? Text(utf8, f[2]) ?? "" : null));
                }
                return changes;
            });
        }
        catch (JsonSyntaxException)
        {
            return null;
        }

        static string? Text(ReadOnlySpan<byte> utf8, JsonSlot value) =>
            value.Type == JsonTokenType.String ? JsonFields.String(utf8, value, "A type") : null;
    }

    private static readonly byte[][] TypeChangeNames = JsonFields.Names("fromType", "toType", "fieldPath");
    /// <summary>The table property allowing writers to widen column types.</summary>
    public const string EnableTypeWideningKey = "delta.enableTypeWidening";
    /// <summary>The table property holding the largest column id handed out under column mapping.</summary>
    public const string MaxColumnIdKey = "delta.columnMapping.maxColumnId";

    /// <summary>
    /// Whether values of <paramref name="from"/> fit <paramref name="to"/> without loss, so a write casts them
    /// without changing the table: the same type, an integer into a wider integer, float into double, an integer
    /// or decimal into a decimal with room for it.
    /// </summary>
    public static bool CastsImplicitly(DeltaType from, DeltaType to)
    {
        if (from.ToString() == to.ToString()) return true;
        return (from, to) switch
        {
            (PrimitiveType f, PrimitiveType t) when IntegerRank(f) is int a && IntegerRank(t) is int b => a < b,
            (PrimitiveType { Name: PrimitiveType.Float }, PrimitiveType { Name: PrimitiveType.Double }) => true,
            (PrimitiveType f, DecimalType t) when IntegerDigits(f) is int digits => t.Precision - t.Scale >= digits,
            (DecimalType f, DecimalType t) => t.Scale >= f.Scale && t.Precision - t.Scale >= f.Precision - f.Scale,
            _ => false,
        };
    }

    /// <summary>
    /// Whether a column of <paramref name="from"/> may become <paramref name="to"/> under type widening: the
    /// changes the protocol lists (integers to wider integers or double or a wide enough decimal, float to double,
    /// date to timestamp_ntz, decimals to wider decimals).
    /// </summary>
    public static bool CanWiden(DeltaType from, DeltaType to)
    {
        if (from.ToString() == to.ToString()) return false;
        return (from, to) switch
        {
            (PrimitiveType { Name: PrimitiveType.Date }, PrimitiveType { Name: PrimitiveType.TimestampNtz }) => true,
            (PrimitiveType f, PrimitiveType { Name: PrimitiveType.Double }) when IntegerRank(f) is int r => r <= 2, // byte, short, int
            _ => CastsImplicitly(from, to),
        };
    }

    private static int? IntegerRank(PrimitiveType t) => t.Name switch
    {
        PrimitiveType.Byte => 0, PrimitiveType.Short => 1, PrimitiveType.Integer => 2, PrimitiveType.Long => 3, _ => null,
    };

    private static int? IntegerDigits(PrimitiveType t) => t.Name switch
    {
        PrimitiveType.Byte => 3, PrimitiveType.Short => 5, PrimitiveType.Integer => 10, PrimitiveType.Long => 20, _ => null,
    };

    /// <summary>
    /// The table schema after writing data of <paramref name="incoming"/> into it, and the metadata to commit
    /// when it changes (null when it does not). Without <paramref name="evolve"/> the schema never changes: data
    /// must fit it (columns it lacks are filled with null when nullable).
    /// </summary>
    /// <exception cref="DeltaException">The data does not fit, or evolving would need what the table does not allow.</exception>
    /// <param name="metadata">The table's metadata.</param>
    /// <param name="protocol">The table's protocol.</param>
    /// <param name="incoming">The schema of the data.</param>
    /// <param name="evolve">Add new columns and (with type widening on) widen column types.</param>
    /// <param name="changed">The metadata to commit, or null when the schema stays.</param>
    /// <param name="allowMissingColumns">Columns the data lacks are fine even when NOT NULL (a merge keeps the
    /// target's values for them).</param>
    /// <param name="data">What the refusals call the incoming rows (<c>data</c>; a merge's <c>source</c>).</param>
    public static StructType Merge(
        MetadataAction metadata, ProtocolAction protocol, StructType incoming, bool evolve, out MetadataAction? changed,
        bool allowMissingColumns = false, string data = "data")
    {
        StructType table = StructType.Parse(metadata.SchemaString);
        bool widening = WideningEnabled(metadata, protocol);
        ColumnMappingMode mapping = TableFeatures.ColumnMappingModeOf(metadata);
        int maxId = MaxColumnId(metadata, table);

        var context = new MergeContext(evolve, widening, mapping, allowMissingColumns, maxId, data);
        var merged = (StructType)MergeStruct(table, incoming, context, path: null);
        bool schemaChanged = context.Changed;
        maxId = context.MaxId;
        if (schemaChanged) EnsureSupported(protocol, merged);
        changed = schemaChanged ? WithSchema(metadata, merged, mapping == ColumnMappingMode.None ? null : maxId) : null;
        // The schema as committed: under IcebergCompat, new list and map fields got their nested ids there.
        return changed is null ? merged : StructType.Parse(changed.SchemaString);
    }


    private sealed class MergeContext(bool evolve, bool widening, ColumnMappingMode mapping, bool allowMissing, int maxId, string data)
    {
        public string Data { get; } = data;
        public bool Evolve { get; } = evolve;
        public bool Widening { get; } = widening;
        public ColumnMappingMode Mapping { get; } = mapping;
        public bool AllowMissing { get; } = allowMissing;
        public int MaxId = maxId;
        public bool Changed;
    }

    /// <summary>
    /// Merges the data's struct into the table's, field by field and at any depth (inside structs, array elements
    /// and map values), as Spark's mergeSchema: fields the data lacks stay (null), new ones are added at the end,
    /// types cast up or widen.
    /// </summary>
    private static DeltaType MergeStruct(StructType table, StructType incoming, MergeContext context, string? path)
    {
        List<StructField> fields = [];
        foreach (StructField field in table.Fields)
        {
            string name = path is null ? field.Name : $"{path}.{field.Name}";
            StructField? given = incoming.Field(field.Name);
            if (given is null)
            {
                if (!field.Nullable && !context.AllowMissing)
                    throw new DeltaException($"The {context.Data} has no column '{name}', which the table declares NOT NULL.");
                fields.Add(field); // filled with null
                continue;
            }
            fields.Add(MergeField(field, given.Type, context, name));
        }

        StructField[] added = [.. incoming.Fields.Where(f => table.Field(f.Name) is null)];
        if (added.Length > 0)
        {
            string names = string.Join(", ", added.Select(f => path is null ? f.Name : $"{path}.{f.Name}"));
            if (!context.Evolve)
                throw new DeltaException($"Schema mismatch: the {context.Data} has columns the table does not: {names}. Allow schema evolution to add them.");
            foreach (StructField field in added)
            {
                var plain = new StructField { Name = field.Name, Type = Nullable(field.Type), Nullable = true };
                fields.Add(context.Mapping == ColumnMappingMode.None ? plain : Mapped(plain, ref context.MaxId));
            }
            context.Changed = true;
        }
        return new StructType(fields);
    }

    private static StructField MergeField(StructField field, DeltaType given, MergeContext context, string name)
    {
        // Widenings inside the field's arrays and maps (not inside its structs, whose fields keep their own
        // history) are recorded on the field, with the path to the element, key or value (as Spark records them).
        List<(string Path, DeltaType From, DeltaType To)> contained = [];
        DeltaType? nested = MergeNested(field.Type, given, context, name, contained, relative: null);
        if (nested is not null)
        {
            if (ReferenceEquals(nested, field.Type)) return field;
            StructField result = field.With(type: nested);
            foreach (var (path, from, to) in contained) result = WithTypeChange(result, from, to, path);
            return result;
        }
        if (CastsImplicitly(given, field.Type)) return field;
        if (context.Evolve && context.Widening && CanWiden(field.Type, given))
        {
            context.Changed = true;
            return WithTypeChange(field, field.Type, given, fieldPath: null).With(type: given);
        }
        throw new DeltaException(
            $"The column '{name}' is {field.Type} in the table but {given} in the {context.Data}" +
            (CanWiden(field.Type, given)
                ? context.Evolve ? "; widening it needs type widening on the table (delta.enableTypeWidening)." : "; allow schema evolution to widen it."
                : "."));
    }

    /// <summary>
    /// The merged type when both are structs, arrays or maps; null for other types. Widenings of array elements and
    /// map keys and values are collected in <c>contained</c>, by their path below the nearest struct field
    /// (<c>relative</c>; null for the field itself).
    /// </summary>
    private static DeltaType? MergeNested(
        DeltaType table, DeltaType given, MergeContext context, string name, List<(string Path, DeltaType From, DeltaType To)> contained, string? relative)
    {
        switch (table, given)
        {
            case (StructType t, StructType g):
            {
                bool before = context.Changed;
                context.Changed = false;
                var merged = (StructType)MergeStruct(t, g, context, name);
                bool changed = context.Changed;
                context.Changed = before || changed;
                return changed ? merged : table;
            }
            case (ArrayType t, ArrayType g):
            {
                DeltaType element = MergeContainedType(t.ElementType, g.ElementType, context, $"{name}.element", contained, Join(relative, "element"));
                return ReferenceEquals(element, t.ElementType) ? table : new ArrayType(element, t.ContainsNull);
            }
            case (MapType t, MapType g):
            {
                DeltaType key = MergeContainedType(t.KeyType, g.KeyType, context, $"{name}.key", contained, Join(relative, "key"));
                DeltaType value = MergeContainedType(t.ValueType, g.ValueType, context, $"{name}.value", contained, Join(relative, "value"));
                return ReferenceEquals(key, t.KeyType) && ReferenceEquals(value, t.ValueType) ? table : new MapType(key, value, t.ValueContainsNull);
            }
            case (StructType or ArrayType or MapType, _) or (_, StructType or ArrayType or MapType):
                throw new DeltaException($"The column '{name}' is {table} in the table but {given} in the {context.Data}.");
            default:
                return null;
        }
    }

    /// <summary>An array element or a map key or value: merged when nested, else cast implicitly or widened.</summary>
    private static DeltaType MergeContainedType(
        DeltaType table, DeltaType given, MergeContext context, string name, List<(string Path, DeltaType From, DeltaType To)> contained, string relative)
    {
        // A struct below resets the path: its fields record their own changes.
        DeltaType? nested = table is StructType && given is StructType
            ? MergeNested(table, given, context, name, [], null)
            : MergeNested(table, given, context, name, contained, relative);
        if (nested is not null) return nested;
        if (CastsImplicitly(given, table)) return table;
        if (context.Evolve && context.Widening && CanWiden(table, given))
        {
            contained.Add((relative, table, given));
            context.Changed = true;
            return given;
        }
        throw new DeltaException(
            $"'{name}' is {table} in the table but {given} in the {context.Data}" +
            (CanWiden(table, given)
                ? context.Evolve ? "; widening it needs type widening on the table (delta.enableTypeWidening)." : "; allow schema evolution to widen it."
                : "."));
    }

    private static string Join(string? path, string step) => path is null ? step : $"{path}.{step}";

    /// <summary>A type with every nested field made nullable (a field added to a table holds null in older rows).</summary>
    private static DeltaType Nullable(DeltaType type) => type switch
    {
        StructType s => new StructType([.. s.Fields.Select(f => f.With(type: Nullable(f.Type), nullable: true))]),
        ArrayType a => new ArrayType(Nullable(a.ElementType), true),
        MapType m => new MapType(m.KeyType, Nullable(m.ValueType), true),
        _ => type,
    };

    /// <summary>Whether the table lets writers widen column types: the property is on and the protocol has the feature.</summary>
    public static bool WideningEnabled(MetadataAction metadata, ProtocolAction protocol) =>
        TableFeatures.IsTrue(metadata.Configuration, EnableTypeWideningKey)
        && TableFeatures.WriterFeaturesOf(protocol).Any(f => f is TableFeatures.TypeWidening or TableFeatures.TypeWideningPreview);

    /// <summary>Refuses a schema the table's protocol cannot hold (timestamps without time zone need their feature).</summary>
    /// <exception cref="DeltaException">The schema needs a table feature the protocol does not have.</exception>
    public static void EnsureSupported(ProtocolAction protocol, StructType schema)
    {
        if (HasNtz(schema) && !TableFeatures.WriterFeaturesOf(protocol).Contains(TableFeatures.TimestampNtz))
            throw new DeltaException(
                "The schema holds timestamps without time zone, which the table's protocol does not support (table feature timestampNtz).");
    }

    /// <summary>Whether the type holds timestamps without time zone, at any depth (they need the timestampNtz feature).</summary>
    public static bool HasNtz(DeltaType type) => type switch
    {
        PrimitiveType { Name: PrimitiveType.TimestampNtz } => true,
        StructType s => s.Fields.Any(f => HasNtz(f.Type)),
        ArrayType a => HasNtz(a.ElementType),
        MapType m => HasNtz(m.KeyType) || HasNtz(m.ValueType),
        _ => false,
    };

    /// <summary>
    /// Metadata whose schema is <paramref name="schema"/> outright (overwriting with a new schema): under column
    /// mapping, every column gets a new id and physical name, as Spark assigns them.
    /// </summary>
    public static MetadataAction Replace(MetadataAction metadata, StructType schema, IReadOnlyList<string> partitionColumns)
    {
        ColumnMappingMode mapping = TableFeatures.ColumnMappingModeOf(metadata);
        int maxId = MaxColumnId(metadata, StructType.Parse(metadata.SchemaString));
        StructType fresh = mapping == ColumnMappingMode.None
            ? schema
            : new StructType([.. schema.Fields.Select(f => Mapped(Unmapped(f), ref maxId))]);
        return WithSchema(metadata, fresh, mapping == ColumnMappingMode.None ? null : maxId).With(partitionColumns: partitionColumns);
    }

    /// <summary>
    /// Metadata whose schema is <paramref name="schema"/> in place of <paramref name="previous"/>'s, as Spark's
    /// <c>REPLACE TABLE</c> maps it: under column mapping, ids go on after the previous table's highest one, and when
    /// the mapping mode stays the same, a field whose path (any case) and type are unchanged keeps its id and
    /// physical name. Fields are numbered parent first: a struct whose type changed gets a new id, while a child of
    /// it that did not change keeps its own.
    /// </summary>
    public static MetadataAction Redefine(MetadataAction metadata, StructType schema, IReadOnlyList<string> partitionColumns, MetadataAction previous)
    {
        ArgumentNullException.ThrowIfNull(previous);
        ColumnMappingMode mapping = TableFeatures.ColumnMappingModeOf(metadata);
        if (mapping == ColumnMappingMode.None) return Replace(metadata, schema, partitionColumns);
        StructType old = StructType.Parse(previous.SchemaString);
        int maxId = Math.Max(MaxColumnId(metadata, StructType.Parse(metadata.SchemaString)), MaxColumnId(previous, old));
        var kept = new Dictionary<string, StructField>(StringComparer.OrdinalIgnoreCase);
        if (TableFeatures.ColumnMappingModeOf(previous) == mapping) Index(old, "", kept);
        var fresh = (StructType)Remapped(WithoutColumnMapping(schema), "", kept, ref maxId);
        return WithSchema(metadata, fresh, maxId).With(partitionColumns: partitionColumns);

        // Every mapped field of the previous schema, by path.
        static void Index(DeltaType type, string path, Dictionary<string, StructField> fields)
        {
            switch (type)
            {
                case StructType s:
                    foreach (StructField field in s.Fields)
                    {
                        string at = path + "." + field.Name;
                        if (field.FieldId is not null && field.Metadata.ContainsKey(StructField.PhysicalNameKey)) fields[at] = field;
                        Index(field.Type, at, fields);
                    }
                    break;
                case ArrayType a:
                    Index(a.ElementType, path + ".element", fields);
                    break;
                case MapType m:
                    Index(m.KeyType, path + ".key", fields);
                    Index(m.ValueType, path + ".value", fields);
                    break;
            }
        }

        static DeltaType Remapped(DeltaType type, string path, Dictionary<string, StructField> kept, ref int maxId)
        {
            switch (type)
            {
                case StructType s:
                    var fields = new List<StructField>(s.Fields.Count);
                    foreach (StructField field in s.Fields)
                    {
                        string at = path + "." + field.Name;
                        var metadata = new Dictionary<string, string>(field.Metadata);
                        if (kept.TryGetValue(at, out StructField? before) && TypeJson(UnmappedType(before.Type)) == TypeJson(field.Type))
                        {
                            metadata[StructField.ColumnIdKey] = before.Metadata[StructField.ColumnIdKey];
                            metadata[StructField.PhysicalNameKey] = before.Metadata[StructField.PhysicalNameKey];
                            // Its list elements and map entries keep their ids too (as Spark carries them over).
                            if (before.Metadata.TryGetValue(IcebergCompat.NestedIdsKey, out string? nested)) metadata[IcebergCompat.NestedIdsKey] = nested;
                        }
                        else
                        {
                            metadata[StructField.ColumnIdKey] = (++maxId).ToString(CultureInfo.InvariantCulture);
                            metadata[StructField.PhysicalNameKey] = $"col-{Guid.NewGuid()}";
                        }
                        fields.Add(new StructField
                        {
                            Name = field.Name, Type = Remapped(field.Type, at, kept, ref maxId), Nullable = field.Nullable,
                            Metadata = metadata,
                            JsonMetadataKeys = metadata.ContainsKey(IcebergCompat.NestedIdsKey)
                                ? new HashSet<string>(field.JsonMetadataKeys) { IcebergCompat.NestedIdsKey }
                                : field.JsonMetadataKeys,
                        });
                    }
                    return new StructType(fields);
                case ArrayType a:
                    return new ArrayType(Remapped(a.ElementType, path + ".element", kept, ref maxId), a.ContainsNull);
                case MapType m:
                    DeltaType key = Remapped(m.KeyType, path + ".key", kept, ref maxId);
                    return new MapType(key, Remapped(m.ValueType, path + ".value", kept, ref maxId), m.ValueContainsNull);
                default:
                    return type;
            }
        }

        // A type as JSON, so that two are compared whole (nested names, nullability, field metadata).
        static string TypeJson(DeltaType type) => new StructType([new StructField { Name = "t", Type = type, Nullable = true }]).ToJson();
    }

    /// <summary>
    /// Metadata of a table switching from no column mapping to mapping by name: every field, nested ones included,
    /// gets an id, and its physical name is its current name, since the data files already hold it under that name
    /// (as Spark does). The mode property itself is the caller's to set.
    /// </summary>
    public static MetadataAction WithNameMapping(MetadataAction metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        int maxId = MaxColumnId(metadata, StructType.Parse(metadata.SchemaString));
        var schema = (StructType)Named(StructType.Parse(metadata.SchemaString), ref maxId);
        return WithSchema(metadata, schema, maxId);

        static DeltaType Named(DeltaType type, ref int maxId)
        {
            switch (type)
            {
                case StructType s:
                    var fields = new List<StructField>(s.Fields.Count);
                    foreach (StructField field in s.Fields)
                    {
                        var fieldMetadata = new Dictionary<string, string>(field.Metadata);
                        if (!fieldMetadata.ContainsKey(StructField.ColumnIdKey))
                            fieldMetadata[StructField.ColumnIdKey] = (++maxId).ToString(CultureInfo.InvariantCulture);
                        fieldMetadata.TryAdd(StructField.PhysicalNameKey, field.Name);
                        fields.Add(new StructField
                        {
                            Name = field.Name, Type = Named(field.Type, ref maxId), Nullable = field.Nullable,
                            Metadata = fieldMetadata, JsonMetadataKeys = field.JsonMetadataKeys,
                        });
                    }
                    return new StructType(fields);
                case ArrayType a:
                    return new ArrayType(Named(a.ElementType, ref maxId), a.ContainsNull);
                case MapType m:
                    DeltaType key = Named(m.KeyType, ref maxId);
                    return new MapType(key, Named(m.ValueType, ref maxId), m.ValueContainsNull);
                default:
                    return type;
            }
        }
    }

    /// <summary>
    /// The field with <c>{"toType", "fromType"[, "fieldPath"]}</c> appended to its type change history (earlier
    /// entries kept as written); <paramref name="fieldPath"/> names an array element or map key or value inside it
    /// (<c>element</c>, <c>value.element</c>, ...), as Spark writes it.
    /// </summary>
    private static StructField WithTypeChange(StructField field, DeltaType from, DeltaType to, string? fieldPath)
    {
        field.Metadata.TryGetValue(TypeChangesKey, out string? history);
        List<KeyValuePair<string, string>> entry = [new("toType", to.ToString()), new("fromType", from.ToString())];
        if (fieldPath is not null) entry.Add(new("fieldPath", fieldPath));
        string changes = JsonText.Append(history, [.. entry]);
        var metadata = new Dictionary<string, string>(field.Metadata) { [TypeChangesKey] = changes };
        return new StructField
        {
            Name = field.Name, Type = field.Type, Nullable = field.Nullable, Metadata = metadata,
            JsonMetadataKeys = new HashSet<string>(field.JsonMetadataKeys) { TypeChangesKey },
        };
    }

    /// <summary>
    /// The metadata with <paramref name="schema"/>, in which the caller added fields: under column mapping, each field
    /// without a column id (a new one, and the struct fields inside it) gets the next id and a fresh physical name, as
    /// Spark's <c>ADD COLUMNS</c> gives them, and <c>delta.columnMapping.maxColumnId</c> follows.
    /// </summary>
    public static MetadataAction WithAddedFields(MetadataAction metadata, StructType schema)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(schema);
        if (TableFeatures.ColumnMappingModeOf(metadata) == ColumnMappingMode.None) return WithSchema(metadata, schema, null);
        int maxId = MaxColumnId(metadata, StructType.Parse(metadata.SchemaString));
        var mapped = (StructType)MapNew(schema, ref maxId);
        return WithSchema(metadata, mapped, maxId);

        static DeltaType MapNew(DeltaType type, ref int maxId)
        {
            switch (type)
            {
                case StructType s:
                    var fields = new List<StructField>(s.Fields.Count);
                    foreach (StructField field in s.Fields)
                        fields.Add(field.FieldId is null
                            ? Mapped(field, ref maxId)
                            : new StructField
                            {
                                Name = field.Name, Type = MapNew(field.Type, ref maxId), Nullable = field.Nullable,
                                Metadata = field.Metadata, JsonMetadataKeys = field.JsonMetadataKeys,
                            });
                    return new StructType(fields);
                case ArrayType a:
                    return new ArrayType(MapNew(a.ElementType, ref maxId), a.ContainsNull);
                case MapType m:
                    DeltaType key = MapNew(m.KeyType, ref maxId);
                    return new MapType(key, MapNew(m.ValueType, ref maxId), m.ValueContainsNull);
                default:
                    return type;
            }
        }
    }

    /// <summary>A new field under column mapping: the next id and a fresh physical name; nested struct fields too.</summary>
    private static StructField Mapped(StructField field, ref int maxId)
    {
        maxId++;
        var metadata = new Dictionary<string, string>(field.Metadata)
        {
            [StructField.ColumnIdKey] = maxId.ToString(CultureInfo.InvariantCulture),
            [StructField.PhysicalNameKey] = $"col-{Guid.NewGuid()}",
        };
        DeltaType type = MappedType(field.Type, ref maxId);
        return new StructField { Name = field.Name, Type = type, Nullable = field.Nullable, Metadata = metadata, JsonMetadataKeys = field.JsonMetadataKeys };
    }

    /// <summary>The struct fields inside a type, at any depth (array elements, map keys and values), mapped in Spark's order.</summary>
    private static DeltaType MappedType(DeltaType type, ref int maxId)
    {
        switch (type)
        {
            case StructType s:
                var inner = new List<StructField>(s.Fields.Count);
                foreach (StructField child in s.Fields) inner.Add(Mapped(child, ref maxId));
                return new StructType(inner);
            case ArrayType a:
                return new ArrayType(MappedType(a.ElementType, ref maxId), a.ContainsNull);
            case MapType m:
                DeltaType key = MappedType(m.KeyType, ref maxId);
                return new MapType(key, MappedType(m.ValueType, ref maxId), m.ValueContainsNull);
            default:
                return type;
        }
    }

    /// <summary>The schema without column mapping: no column ids or physical names on any field.</summary>
    public static StructType WithoutColumnMapping(StructType schema) => (StructType)UnmappedType(schema);

    private static StructField Unmapped(StructField field)
    {
        var metadata = field.Metadata.Where(kv => kv.Key is not (StructField.ColumnIdKey or StructField.PhysicalNameKey or IcebergCompat.NestedIdsKey)).ToDictionary(kv => kv.Key, kv => kv.Value);
        return new StructField { Name = field.Name, Type = UnmappedType(field.Type), Nullable = field.Nullable, Metadata = metadata, JsonMetadataKeys = field.JsonMetadataKeys };
    }

    private static DeltaType UnmappedType(DeltaType type) => type switch
    {
        StructType s => new StructType([.. s.Fields.Select(Unmapped)]),
        ArrayType a => new ArrayType(UnmappedType(a.ElementType), a.ContainsNull),
        MapType m => new MapType(UnmappedType(m.KeyType), UnmappedType(m.ValueType), m.ValueContainsNull),
        _ => type,
    };

    private static int MaxColumnId(MetadataAction metadata, StructType schema)
    {
        int max = metadata.Configuration.TryGetValue(MaxColumnIdKey, out string? text) && int.TryParse(text, out int value) ? value : 0;
        return Math.Max(max, MaxIdIn(schema));

        static int MaxIdIn(DeltaType type) => type switch
        {
            StructType s => s.Fields.Select(f => Math.Max(Math.Max(f.FieldId ?? 0, IcebergCompat.NestedIds(f).Values.DefaultIfEmpty(0).Max()), MaxIdIn(f.Type)))
                .DefaultIfEmpty(0).Max(),
            ArrayType a => MaxIdIn(a.ElementType),
            MapType m => Math.Max(MaxIdIn(m.KeyType), MaxIdIn(m.ValueType)),
            _ => 0,
        };
    }

    /// <summary>
    /// The metadata with every list element and map key and value given its id in <see cref="IcebergCompat.NestedIdsKey"/>,
    /// when the table follows IcebergCompat 2 or 3 under column mapping (as Delta keeps them then); the ids a field has
    /// stay. The metadata as it is otherwise, or when nothing lacks an id.
    /// </summary>
    public static MetadataAction WithIcebergNestedIds(MetadataAction metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        if (!IcebergCompat.WritesIcebergFiles(metadata.Configuration) || TableFeatures.ColumnMappingModeOf(metadata) == ColumnMappingMode.None)
            return metadata;
        StructType schema = StructType.Parse(metadata.SchemaString);
        int maxId = MaxColumnId(metadata, schema);
        int before = maxId;
        var withIds = (StructType)NestedIds(schema, null, null, ref maxId);
        string json = withIds.ToJson();
        return json == metadata.SchemaString && maxId == before ? metadata : WithSchema(metadata, withIds, maxId);
    }

    /// <summary>
    /// The type with nested ids on every struct field (an empty object when it has no list or map), each list element
    /// and map key and value inside a field numbered after <paramref name="maxId"/> in pre-order unless the field has
    /// its id already, as Delta's <c>rewriteFieldIdsForIceberg</c> numbers them. Ids go on the nearest struct field
    /// (<paramref name="owner"/>), keyed by the path from its physical name (<paramref name="path"/>).
    /// </summary>
    private static DeltaType NestedIds(DeltaType type, Dictionary<string, int>? owner, string? path, ref int maxId)
    {
        switch (type)
        {
            case StructType s:
                var fields = new List<StructField>(s.Fields.Count);
                foreach (StructField field in s.Fields)
                {
                    IReadOnlyDictionary<string, int> had = IcebergCompat.NestedIds(field);
                    var ids = new Dictionary<string, int>(had, StringComparer.Ordinal);
                    var order = new List<string>(had.Keys);
                    DeltaType inner = NestedIds(field.Type, ids, field.PhysicalName, ref maxId);
                    order.AddRange(ids.Keys.Where(k => !had.ContainsKey(k)));
                    string text = JsonText.NumberObject([.. order.Select(k => new KeyValuePair<string, long>(k, ids[k]))]);
                    var metadata = new Dictionary<string, string>(field.Metadata) { [IcebergCompat.NestedIdsKey] = text };
                    fields.Add(new StructField
                    {
                        Name = field.Name, Type = inner, Nullable = field.Nullable, Metadata = metadata,
                        JsonMetadataKeys = new HashSet<string>(field.JsonMetadataKeys) { IcebergCompat.NestedIdsKey },
                    });
                }
                return new StructType(fields);
            case ArrayType a:
            {
                string element = path + ".element";
                Number(element, ref maxId);
                return new ArrayType(NestedIds(a.ElementType, owner, element, ref maxId), a.ContainsNull);
            }
            case MapType m:
            {
                string key = path + ".key", value = path + ".value";
                Number(key, ref maxId);
                DeltaType keyType = NestedIds(m.KeyType, owner, key, ref maxId);
                Number(value, ref maxId);
                return new MapType(keyType, NestedIds(m.ValueType, owner, value, ref maxId), m.ValueContainsNull);
            }
            default:
                return type;
        }

        void Number(string at, ref int max)
        {
            if (owner is not null && !owner.ContainsKey(at)) owner[at] = ++max;
        }
    }

    private static MetadataAction WithSchema(MetadataAction metadata, StructType schema, int? maxColumnId)
    {
        if (maxColumnId is int mapped && IcebergCompat.WritesIcebergFiles(metadata.Configuration))
        {
            // IcebergCompat 2 and 3: the list elements and map entries of new fields get their ids too.
            int max = Math.Max(mapped, MaxColumnId(metadata, StructType.Parse(metadata.SchemaString)));
            schema = (StructType)NestedIds(schema, null, null, ref max);
            maxColumnId = max;
        }
        var configuration = new Dictionary<string, string>(metadata.Configuration);
        if (maxColumnId is int id) configuration[MaxColumnIdKey] = id.ToString(CultureInfo.InvariantCulture);
        return metadata.With(schema.ToJson(), configuration: configuration);
    }
}
