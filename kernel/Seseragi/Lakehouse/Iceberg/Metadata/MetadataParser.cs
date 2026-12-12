using System.Globalization;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>
/// Reads table metadata JSON (the table spec's Appendix C) of format versions 1 to 3, with the v1 forms: a single
/// <c>schema</c> and <c>partition-spec</c> (fields without ids, numbered from 1000), snapshots listing their manifests
/// inline, no sequence numbers. A current snapshot id of -1 is none; <c>main</c> points at the current snapshot when
/// <c>refs</c> does not name it.
/// </summary>
internal static class MetadataParser
{
    private static readonly byte[][] TopNames = JsonFields.Names(
        "format-version", "table-uuid", "location", "last-sequence-number", "last-updated-ms", "last-column-id", "schema", "schemas",
        "current-schema-id", "partition-spec", "partition-specs", "default-spec-id", "last-partition-id", "properties", "current-snapshot-id",
        "snapshots", "snapshot-log", "metadata-log", "sort-orders", "default-sort-order-id", "refs", "next-row-id",
        "statistics", "partition-statistics");

    /// <summary>The metadata in <paramref name="json"/> (UTF-8).</summary>
    /// <exception cref="IcebergException">The text is not valid table metadata, or of a format version this kernel does not read.</exception>
    public static TableMetadata Parse(ReadOnlySpan<byte> json)
    {
        try
        {
            return Read(json);
        }
        catch (Exception e) when (e is FormatException or JsonSyntaxException)
        {
            throw new IcebergException($"The table metadata is not valid: {e.Message}", e);
        }
    }

    private static TableMetadata Read(ReadOnlySpan<byte> s)
    {
        JsonSlot root = JsonFields.Root(s);
        Span<JsonSlot> f = stackalloc JsonSlot[TopNames.Length];
        JsonFields.Collect(s, root, TopNames, f, "The table metadata");

        int version = JsonFields.Int32(s, f[0], "format-version") ?? throw Missing("format-version");
        if (version is < 1 or > TableMetadata.SupportedVersion)
            throw new IcebergException($"The table is of format version {version}; this kernel reads versions 1 to {TableMetadata.SupportedVersion}.");

        // Schemas: the list (v2+, or v1 by newer writers), else the single v1 schema.
        IcebergSchema[] schemas = f[7].HasValue
            ? Map(s, JsonFields.Items(s, f[7], "schemas"), static (src, x) => ParseSchema(src, x, 0))
            : f[6].HasValue ? [ParseSchema(s, f[6], 0)] : throw Missing("schemas");
        int currentSchema = JsonFields.Int32(s, f[8], "current-schema-id") ?? (f[7].HasValue ? throw Missing("current-schema-id") : schemas[0].SchemaId);

        // Partition specs: the list, else the v1 field list (spec 0).
        PartitionSpec[] specs = f[10].HasValue
            ? Map(s, JsonFields.Items(s, f[10], "partition-specs"), ParseSpec)
            : f[9].HasValue ? [new PartitionSpec(0, ParseSpecFields(s, f[9], "partition-spec"))] : [new PartitionSpec(0, [])];
        int defaultSpec = JsonFields.Int32(s, f[11], "default-spec-id") ?? specs[0].SpecId;

        long? current = JsonFields.Int64(s, f[14], "current-snapshot-id") is long c and not -1 ? c : null;
        Snapshot[] snapshots = f[15].HasValue ? Map(s, JsonFields.Items(s, f[15], "snapshots"), ParseSnapshot) : [];
        Dictionary<string, SnapshotRef> refs = new(StringComparer.Ordinal);
        if (f[20].HasValue)
        {
            foreach (var (name, value) in JsonFields.Members(s, f[20], "refs")) refs[name] = ParseRef(s, name, value);
        }
        if (current is long main && !refs.ContainsKey("main")) refs["main"] = new SnapshotRef("main", main, false, null, null, null);

        return new TableMetadata
        {
            FormatVersion = version,
            TableUuid = JsonFields.String(s, f[1], "table-uuid"),
            Location = JsonFields.String(s, f[2], "location") ?? throw Missing("location"),
            LastSequenceNumber = JsonFields.Int64(s, f[3], "last-sequence-number") ?? 0,
            LastUpdatedMs = JsonFields.Int64(s, f[4], "last-updated-ms") ?? throw Missing("last-updated-ms"),
            LastColumnId = JsonFields.Int32(s, f[5], "last-column-id") ?? throw Missing("last-column-id"),
            Schemas = schemas,
            CurrentSchemaId = currentSchema,
            Specs = specs,
            DefaultSpecId = defaultSpec,
            LastPartitionId = JsonFields.Int32(s, f[12], "last-partition-id") ?? specs.SelectMany(p => p.Fields).Select(p => p.FieldId).DefaultIfEmpty(PartitionSpec.NoFieldId).Max(),
            Properties = f[13].HasValue ? StringMap(s, f[13], "properties") : new Dictionary<string, string>(),
            CurrentSnapshotId = current,
            Snapshots = snapshots,
            SnapshotLog = f[16].HasValue ? Map(s, JsonFields.Items(s, f[16], "snapshot-log"), ParseSnapshotLog) : [],
            MetadataLog = f[17].HasValue ? Map(s, JsonFields.Items(s, f[17], "metadata-log"), ParseMetadataLog) : [],
            SortOrders = f[18].HasValue ? Map(s, JsonFields.Items(s, f[18], "sort-orders"), ParseSortOrder) : [],
            DefaultSortOrderId = JsonFields.Int32(s, f[19], "default-sort-order-id") ?? 0,
            Refs = refs,
            NextRowId = JsonFields.Int64(s, f[21], "next-row-id"),
            Statistics = [.. Statistics(s, f[22], "statistics", false), .. Statistics(s, f[23], "partition-statistics", true)],
        };
    }

    // ------------------------------------------------------------------ schemas and types

    private static readonly byte[][] SchemaNames = JsonFields.Names("schema-id", "identifier-field-ids", "type", "fields");

    /// <summary>A schema alone, as a metadata file or a data file's header (<c>iceberg.schema</c>) holds it.</summary>
    /// <exception cref="IcebergException">The text is not such a schema.</exception>
    public static IcebergSchema ParseSchema(ReadOnlySpan<byte> json)
    {
        try
        {
            return ParseSchema(json, JsonFields.Root(json), 0);
        }
        catch (Exception e) when (e is FormatException or JsonSyntaxException)
        {
            throw new IcebergException($"The schema is not valid: {e.Message}", e);
        }
    }

    private static IcebergSchema ParseSchema(ReadOnlySpan<byte> s, JsonSlot slot, int defaultId)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[SchemaNames.Length];
        JsonFields.Collect(s, slot, SchemaNames, f, "A schema");
        int id = JsonFields.Int32(s, f[0], "schema-id") ?? defaultId;
        int[] identifiers = f[1].HasValue ? Map(s, JsonFields.Items(s, f[1], "identifier-field-ids"), static (src, x) => JsonFields.Int32(src, x, "an identifier field id") ?? 0) : [];
        string where = $"schema {id}";
        if (JsonFields.String(s, f[2], "a schema's type") is { } type && type != "struct") throw new FormatException($"The type of {where} is '{type}', not 'struct'.");
        return new IcebergSchema(id, new IcebergStruct(ParseFields(s, f[3], where)), identifiers);
    }

    private static readonly byte[][] FieldNames = JsonFields.Names("id", "name", "required", "type", "doc", "initial-default", "write-default");

    private static IcebergField[] ParseFields(ReadOnlySpan<byte> s, JsonSlot fields, string where)
    {
        if (!fields.HasValue) throw new FormatException($"The struct of {where} has no fields.");
        JsonSlot[] items = JsonFields.Items(s, fields, $"The fields of {where}");
        var result = new IcebergField[items.Length];
        Span<JsonSlot> f = stackalloc JsonSlot[FieldNames.Length];
        for (int i = 0; i < items.Length; i++)
        {
            f.Clear();
            JsonFields.Collect(s, items[i], FieldNames, f, $"A field of {where}");
            string name = JsonFields.String(s, f[1], "a field's name") ?? throw new FormatException($"A field of {where} has no name.");
            string at = $"field '{name}' of {where}";
            int id = JsonFields.Int32(s, f[0], $"the id of {at}") ?? throw new FormatException($"The {at} has no id.");
            bool required = JsonFields.Boolean(f[2], $"'required' of {at}") ?? throw new FormatException($"The {at} does not say whether it is required.");
            if (!f[3].HasValue) throw new FormatException($"The {at} has no type.");
            result[i] = new IcebergField(id, name, required, ParseType(s, f[3], at), JsonFields.String(s, f[4], $"the doc of {at}"),
                Default(s, f[5]), Default(s, f[6]));
        }
        return result;

        static string? Default(ReadOnlySpan<byte> s, JsonSlot slot) => slot.HasValue ? Encoding.UTF8.GetString(JsonFields.Text(s, slot)) : null;
    }

    private static readonly byte[][] NestedNames = JsonFields.Names(
        "type", "fields", "element-id", "element-required", "element", "key-id", "key", "value-id", "value-required", "value");

    /// <summary>A type: a primitive's name, or a struct, list or map object.</summary>
    internal static IcebergType ParseType(ReadOnlySpan<byte> s, JsonSlot slot, string where)
    {
        if (slot.Type == JsonTokenType.String) return Primitive(JsonFields.String(s, slot, $"the type of {where}")!, where);
        Span<JsonSlot> f = stackalloc JsonSlot[NestedNames.Length];
        JsonFields.Collect(s, slot, NestedNames, f, $"The type of {where}");
        return JsonFields.String(s, f[0], $"the type of {where}") switch
        {
            "struct" => new IcebergStruct(ParseFields(s, f[1], $"the struct of {where}")),
            "list" => new IcebergList(
                JsonFields.Int32(s, f[2], $"the element id of {where}") ?? throw new FormatException($"The list of {where} has no element-id."),
                JsonFields.Boolean(f[3], $"element-required of {where}") ?? throw new FormatException($"The list of {where} has no element-required."),
                f[4].HasValue ? ParseType(s, f[4], $"the element of {where}") : throw new FormatException($"The list of {where} has no element type.")),
            "map" => new IcebergMap(
                JsonFields.Int32(s, f[5], $"the key id of {where}") ?? throw new FormatException($"The map of {where} has no key-id."),
                f[6].HasValue ? ParseType(s, f[6], $"the key of {where}") : throw new FormatException($"The map of {where} has no key type."),
                JsonFields.Int32(s, f[7], $"the value id of {where}") ?? throw new FormatException($"The map of {where} has no value-id."),
                JsonFields.Boolean(f[8], $"value-required of {where}") ?? throw new FormatException($"The map of {where} has no value-required."),
                f[9].HasValue ? ParseType(s, f[9], $"the value of {where}") : throw new FormatException($"The map of {where} has no value type.")),
            var other => throw new FormatException($"The type of {where} is '{other}', which is no Iceberg type."),
        };
    }

    /// <summary>A primitive type by its name in the schema JSON; whitespace around parameters is allowed.</summary>
    internal static IcebergPrimitive Primitive(string text, string where)
    {
        string t = text.Trim();
        IcebergPrimitive? plain = t switch
        {
            "boolean" => IcebergPrimitive.Boolean,
            "int" => IcebergPrimitive.Int,
            "long" => IcebergPrimitive.Long,
            "float" => IcebergPrimitive.Float,
            "double" => IcebergPrimitive.Double,
            "date" => IcebergPrimitive.Date,
            "time" => IcebergPrimitive.Time,
            "timestamp" => IcebergPrimitive.Timestamp,
            "timestamptz" => IcebergPrimitive.TimestampTz,
            "timestamp_ns" => IcebergPrimitive.TimestampNs,
            "timestamptz_ns" => IcebergPrimitive.TimestampTzNs,
            "string" => IcebergPrimitive.String,
            "uuid" => IcebergPrimitive.Uuid,
            "binary" => IcebergPrimitive.Binary,
            "variant" => IcebergPrimitive.Variant,
            "unknown" => IcebergPrimitive.UnknownType,
            "geometry" => new IcebergPrimitive(PrimitiveKind.Geometry),
            "geography" => new IcebergPrimitive(PrimitiveKind.Geography),
            _ => null,
        };
        if (plain is not null) return plain;
        if (Arguments(t, "decimal", '(', ')') is [var p, var sc] && int.TryParse(p, NumberStyles.None, CultureInfo.InvariantCulture, out int precision)
            && int.TryParse(sc, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int scale))
            return new IcebergPrimitive(PrimitiveKind.Decimal, Precision: precision, Scale: scale);
        if (Arguments(t, "fixed", '[', ']') is [var l] && int.TryParse(l, NumberStyles.None, CultureInfo.InvariantCulture, out int length))
            return new IcebergPrimitive(PrimitiveKind.Fixed, Length: length);
        if (Arguments(t, "geometry", '(', ')') is [var crs]) return new IcebergPrimitive(PrimitiveKind.Geometry, Crs: crs);
        if (Arguments(t, "geography", '(', ')') is [var gcrs, .. var rest] && rest.Length <= 1)
            return new IcebergPrimitive(PrimitiveKind.Geography, Crs: gcrs, Algorithm: rest.Length == 1 ? rest[0] : null);
        throw new FormatException($"The type of {where} is '{text}', which is no Iceberg type.");
    }

    /// <summary>The comma-separated arguments of <c>name(a, b)</c> (trimmed); null when the text is not of that form.</summary>
    private static string[]? Arguments(string text, string name, char open, char close)
    {
        if (!text.StartsWith(name, StringComparison.Ordinal)) return null;
        ReadOnlySpan<char> rest = text.AsSpan(name.Length).TrimStart();
        if (rest.Length < 2 || rest[0] != open || rest[^1] != close) return null;
        string[] parts = rest[1..^1].ToString().Split(',');
        for (int i = 0; i < parts.Length; i++) parts[i] = parts[i].Trim();
        return parts.Any(p => p.Length == 0) ? null : parts;
    }

    // ------------------------------------------------------------------ partition specs and sort orders

    private static readonly byte[][] SpecNames = JsonFields.Names("spec-id", "fields");

    private static PartitionSpec ParseSpec(ReadOnlySpan<byte> s, JsonSlot slot)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[SpecNames.Length];
        JsonFields.Collect(s, slot, SpecNames, f, "A partition spec");
        int id = JsonFields.Int32(s, f[0], "spec-id") ?? throw new FormatException("A partition spec has no spec-id.");
        return new PartitionSpec(id, f[1].HasValue ? ParseSpecFields(s, f[1], $"partition spec {id}") : []);
    }

    private static readonly byte[][] PartitionFieldNames = JsonFields.Names("source-id", "source-ids", "field-id", "name", "transform");

    private static PartitionField[] ParseSpecFields(ReadOnlySpan<byte> s, JsonSlot list, string where)
    {
        JsonSlot[] items = JsonFields.Items(s, list, $"The fields of {where}");
        var fields = new PartitionField[items.Length];
        Span<JsonSlot> f = stackalloc JsonSlot[PartitionFieldNames.Length];
        for (int i = 0; i < items.Length; i++)
        {
            f.Clear();
            JsonFields.Collect(s, items[i], PartitionFieldNames, f, $"A field of {where}");
            string name = JsonFields.String(s, f[3], "a partition field's name") ?? throw new FormatException($"A field of {where} has no name.");
            string at = $"partition field '{name}' of {where}";
            fields[i] = new PartitionField(SourceIds(s, f[0], f[1], at),
                JsonFields.Int32(s, f[2], $"the field-id of {at}") ?? PartitionSpec.FirstFieldId + i, // v1: numbered from 1000
                name, ParseTransform(JsonFields.String(s, f[4], $"the transform of {at}") ?? throw new FormatException($"The {at} has no transform.")));
        }
        return fields;
    }

    private static int[] SourceIds(ReadOnlySpan<byte> s, JsonSlot single, JsonSlot many, string at) =>
        many.HasValue ? Map(s, JsonFields.Items(s, many, $"source-ids of {at}"), static (src, x) => JsonFields.Int32(src, x, "a source id") ?? 0)
        : JsonFields.Int32(s, single, $"source-id of {at}") is int id ? [id]
        : throw new FormatException($"The {at} has no source-id.");

    /// <summary>A transform from its text; one this kernel does not know is <see cref="TransformKind.Unknown"/>.</summary>
    internal static Transform ParseTransform(string text)
    {
        string t = text.Trim();
        return t switch
        {
            "identity" => new(TransformKind.Identity, 0, t),
            "year" => new(TransformKind.Year, 0, t),
            "month" => new(TransformKind.Month, 0, t),
            "day" => new(TransformKind.Day, 0, t),
            "hour" => new(TransformKind.Hour, 0, t),
            "void" => new(TransformKind.Void, 0, t),
            _ when Arguments(t, "bucket", '[', ']') is [var n] && int.TryParse(n, NumberStyles.None, CultureInfo.InvariantCulture, out int buckets) && buckets > 0 =>
                new(TransformKind.Bucket, buckets, t),
            _ when Arguments(t, "truncate", '[', ']') is [var w] && int.TryParse(w, NumberStyles.None, CultureInfo.InvariantCulture, out int width) && width > 0 =>
                new(TransformKind.Truncate, width, t),
            _ => new(TransformKind.Unknown, 0, t),
        };
    }

    private static readonly byte[][] SortOrderNames = JsonFields.Names("order-id", "fields");
    private static readonly byte[][] SortFieldNames = JsonFields.Names("transform", "source-id", "source-ids", "direction", "null-order");

    private static SortOrder ParseSortOrder(ReadOnlySpan<byte> s, JsonSlot slot)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[SortOrderNames.Length];
        JsonFields.Collect(s, slot, SortOrderNames, f, "A sort order");
        int id = JsonFields.Int32(s, f[0], "order-id") ?? throw new FormatException("A sort order has no order-id.");
        if (!f[1].HasValue) return new SortOrder(id, []);
        JsonSlot[] items = JsonFields.Items(s, f[1], $"The fields of sort order {id}");
        var fields = new SortField[items.Length];
        Span<JsonSlot> g = stackalloc JsonSlot[SortFieldNames.Length];
        for (int i = 0; i < items.Length; i++)
        {
            g.Clear();
            string at = $"field {i} of sort order {id}";
            JsonFields.Collect(s, items[i], SortFieldNames, g, $"The {at}");
            fields[i] = new SortField(SourceIds(s, g[1], g[2], at), ParseTransform(JsonFields.String(s, g[0], $"the transform of {at}") ?? "identity"),
                JsonFields.String(s, g[3], $"the direction of {at}") == "desc", JsonFields.String(s, g[4], $"the null order of {at}") == "nulls-first");
        }
        return new SortOrder(id, fields);
    }

    // ------------------------------------------------------------------ snapshots, refs, logs

    private static readonly byte[][] SnapshotNames = JsonFields.Names(
        "snapshot-id", "parent-snapshot-id", "sequence-number", "timestamp-ms", "manifest-list", "manifests", "summary", "schema-id",
        "first-row-id", "added-rows");

    private static Snapshot ParseSnapshot(ReadOnlySpan<byte> s, JsonSlot slot)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[SnapshotNames.Length];
        JsonFields.Collect(s, slot, SnapshotNames, f, "A snapshot");
        long id = JsonFields.Int64(s, f[0], "snapshot-id") ?? throw new FormatException("A snapshot has no snapshot-id.");
        string at = $"snapshot {id}";
        string? list = JsonFields.String(s, f[4], $"the manifest list of {at}");
        string[]? manifests = f[5].HasValue ? Map(s, JsonFields.Items(s, f[5], $"the manifests of {at}"), static (src, x) => JsonFields.String(src, x, "a manifest") ?? "") : null;
        if (list is null && manifests is null) throw new FormatException($"The {at} has neither a manifest list nor manifests.");
        return new Snapshot(id,
            JsonFields.Int64(s, f[1], $"the parent of {at}"),
            JsonFields.Int64(s, f[2], $"the sequence number of {at}") ?? 0,
            JsonFields.Int64(s, f[3], $"the timestamp of {at}") ?? throw new FormatException($"The {at} has no timestamp-ms."),
            list, manifests,
            f[6].HasValue ? StringMap(s, f[6], $"the summary of {at}") : new Dictionary<string, string>(),
            JsonFields.Int32(s, f[7], $"the schema id of {at}"),
            JsonFields.Int64(s, f[8], $"the first row id of {at}"),
            JsonFields.Int64(s, f[9], $"the added rows of {at}"));
    }

    private static readonly byte[][] RefNames = JsonFields.Names("snapshot-id", "type", "min-snapshots-to-keep", "max-snapshot-age-ms", "max-ref-age-ms");

    private static SnapshotRef ParseRef(ReadOnlySpan<byte> s, string name, JsonSlot slot)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[RefNames.Length];
        string at = $"reference '{name}'";
        JsonFields.Collect(s, slot, RefNames, f, $"The {at}");
        string type = JsonFields.String(s, f[1], $"the type of {at}") ?? throw new FormatException($"The {at} has no type.");
        if (type is not ("branch" or "tag")) throw new FormatException($"The {at} is a '{type}', not a branch or a tag.");
        return new SnapshotRef(name, JsonFields.Int64(s, f[0], $"the snapshot of {at}") ?? throw new FormatException($"The {at} has no snapshot-id."),
            type == "tag", JsonFields.Int32(s, f[2], "min-snapshots-to-keep"), JsonFields.Int64(s, f[3], "max-snapshot-age-ms"),
            JsonFields.Int64(s, f[4], "max-ref-age-ms"));
    }

    private static readonly byte[][] StatisticsNames = JsonFields.Names("snapshot-id", "statistics-path");

    /// <summary>The statistics files of a member (<c>statistics</c> or <c>partition-statistics</c>): what names them.</summary>
    private static StatisticsFile[] Statistics(ReadOnlySpan<byte> s, JsonSlot slot, string member, bool partition)
    {
        if (!slot.HasValue) return [];
        JsonSlot[] items = JsonFields.Items(s, slot, member);
        var files = new StatisticsFile[items.Length];
        Span<JsonSlot> f = stackalloc JsonSlot[StatisticsNames.Length];
        for (int i = 0; i < items.Length; i++)
        {
            f.Clear();
            JsonFields.Collect(s, items[i], StatisticsNames, f, $"An entry of {member}");
            files[i] = new StatisticsFile(
                JsonFields.Int64(s, f[0], "a statistics snapshot id") ?? throw new FormatException($"An entry of {member} has no snapshot-id."),
                JsonFields.String(s, f[1], "a statistics path") ?? throw new FormatException($"An entry of {member} has no statistics-path."),
                partition);
        }
        return files;
    }

    private static readonly byte[][] LogNames = JsonFields.Names("timestamp-ms", "snapshot-id", "metadata-file");

    private static SnapshotLogEntry ParseSnapshotLog(ReadOnlySpan<byte> s, JsonSlot slot)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[LogNames.Length];
        JsonFields.Collect(s, slot, LogNames, f, "An entry of the snapshot log");
        return new SnapshotLogEntry(JsonFields.Int64(s, f[0], "a snapshot log timestamp") ?? throw new FormatException("An entry of the snapshot log has no timestamp-ms."),
            JsonFields.Int64(s, f[1], "a snapshot log snapshot id") ?? throw new FormatException("An entry of the snapshot log has no snapshot-id."));
    }

    private static MetadataLogEntry ParseMetadataLog(ReadOnlySpan<byte> s, JsonSlot slot)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[LogNames.Length];
        JsonFields.Collect(s, slot, LogNames, f, "An entry of the metadata log");
        return new MetadataLogEntry(JsonFields.Int64(s, f[0], "a metadata log timestamp") ?? 0,
            JsonFields.String(s, f[2], "a metadata log file") ?? throw new FormatException("An entry of the metadata log has no metadata-file."));
    }

    /// <summary>A string-to-string map (properties, a summary); a value that is not a string is kept as its JSON text.</summary>
    private static Dictionary<string, string> StringMap(ReadOnlySpan<byte> s, JsonSlot slot, string what)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, value) in JsonFields.Members(s, slot, what))
            map[name] = value.Type == JsonTokenType.String ? JsonFields.String(s, value, what)! : Encoding.UTF8.GetString(JsonFields.Text(s, value));
        return map;
    }

    private static FormatException Missing(string field) => new($"The table metadata has no '{field}'.");

    /// <summary>Reads a value out of a slot of the text.</summary>
    private delegate T SlotReader<out T>(ReadOnlySpan<byte> source, JsonSlot slot);

    /// <summary>Each slot of <paramref name="items"/> read by <paramref name="read"/>.</summary>
    private static T[] Map<T>(ReadOnlySpan<byte> source, JsonSlot[] items, SlotReader<T> read)
    {
        var result = new T[items.Length];
        for (int i = 0; i < items.Length; i++) result[i] = read(source, items[i]);
        return result;
    }
}
