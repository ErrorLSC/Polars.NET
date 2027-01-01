using System.Text.Encodings.Web;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A new table, as its first metadata file holds it (format version 2 or 3, no snapshot).</summary>
/// <param name="TableUuid">Its uuid.</param>
/// <param name="Location">Its location, as readers resolve the files under it.</param>
/// <param name="Schema">Its schema (id 0).</param>
/// <param name="LastColumnId">The highest field id it assigned.</param>
/// <param name="Spec">Its partition spec (id 0).</param>
/// <param name="SortOrder">Its sort order (id 0: unsorted, else 1; the table lists this order only, as Java's library makes a table).</param>
/// <param name="Properties">Its properties.</param>
/// <param name="CreatedMs">When it is created (milliseconds since the epoch).</param>
/// <param name="FormatVersion">Its format version: 2, or 3 (row lineage).</param>
internal sealed record NewTableMetadata(
    string TableUuid, string Location, IcebergSchema Schema, int LastColumnId, PartitionSpec Spec, SortOrder SortOrder,
    IReadOnlyDictionary<string, string> Properties, long CreatedMs, int FormatVersion = MetadataJson.FormatVersion);

/// <summary>A commit to a table's metadata file: the change, and the metadata file it is made on.</summary>
/// <param name="Change">The change.</param>
/// <param name="PreviousMetadataFile">The metadata file committed on (its full location), for the metadata log; null for
/// the first metadata file of a table made by its first commit (it has none before it).</param>
/// <param name="PreviousLastUpdatedMs">That file's <c>last-updated-ms</c>.</param>
/// <param name="UpdatedMs">When the change is made (a change that adds a snapshot is made when the snapshot is).</param>
internal sealed record MetadataCommit(TableChange Change, string? PreviousMetadataFile, long PreviousLastUpdatedMs, long UpdatedMs)
{
    /// <summary>A commit that adds <paramref name="snapshot"/> (made on <paramref name="on"/>) and makes it <c>main</c>'s.</summary>
    public static MetadataCommit Of(Snapshot snapshot, TableMetadata on, string? previousMetadataFile, long previousLastUpdatedMs) =>
        new(TableChange.Snapshot(snapshot, on), previousMetadataFile, previousLastUpdatedMs, snapshot.TimestampMs);
}

/// <summary>
/// Writes table metadata JSON (format version 2 or 3), as Iceberg's Java library lays it out. A commit rewrites only the
/// members it changes (the sequence number, the time, the current snapshot, the refs, the snapshots, the logs, the
/// statistics of removed snapshots, the schemas, partition specs and properties it changes) and copies every other member as the file it commits on has it, those this kernel
/// does not model too (encryption keys, members of later versions of the spec): no table state is lost by a writer
/// that does not know it.
/// </summary>
internal static class MetadataJson
{
    /// <summary>The format version this kernel creates tables of by default (3 when asked for).</summary>
    public const int FormatVersion = 2;

    /// <summary>The latest format version this kernel writes.</summary>
    public const int LatestVersion = 3;

    /// <summary>The previous metadata files a table's log keeps (<c>write.metadata.previous-versions-max</c>; 100 when its properties do not say).</summary>
    /// <exception cref="IcebergException">The property is not a whole number.</exception>
    public static int PreviousVersionsMax(IReadOnlyDictionary<string, string> properties) =>
        TableProperties.Int(properties, "write.metadata.previous-versions-max") ?? 100;

    /// <summary>Text as it is (UTF-8, not escaped to <c>\uXXXX</c>), as Java writes it: every JSON this kernel writes for a table.</summary>
    internal static readonly JsonWriterOptions Options = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    /// <summary>A schema's JSON as Java's <c>SchemaParser</c> writes it (<see cref="Options"/>): a file header's <c>iceberg.schema</c>.</summary>
    public static byte[] SchemaJson(IcebergSchema schema)
    {
        using var json = new NativeBufferWriter(1024);
        using (var w = new Utf8JsonWriter(json, Options)) WriteSchema(w, schema);
        return json.WrittenSpan.ToArray();
    }

    /// <summary>The first metadata file of a new table.</summary>
    public static NativeBufferWriter Create(NewTableMetadata table) => Document(w =>
    {
        if (table.FormatVersion is not (2 or 3)) throw new ArgumentException($"Tables are made in format version 2 or 3, not {table.FormatVersion}.", nameof(table));
        w.WriteStartObject();
        w.WriteNumber("format-version", table.FormatVersion);
        w.WriteString("table-uuid", table.TableUuid);
        w.WriteString("location", table.Location);
        w.WriteNumber("last-sequence-number", 0);
        w.WriteNumber("last-updated-ms", table.CreatedMs);
        w.WriteNumber("last-column-id", table.LastColumnId);
        w.WriteNumber("current-schema-id", table.Schema.SchemaId);
        w.WriteStartArray("schemas");
        WriteSchema(w, table.Schema);
        w.WriteEndArray();
        w.WriteNumber("default-spec-id", table.Spec.SpecId);
        w.WriteStartArray("partition-specs");
        WriteSpec(w, table.Spec);
        w.WriteEndArray();
        // Unpartitioned, the last partition id is 999: the first field of a later spec is 1000.
        w.WriteNumber("last-partition-id", table.Spec.Fields.Count == 0 ? PartitionSpec.NoFieldId : table.Spec.Fields.Max(static f => f.FieldId));
        w.WriteNumber("default-sort-order-id", table.SortOrder.OrderId);
        w.WriteStartArray("sort-orders");
        WriteSortOrder(w, table.SortOrder);
        w.WriteEndArray();
        w.WriteStartObject("properties");
        foreach (var (key, value) in table.Properties) w.WriteString(key, value);
        w.WriteEndObject();
        // As Java writes a new table: -1 in version 2; null in version 3, followed by its next row id.
        if (table.FormatVersion >= 3)
        {
            w.WriteNull("current-snapshot-id");
            w.WriteNumber("next-row-id", 0);
        }
        else
        {
            w.WriteNumber("current-snapshot-id", -1);
        }
        w.WriteStartObject("refs");
        w.WriteEndObject();
        foreach (string empty in (string[])["snapshots", "statistics", "partition-statistics", "snapshot-log", "metadata-log"])
        {
            w.WriteStartArray(empty);
            w.WriteEndArray();
        }
        w.WriteEndObject();
    });

    /// <summary>
    /// The metadata after <paramref name="commit"/>: <paramref name="original"/> (the file committed on) with the
    /// snapshots and refs changed (<c>main</c> set: the current snapshot, and an entry of the snapshot log at the commit's
    /// time, as Java's library logs every change of <c>main</c>), the logs changed with them (the metadata log extended and cut to
    /// <paramref name="previousVersionsMax"/> entries, the oldest left out), every other member as it was.
    /// </summary>
    /// <exception cref="IcebergException">The original is not a JSON object.</exception>
    public static NativeBufferWriter Commit(ReadOnlySpan<byte> original, MetadataCommit commit, int previousVersionsMax)
    {
        Snapshot? added = commit.Change.Added;
        HashSet<long> removed = [.. commit.Change.RemovedSnapshots];
        IReadOnlyList<TableUpdate> updates = commit.Change.Updates;
        // Schemas, specs and properties: those added, the current ones as the change leaves them (-1: the one it added).
        List<TableUpdate.AddSchema> addedSchemas = [.. updates.OfType<TableUpdate.AddSchema>()];
        List<PartitionSpec> addedSpecs = [.. updates.OfType<TableUpdate.AddSpec>().Select(static a => a.Spec)];
        int? currentSchema = updates.OfType<TableUpdate.SetCurrentSchema>().LastOrDefault() is { } setSchema
            ? setSchema.SchemaId == TableUpdate.LastAdded ? addedSchemas[^1].Schema.SchemaId : setSchema.SchemaId
            : null;
        int? defaultSpec = updates.OfType<TableUpdate.SetDefaultSpec>().LastOrDefault() is { } setSpec
            ? setSpec.SpecId == TableUpdate.LastAdded ? addedSpecs[^1].SpecId : setSpec.SpecId
            : null;
        List<SortOrder> addedOrders = [.. updates.OfType<TableUpdate.AddSortOrder>().Select(static a => a.Order)];
        int? defaultOrder = updates.OfType<TableUpdate.SetDefaultSortOrder>().LastOrDefault() is { } setOrder
            ? setOrder.OrderId == TableUpdate.LastAdded ? addedOrders[^1].OrderId : setOrder.OrderId
            : null;
        // Each property the change sets (its value) or removes (null), in the order the change names them.
        Dictionary<string, string?> properties = new(StringComparer.Ordinal);
        foreach (TableUpdate update in updates)
        {
            if (update is TableUpdate.SetProperties set)
                foreach (var (key, value) in set.Updates) properties[key] = value;
            else if (update is TableUpdate.RemoveProperties unset)
                foreach (string key in unset.Removals) properties[key] = null;
        }
        // A format version raised (never lowered), and the row ids the snapshot added assigned (v3).
        int? upgrade = updates.OfType<TableUpdate.UpgradeFormatVersion>().Select(static u => (int?)u.FormatVersion).Max();
        long? raiseRowId = updates.OfType<TableUpdate.RaiseNextRowId>().Select(static u => (long?)u.NextRowId).Max();
        long? setSequence = updates.OfType<TableUpdate.SetLastSequenceNumber>().Select(static u => (long?)u.SequenceNumber).Max();
        bool lineage = upgrade >= 3 || added?.AddedRows is not null || raiseRowId is not null;
        bool sequence = added is not null || setSequence is not null;
        IReadOnlyList<(string Name, SnapshotRef? Ref)> refChanges = commit.Change.RefChanges;
        SnapshotRef? main = null;
        foreach (var (refName, r) in refChanges)
        {
            if (refName != "main") continue;
            main = r ?? throw new ArgumentException("The main branch is never removed.", nameof(commit));
            if (main.IsTag) throw new ArgumentException("The main branch is never a tag.", nameof(commit));
        }
        (string Name, JsonSlot Value)[] members;
        try
        {
            members = JsonFields.Members(original, JsonFields.Root(original), "The table metadata");
        }
        catch (Exception e) when (e is FormatException or JsonSyntaxException)
        {
            throw new IcebergException($"The table metadata is not valid: {e.Message}", e);
        }

        // main as a writer that left refs out (or main out of them) implies it: its current snapshot, kept when other refs change.
        long? currentMain = null;
        foreach (var (name, value) in members)
        {
            if (name == "current-snapshot-id" && JsonFields.Int64(original, value, name) is long id and not -1) currentMain = id;
        }
        var buffer = new NativeBufferWriter(original.Length + 4096);
        try
        {
            using var w = new Utf8JsonWriter(buffer, Options);
            w.WriteStartObject();
            HashSet<string> written = new(StringComparer.Ordinal);
            foreach (var (name, value) in members)
            {
                written.Add(name);
                if (!Changed(w, name, value, original)) Raw(w, name, original, value);
            }
            // Members the original lacks (writers of older versions of the spec leave some out): a snapshot added needs them.
            string[] orders = addedOrders.Count > 0 ? ["sort-orders", "default-sort-order-id"] : defaultOrder is not null ? ["default-sort-order-id"] : [];
            string[] needed =
            [
                .. sequence ? (string[])["last-sequence-number"] : [], "last-updated-ms", .. main is null ? (string[])[] : ["current-snapshot-id"],
                .. lineage ? (string[])["next-row-id"] : [],
                .. refChanges.Count == 0 ? (string[])[] : ["refs"], .. added is null ? (string[])[] : ["snapshots"],
                .. main is null ? (string[])[] : ["snapshot-log"], "metadata-log", .. properties.Count > 0 ? (string[])["properties"] : [], .. orders,
            ];
            foreach (string name in needed)
            {
                if (!written.Contains(name)) Changed(w, name, default, original);
            }
            w.WriteEndObject();
        }
        catch
        {
            buffer.Dispose();
            throw;
        }
        return buffer;

        // Writes a member the commit changes; false for one it leaves as it is.
        bool Changed(Utf8JsonWriter w, string name, JsonSlot value, ReadOnlySpan<byte> source)
        {
            switch (name)
            {
                case "format-version" when upgrade is int version:
                    int was = JsonFields.Int32(source, value, name) ?? 1;
                    if (version < was) throw new ArgumentException($"A table's format version is never lowered ({was} to {version}).", nameof(commit));
                    w.WriteNumber(name, version);
                    return true;
                case "next-row-id" when lineage:
                    // Kept when there (an upgrade of a table that has it changes nothing), 0 when the upgrade starts it;
                    // the row ids a snapshot added assigned after it, raised to what the change asks for.
                    long next = (value.HasValue ? JsonFields.Int64(source, value, name) ?? 0 : 0) + (added?.AddedRows ?? 0);
                    w.WriteNumber(name, Math.Max(next, raiseRowId ?? next));
                    return true;
                case "last-sequence-number" when sequence:
                    long last = value.HasValue ? JsonFields.Int64(source, value, name) ?? 0 : 0;
                    long set = Math.Max(added?.SequenceNumber ?? last, setSequence ?? last);
                    if (set < last) throw new ArgumentException($"A table's last sequence number is never lowered ({last} to {set}).", nameof(commit));
                    w.WriteNumber(name, set);
                    return true;
                case "last-updated-ms":
                    w.WriteNumber(name, commit.UpdatedMs);
                    return true;
                case "last-column-id" when addedSchemas.Count > 0:
                    w.WriteNumber(name, Math.Max(JsonFields.Int32(source, value, name) ?? 0, addedSchemas.Max(static a => a.LastColumnId)));
                    return true;
                case "schemas" when addedSchemas.Count > 0:
                    w.WriteStartArray(name);
                    foreach (JsonSlot item in JsonFields.Items(source, value, name)) w.WriteRawValue(JsonFields.Text(source, item), skipInputValidation: true);
                    foreach (TableUpdate.AddSchema a in addedSchemas) WriteSchema(w, a.Schema);
                    w.WriteEndArray();
                    return true;
                case "current-schema-id" when currentSchema is not null:
                    w.WriteNumber(name, currentSchema.Value);
                    return true;
                case "partition-specs" when addedSpecs.Count > 0:
                    w.WriteStartArray(name);
                    foreach (JsonSlot item in JsonFields.Items(source, value, name)) w.WriteRawValue(JsonFields.Text(source, item), skipInputValidation: true);
                    foreach (PartitionSpec spec in addedSpecs) WriteSpec(w, spec);
                    w.WriteEndArray();
                    return true;
                case "last-partition-id" when addedSpecs.Any(static a => a.Fields.Count > 0):
                    w.WriteNumber(name, Math.Max(JsonFields.Int32(source, value, name) ?? PartitionSpec.NoFieldId, addedSpecs.SelectMany(static a => a.Fields).Max(static f => f.FieldId)));
                    return true;
                case "default-spec-id" when defaultSpec is not null:
                    w.WriteNumber(name, defaultSpec.Value);
                    return true;
                case "sort-orders" when addedOrders.Count > 0:
                    w.WriteStartArray(name);
                    if (value.HasValue)
                        foreach (JsonSlot item in JsonFields.Items(source, value, name)) w.WriteRawValue(JsonFields.Text(source, item), skipInputValidation: true);
                    foreach (SortOrder order in addedOrders) WriteSortOrder(w, order);
                    w.WriteEndArray();
                    return true;
                case "default-sort-order-id" when defaultOrder is not null:
                    w.WriteNumber(name, defaultOrder.Value);
                    return true;
                case "properties" when properties.Count > 0:
                    w.WriteStartObject(name);
                    HashSet<string> had = new(StringComparer.Ordinal);
                    if (value.HasValue)
                    {
                        foreach (var (key, v) in JsonFields.Members(source, value, name))
                        {
                            had.Add(key);
                            if (!properties.TryGetValue(key, out string? changed)) Raw(w, key, source, v);
                            else if (changed is not null) w.WriteString(key, changed);
                        }
                    }
                    foreach (var (key, changed) in properties)
                    {
                        if (!had.Contains(key) && changed is not null) w.WriteString(key, changed);
                    }
                    w.WriteEndObject();
                    return true;
                case "current-snapshot-id" when main is not null:
                    w.WriteNumber(name, main.SnapshotId);
                    return true;
                case "refs" when refChanges.Count > 0:
                    WriteRefs(w, source, value, refChanges, currentMain);
                    return true;
                case "snapshots" when added is not null || removed.Count > 0:
                    w.WriteStartArray(name);
                    CopyItems(w, source, value, removed, name);
                    if (added is not null) WriteSnapshot(w, added);
                    w.WriteEndArray();
                    return true;
                case "snapshot-log" when main is not null || removed.Count > 0:
                    w.WriteStartArray(name);
                    // Java's rule: an entry of a removed snapshot drops it and every entry before it.
                    JsonSlot[] log = value.HasValue ? JsonFields.Items(source, value, name) : [];
                    int from = 0;
                    for (int i = 0; i < log.Length; i++)
                    {
                        if (SnapshotIdOf(source, log[i], name) is long id && removed.Contains(id)) from = i + 1;
                    }
                    foreach (JsonSlot item in log.AsSpan(from)) w.WriteRawValue(JsonFields.Text(source, item), skipInputValidation: true);
                    if (main is not null)
                    {
                        w.WriteStartObject();
                        w.WriteNumber("timestamp-ms", commit.UpdatedMs);
                        w.WriteNumber("snapshot-id", main.SnapshotId);
                        w.WriteEndObject();
                    }
                    w.WriteEndArray();
                    return true;
                case "statistics" or "partition-statistics" when removed.Count > 0:
                    w.WriteStartArray(name);
                    CopyItems(w, source, value, removed, name);
                    w.WriteEndArray();
                    return true;
                case "metadata-log":
                    w.WriteStartArray(name);
                    JsonSlot[] kept = value.HasValue ? JsonFields.Items(source, value, "metadata-log") : [];
                    // The new entry and the newest of the old ones, at most the most the table keeps (no entry for a table's
                    // first metadata file).
                    int keep = Math.Max(1, previousVersionsMax), extra = commit.PreviousMetadataFile is null ? 0 : 1;
                    foreach (JsonSlot item in kept.AsSpan(Math.Max(0, kept.Length + extra - keep))) w.WriteRawValue(JsonFields.Text(source, item), skipInputValidation: true);
                    if (commit.PreviousMetadataFile is not null)
                    {
                        w.WriteStartObject();
                        w.WriteNumber("timestamp-ms", commit.PreviousLastUpdatedMs);
                        w.WriteString("metadata-file", commit.PreviousMetadataFile);
                        w.WriteEndObject();
                    }
                    w.WriteEndArray();
                    return true;
                default:
                    return false;
            }
        }
    }

    /// <summary>
    /// The metadata files a commit's metadata log no longer names: the file committed on and the old log's entries, but
    /// the newest <paramref name="previousVersionsMax"/> of them (as <see cref="Commit"/> cuts the log).
    /// </summary>
    public static IEnumerable<string> LeftOutOfLog(TableMetadata committedOn, string previousMetadataFile, int previousVersionsMax)
    {
        List<string> log = [.. committedOn.MetadataLog.Select(static e => e.MetadataFile), previousMetadataFile];
        return log.Take(Math.Max(0, log.Count - Math.Max(1, previousVersionsMax)));
    }

    // ------------------------------------------------------------------ parts

    /// <summary>A schema (<c>{"type": "struct", "schema-id", "identifier-field-ids"?, "fields"}</c>).</summary>
    public static void WriteSchema(Utf8JsonWriter w, IcebergSchema schema)
    {
        w.WriteStartObject();
        w.WriteString("type", "struct");
        w.WriteNumber("schema-id", schema.SchemaId);
        if (schema.IdentifierFieldIds.Count > 0)
        {
            w.WriteStartArray("identifier-field-ids");
            foreach (int id in schema.IdentifierFieldIds) w.WriteNumberValue(id);
            w.WriteEndArray();
        }
        WriteFields(w, schema.Fields);
        w.WriteEndObject();
    }

    private static void WriteFields(Utf8JsonWriter w, IReadOnlyList<IcebergField> fields)
    {
        w.WriteStartArray("fields");
        foreach (IcebergField f in fields)
        {
            w.WriteStartObject();
            w.WriteNumber("id", f.Id);
            w.WriteString("name", f.Name);
            w.WriteBoolean("required", f.Required);
            w.WritePropertyName("type");
            WriteType(w, f.Type);
            if (f.Doc is not null) w.WriteString("doc", f.Doc);
            if (f.InitialDefault is not null)
            {
                w.WritePropertyName("initial-default");
                w.WriteRawValue(f.InitialDefault);
            }
            if (f.WriteDefault is not null)
            {
                w.WritePropertyName("write-default");
                w.WriteRawValue(f.WriteDefault);
            }
            w.WriteEndObject();
        }
        w.WriteEndArray();
    }

    /// <summary>A type: a primitive's name, or a struct, list or map object.</summary>
    public static void WriteType(Utf8JsonWriter w, IcebergType type)
    {
        switch (type)
        {
            case IcebergPrimitive p:
                w.WriteStringValue(p.ToString());
                break;
            case IcebergStruct s:
                w.WriteStartObject();
                w.WriteString("type", "struct");
                WriteFields(w, s.Fields);
                w.WriteEndObject();
                break;
            case IcebergList l:
                w.WriteStartObject();
                w.WriteString("type", "list");
                w.WriteNumber("element-id", l.ElementId);
                w.WritePropertyName("element");
                WriteType(w, l.Element);
                w.WriteBoolean("element-required", l.ElementRequired);
                w.WriteEndObject();
                break;
            case IcebergMap m:
                w.WriteStartObject();
                w.WriteString("type", "map");
                w.WriteNumber("key-id", m.KeyId);
                w.WritePropertyName("key");
                WriteType(w, m.Key);
                w.WriteNumber("value-id", m.ValueId);
                w.WritePropertyName("value");
                WriteType(w, m.Value);
                w.WriteBoolean("value-required", m.ValueRequired);
                w.WriteEndObject();
                break;
            default:
                throw new ArgumentException($"No Iceberg type is written for {type}.", nameof(type));
        }
    }

    /// <summary>A partition spec (<c>{"spec-id", "fields"}</c>).</summary>
    public static void WriteSpec(Utf8JsonWriter w, PartitionSpec spec)
    {
        w.WriteStartObject();
        w.WriteNumber("spec-id", spec.SpecId);
        w.WritePropertyName("fields");
        WriteSpecFields(w, spec.Fields);
        w.WriteEndObject();
    }

    /// <summary>A spec's fields (the array a manifest's <c>partition-spec</c> header holds).</summary>
    public static void WriteSpecFields(Utf8JsonWriter w, IReadOnlyList<PartitionField> fields)
    {
        w.WriteStartArray();
        foreach (PartitionField f in fields)
        {
            w.WriteStartObject();
            w.WriteString("name", f.Name);
            w.WriteString("transform", f.Transform.Text);
            if (f.SourceIds.Count != 1) throw new ArgumentException($"Partition field '{f.Name}' has {f.SourceIds.Count} sources; format version 2 takes one.", nameof(fields));
            w.WriteNumber("source-id", f.SourceIds[0]);
            w.WriteNumber("field-id", f.FieldId);
            w.WriteEndObject();
        }
        w.WriteEndArray();
    }

    /// <summary>A sort order (<c>{"order-id", "fields"}</c>).</summary>
    public static void WriteSortOrder(Utf8JsonWriter w, SortOrder order)
    {
        w.WriteStartObject();
        w.WriteNumber("order-id", order.OrderId);
        w.WriteStartArray("fields");
        foreach (SortField f in order.Fields)
        {
            w.WriteStartObject();
            w.WriteString("transform", f.Transform.Text);
            if (f.SourceIds.Count != 1) throw new ArgumentException($"A sort field has {f.SourceIds.Count} sources; format version 2 takes one.", nameof(order));
            w.WriteNumber("source-id", f.SourceIds[0]);
            w.WriteString("direction", f.Descending ? "desc" : "asc");
            w.WriteString("null-order", f.NullsFirst ? "nulls-first" : "nulls-last");
            w.WriteEndObject();
        }
        w.WriteEndArray();
        w.WriteEndObject();
    }

    /// <summary>A snapshot, its summary's operation first.</summary>
    public static void WriteSnapshot(Utf8JsonWriter w, Snapshot snapshot)
    {
        w.WriteStartObject();
        w.WriteNumber("sequence-number", snapshot.SequenceNumber);
        w.WriteNumber("snapshot-id", snapshot.SnapshotId);
        if (snapshot.ParentSnapshotId is long parent) w.WriteNumber("parent-snapshot-id", parent);
        w.WriteNumber("timestamp-ms", snapshot.TimestampMs);
        w.WriteStartObject("summary");
        if (snapshot.Operation is { } operation) w.WriteString("operation", operation);
        foreach (var (key, value) in snapshot.Summary)
        {
            if (key != "operation") w.WriteString(key, value);
        }
        w.WriteEndObject();
        w.WriteString("manifest-list", snapshot.ManifestList ?? throw new ArgumentException("A snapshot of format version 2 has a manifest list.", nameof(snapshot)));
        if (snapshot.SchemaId is int schema) w.WriteNumber("schema-id", schema);
        if (snapshot.FirstRowId is long firstRowId) w.WriteNumber("first-row-id", firstRowId);
        if (snapshot.AddedRows is long addedRows) w.WriteNumber("added-rows", addedRows);
        w.WriteEndObject();
    }

    /// <summary>
    /// The refs as <paramref name="changes"/> leave them: each set one where it was (a new one after the others, in the
    /// order the change names them), each removed one left out, the others as they were; <c>main</c> at
    /// <paramref name="currentMain"/> (the current snapshot) when the refs leave it out and the change does not set it.
    /// </summary>
    private static void WriteRefs(Utf8JsonWriter w, ReadOnlySpan<byte> source, JsonSlot refs, IReadOnlyList<(string Name, SnapshotRef? Ref)> changes, long? currentMain)
    {
        w.WriteStartObject("refs");
        Dictionary<string, SnapshotRef?> changed = new(StringComparer.Ordinal);
        foreach (var (name, r) in changes) changed[name] = r;
        HashSet<string> written = new(StringComparer.Ordinal);
        if (refs.HasValue)
        {
            foreach (var (name, value) in JsonFields.Members(source, refs, "refs"))
            {
                written.Add(name);
                if (!changed.TryGetValue(name, out SnapshotRef? r)) Raw(w, name, source, value);
                else if (r is not null) WriteRef(w, r);
            }
        }
        if (currentMain is long main && !written.Contains("main") && !changed.ContainsKey("main"))
            WriteRef(w, new SnapshotRef("main", main, false, null, null, null));
        foreach (var (name, r) in changes)
        {
            if (r is not null && !written.Contains(name)) WriteRef(w, r);
        }
        w.WriteEndObject();
    }

    /// <summary>A ref (<c>{"snapshot-id", "type", retention}</c>), its members in Java's order, those not set left out.</summary>
    public static void WriteRef(Utf8JsonWriter w, SnapshotRef r)
    {
        w.WriteStartObject(r.Name);
        WriteRefMembers(w, r);
        w.WriteEndObject();
    }

    /// <summary>The members of a ref (the REST spec's <c>set-snapshot-ref</c> takes them too).</summary>
    public static void WriteRefMembers(Utf8JsonWriter w, SnapshotRef r)
    {
        w.WriteNumber("snapshot-id", r.SnapshotId);
        w.WriteString("type", r.IsTag ? "tag" : "branch");
        if (r.MinSnapshotsToKeep is int min) w.WriteNumber("min-snapshots-to-keep", min);
        if (r.MaxSnapshotAgeMs is long snapshotAge) w.WriteNumber("max-snapshot-age-ms", snapshotAge);
        if (r.MaxRefAgeMs is long refAge) w.WriteNumber("max-ref-age-ms", refAge);
    }

    /// <summary>The items of an array, but those whose <c>snapshot-id</c> is one of <paramref name="leftOut"/>.</summary>
    private static void CopyItems(Utf8JsonWriter w, ReadOnlySpan<byte> source, JsonSlot array, HashSet<long> leftOut, string what)
    {
        if (!array.HasValue) return;
        foreach (JsonSlot item in JsonFields.Items(source, array, what))
        {
            if (leftOut.Count > 0 && SnapshotIdOf(source, item, what) is long id && leftOut.Contains(id)) continue;
            w.WriteRawValue(JsonFields.Text(source, item), skipInputValidation: true);
        }
    }

    private static readonly byte[][] SnapshotIdName = JsonFields.Names("snapshot-id");

    /// <summary>The <c>snapshot-id</c> of an object of a list, or null.</summary>
    private static long? SnapshotIdOf(ReadOnlySpan<byte> source, JsonSlot item, string what)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[1];
        JsonFields.Collect(source, item, SnapshotIdName, f, $"An entry of {what}");
        return JsonFields.Int64(source, f[0], $"a snapshot id of {what}");
    }

    private static void Raw(Utf8JsonWriter w, string name, ReadOnlySpan<byte> source, JsonSlot value)
    {
        w.WritePropertyName(name);
        w.WriteRawValue(JsonFields.Text(source, value), skipInputValidation: true);
    }

    private static NativeBufferWriter Document(Action<Utf8JsonWriter> write)
    {
        var buffer = new NativeBufferWriter(4096);
        try
        {
            using var w = new Utf8JsonWriter(buffer, Options);
            write(w);
        }
        catch
        {
            buffer.Dispose();
            throw;
        }
        return buffer;
    }
}
