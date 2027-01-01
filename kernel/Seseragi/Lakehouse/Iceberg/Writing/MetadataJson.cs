using System.Text.Encodings.Web;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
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
internal static partial class MetadataJson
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
