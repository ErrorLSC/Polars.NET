namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>The partition transforms of Iceberg; <see cref="Unknown"/> for one this kernel does not know (ignored for filtering, as v3 readers must).</summary>
internal enum TransformKind { Identity, Bucket, Truncate, Year, Month, Day, Hour, Void, Unknown }

/// <summary>A partition or sort transform: its kind, its parameter (a bucket's count, a truncation's width), and its text as stored.</summary>
internal readonly record struct Transform(TransformKind Kind, int Parameter, string Text)
{
    /// <summary>Whether it is year, month, day or hour.</summary>
    public bool IsTime => Kind is TransformKind.Year or TransformKind.Month or TransformKind.Day or TransformKind.Hour;

    /// <summary>Whether two transforms give the same values: one kind and parameter (of kinds not known, one text).</summary>
    public bool Same(Transform other) => Kind == other.Kind && Parameter == other.Parameter && (Kind != TransformKind.Unknown || Text == other.Text);

    public override string ToString() => Text;
}

/// <summary>A field of a partition spec: its source column(s), its id, its name, and its transform.</summary>
internal sealed record PartitionField(IReadOnlyList<int> SourceIds, int FieldId, string Name, Transform Transform)
{
    /// <summary>The source column of a single-argument transform.</summary>
    public int SourceId => SourceIds[0];
}

/// <summary>A partition spec: its id and fields.</summary>
internal sealed record PartitionSpec(int SpecId, IReadOnlyList<PartitionField> Fields)
{
    /// <summary>The id of a table's first partition field: partition field ids count from 1000.</summary>
    public const int FirstFieldId = 1000;

    /// <summary>A table's last partition field id while it has none (999: its first field takes <see cref="FirstFieldId"/>).</summary>
    public const int NoFieldId = FirstFieldId - 1;

    /// <summary>Whether the spec partitions nothing: no fields, or only void ones (as Iceberg's Java reference counts it).</summary>
    public bool IsUnpartitioned => Fields.All(f => f.Transform.Kind == TransformKind.Void);
}

/// <summary>A field of a sort order.</summary>
internal sealed record SortField(IReadOnlyList<int> SourceIds, Transform Transform, bool Descending, bool NullsFirst);

/// <summary>A sort order: its id and fields (none: unsorted).</summary>
internal sealed record SortOrder(int OrderId, IReadOnlyList<SortField> Fields);

/// <summary>A snapshot of the table (the spec's "Snapshots").</summary>
/// <param name="SnapshotId">Its id.</param>
/// <param name="ParentSnapshotId">The snapshot it was made from, or null.</param>
/// <param name="SequenceNumber">The data sequence number of its changes (0 in v1 tables).</param>
/// <param name="TimestampMs">When it was made (milliseconds since the epoch).</param>
/// <param name="ManifestList">Where its manifest list is (v1 tables may list their manifests in <paramref name="Manifests"/> instead).</param>
/// <param name="Manifests">Its manifests, listed inline (v1 only).</param>
/// <param name="Summary">Its summary (the operation and counts).</param>
/// <param name="SchemaId">The table's current schema when it was made, or null.</param>
/// <param name="FirstRowId">Its first row id (v3).</param>
/// <param name="AddedRows">The rows it assigned row ids to (v3).</param>
internal sealed record Snapshot(
    long SnapshotId,
    long? ParentSnapshotId,
    long SequenceNumber,
    long TimestampMs,
    string? ManifestList,
    IReadOnlyList<string>? Manifests,
    IReadOnlyDictionary<string, string> Summary,
    int? SchemaId,
    long? FirstRowId,
    long? AddedRows)
{
    /// <summary>The operation of the summary (<c>append</c>, <c>replace</c>, <c>overwrite</c>, <c>delete</c>), or null.</summary>
    public string? Operation => Summary.GetValueOrDefault("operation");
}

/// <summary>A branch or a tag: a name for a snapshot.</summary>
internal sealed record SnapshotRef(string Name, long SnapshotId, bool IsTag, int? MinSnapshotsToKeep, long? MaxSnapshotAgeMs, long? MaxRefAgeMs);

/// <summary>An entry of the snapshot log: when the table's current snapshot became this one.</summary>
internal readonly record struct SnapshotLogEntry(long TimestampMs, long SnapshotId);

/// <summary>An entry of the metadata log: a previous metadata file.</summary>
internal readonly record struct MetadataLogEntry(long TimestampMs, string MetadataFile);

/// <summary>A statistics file of a snapshot (an entry of <c>statistics</c>, or of <c>partition-statistics</c>).</summary>
/// <param name="SnapshotId">The snapshot it describes.</param>
/// <param name="Path">Where it is.</param>
/// <param name="Partition">Whether it holds partition statistics.</param>
internal sealed record StatisticsFile(long SnapshotId, string Path, bool Partition);

/// <summary>A table's metadata, as one metadata file holds it (the spec's "Table Metadata").</summary>
internal sealed record TableMetadata
{
    /// <summary>The most recent format version this kernel reads.</summary>
    public const int SupportedVersion = 3;

    public required int FormatVersion { get; init; }
    public string? TableUuid { get; init; }
    public required string Location { get; init; }
    public long LastSequenceNumber { get; init; }
    public required long LastUpdatedMs { get; init; }
    public required int LastColumnId { get; init; }
    public required IReadOnlyList<IcebergSchema> Schemas { get; init; }
    public required int CurrentSchemaId { get; init; }
    public required IReadOnlyList<PartitionSpec> Specs { get; init; }
    public required int DefaultSpecId { get; init; }
    public int LastPartitionId { get; init; }
    public IReadOnlyDictionary<string, string> Properties { get; init; } = new Dictionary<string, string>();

    /// <summary>The current snapshot's id; null when the table has none.</summary>
    public long? CurrentSnapshotId { get; init; }

    public IReadOnlyList<Snapshot> Snapshots { get; init; } = [];
    public IReadOnlyList<SnapshotLogEntry> SnapshotLog { get; init; } = [];
    public IReadOnlyList<MetadataLogEntry> MetadataLog { get; init; } = [];
    public IReadOnlyList<SortOrder> SortOrders { get; init; } = [];
    public int DefaultSortOrderId { get; init; }

    /// <summary>The branches and tags by name; <c>main</c> always there when the table has a current snapshot.</summary>
    public IReadOnlyDictionary<string, SnapshotRef> Refs { get; init; } = new Dictionary<string, SnapshotRef>();

    /// <summary>The next row id (v3 row lineage).</summary>
    public long? NextRowId { get; init; }

    /// <summary>The statistics files of its snapshots (table and partition statistics).</summary>
    public IReadOnlyList<StatisticsFile> Statistics { get; init; } = [];

    public IcebergSchema CurrentSchema => Schema(CurrentSchemaId);

    /// <summary>The schema of id <paramref name="schemaId"/>.</summary>
    /// <exception cref="IcebergException">The table has no such schema.</exception>
    public IcebergSchema Schema(int schemaId) =>
        Schemas.FirstOrDefault(s => s.SchemaId == schemaId) ?? throw new IcebergException($"The table metadata has no schema of id {schemaId}.");

    /// <summary>The partition spec of id <paramref name="specId"/>.</summary>
    /// <exception cref="IcebergException">The table has no such spec.</exception>
    public PartitionSpec Spec(int specId) =>
        Specs.FirstOrDefault(s => s.SpecId == specId) ?? throw new IcebergException($"The table metadata has no partition spec of id {specId}.");

    /// <summary>
    /// The source column of a partition field: the current schema's (Java binds a table's specs to it), else, when that
    /// dropped the column, the last schema's that has it; null when none has.
    /// </summary>
    public IcebergField? PartitionSource(int fieldId) =>
        CurrentSchema.FindField(fieldId) ?? Schemas.OrderByDescending(static s => s.SchemaId).Select(s => s.FindField(fieldId)).FirstOrDefault(static f => f is not null);

    /// <summary>The snapshot of id <paramref name="snapshotId"/>; null when the table keeps none of that id.</summary>
    public Snapshot? FindSnapshot(long snapshotId) => Snapshots.FirstOrDefault(s => s.SnapshotId == snapshotId);

    /// <summary>
    /// The snapshot <paramref name="from"/> and its ancestors, newest first, as far as the table keeps them; each once
    /// (parents that form a circle, which no writer makes, end it).
    /// </summary>
    public IEnumerable<Snapshot> Ancestors(Snapshot? from)
    {
        if (from is null) yield break;
        Dictionary<long, Snapshot> left = new(Snapshots.Count);
        foreach (Snapshot s in Snapshots) left.TryAdd(s.SnapshotId, s);
        left.Remove(from.SnapshotId);
        for (Snapshot? s = from; s is not null; s = s.ParentSnapshotId is long p && left.Remove(p, out Snapshot? parent) ? parent : null) yield return s;
    }

    public Snapshot? CurrentSnapshot => CurrentSnapshotId is long id ? FindSnapshot(id) : null;
}
