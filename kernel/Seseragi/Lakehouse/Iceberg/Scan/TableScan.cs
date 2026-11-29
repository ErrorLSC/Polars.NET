using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>Which snapshot a scan reads: the current one (all null), one by id, a branch's or tag's, or the one current at a time.</summary>
internal sealed record SnapshotSelector(long? SnapshotId = null, string? Reference = null, long? AsOfMs = null)
{
    public static readonly SnapshotSelector Current = new();
}

/// <summary>A data file to read and the delete files that apply to it (the spec's "Scan Planning").</summary>
/// <param name="File">The data file.</param>
/// <param name="PositionDeletes">Position delete files whose deletes may be of its rows (none when a deletion vector applies).</param>
/// <param name="DeletionVector">Its deletion vector (v3), or null.</param>
/// <param name="EqualityDeletes">Equality delete files that apply to it.</param>
internal sealed record ScanTask(ContentFile File, IReadOnlyList<ContentFile> PositionDeletes, ContentFile? DeletionVector, IReadOnlyList<ContentFile> EqualityDeletes);

/// <summary>
/// A table's rows at a snapshot: the schema they are read in and the data files with their deletes. Planning follows
/// the spec's "Scan Planning": deleted entries left out; a deletion vector applies to the data file it references at
/// a data sequence number no lower; a position delete file to data files of its partition (and the file it references,
/// if any) at a data sequence number no higher, unless a deletion vector applies; an equality delete file to data
/// files of its partition (or every one, when its spec is unpartitioned) at a strictly lower data sequence number.
/// </summary>
internal sealed class TableScan
{
    private TableScan(TableMetadata metadata, Snapshot? snapshot, IcebergSchema schema, IReadOnlyList<ScanTask> tasks)
    {
        Metadata = metadata;
        Snapshot = snapshot;
        Schema = schema;
        Tasks = tasks;
    }

    public TableMetadata Metadata { get; }

    /// <summary>The snapshot read; null for a table without one (no rows).</summary>
    public Snapshot? Snapshot { get; }

    /// <summary>
    /// The schema the rows are read in: the snapshot's for a snapshot, a tag or a time (its rows as they were), the
    /// table's current one for the current snapshot and branches.
    /// </summary>
    public IcebergSchema Schema { get; }

    public IReadOnlyList<ScanTask> Tasks { get; }

    /// <summary>The scan of the snapshot <paramref name="selector"/> picks.</summary>
    /// <exception cref="IcebergException">The snapshot does not exist, or a manifest cannot be read.</exception>
    public static TableScan Plan(IFileSystem fileSystem, TableMetadata metadata, SnapshotSelector? selector = null)
    {
        selector ??= SnapshotSelector.Current;
        (Snapshot? snapshot, bool ownSchema) = Choose(metadata, selector);
        IcebergSchema schema = ownSchema && snapshot?.SchemaId is int id ? metadata.Schema(id) : metadata.CurrentSchema;
        if (snapshot is null) return new TableScan(metadata, null, schema, []);

        List<ContentFile> data = [], deletes = [];
        foreach (ManifestFile manifest in Manifests(fileSystem, snapshot))
        {
            foreach (ContentFile file in ManifestReader.ReadEntries(fileSystem, manifest))
            {
                if (file.Status == EntryStatus.Deleted) continue;
                (file.Content == FileContent.Data ? data : deletes).Add(file);
            }
        }
        return new TableScan(metadata, snapshot, schema, Assign(metadata, data, deletes));
    }

    /// <summary>The snapshot read, and whether its own schema reads it (not the current schema).</summary>
    internal static (Snapshot?, bool) Choose(TableMetadata metadata, SnapshotSelector selector)
    {
        int given = (selector.SnapshotId is null ? 0 : 1) + (selector.Reference is null ? 0 : 1) + (selector.AsOfMs is null ? 0 : 1);
        if (given > 1) throw new ArgumentException("Give at most one of a snapshot id, a branch or tag, and a time.", nameof(selector));
        if (selector.SnapshotId is long id)
            return (metadata.FindSnapshot(id) ?? throw new IcebergException($"The table has no snapshot {id} (it may have expired)."), true);
        if (selector.Reference is string name)
        {
            if (!metadata.Refs.TryGetValue(name, out SnapshotRef? reference))
                throw new IcebergException($"The table has no branch or tag '{name}'; it has {string.Join(", ", metadata.Refs.Keys.Order().Select(k => $"'{k}'"))}.");
            Snapshot snapshot = metadata.FindSnapshot(reference.SnapshotId) ?? throw new IcebergException($"The {(reference.IsTag ? "tag" : "branch")} '{name}' names snapshot {reference.SnapshotId}, which the table does not keep.");
            return (snapshot, reference.IsTag);
        }
        if (selector.AsOfMs is long at)
        {
            // The snapshot log (main's history), as the spec asks for point-in-time reads: the last entry at or before the time.
            SnapshotLogEntry? entry = null;
            foreach (SnapshotLogEntry e in metadata.SnapshotLog)
            {
                if (e.TimestampMs <= at) entry = e;
            }
            if (entry is not { } found)
            {
                string first = metadata.SnapshotLog.Count > 0 ? $" (its first snapshot is from {DateTimeOffset.FromUnixTimeMilliseconds(metadata.SnapshotLog[0].TimestampMs):O})" : " (its snapshot log is empty)";
                throw new IcebergException($"The table had no snapshot at {DateTimeOffset.FromUnixTimeMilliseconds(at):O}{first}.");
            }
            return (metadata.FindSnapshot(found.SnapshotId) ?? throw new IcebergException($"Snapshot {found.SnapshotId}, current at that time, has expired."), true);
        }
        return (metadata.CurrentSnapshot, false);
    }

    private static IEnumerable<ManifestFile> Manifests(IFileSystem fileSystem, Snapshot snapshot)
    {
        if (snapshot.ManifestList is { } list) return ManifestReader.ReadList(fileSystem, list);
        // v1 snapshots may list their manifests inline: each names its spec in its header.
        return [.. snapshot.Manifests!.Select(m => ManifestReader.Inline(m, ManifestReader.HeaderSpecId(fileSystem, m) ?? 0))];
    }

    /// <summary>The delete files that apply to each data file (see the class).</summary>
    internal static ScanTask[] Assign(TableMetadata metadata, List<ContentFile> data, List<ContentFile> deletes)
    {
        if (deletes.Count == 0) return [.. data.Select(d => new ScanTask(d, [], null, []))];
        Dictionary<string, List<ContentFile>> vectors = new(StringComparer.Ordinal);
        List<ContentFile> positions = [], equalities = [];
        foreach (ContentFile d in deletes)
        {
            if (d.Content == FileContent.EqualityDeletes) equalities.Add(d);
            else if (d.FileFormat.Equals("PUFFIN", StringComparison.OrdinalIgnoreCase))
                (vectors.TryGetValue(d.ReferencedDataFile ?? "", out var list) ? list : vectors[d.ReferencedDataFile ?? ""] = []).Add(d);
            else positions.Add(d);
        }
        var tasks = new ScanTask[data.Count];
        for (int i = 0; i < data.Count; i++)
        {
            ContentFile file = data[i];
            ContentFile? vector = vectors.TryGetValue(file.FilePath, out var candidates)
                ? candidates.Where(v => file.DataSequenceNumber <= v.DataSequenceNumber && SamePartition(file, v)).MaxBy(v => v.DataSequenceNumber)
                : null;
            ContentFile[] pos = vector is not null ? [] : [.. positions.Where(p => file.DataSequenceNumber <= p.DataSequenceNumber && SamePartition(file, p)
                && (p.ReferencedDataFile is null || p.ReferencedDataFile == file.FilePath))];
            ContentFile[] eq = [.. equalities.Where(e => file.DataSequenceNumber < e.DataSequenceNumber
                && (metadata.Spec(e.SpecId).IsUnpartitioned || SamePartition(file, e)))];
            tasks[i] = new ScanTask(file, pos, vector, eq);
        }
        return tasks;
    }

    /// <summary>Whether two files are of one partition: the same spec and equal values (floats by their bits, as Java's floatToIntBits).</summary>
    private static bool SamePartition(ContentFile a, ContentFile b)
    {
        if (a.SpecId != b.SpecId || a.Partition.Length != b.Partition.Length) return false;
        for (int i = 0; i < a.Partition.Length; i++)
        {
            if (!PartitionValueEquals(a.Partition[i], b.Partition[i])) return false;
        }
        return true;
    }

    private static bool PartitionValueEquals(object? x, object? y) => (x, y) switch
    {
        (null, null) => true,
        (null, _) or (_, null) => false,
        (byte[] a, byte[] b) => a.AsSpan().SequenceEqual(b),
        (float a, float b) => BitConverter.SingleToInt32Bits(float.IsNaN(a) ? float.NaN : a) == BitConverter.SingleToInt32Bits(float.IsNaN(b) ? float.NaN : b),
        (double a, double b) => BitConverter.DoubleToInt64Bits(double.IsNaN(a) ? double.NaN : a) == BitConverter.DoubleToInt64Bits(double.IsNaN(b) ? double.NaN : b),
        _ => x.Equals(y),
    };

    // ------------------------------------------------------------------ reading

    /// <summary>The Arrow schema of the rows (fields with their ids).</summary>
    public Apache.Arrow.Schema ArrowSchema => IcebergArrow.Schema(Schema);

    /// <summary>
    /// The read options of the data files: <paramref name="given"/>'s, INT96 timestamps (files Spark or Hive wrote, added
    /// to the table as they are) read as the UTC instants Iceberg's readers take them for.
    /// </summary>
    public static ParquetReadOptions ReadOptions(ParquetReadOptions? given = null) => (given ?? new ParquetReadOptions()) with { Int96Timezone = "UTC" };

    /// <summary>
    /// The dataset options the data files are read with: the rows' schema, columns matched by field id (by name
    /// through the table's name mapping for files written without ids), a column a file lacks read as its
    /// <c>initial-default</c> or null; with <paramref name="pathColumn"/>, a last string column of that name holding
    /// each row's data file path as the manifests name it (Spark's <c>_file</c>), which <see cref="DatasetFiles"/> gives.
    /// </summary>
    /// <exception cref="IcebergException">The table has a column named <paramref name="pathColumn"/>.</exception>
    public ParquetDatasetOptions DatasetOptions(IFileStore? store, string? pathColumn = null) => new()
    {
        Store = store,
        Schema = ArrowSchema,
        FieldMatching = ParquetFieldMatching.ByFieldId,
        NameMapping = Metadata.Properties.TryGetValue("schema.name-mapping.default", out string? mapping) ? NameMapping.Parse(mapping) : null,
        AllowMissingColumns = true,
        Defaults = IcebergDefaults.Initial(Schema),
        Partitioning = HivePartitioning.Off,
        PartitionSchema = pathColumn is null ? null : new Apache.Arrow.Schema([new Apache.Arrow.Field(CheckPathColumn(pathColumn), Apache.Arrow.Types.StringType.Default, nullable: false)], null),
    };

    private string CheckPathColumn(string pathColumn)
    {
        if (Schema.Fields.Any(f => f.Name == pathColumn))
            throw new IcebergException($"The table has a column named '{pathColumn}': name the path column otherwise.");
        return pathColumn;
    }

    /// <summary>Checks that every data file is one this kernel reads (Parquet).</summary>
    /// <exception cref="IcebergException">A data file is not Parquet (Avro and ORC data files are not read yet).</exception>
    public void CheckDataFormats()
    {
        foreach (ScanTask task in Tasks)
        {
            ContentFile file = task.File;
            if (!file.FileFormat.Equals("PARQUET", StringComparison.OrdinalIgnoreCase))
                throw new IcebergException($"The data file '{file.FilePath}' is {file.FileFormat}: this kernel reads Iceberg tables whose data files are Parquet "
                                           + "(rewrite the table's data as Parquet, or set write.format.default to parquet for new data).");
        }
    }

    /// <summary>
    /// The data files as dataset files at the paths <paramref name="resolve"/> gives their table paths, with their
    /// identity partition values, the rows their position deletes and deletion vectors keep and the rows their equality
    /// deletes leave out: delete files are read from the data files' store <paramref name="store"/> (null: the local
    /// file system), at the paths <paramref name="resolve"/> gives. With <paramref name="pathColumn"/> (as given to
    /// <see cref="DatasetOptions"/>), each file's path as the manifests name it. Dispose the result after the read.
    /// </summary>
    /// <exception cref="IcebergException">A data file is not Parquet (Avro and ORC data files are not read yet), or a delete file cannot be read.</exception>
    public ScanFiles DatasetFiles(IFileStore? store, Func<string, string> resolve, string? pathColumn = null)
    {
        CheckDataFormats();
        var files = new ParquetDatasetFile[Tasks.Count];
        var deletes = new PositionDeletes(store, resolve);
        var equality = new EqualityDeletes(this, store, resolve);
        try
        {
            for (int i = 0; i < files.Length; i++)
            {
                ContentFile file = Tasks[i].File;
                List<ColumnDefault> identity = IcebergDefaults.Identity(file, Metadata.Spec(file.SpecId), Schema);
                Dictionary<string, object?>? path = pathColumn is null ? null : new(StringComparer.Ordinal) { [pathColumn] = file.FilePath };
                files[i] = new ParquetDatasetFile(resolve(file.FilePath), file.FileSizeInBytes, path, Rows: deletes.Kept(Tasks[i]), Defaults: identity.Count > 0 ? identity : null)
                {
                    Exclude = equality.For(Tasks[i]),
                };
            }
            return new ScanFiles(files, equality);
        }
        catch
        {
            equality.Dispose();
            throw;
        }
    }
}

/// <summary>A scan's data files as a dataset reads them, and the equality delete keys they probe (native memory: dispose after the read).</summary>
internal sealed class ScanFiles(ParquetDatasetFile[] files, IDisposable deletes) : IDisposable
{
    public ParquetDatasetFile[] Files { get; } = files;

    public void Dispose() => deletes.Dispose();
}
