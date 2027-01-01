using Kaminari.Sazanami.Concurrency;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>Which snapshot a scan reads: the current one (all null), one by id, a branch's or tag's, or the one current at a time.</summary>
/// <param name="SnapshotId">The snapshot's id.</param>
/// <param name="Reference">The branch or tag.</param>
/// <param name="AsOfMs">The time (milliseconds since the epoch).</param>
/// <param name="CurrentSchema">Whether a snapshot, a tag or a time is read in the table's current schema, as branches
/// always are (false: in its snapshot's).</param>
internal sealed record SnapshotSelector(long? SnapshotId = null, string? Reference = null, long? AsOfMs = null, bool CurrentSchema = false)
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
/// The planning of a table's scans by its catalog (a REST catalog's server-side planning), in place of reading the
/// manifests: the data files of a snapshot with the delete files that apply to each.
/// </summary>
internal interface IRemotePlanner
{
    /// <summary>
    /// The tasks of <paramref name="snapshotId"/> that may hold a row <paramref name="filter"/> keeps (null: every one);
    /// the filter's columns are those of the snapshot's schema when <paramref name="useSnapshotSchema"/>, else the
    /// table's current schema.
    /// </summary>
    /// <param name="metadata">The table's metadata.</param>
    /// <param name="snapshotId">The snapshot.</param>
    /// <param name="useSnapshotSchema">Whether the filter is in the snapshot's schema (else the table's current one).</param>
    /// <param name="filter">The rows wanted; null for every one.</param>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">Cancels the planning.</param>
    ValueTask<IReadOnlyList<ScanTask>> PlanAsync(TableMetadata metadata, long snapshotId, bool useSnapshotSchema, ScalarExpr? filter, bool async,
        CancellationToken cancellationToken);
}

/// <summary>The blocking form of <see cref="IRemotePlanner"/>'s call (done on the calling thread).</summary>
internal static class RemotePlanners
{
    /// <inheritdoc cref="IRemotePlanner.PlanAsync"/>
    public static IReadOnlyList<ScanTask> Plan(this IRemotePlanner planner, TableMetadata metadata, long snapshotId, bool useSnapshotSchema, ScalarExpr? filter) =>
        DualMode.Sync(planner.PlanAsync(metadata, snapshotId, useSnapshotSchema, filter, async: false, default));
}

/// <summary>
/// A table's rows at a snapshot: the schema they are read in and the data files with their deletes. Planning follows
/// the spec's "Scan Planning": deleted entries left out; a deletion vector applies to the data file it references at
/// a data sequence number no lower; a position delete file to the data file it references, or else to data files of its
/// partition, at a data sequence number no higher, unless a deletion vector applies; an equality delete file to data
/// files of its partition (or every one, when its spec is unpartitioned) at a strictly lower data sequence number.
/// The snapshot's manifest list is read when the scan is planned, the manifests themselves when tasks are asked for
/// (each once: their entries are kept), only those a filter's partition values may match.
/// </summary>
internal sealed class TableScan
{
    private readonly IFileSystem _fileSystem;
    private readonly IRemotePlanner? _remote;
    private readonly bool _ownSchema;
    private readonly object _lock = new();
    private readonly Dictionary<string, ContentFile[]> _entries = new(StringComparer.Ordinal);
    private IReadOnlyList<ScanTask>? _all;

    private TableScan(IFileSystem fileSystem, TableMetadata metadata, Snapshot? snapshot, IcebergSchema schema, IReadOnlyList<ManifestFile> manifests,
        IRemotePlanner? remote = null, bool ownSchema = false)
    {
        _fileSystem = fileSystem;
        _remote = remote;
        _ownSchema = ownSchema;
        Metadata = metadata;
        Snapshot = snapshot;
        Schema = schema;
        Manifests = manifests;
    }

    public TableMetadata Metadata { get; }

    /// <summary>The snapshot read; null for a table without one (no rows).</summary>
    public Snapshot? Snapshot { get; }

    /// <summary>
    /// The schema the rows are read in: the snapshot's for a snapshot, a tag or a time (its rows as they were) unless
    /// the current one is asked for, the table's current one for the current snapshot and branches.
    /// </summary>
    public IcebergSchema Schema { get; }

    /// <summary>The snapshot's manifests (data and delete manifests), as its manifest list names them; none when the catalog plans the scan.</summary>
    public IReadOnlyList<ManifestFile> Manifests { get; }

    /// <summary>Every data file with its deletes (every manifest read the first time).</summary>
    /// <exception cref="IcebergException">A manifest cannot be read.</exception>
    public IReadOnlyList<ScanTask> Tasks
    {
        get
        {
            lock (_lock)
            {
                if (_all is { } all) return all;
            }
            IReadOnlyList<ScanTask> tasks = TasksFor(null, null).Tasks;
            lock (_lock) return _all ??= tasks;
        }
    }

    /// <inheritdoc cref="Tasks"/>
    public async ValueTask<IReadOnlyList<ScanTask>> TasksAsync(bool async, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            if (_all is { } all) return all;
        }
        IReadOnlyList<ScanTask> tasks = (await TasksForAsync(null, null, async, cancellationToken).ConfigureAwait(false)).Tasks;
        lock (_lock) return _all ??= tasks;
    }

    /// <summary>
    /// The scan of the snapshot <paramref name="selector"/> picks (its manifest list read, not its manifests); with
    /// <paramref name="remote"/>, planned by the catalog (no manifest read).
    /// </summary>
    /// <exception cref="IcebergException">The snapshot does not exist, or its manifest list cannot be read.</exception>
    public static TableScan Plan(IFileSystem fileSystem, TableMetadata metadata, SnapshotSelector? selector = null, IRemotePlanner? remote = null) =>
        DualMode.Sync(PlanAsync(fileSystem, metadata, selector, remote, async: false, default));

    /// <inheritdoc cref="Plan"/>
    public static async ValueTask<TableScan> PlanAsync(IFileSystem fileSystem, TableMetadata metadata, SnapshotSelector? selector, IRemotePlanner? remote,
        bool async, CancellationToken cancellationToken)
    {
        selector ??= SnapshotSelector.Current;
        (Snapshot? snapshot, bool ownSchema) = Choose(metadata, selector);
        IcebergSchema schema = ownSchema && snapshot?.SchemaId is int id ? metadata.Schema(id) : metadata.CurrentSchema;
        if (snapshot is null) return new TableScan(fileSystem, metadata, null, schema, []);
        if (remote is not null) return new TableScan(fileSystem, metadata, snapshot, schema, [], remote, ownSchema);
        return new TableScan(fileSystem, metadata, snapshot, schema, [.. await ManifestReader.OfSnapshotAsync(fileSystem, snapshot, async, cancellationToken).ConfigureAwait(false)]);
    }

    /// <summary>
    /// The data files with their deletes that may hold a row the filter of <paramref name="skipping"/> keeps (null:
    /// every one): the manifests its partition values may match read (once each), their data files that may match
    /// kept, the deletes of the manifests read assigned. Also tells how many manifests that took. A scan the catalog
    /// plans asks it with <paramref name="filter"/> (null: every file; no manifest read).
    /// </summary>
    /// <exception cref="IcebergException">A manifest cannot be read, or the catalog's planning failed.</exception>
    public (IReadOnlyList<ScanTask> Tasks, int ManifestsRead) TasksFor(DataFileSkipping? skipping, ScalarExpr? filter) =>
        DualMode.Sync(TasksForAsync(skipping, filter, async: false, default));

    /// <inheritdoc cref="TasksFor"/>
    public async ValueTask<(IReadOnlyList<ScanTask> Tasks, int ManifestsRead)> TasksForAsync(DataFileSkipping? skipping, ScalarExpr? filter, bool async,
        CancellationToken cancellationToken)
    {
        if (_remote is not null)
            return (Snapshot is null ? [] : await _remote.PlanAsync(Metadata, Snapshot.SnapshotId, _ownSchema, filter, async, cancellationToken).ConfigureAwait(false), 0);
        List<ContentFile> data = [], deletes = [];
        int read = 0;
        foreach (ManifestFile manifest in Manifests)
        {
            if (skipping is not null && !skipping.MightMatch(manifest)) continue;
            read++;
            foreach (ContentFile file in await EntriesAsync(manifest, async, cancellationToken).ConfigureAwait(false))
            {
                if (file.Status == EntryStatus.Deleted) continue;
                if (file.Content != FileContent.Data) deletes.Add(file);
                else if (skipping is null || skipping.MightMatch(file)) data.Add(file);
            }
        }
        return (Assign(Metadata, data, deletes), read);
    }

    /// <summary>A live data file of the snapshot (the first, in the order of its manifests), reading manifests until one is found; null for none.</summary>
    /// <exception cref="IcebergException">A manifest cannot be read.</exception>
    public ContentFile? FirstDataFile() => DualMode.Sync(FirstDataFileAsync(async: false, default));

    /// <inheritdoc cref="FirstDataFile"/>
    public async ValueTask<ContentFile?> FirstDataFileAsync(bool async, CancellationToken cancellationToken)
    {
        if (_remote is not null) return await TasksAsync(async, cancellationToken).ConfigureAwait(false) is { Count: > 0 } tasks ? tasks[0].File : null;
        foreach (ManifestFile manifest in Manifests)
        {
            if (manifest.Content != ManifestContent.Data) continue;
            foreach (ContentFile file in await EntriesAsync(manifest, async, cancellationToken).ConfigureAwait(false))
            {
                if (file.Status != EntryStatus.Deleted && file.Content == FileContent.Data) return file;
            }
        }
        return null;
    }

    /// <summary>A manifest's entries (read the first time it is asked for, kept).</summary>
    private async ValueTask<ContentFile[]> EntriesAsync(ManifestFile manifest, bool async, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            if (_entries.TryGetValue(manifest.Path, out ContentFile[]? known)) return known;
        }
        ContentFile[] entries = [.. await ManifestReader.ReadEntriesAsync(_fileSystem, manifest, Metadata, async, cancellationToken).ConfigureAwait(false)];
        lock (_lock) return _entries.TryAdd(manifest.Path, entries) ? entries : _entries[manifest.Path];
    }

    /// <summary>The snapshot read, and whether its own schema reads it (not the current schema).</summary>
    internal static (Snapshot?, bool) Choose(TableMetadata metadata, SnapshotSelector selector)
    {
        int given = (selector.SnapshotId is null ? 0 : 1) + (selector.Reference is null ? 0 : 1) + (selector.AsOfMs is null ? 0 : 1);
        if (given > 1) throw new ArgumentException("Give at most one of a snapshot id, a branch or tag, and a time.", nameof(selector));
        if (selector.SnapshotId is long id)
            return (metadata.FindSnapshot(id) ?? throw new IcebergException($"The table has no snapshot {id} (it may have expired)."), !selector.CurrentSchema);
        if (selector.Reference is string name)
        {
            if (!metadata.Refs.TryGetValue(name, out SnapshotRef? reference))
                throw new IcebergException($"The table has no branch or tag '{name}'; it has {string.Join(", ", metadata.Refs.Keys.Order().Select(k => $"'{k}'"))}.");
            Snapshot snapshot = metadata.FindSnapshot(reference.SnapshotId) ?? throw new IcebergException($"The {(reference.IsTag ? "tag" : "branch")} '{name}' names snapshot {reference.SnapshotId}, which the table does not keep.");
            return (snapshot, reference.IsTag && !selector.CurrentSchema);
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
            return (metadata.FindSnapshot(found.SnapshotId) ?? throw new IcebergException($"Snapshot {found.SnapshotId}, current at that time, has expired."), !selector.CurrentSchema);
        }
        return (metadata.CurrentSnapshot, false);
    }

    /// <summary>The delete files that apply to each data file (see the class).</summary>
    internal static ScanTask[] Assign(TableMetadata metadata, List<ContentFile> data, List<ContentFile> deletes)
    {
        if (deletes.Count == 0) return [.. data.Select(d => new ScanTask(d, [], null, []))];
        // Indexed as Java's DeleteFileIndex: deletion vectors and the position delete files of one data file (named, or
        // told by equal path bounds) by its path; the other position and equality delete files by spec and partition
        // tuple (values read as the types the table binds them to: one partition before and after a widening); equality
        // deletes of an unpartitioned spec apply to every data file. The indexes hold positions in deletes: a task lists its deletes in that order.
        Dictionary<string, List<int>> vectors = new(StringComparer.Ordinal), referencing = new(StringComparer.Ordinal);
        Dictionary<(int, string), List<int>> positions = [], equalities = [];
        List<int> everywhere = [];
        for (int i = 0; i < deletes.Count; i++)
        {
            ContentFile d = deletes[i];
            if (d.Content == FileContent.EqualityDeletes)
            {
                if (metadata.Spec(d.SpecId).IsUnpartitioned) everywhere.Add(i);
                else Add(equalities, PartitionKeys.FileKey(d), i);
            }
            else if (d.FileFormat.Equals("PUFFIN", StringComparison.OrdinalIgnoreCase)) Add(vectors, d.ReferencedDataFile ?? "", i);
            else if (PositionDeleteFiles.ReferencedFile(d) is { } referenced) Add(referencing, referenced, i);
            else Add(positions, PartitionKeys.FileKey(d), i);
        }
        var tasks = new ScanTask[data.Count];
        for (int i = 0; i < data.Count; i++)
        {
            ContentFile file = data[i];
            (int, string) partition = PartitionKeys.FileKey(file);
            long sequence = file.DataSequenceNumber;
            ContentFile? vector = Of(vectors, file.FilePath).Select(v => deletes[v]).Where(v => sequence <= v.DataSequenceNumber).MaxBy(static v => v.DataSequenceNumber);
            ContentFile[] pos = vector is not null ? [] : [.. Merged(Of(referencing, file.FilePath), Of(positions, partition)).Where(p => sequence <= p.DataSequenceNumber)];
            ContentFile[] eq = [.. Merged(everywhere, Of(equalities, partition)).Where(e => sequence < e.DataSequenceNumber)];
            tasks[i] = new ScanTask(file, pos, vector, eq);
        }
        return tasks;

        static void Add<TKey>(Dictionary<TKey, List<int>> index, TKey key, int delete) where TKey : notnull
        {
            if (index.TryGetValue(key, out List<int>? list)) list.Add(delete);
            else index[key] = [delete];
        }

        static List<int> Of<TKey>(Dictionary<TKey, List<int>> index, TKey key) where TKey : notnull =>
            index.TryGetValue(key, out List<int>? list) ? list : [];

        // The deletes of two ascending position lists, in order.
        IEnumerable<ContentFile> Merged(List<int> a, List<int> b)
        {
            int x = 0, y = 0;
            while (x < a.Count || y < b.Count)
                yield return deletes[y == b.Count || (x < a.Count && a[x] < b[y]) ? a[x++] : b[y++]];
        }
    }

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
    /// each row's data file path as the manifests name it (Spark's <c>_file</c>), which <see cref="DatasetFiles"/> gives;
    /// with <paramref name="rowIndexColumn"/>, a last Int64 column of each row's position in its data file (Iceberg's
    /// <c>_pos</c>: rows deleted before it counted). With <paramref name="rowLineage"/>, the row lineage columns as the
    /// data files hold them (after the table's columns) and each file's lineage constants (after the path column; see
    /// <see cref="RowLineage"/>), which <see cref="FileValues"/> gives.
    /// </summary>
    /// <exception cref="IcebergException">The table has a column named <paramref name="pathColumn"/> or <paramref name="rowIndexColumn"/>.</exception>
    public ParquetDatasetOptions DatasetOptions(IFileStore? store, string? pathColumn = null, string? rowIndexColumn = null, bool rowLineage = false)
    {
        List<Apache.Arrow.Field> constants = [];
        if (pathColumn is not null) constants.Add(new Apache.Arrow.Field(CheckPathColumn(pathColumn), Apache.Arrow.Types.StringType.Default, nullable: false));
        if (rowLineage) constants.AddRange(RowLineage.ConstantFields);
        return new()
        {
            Store = store,
            Schema = rowLineage ? new Apache.Arrow.Schema([.. ArrowSchema.FieldsList, .. RowLineage.FileFields], null) : ArrowSchema,
            FieldMatching = ParquetFieldMatching.ByFieldId,
            NameMapping = Metadata.Properties.TryGetValue("schema.name-mapping.default", out string? mapping) ? NameMapping.Parse(mapping) : null,
            AllowMissingColumns = true,
            Defaults = IcebergDefaults.Initial(Schema),
            Partitioning = HivePartitioning.Off,
            PartitionSchema = constants.Count == 0 ? null : new Apache.Arrow.Schema(constants, null),
            FileRowIndexColumn = rowIndexColumn is null ? null : CheckPathColumn(rowIndexColumn),
        };
    }

    /// <summary>
    /// A data file's values of the dataset's constant columns (<see cref="DatasetOptions"/>): its path as the manifests
    /// name it in <paramref name="pathColumn"/>, its lineage constants with <paramref name="rowLineage"/>; null for none.
    /// </summary>
    public static Dictionary<string, object?>? FileValues(ContentFile file, string? pathColumn, bool rowLineage)
    {
        if (pathColumn is null && !rowLineage) return null;
        Dictionary<string, object?> values = new(StringComparer.Ordinal);
        if (pathColumn is not null) values[pathColumn] = file.FilePath;
        if (rowLineage) RowLineage.Constants(values, file);
        return values;
    }

    /// <summary>
    /// The dataset options the Avro data files are read with: as <see cref="DatasetOptions"/>'s, for Avro datasets, the
    /// strings and binaries in the layout the Parquet ones are read in (views), so that both give batches of one schema.
    /// </summary>
    /// <exception cref="IcebergException">The table has a column named <paramref name="pathColumn"/>.</exception>
    public AvroDatasetOptions AvroDatasetOptions(IFileStore? store, string? pathColumn = null, string? rowIndexColumn = null, bool rowLineage = false)
    {
        ParquetDatasetOptions parquet = DatasetOptions(store, pathColumn, rowIndexColumn, rowLineage);
        return new()
        {
            Store = parquet.Store,
            // Strings and binaries as views, as the Parquet data files are read (one stream of one schema for both).
            Schema = ParquetDataset.Layout(parquet.Schema!, views: true),
            FieldMatching = AvroFieldMatching.ByFieldId,
            NameMapping = parquet.NameMapping,
            AllowMissingColumns = parquet.AllowMissingColumns,
            Defaults = parquet.Defaults,
            Partitioning = parquet.Partitioning,
            PartitionSchema = parquet.PartitionSchema,
            FileRowIndexColumn = parquet.FileRowIndexColumn,
        };
    }

    /// <summary>
    /// The dataset options the ORC data files are read with: as <see cref="DatasetOptions"/>'s, for ORC datasets, the
    /// strings and binaries in the layout the Parquet ones are read in (views), so that all give batches of one schema.
    /// </summary>
    /// <exception cref="IcebergException">The table has a column named <paramref name="pathColumn"/>.</exception>
    public OrcDatasetOptions OrcDatasetOptions(IFileStore? store, string? pathColumn = null, string? rowIndexColumn = null, bool rowLineage = false)
    {
        ParquetDatasetOptions parquet = DatasetOptions(store, pathColumn, rowIndexColumn, rowLineage);
        return new()
        {
            Store = parquet.Store,
            // Strings and binaries as views, as the Parquet data files are read (one stream of one schema for all).
            Schema = ParquetDataset.Layout(parquet.Schema!, views: true),
            FieldMatching = OrcFieldMatching.ByFieldId,
            NameMapping = parquet.NameMapping,
            AllowMissingColumns = parquet.AllowMissingColumns,
            Defaults = parquet.Defaults,
            Partitioning = parquet.Partitioning,
            PartitionSchema = parquet.PartitionSchema,
            FileRowIndexColumn = parquet.FileRowIndexColumn,
        };
    }

    /// <summary>The format of a data or delete file: Parquet, Avro or ORC (the formats this kernel reads), whatever its case.</summary>
    /// <exception cref="IcebergException">The file is of another format.</exception>
    public static TableFileFormat FormatOf(ContentFile file) => file.FileFormat switch
    {
        var f when f.Equals("PARQUET", StringComparison.OrdinalIgnoreCase) => TableFileFormat.Parquet,
        var f when f.Equals("AVRO", StringComparison.OrdinalIgnoreCase) => TableFileFormat.Avro,
        var f when f.Equals("ORC", StringComparison.OrdinalIgnoreCase) => TableFileFormat.Orc,
        _ => throw new IcebergException(file.Content switch
        {
            FileContent.Data => $"The data file '{file.FilePath}' is {file.FileFormat}: this kernel reads Iceberg tables whose data files are Parquet, Avro or ORC.",
            FileContent.PositionDeletes => $"The position delete file '{file.FilePath}' is {file.FileFormat}: this kernel reads Parquet, Avro and ORC delete files.",
            _ => $"The equality delete file '{file.FilePath}' is {file.FileFormat}: this kernel reads Parquet, Avro and ORC delete files.",
        }),
    };

    private string CheckPathColumn(string pathColumn)
    {
        if (Schema.Fields.Any(f => f.Name == pathColumn))
            throw new IcebergException($"The table has a column named '{pathColumn}': name the path column otherwise.");
        return pathColumn;
    }

    /// <summary>
    /// The data files as dataset files at the paths <paramref name="resolve"/> gives their table paths (each made when
    /// first asked for, see <see cref="ScanFiles"/>): delete files are read from the data files' store
    /// <paramref name="store"/> (null: the local file system), at the paths <paramref name="resolve"/> gives. With
    /// <paramref name="pathColumn"/> (as given to <see cref="DatasetOptions"/>), each file's path as the manifests name
    /// it; with <paramref name="rowLineage"/>, its lineage constants (<see cref="FileValues"/>). Dispose the result after the reads.
    /// </summary>
    public ScanFiles DatasetFiles(IFileStore? store, Func<string, string> resolve, string? pathColumn = null, bool rowLineage = false) =>
        new(this, store, resolve, pathColumn, rowLineage);
}

/// <summary>
/// A scan's data files as a dataset reads them, each made when first asked for and kept: its identity partition
/// values, the rows its position deletes and deletion vectors keep, the rows its equality deletes leave out (delete
/// files are read then, once each). Safe to use from several threads (runs of one scan side by side). Holds the
/// equality delete keys (native memory): dispose after the reads.
/// </summary>
internal sealed class ScanFiles : IDisposable
{
    private readonly object _lock = new();
    private readonly TableScan _scan;
    private readonly Func<string, string> _resolve;
    private readonly string? _pathColumn;
    private readonly bool _rowLineage;
    private readonly PositionDeletes _positions;
    private readonly EqualityDeletes _equality;
    // By data file (the entries a scan reads once, kept): runs that plan again find the files made before. A data file
    // a run keeps always comes with all its deletes (the manifests of its partition's deletes are kept with it).
    private readonly Dictionary<ContentFile, DatasetFile> _files = new(ReferenceEqualityComparer.Instance);
    private bool _disposed;

    internal ScanFiles(TableScan scan, IFileStore? store, Func<string, string> resolve, string? pathColumn, bool rowLineage)
    {
        _scan = scan;
        _resolve = resolve;
        _pathColumn = pathColumn;
        _rowLineage = rowLineage;
        _positions = new PositionDeletes(store, resolve);
        _equality = new EqualityDeletes(scan, store, resolve);
    }

    /// <summary>Every data file of the scan.</summary>
    /// <exception cref="IcebergException">A data file is not Parquet, Avro or ORC, or a delete file cannot be read.</exception>
    public ScanFileSet Files => For(_scan.Tasks);

    /// <summary>The data files of <paramref name="tasks"/> (tasks of this scan), in their order, by format.</summary>
    /// <exception cref="IcebergException">A data file is not Parquet, Avro or ORC, or a delete file cannot be read.</exception>
    public ScanFileSet For(IReadOnlyList<ScanTask> tasks)
    {
        List<ParquetDatasetFile> parquet = [];
        List<AvroDatasetFile> avro = [];
        List<OrcDatasetFile> orc = [];
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            foreach (ScanTask task in tasks)
            {
                if (!_files.TryGetValue(task.File, out DatasetFile? file)) _files[task.File] = file = Make(task);
                switch (file)
                {
                    case AvroDatasetFile a: avro.Add(a); break;
                    case OrcDatasetFile o: orc.Add(o); break;
                    default: parquet.Add((ParquetDatasetFile)file); break;
                }
            }
        }
        return new ScanFileSet([.. parquet], [.. avro], [.. orc]);
    }

    private DatasetFile Make(ScanTask task)
    {
        ContentFile file = task.File;
        TableFileFormat format = TableScan.FormatOf(file);
        List<ColumnDefault> identity = IcebergDefaults.Identity(file, _scan.Metadata.Spec(file.SpecId), _scan.Schema);
        Dictionary<string, object?>? path = TableScan.FileValues(file, _pathColumn, _rowLineage);
        Sazanami.Rows.RowRanges? kept = _positions.Kept(task);
        IReadOnlyList<ColumnDefault>? defaults = identity.Count > 0 ? identity : null;
        string at = _resolve(file.FilePath);
        return format switch
        {
            TableFileFormat.Avro => new AvroDatasetFile(at, file.FileSizeInBytes, path, Rows: kept, Defaults: defaults) { Exclude = _equality.For(task) },
            TableFileFormat.Orc => new OrcDatasetFile(at, file.FileSizeInBytes, path, Rows: kept, Defaults: defaults) { Exclude = _equality.For(task) },
            _ => new ParquetDatasetFile(at, file.FileSizeInBytes, path, Rows: kept, Defaults: defaults) { Exclude = _equality.For(task) },
        };
    }

    public void Dispose()
    {
        lock (_lock)
        {
            if (_disposed) return;
            _disposed = true;
            _files.Clear();
            _equality.Dispose();
        }
    }
}

/// <summary>A run's data files by format, each in the order of the tasks: Parquet ones, Avro ones, ORC ones.</summary>
internal sealed record ScanFileSet(ParquetDatasetFile[] Parquet, AvroDatasetFile[] Avro, OrcDatasetFile[] Orc)
{
    public int Count => Parquet.Length + Avro.Length + Orc.Length;
}
