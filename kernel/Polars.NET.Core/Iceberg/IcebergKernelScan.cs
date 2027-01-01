using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Samidare.IR;
using Apache.Arrow;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.IO.Plugins;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Iceberg tables read by Seseragi's Iceberg kernel and its Parquet reader, handed to the engine as a managed scan.
/// When the frame is made the snapshot is chosen and its manifest list read; each run reads the manifests and data
/// files the engine's filter may match (by the manifests' partition summaries, the files' partition values and
/// metrics), the delete files of those (each once, kept for the frame's later runs), and of them only the columns,
/// row groups, pages and leading rows the query uses; the filter's rows are left out as they are read.
/// </summary>
public static class IcebergKernelScan
{
    /// <summary>Scans a table at its current snapshot, at a snapshot, at a branch's or tag's, or as of a time.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files
    /// (<c>…/metadata/v3.metadata.json</c>, as a catalog names it): its directory finds the current metadata as
    /// Iceberg's Hadoop tables do (<c>version-hint.text</c>, else the highest <c>vN.metadata.json</c>).</param>
    /// <param name="snapshotId">The snapshot to read; null for the current one.</param>
    /// <param name="reference">The branch or tag whose snapshot to read; null for the current one.</param>
    /// <param name="asOf">Read the snapshot that was current at this time; null for the current one.</param>
    /// <param name="includePathColumn">Adds a last column of this name holding each row's data file, as the table's
    /// manifests name it (Spark's <c>_file</c>); null for none.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <param name="includeRowLineage">Adds the row lineage columns <c>_row_id</c> and <c>_last_updated_sequence_number</c>
    /// after the table's columns (tables of format version 3; Spark's metadata columns of those names).</param>
    /// <param name="useCurrentSchema">Reads a snapshot, a tag or a time in the table's current schema (as the current
    /// snapshot and branches always are) instead of its snapshot's.</param>
    /// <exception cref="ArgumentException">More than one of <paramref name="snapshotId"/>, <paramref name="reference"/>
    /// and <paramref name="asOf"/> is given.</exception>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table cannot be read (a snapshot it lacks, a file it cannot read; row lineage
    /// of a table of an earlier format version); a file read later, when the frame runs, fails with the same exception.</exception>
    public static LazyFrameHandle Scan(
        string location, long? snapshotId = null, string? reference = null, DateTimeOffset? asOf = null,
        string? includePathColumn = null, CloudArgs? cloud = null, bool includeRowLineage = false,
        bool useCurrentSchema = false) =>
        DualMode.Sync(ScanAsync(location, snapshotId, reference, asOf, includePathColumn, cloud, async: false, default, includeRowLineage, useCurrentSchema));

    /// <inheritdoc cref="Scan(string, long?, string?, DateTimeOffset?, string?, CloudArgs?, bool, bool)"/>
    /// <param name="async">Whether the table's metadata and manifest list are read, and its scan planned, asynchronously
    /// (the schema of its first data file is read in place).</param>
    /// <param name="cancellationToken">Cancels the reads that make the frame; the frame's runs are not.</param>
    public static async ValueTask<LazyFrameHandle> ScanAsync(
        string location, long? snapshotId, string? reference, DateTimeOffset? asOf, string? includePathColumn, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken, bool includeRowLineage = false, bool useCurrentSchema = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        CheckOptions(snapshotId, reference, asOf, includePathColumn);
        cloud = (cloud ?? CloudArgs.Local).WithProviderFrom(location);
        (string root, string? metadataFile) = Split(location.Trim());
        // The table's storage (its metadata and manifests, read while the frame is made and as its runs plan): kept by
        // the scan, released with it.
        IFileSystem fileSystem = StorageLocations.IsUrl(root)
            ? await ObjectStoreFileSystem.OpenCoreAsync(root, cloud, null, async, cancellationToken).ConfigureAwait(false)
            : new LocalFileSystem(root);
        return await ScanAsync(fileSystem, metadataFile, snapshotId, reference, asOf, includePathColumn, Resolve, cloud, location, async, cancellationToken,
            owner: fileSystem as IDisposable, hooks: includeRowLineage ? new ScanHooks(RowLineage: true) : null, useCurrentSchema: useCurrentSchema).ConfigureAwait(false);

        string Resolve(string path) => StorageLocations.Combine(root, path);
    }

    /// <summary>
    /// As <see cref="Scan(string, long?, string?, DateTimeOffset?, string?, CloudArgs?, bool, bool)"/>, over a table's storage
    /// (metadata and manifests; read while the frame is made and as each run plans) and the paths its files are read
    /// at: <paramref name="resolve"/> gives the path of a file the metadata names (a local path or a URL of the store
    /// <paramref name="cloud"/> opens for the table's location).
    /// </summary>
    /// <param name="reports">Tests only: told what each run reads.</param>
    /// <param name="owner">Released with the scan (the table's storage), or now when the frame cannot be made.</param>
    /// <param name="loaded">The table's metadata when it is already at hand (a catalog sent it); null to read
    /// <paramref name="metadataFile"/> (or find the current one).</param>
    /// <param name="hooks">Row-level operations: the data files a run may read, and what it planned.</param>
    /// <param name="planner">The catalog that plans the table's scans (server-side planning); null to plan them from the manifests.</param>
    /// <param name="useCurrentSchema">Reads a snapshot, a tag or a time in the table's current schema.</param>
    internal static LazyFrameHandle Scan(
        IFileSystem fileSystem, string? metadataFile, long? snapshotId, string? reference, DateTimeOffset? asOf,
        string? includePathColumn, Func<string, string> resolve, CloudArgs cloud, string shown, Action<ScanReport>? reports = null,
        IDisposable? owner = null, TableMetadata? loaded = null, ScanHooks? hooks = null, IRemotePlanner? planner = null,
        bool useCurrentSchema = false) =>
        DualMode.Sync(ScanAsync(fileSystem, metadataFile, snapshotId, reference, asOf, includePathColumn, resolve, cloud, shown, async: false, default,
            reports, owner, loaded, hooks, planner, useCurrentSchema));

    /// <inheritdoc cref="Scan(IFileSystem, string?, long?, string?, DateTimeOffset?, string?, Func{string, string}, CloudArgs, string, Action{ScanReport}?, IDisposable?, TableMetadata?, ScanHooks?, IRemotePlanner?, bool)"/>
    internal static async ValueTask<LazyFrameHandle> ScanAsync(
        IFileSystem fileSystem, string? metadataFile, long? snapshotId, string? reference, DateTimeOffset? asOf,
        string? includePathColumn, Func<string, string> resolve, CloudArgs cloud, string shown, bool async, CancellationToken cancellationToken,
        Action<ScanReport>? reports = null, IDisposable? owner = null, TableMetadata? loaded = null, ScanHooks? hooks = null, IRemotePlanner? planner = null,
        bool useCurrentSchema = false)
    {
        ManagedStorage? storage = null;
        IDisposable? probe = null;
        ScanState state;
        Schema streamSchema;
        bool lineage;
        string? rowIndex;
        try
        {
            CheckOptions(snapshotId, reference, asOf, includePathColumn);
            TableMetadata metadata = loaded ?? (await MetadataFiles.LoadAsync(fileSystem, metadataFile, async, cancellationToken).ConfigureAwait(false)).Metadata;
            // The snapshot and its manifest list: the manifests are read as runs need them.
            TableScan scan = hooks?.Plan ?? await TableScan.PlanAsync(fileSystem, metadata, new SnapshotSelector(snapshotId, reference, asOf?.ToUnixTimeMilliseconds(), useCurrentSchema),
                planner, async, cancellationToken).ConfigureAwait(false);
            // The data files (and delete files) are read through a store of the bucket (or container) of each, opened as
            // they come (the first data file's, or the table location's, tells local files from buckets).
            ContentFile? first = await scan.FirstDataFileAsync(async, cancellationToken).ConfigureAwait(false);
            storage = ManagedStorage.Open([resolve(first?.FilePath ?? metadata.Location)], cloud);
            // Row lineage: the files' lineage columns and constants, and each row's position (the frame's own when asked
            // for), made into the two columns by the engine (Lineage below).
            lineage = hooks?.RowLineage == true;
            if (lineage) RowLineage.Check(metadata, scan.Schema, shown);
            rowIndex = hooks?.RowIndexColumn ?? (lineage ? LineagePosition : null);
            ParquetDatasetOptions options = scan.DatasetOptions(storage.Store, includePathColumn, rowIndex, lineage);
            // The stream's schema: the reader's (the table's columns, then the path column), told by a data file of the
            // table; a table without one (no rows) declares the table's columns, then the path column. That file stays
            // with the scan, to tell which filters the reader applies exactly (the reader lowers a filter over the
            // columns as the dataset types them, whatever file they come from).
            if (first is not null)
            {
                TableFileFormat format = TableScan.FormatOf(first);
                if (format == TableFileFormat.Avro)
                {
                    var avro = AvroDataset.Open([new AvroDatasetFile(resolve(first.FilePath), first.FileSizeInBytes, TableScan.FileValues(first, includePathColumn, lineage))],
                        scan.AvroDatasetOptions(storage.Store, includePathColumn, rowIndex, lineage));
                    probe = avro;
                    using AvroDatasetReader reader = avro.OpenReader();
                    streamSchema = reader.Schema;
                }
                else if (format == TableFileFormat.Orc)
                {
                    var orc = OrcDataset.Open([new OrcDatasetFile(resolve(first.FilePath), first.FileSizeInBytes, TableScan.FileValues(first, includePathColumn, lineage))],
                        scan.OrcDatasetOptions(storage.Store, includePathColumn, rowIndex, lineage));
                    probe = orc;
                    using OrcDatasetReader reader = orc.OpenReader();
                    streamSchema = reader.Schema;
                }
                else
                {
                    var parquet = ParquetDataset.Open([new ParquetDatasetFile(resolve(first.FilePath), first.FileSizeInBytes, TableScan.FileValues(first, includePathColumn, lineage))], options);
                    probe = parquet;
                    using ParquetDatasetReader reader = parquet.OpenReader(TableScan.ReadOptions());
                    streamSchema = reader.Schema;
                }
            }
            else
            {
                List<Field> fields = [.. options.Schema!.FieldsList, .. options.PartitionSchema?.FieldsList ?? []];
                if (rowIndex is not null) fields.Add(new Field(rowIndex, Apache.Arrow.Types.Int64Type.Default, nullable: false));
                streamSchema = new Schema(fields, null);
            }
            state = new ScanState(scan, storage, probe, resolve, includePathColumn, options, reports, owner, hooks, lineage, rowIndex);
        }
        catch
        {
            probe?.Dispose();
            storage?.Dispose();
            owner?.Dispose();
            throw;
        }
        var managed = new IO.ManagedFrames.Scan(streamSchema, null, 0, null);
        LazyFrameHandle frame = ManagedScans.Open($"iceberg[{ManagedScans.Shown(shown)}]", ManagedScans.Identity(), managed, null, state.Batches,
            state.Exactly, state);
        return lineage ? Lineage(frame, streamSchema, rowIndex!, keepPosition: hooks?.RowIndexColumn is not null) : frame;
    }

    /// <summary>The position column a scan reads row lineage with when the frame asks for none.</summary>
    private const string LineagePosition = "__iceberg_lineage_pos";

    /// <summary>
    /// The frame with its row lineage columns made (<see cref="RowLineage"/>): <c>_row_id</c> the file's value, else
    /// the file's first row id plus the row's position; <c>_last_updated_sequence_number</c> the file's value, else the
    /// file's data sequence number (null for a file without a first row id); the constants left out, and the position
    /// unless the frame asked for it. Columns in the order the scan gives them.
    /// </summary>
    private static LazyFrameHandle Lineage(LazyFrameHandle frame, Schema schema, string position, bool keepPosition)
    {
        List<ExprHandle> columns = [];
        foreach (Field field in schema.FieldsList)
        {
            switch (field.Name)
            {
                case RowLineage.RowIdColumn:
                    columns.Add(PolarsWrapper.Alias(PolarsWrapper.Coalesce([PolarsWrapper.Col(RowLineage.RowIdColumn),
                        PolarsWrapper.Add(PolarsWrapper.Col(RowLineage.FirstRowIdColumn), PolarsWrapper.Col(position))]), RowLineage.RowIdColumn));
                    break;
                case RowLineage.LastUpdatedColumn:
                    columns.Add(PolarsWrapper.Alias(PolarsWrapper.Coalesce([PolarsWrapper.Col(RowLineage.LastUpdatedColumn),
                        PolarsWrapper.Col(RowLineage.DataSequenceColumn)]), RowLineage.LastUpdatedColumn));
                    break;
                case RowLineage.FirstRowIdColumn or RowLineage.DataSequenceColumn:
                    break;
                case var name when name == position && !keepPosition:
                    break;
                default:
                    columns.Add(PolarsWrapper.Col(field.Name));
                    break;
            }
        }
        return PolarsWrapper.LazySelect(frame, [.. columns]);
    }

    private static void CheckOptions(long? snapshotId, string? reference, DateTimeOffset? asOf, string? includePathColumn)
    {
        if ((snapshotId.HasValue ? 1 : 0) + (reference is null ? 0 : 1) + (asOf.HasValue ? 1 : 0) > 1)
            throw new ArgumentException("Give at most one of a snapshot id, a reference (branch or tag) and a time.");
        if (reference is not null) ArgumentException.ThrowIfNullOrWhiteSpace(reference);
        if (includePathColumn is not null) ArgumentException.ThrowIfNullOrWhiteSpace(includePathColumn);
    }

    /// <summary>
    /// The table's directory and the metadata file named, if any: a location ending in <c>.metadata.json</c> (or
    /// <c>.metadata.json.gz</c>) names one, its table the directory above its <c>metadata</c> directory.
    /// </summary>
    internal static (string Root, string? MetadataFile) Split(string location)
    {
        string trimmed = StorageLocations.TableLocation(location).TrimEnd('/', Path.DirectorySeparatorChar);
        if (!trimmed.EndsWith(".metadata.json", StringComparison.Ordinal) && !trimmed.EndsWith(".metadata.json.gz", StringComparison.Ordinal))
            return (trimmed, null);
        string directory = Parent(trimmed);
        string name = directory[(Math.Max(directory.LastIndexOf('/'), directory.LastIndexOf(Path.DirectorySeparatorChar)) + 1)..];
        return (name == "metadata" ? Parent(directory) : directory, trimmed);

        static string Parent(string path)
        {
            int slash = Math.Max(path.LastIndexOf('/'), path.LastIndexOf(Path.DirectorySeparatorChar));
            return slash <= 0 ? path[..Math.Max(slash, 0)] + "/" : path[..slash];
        }
    }

    /// <summary>What a run of a scan read (tests): the data files and the manifests it read, and the filter the engine gave it.</summary>
    internal readonly record struct ScanReport(int DataFiles, int Manifests, ScalarExpr? Filter);

    /// <summary>
    /// What a row-level operation asks of a scan: only the data files of <paramref name="OnlyFiles"/> (by their paths in
    /// the manifests; null for all), each run's data files and the engine's filter told to <paramref name="Planned"/>,
    /// and with <paramref name="PlanOnly"/> nothing read (the run delivers no rows); with <paramref name="RowIndexColumn"/>,
    /// a last Int64 column of each row's position in its data file; with <paramref name="RowLineage"/>, the row lineage
    /// columns <c>_row_id</c> and <c>_last_updated_sequence_number</c> after the table's columns (format version 3); with
    /// <paramref name="Plan"/>, the table's snapshot as already planned (of the snapshot the scan asks for), whose
    /// manifests, read once, serve every scan given it.
    /// </summary>
    internal sealed record ScanHooks(IReadOnlySet<string>? OnlyFiles = null, Action<IReadOnlyList<ScanTask>, ScalarExpr?>? Planned = null, bool PlanOnly = false,
        string? RowIndexColumn = null, bool RowLineage = false, TableScan? Plan = null);

    /// <summary>
    /// What a scan's runs read from: the plan, the store, the dataset that tells exact filters, and the data files with
    /// their deletes (each made when a run first reads it, kept for the later ones; released with the scan).
    /// </summary>
    private sealed class ScanState(
        TableScan scan, ManagedStorage storage, IDisposable? probe, Func<string, string> resolve, string? pathColumn,
        ParquetDatasetOptions options, Action<ScanReport>? reports, IDisposable? owner, ScanHooks? hooks, bool lineage, string? rowIndex) : IDisposable
    {
        private readonly object _lock = new();
        private ScanFiles? _files;
        private bool _disposed;

        private ScanFiles Files()
        {
            lock (_lock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                return _files ??= scan.DatasetFiles(storage.Store, resolve, pathColumn, lineage);
            }
        }

        /// <summary>
        /// Whether the reader, given the engine's filter, delivers exactly the rows it holds for: as a dataset of the first
        /// data file tells. Parquet, Avro and ORC datasets lower a filter alike (their shape is made of the columns as the
        /// dataset types them, the same for all three, and of the files' path and constant values), so the first file's
        /// format answers for a table of several.
        /// </summary>
        public bool Exactly(ScalarExpr filter)
        {
            switch (probe)
            {
                case ParquetDataset parquet:
                {
                    using ParquetDatasetReader reader = parquet.OpenReader(TableScan.ReadOptions(new ParquetReadOptions { Filter = filter, FilterRows = true }));
                    return reader.FiltersExactly;
                }
                case AvroDataset avro:
                {
                    using AvroDatasetReader reader = avro.OpenReader(new AvroReadOptions { Filter = filter, FilterRows = true });
                    return reader.FiltersExactly;
                }
                case OrcDataset orc:
                {
                    using OrcDatasetReader reader = orc.OpenReader(new OrcReadOptions { Filter = filter, FilterRows = true });
                    return reader.FiltersExactly;
                }
                default:
                    return true; // no rows at all
            }
        }

        public IEnumerable<RecordBatch> Batches(ScanRun run)
        {
            // The data files that may hold a row the engine's filter keeps: of the manifests whose partition summaries
            // may match, those whose partition values and metrics may.
            DataFileSkipping? skipping = run.Filter is { } filter ? DataFileSkipping.Create(scan.Metadata, scan.Schema, filter) : null;
            (IReadOnlyList<ScanTask> tasks, int manifests) = scan.TasksFor(skipping, run.Filter);
            if (hooks?.OnlyFiles is { } only) tasks = [.. tasks.Where(t => only.Contains(t.File.FilePath))];
            reports?.Invoke(new ScanReport(tasks.Count, manifests, run.Filter));
            hooks?.Planned?.Invoke(tasks, run.Filter);
            if (tasks.Count == 0 || hooks?.PlanOnly == true) yield break;
            ScanFileSet files = Files().For(tasks);
            string[]? columns = run.Columns;
            // Some column is read to count the rows (a column a file lacks still has its rows).
            if (columns is []) columns = [scan.ArrowSchema.FieldsList[0].Name];
            long? left = run.Limit;
            // The Parquet data files, then the Avro ones, then the ORC ones (a table may have all: write.format.default changed).
            if (files.Parquet.Length > 0)
            {
                using ParquetDataset dataset = ParquetDataset.Open(files.Parquet, options);
                using ParquetDatasetReader reader = dataset.OpenReader(TableScan.ReadOptions(new ParquetReadOptions
                {
                    Columns = columns,
                    MaxRows = left,
                    MaxDegreeOfParallelism = Environment.ProcessorCount,
                    // The engine's filter (it still filters what is not applied exactly): row groups and pages that cannot
                    // hold a row are left out, and the rows the reader can tell fail it.
                    Filter = run.Filter,
                    FilterRows = run.Filter is not null,
                }));
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    left -= batch.Length;
                    yield return batch;
                }
            }
            if (files.Avro.Length > 0 && left is not <= 0)
            {
                using AvroDataset dataset = AvroDataset.Open(files.Avro, scan.AvroDatasetOptions(storage.Store, pathColumn, rowIndex, lineage));
                using AvroDatasetReader reader = dataset.OpenReader(new AvroReadOptions
                {
                    Columns = columns,
                    MaxRows = left,
                    MaxDegreeOfParallelism = Environment.ProcessorCount,
                    // Avro has no statistics: the rows the reader can tell fail the engine's filter are left out.
                    Filter = run.Filter,
                    FilterRows = run.Filter is not null,
                });
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    left -= batch.Length;
                    yield return batch;
                }
            }
            if (files.Orc.Length > 0 && left is not <= 0)
            {
                using OrcDataset dataset = OrcDataset.Open(files.Orc, scan.OrcDatasetOptions(storage.Store, pathColumn, rowIndex, lineage));
                using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions
                {
                    Columns = columns,
                    MaxRows = left,
                    MaxDegreeOfParallelism = Environment.ProcessorCount,
                    // The engine's filter: the rows the reader can tell fail it are left out.
                    Filter = run.Filter,
                    FilterRows = run.Filter is not null,
                });
                foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
            }
        }

        public void Dispose()
        {
            lock (_lock)
            {
                if (_disposed) return;
                _disposed = true;
                try
                {
                    _files?.Dispose();
                    probe?.Dispose();
                }
                finally
                {
                    try
                    {
                        storage.Dispose();
                    }
                    finally
                    {
                        owner?.Dispose();
                    }
                }
            }
        }
    }
}
