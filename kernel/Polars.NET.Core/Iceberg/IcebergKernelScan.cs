using Apache.Arrow;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.IO.Plugins;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Iceberg tables read by Seseragi's Iceberg kernel and its Parquet reader, handed to the engine as a managed scan: the
/// snapshot is chosen and its manifests planned when the frame is made; the delete files are read on the first run and
/// kept for the frame's later runs; each run reads only the columns and leading rows the query uses. Filters stay the
/// engine's (no row group or file is skipped yet).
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
    /// <exception cref="ArgumentException">More than one of <paramref name="snapshotId"/>, <paramref name="reference"/>
    /// and <paramref name="asOf"/> is given.</exception>
    /// <exception cref="PolarsException">The table cannot be read (no table there, a snapshot it lacks, a file it cannot read).</exception>
    public static LazyFrameHandle Scan(
        string location, long? snapshotId = null, string? reference = null, DateTimeOffset? asOf = null,
        string? includePathColumn = null, CloudArgs? cloud = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        CheckOptions(snapshotId, reference, asOf, includePathColumn);
        cloud = (cloud ?? CloudArgs.Local).WithProviderFrom(location);
        (string root, string? metadataFile) = Split(location.Trim());
        IFileSystem fileSystem = Url(root) ? new ObjectStoreFileSystem(root, cloud) : new LocalFileSystem(root);
        try
        {
            return Scan(fileSystem, metadataFile, snapshotId, reference, asOf, includePathColumn, Resolve, cloud, location);
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }

        string Resolve(string path) => DeltaKernelScan.Combine(root, path);
    }

    /// <summary>
    /// As <see cref="Scan(string, long?, string?, DateTimeOffset?, string?, CloudArgs?)"/>, over a table's storage
    /// (metadata and manifests; used while the frame is made) and the paths its files are read at: <paramref name="resolve"/>
    /// gives the path of a file the metadata names (a local path or a URL of the store <paramref name="cloud"/> opens).
    /// </summary>
    internal static LazyFrameHandle Scan(
        IFileSystem fileSystem, string? metadataFile, long? snapshotId, string? reference, DateTimeOffset? asOf,
        string? includePathColumn, Func<string, string> resolve, CloudArgs cloud, string shown)
    {
        CheckOptions(snapshotId, reference, asOf, includePathColumn);
        TableScan scan;
        try
        {
            TableMetadata metadata = MetadataFiles.Load(fileSystem, metadataFile).Metadata;
            scan = TableScan.Plan(fileSystem, metadata, new SnapshotSelector(snapshotId, reference, asOf?.ToUnixTimeMilliseconds()));
            scan.CheckDataFormats();
        }
        catch (IcebergException e)
        {
            throw new PolarsException(e.Message, e);
        }

        // Every file a run reads, data and deletes, from one store (the bucket of the first).
        string[] paths = [.. scan.Tasks
            .SelectMany(static t => (IEnumerable<ContentFile>)[t.File, .. t.PositionDeletes, .. t.EqualityDeletes, .. (t.DeletionVector is { } v ? [v] : (ContentFile[])[])])
            .Select(f => resolve(f.FilePath))
            .Distinct(StringComparer.Ordinal)];
        var storage = DeltaKernelScan.ManagedStorage.Open(paths, cloud);
        ScanState state;
        Schema streamSchema;
        try
        {
            ParquetDatasetOptions options = scan.DatasetOptions(storage.Store, includePathColumn);
            // The stream's schema: the reader's (the table's columns, then the path column), told without the deletes;
            // a table without data files (no rows) declares the table's columns, then the path column.
            if (scan.Tasks.Count == 0)
            {
                streamSchema = new Schema([.. scan.ArrowSchema.FieldsList, .. options.PartitionSchema?.FieldsList ?? []], null);
            }
            else
            {
                ParquetDatasetFile[] plain = [.. scan.Tasks.Select(t => new ParquetDatasetFile(resolve(t.File.FilePath), t.File.FileSizeInBytes, PathValue(includePathColumn, t.File)))];
                using ParquetDataset probe = ParquetDataset.Open(plain, options);
                using ParquetDatasetReader reader = probe.OpenReader(TableScan.ReadOptions());
                streamSchema = reader.Schema;
            }
            state = new ScanState(scan, storage, resolve, includePathColumn, options);
        }
        catch (IcebergException e)
        {
            storage.Dispose();
            throw new PolarsException(e.Message, e);
        }
        catch
        {
            storage.Dispose();
            throw;
        }
        var managed = new IO.ManagedFrames.Scan(streamSchema, null, 0, null);
        return ManagedScans.Open($"iceberg[{ManagedScans.Shown(shown)}]", ManagedScans.Identity(), managed, null, state.Batches,
            static _ => false, state, filters: false);
    }

    private static void CheckOptions(long? snapshotId, string? reference, DateTimeOffset? asOf, string? includePathColumn)
    {
        if ((snapshotId.HasValue ? 1 : 0) + (reference is null ? 0 : 1) + (asOf.HasValue ? 1 : 0) > 1)
            throw new ArgumentException("Give at most one of a snapshot id, a reference (branch or tag) and a time.");
        if (reference is not null) ArgumentException.ThrowIfNullOrWhiteSpace(reference);
        if (includePathColumn is not null) ArgumentException.ThrowIfNullOrWhiteSpace(includePathColumn);
    }

    /// <summary>A file's path column value (its path as the manifests name it), or null without a path column.</summary>
    private static Dictionary<string, object?>? PathValue(string? pathColumn, ContentFile file) =>
        pathColumn is null ? null : new(StringComparer.Ordinal) { [pathColumn] = file.FilePath };

    private static bool Url(string path) => path.Contains("://", StringComparison.Ordinal);

    /// <summary>
    /// The table's directory and the metadata file named, if any: a location ending in <c>.metadata.json</c> (or
    /// <c>.metadata.json.gz</c>) names one, its table the directory above its <c>metadata</c> directory.
    /// </summary>
    internal static (string Root, string? MetadataFile) Split(string location)
    {
        string trimmed = location.TrimEnd('/', Path.DirectorySeparatorChar);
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

    /// <summary>
    /// What a scan's runs read from: the plan, the store, and the data files with their deletes (read on the first
    /// run, kept for the later ones; released with the scan).
    /// </summary>
    private sealed class ScanState(
        TableScan scan, DeltaKernelScan.ManagedStorage storage, Func<string, string> resolve, string? pathColumn, ParquetDatasetOptions options) : IDisposable
    {
        private readonly object _lock = new();
        private ScanFiles? _files;
        private bool _disposed;

        private ScanFiles Files()
        {
            lock (_lock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                return _files ??= scan.DatasetFiles(storage.Store, resolve, pathColumn);
            }
        }

        public IEnumerable<RecordBatch> Batches(ScanRun run)
        {
            if (scan.Tasks.Count == 0) yield break;
            ScanFiles files = Files();
            using ParquetDataset dataset = ParquetDataset.Open(files.Files, options);
            string[]? columns = run.Columns;
            // Some column is read to count the rows (a column a file lacks still has its rows).
            if (columns is []) columns = [dataset.Schema.FieldsList[0].Name];
            using ParquetDatasetReader reader = dataset.OpenReader(TableScan.ReadOptions(new ParquetReadOptions
            {
                Columns = columns,
                MaxRows = run.Limit,
                MaxDegreeOfParallelism = Environment.ProcessorCount,
            }));
            foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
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
                }
                finally
                {
                    storage.Dispose();
                }
            }
        }
    }
}
