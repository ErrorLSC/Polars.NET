using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files;

/// <summary>A directory of a dataset being written, as a <see cref="DatasetSink{TPartition}"/> partition: its path under the dataset's (ending with '/'), its values.</summary>
internal sealed record DatasetPartition(string Directory, IReadOnlyDictionary<string, string?> Values)
{
    public static readonly DatasetPartition Root = new("", new Dictionary<string, string?>());
}

/// <summary>
/// A dataset write, whatever the format of its files (the writers of each format wrap it): the target checked for
/// files there already, the rows handed to a <see cref="DatasetSink{TPartition}"/>, the files named, the old files
/// deleted once every new one is published (<see cref="ExistingData.ReplacePartitions"/>, <see cref="ExistingData.ReplaceAll"/>). A failed write gives its
/// open files up and deletes the files it published (the target is as it was); files it cannot delete are listed by a
/// <see cref="DatasetWriteException"/>. One thread at a time. Each step runs in either mode (dual-mode: the blocking
/// form completes on the caller's thread); the store's own work (listing, deleting) is awaited in both, so a blocking
/// step over a remote store waits for its completions.
/// </summary>
internal sealed class DatasetWriting<TFile> : IDisposable where TFile : DatasetWrittenFile
{
    private const int Open = 0, Completed = 1, Failed = 2;

    private readonly IWritableFileStore _store;
    private readonly string _root;
    private readonly DatasetWriteOptions _options;
    private readonly string _extension;
    private readonly Func<SunkFile<DatasetPartition>, TFile> _file;
    private readonly DatasetSink<DatasetPartition> _sink;
    private readonly string[] _keys;
    private int _state;

    private DatasetWriting(IWritableFileStore store, string root, Schema schema, DatasetWriteOptions options, int threads, DatasetFileFormat format,
        Func<SunkFile<DatasetPartition>, TFile> file)
    {
        _store = store;
        _root = root;
        Schema = schema;
        _options = options;
        _extension = format.Extension;
        _file = file;
        _keys = [.. options.PartitionBy ?? []];
        int[] keys = [.. _keys.Select(k => schema.GetFieldIndex(k))];
        int[] data = [.. Enumerable.Range(0, schema.FieldsList.Count).Where(c => IncludesKeys(options, format) || !keys.Contains(c))];
        // An empty string and a null are partitions apart: their directories differ (k= and k=__HIVE_DEFAULT_PARTITION__).
        var settings = new DatasetSinkSettings(store, format, keys, [.. keys.Select(_ => false)], data,
            options.MaxRowsPerFile ?? 0, options.ApproxBytesPerFile ?? 0, options.MemoryBudget ?? DatasetSink<DatasetPartition>.DefaultBudget,
            threads, options.SyncOnCommit);
        _sink = new DatasetSink<DatasetPartition>(settings, Partition, PathOf);
    }

    /// <summary>The schema of the rows written.</summary>
    public Schema Schema { get; }

    /// <summary>The write's id (in the files' default names).</summary>
    public string WriteId { get; } = Guid.NewGuid().ToString();

    /// <summary>Whether rows can still be written (not completed, failed or given up).</summary>
    public bool IsOpen => _state == Open;

    /// <summary>Starts a write to <paramref name="path"/> (its files there checked first, as <see cref="DatasetWriteOptions.ExistingData"/> says).</summary>
    public static async ValueTask<DatasetWriting<TFile>> CreateAsync(string path, Schema schema, DatasetWriteOptions options, int threads, DatasetFileFormat format,
        Func<SunkFile<DatasetPartition>, TFile> file, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(threads);
        options.Validate();
        IReadOnlyList<string> keys = options.PartitionBy ?? [];
        foreach (string key in keys)
        {
            int index = schema.GetFieldIndex(key);
            if (index < 0) throw new ArgumentException($"The partition column '{key}' is not a column of the schema.", nameof(options));
            if (!HivePaths.Renders(schema.GetFieldByIndex(index).DataType))
                throw new ArgumentException($"The partition column '{key}' is of type {schema.GetFieldByIndex(index).DataType.Name}, which partition paths cannot hold.", nameof(options));
        }
        if (keys.Distinct(StringComparer.Ordinal).Count() != keys.Count) throw new ArgumentException("A partition column is named twice.", nameof(options));
        if (keys.Count == schema.FieldsList.Count && keys.Count > 0 && !IncludesKeys(options, format))
            throw new ArgumentException("Every column partitions the rows: the files would hold no column (include the partition columns in them).", nameof(options));
        IWritableFileStore store = options.Store ?? new LocalFileStore();
        string root = path.Length > 1 ? path.TrimEnd('/', '\\') : path;
        if (options.ExistingData == ExistingData.Error && await FirstFileAsync(store, root, ct).ConfigureAwait(false) is { } there)
            throw new IOException($"'{path}' holds files already ('{there}'): choose ExistingData.Append, ReplacePartitions or ReplaceAll to write there.");
        if (options.ExistingData is (ExistingData.ReplacePartitions or ExistingData.ReplaceAll) && !store.CanList)
            throw new NotSupportedException($"The store of '{path}' cannot list its files: the old ones cannot be found to replace them.");
        return new DatasetWriting<TFile>(store, root, schema, options, threads, format, file);
    }

    /// <summary>Whether the files hold the partition columns too: as asked, else as the format has it.</summary>
    private static bool IncludesKeys(DatasetWriteOptions options, DatasetFileFormat format) => options.IncludePartitionColumns ?? format.IncludesPartitionColumns;

    /// <summary>A file under <paramref name="root"/>, at any depth; null when there is none.</summary>
    private static async ValueTask<string?> FirstFileAsync(IWritableFileStore store, string root, CancellationToken ct)
    {
        if (!store.CanList)
            throw new NotSupportedException($"The store of '{root}' cannot list its files: it cannot be checked for files there already (choose ExistingData.Append).");
        await foreach (StoredFile file in store.ListAsync(root + "/", recursive: true, ct).ConfigureAwait(false)) return file.Path;
        return null;
    }

    /// <summary>The partition of a first row (none without keys): its values rendered, its directory.</summary>
    private DatasetPartition Partition(PartitionRow? row)
    {
        if (row is not { } first) return DatasetPartition.Root;
        string?[] values = [.. first.Keys.Select(keys => HivePaths.Render(keys, first.Row))];
        return new DatasetPartition(HivePaths.Directory(_keys, values), _keys.Zip(values).ToDictionary(static p => p.First, static p => p.Second));
    }

    /// <summary>The path of a partition's file of an index.</summary>
    private string PathOf(DatasetPartition partition, long index)
    {
        string name;
        if (_options.FileName is { } naming)
        {
            name = naming(new DatasetFileName(WriteId, index, _extension));
            if (string.IsNullOrEmpty(name) || name is "." or ".." || name.AsSpan().IndexOfAny('/', '\\') >= 0)
                throw new InvalidOperationException($"The file name '{name}' is not a plain file name (no directory).");
        }
        else name = $"part-{index:D5}-{WriteId}{_extension}";
        return $"{_root}/{partition.Directory}{name}";
    }

    /// <summary>
    /// The rows of a batch grouped by their keys at once, at most: a larger batch is grouped as slices of it (its keys,
    /// their order and the rows gathered stay in the caches; a gather of a whole large batch also takes fresh memory the
    /// system clears). Measured (10M rows in batches of 1M, 2026-11-21): 30 partitions 408 → 330 ms, 1000 partitions 805 →
    /// 590 ms (Parquet), IPC 30 partitions 372 → 280 ms; 16K–128K rows within 5 %, 8K slower again.
    /// </summary>
    internal const int ChunkRows = 32 * 1024;

    /// <summary>A batch as slices of <see cref="ChunkRows"/> rows (sharing its buffers: never disposed).</summary>
    private static List<RecordBatch> Chunks(RecordBatch batch)
    {
        List<RecordBatch> chunks = [];
        for (int at = 0; at < batch.Length; at += ChunkRows) chunks.Add(batch.Slice(at, Math.Min(ChunkRows, batch.Length - at)));
        return chunks;
    }

    /// <summary>Writes a batch's rows (the caller keeps it, and may let it go once this returns).</summary>
    /// <exception cref="ArgumentException">The batch does not match the schema (nothing is written).</exception>
    public void Write(RecordBatch batch) => DualMode.Sync(WriteAsync(batch, useAsync: false, default));

    /// <summary>
    /// <see cref="Write"/> in either mode: the rows grouped and encoded on this thread, the files being published
    /// awaited (<paramref name="useAsync"/>) or waited for when they hold too much memory. A cancellation asked for
    /// before the batch is taken gives the write up (<see cref="Abort"/>) and throws <see cref="OperationCanceledException"/>.
    /// </summary>
    public async ValueTask WriteAsync(RecordBatch batch, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(batch);
        EnsureOpen();
        if (!Matches(batch.Schema))
            throw new ArgumentException($"The batch's columns ({Describe(batch.Schema)}) are not the dataset's ({Describe(Schema)}).", nameof(batch));
        try
        {
            ct.ThrowIfCancellationRequested();
            _sink.Write(_keys.Length == 0 || batch.Length <= ChunkRows ? [batch] : Chunks(batch), _options.KeysPreGrouped);
            await _sink.HoldMemoryAsync(useAsync).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            await FailAsync(e, useAsync).ConfigureAwait(false);
            throw; // not reached
        }
    }

    /// <summary>
    /// Completes the write: the open files closed and published, then, replacing data, the files that were there
    /// deleted.
    /// </summary>
    public DatasetWriteResult<TFile> Complete() => DualMode.Sync(CompleteAsync(useAsync: false, default));

    /// <summary>
    /// <see cref="Complete"/> in either mode (the publications and deletions awaited with <paramref name="useAsync"/>). A
    /// cancellation asked for before the files are published gives the write up and throws
    /// <see cref="OperationCanceledException"/>; once they are, it is not heeded (the write completes).
    /// </summary>
    public async ValueTask<DatasetWriteResult<TFile>> CompleteAsync(bool useAsync, CancellationToken ct)
    {
        EnsureOpen();
        List<SunkFile<DatasetPartition>> files;
        try
        {
            ct.ThrowIfCancellationRequested();
            files = await _sink.FinishAsync(useAsync).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            await FailAsync(e, useAsync).ConfigureAwait(false);
            throw; // not reached
        }
        _state = Completed;
        try
        {
            List<string>? replaced = _options.ExistingData switch
            {
                ExistingData.ReplacePartitions => [.. files.Select(f => f.Partition.Directory).Distinct()],
                ExistingData.ReplaceAll => [""],
                _ => null,
            };
            if (replaced is not null) await DeleteOldAsync([.. files.Select(f => Normalized(f.Path))], replaced).ConfigureAwait(false);
            return new DatasetWriteResult<TFile>(WriteId, [.. files.Select(_file)]);
        }
        finally
        {
            foreach (SunkFile<DatasetPartition> file in files) (file.Footer as IDisposable)?.Dispose(); // read into the results
        }
    }

    /// <summary>
    /// Gives the write up: its open files given up, the files it published deleted (those that cannot be are listed by
    /// a <see cref="DatasetWriteException"/>). Nothing once completed or given up.
    /// </summary>
    public void Abort() => DualMode.Sync(AbortAsync(useAsync: false));

    /// <inheritdoc cref="Abort"/>
    public async ValueTask AbortAsync(bool useAsync)
    {
        if (_state != Open) return;
        _state = Failed;
        List<string> left = await UndoAsync(useAsync).ConfigureAwait(false);
        if (left.Count > 0) throw new DatasetWriteException($"The dataset write was given up; {left.Count} of the files it published could not be deleted.", left, null);
    }

    /// <summary>Gives the write up after a failure, and throws: the failure, or a <see cref="DatasetWriteException"/> naming the files left.</summary>
    private async ValueTask FailAsync(Exception failure, bool useAsync)
    {
        _state = Failed;
        List<string> left;
        try
        {
            left = await UndoAsync(useAsync).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            throw new AggregateException(failure, e);
        }
        if (left.Count > 0)
            throw new DatasetWriteException($"The dataset write failed ({failure.Message}); {left.Count} of the files it published could not be deleted.", left, failure);
        ExceptionDispatchInfo.Throw(failure);
    }

    /// <summary>
    /// Gives the open files up and deletes the files published (whatever a cancellation asks); returns those that could
    /// not be deleted.
    /// </summary>
    private async ValueTask<List<string>> UndoAsync(bool useAsync)
    {
        await _sink.GiveUpAsync(useAsync).ConfigureAwait(false);
        List<string> left = [];
        foreach (SunkFile<DatasetPartition> file in _sink.Landed())
        {
            try
            {
                await _store.DeleteAsync(file.Path, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                left.Add(file.Path);
            }
        }
        return left;
    }

    /// <summary>
    /// Deletes the files under <paramref name="directories"/> (of the dataset's path; "" is all of it) that the write did
    /// not publish (whatever a cancellation asks); those it cannot are listed by a
    /// <see cref="DatasetWriteException"/>.
    /// </summary>
    private async ValueTask DeleteOldAsync(HashSet<string> written, List<string> directories)
    {
        List<string> left = [];
        Exception? first = null;
        foreach (string directory in directories)
        {
            List<string> there = [];
            await foreach (StoredFile file in _store.ListAsync($"{_root}/{directory}", recursive: true, CancellationToken.None).ConfigureAwait(false))
                there.Add(file.Path);
            foreach (string old in there)
            {
                if (written.Contains(Normalized(old))) continue;
                try
                {
                    await _store.DeleteAsync(old, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    first ??= e;
                    left.Add(old);
                }
            }
        }
        if (left.Count > 0)
            throw new DatasetWriteException($"The dataset was written; {left.Count} of the files it replaces could not be deleted.", left, first);
    }

    // A local store lists files below directories with the system's separator.
    private static string Normalized(string path) => Path.DirectorySeparatorChar == '/' ? path : path.Replace(Path.DirectorySeparatorChar, '/');

    private bool Matches(Schema schema) =>
        schema.FieldsList.Count == Schema.FieldsList.Count
        && schema.FieldsList.Zip(Schema.FieldsList).All(static p => p.First.Name == p.Second.Name && ArrowTypes.SameType(p.First.DataType, p.Second.DataType));

    private static string Describe(Schema schema) => string.Join(", ", schema.FieldsList.Select(f => $"{f.Name}: {f.DataType.Name}"));

    private void EnsureOpen()
    {
        if (_state == Completed) throw new InvalidOperationException("The dataset write is complete.");
        if (_state == Failed) throw new InvalidOperationException("The dataset write failed or was given up.");
    }

    /// <summary>Gives the write up unless it completed (files that cannot be deleted are reported as a warning only); frees the sink.</summary>
    public void Dispose() => DualMode.Sync(DisposeAsync(useAsync: false));

    /// <inheritdoc cref="Dispose"/>
    public async ValueTask DisposeAsync(bool useAsync)
    {
        try
        {
            await AbortAsync(useAsync).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            System.Diagnostics.Trace.TraceWarning($"A dataset write given up on dispose left files: {e.Message}");
        }
        finally
        {
            _sink.Dispose();
        }
    }
}
