using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta.Log;

/// <summary>What of a checkpoint to read.</summary>
internal enum CheckpointContent
{
    /// <summary>Every action: the table state.</summary>
    All,
    /// <summary>Only the protocol and the metadata (the file actions, nearly all of a checkpoint, are not read).</summary>
    ProtocolAndMetadata,
}

/// <summary>
/// Reads the actions of a Parquet checkpoint file (classic, a part of a multi-part one, a V2 top-level file or a
/// sidecar) straight from its columns: only the action columns needed are read, and of <c>add</c> neither
/// <c>partitionValues_parsed</c> nor, when the text statistics are there, <c>stats_parsed</c>.
/// </summary>
/// <remarks>
/// The file is decoded on the calling thread (<see cref="IFileSystem"/> promises nothing about concurrent ranged
/// reads); the actions of its batches are made side by side, a few batches at a time, and kept in row order.
/// </remarks>
internal static class CheckpointReader
{
    private const int BatchSize = 8_192;

    /// <summary>Checkpoints of at most this many rows (two batches) are read on the calling thread alone.</summary>
    private const int InlineRows = 2 * BatchSize;

    /// <summary>Reads the actions of a checkpoint file, in its row order.</summary>
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="path">The file, relative to the table root or an absolute URI.</param>
    /// <param name="size">The file's size as a listing or the log gives it; 0 or less when unknown.</param>
    /// <param name="content">What to read.</param>
    /// <exception cref="DeltaException">The file is gone, is not a valid Parquet file, or holds invalid actions.</exception>
    public static List<DeltaAction> Read(IFileSystem fileSystem, string path, long size, CheckpointContent content) =>
        DualMode.Sync(ReadAsync(fileSystem, path, size, content, async: false, default));

    /// <inheritdoc cref="Read"/>
    public static async ValueTask<List<DeltaAction>> ReadAsync(IFileSystem fileSystem, string path, long size, CheckpointContent content, bool async,
        CancellationToken cancellationToken)
    {
        try
        {
            using ParquetFile file = await OpenAsync(fileSystem, path, size, async, cancellationToken).ConfigureAwait(false);
            Apache.Arrow.Schema schema = file.Schema;
            List<string[]> columns = Projection(schema, content);
            if (columns.Count == 0) return [];

            IReadOnlySet<string>? instantLeaves = columns.Any(static c => c is ["add", "stats_parsed"]) ? Int96StatsLeaves(file) : null;
            // Utf8, which the actions read.
            using ParquetReader reader = file.OpenReader(new ParquetReadOptions
            {
                ColumnPaths = columns, BatchSize = BatchSize, BinaryAsString = true, ViewTypes = false, MaxDegreeOfParallelism = 1,
            });
            IAsyncEnumerable<RecordBatch> batches = DualMode.Enumerate(async, reader.ReadBatches, () => reader.ReadBatchesAsync(cancellationToken));
            return file.Metadata.RowCount <= InlineRows || Environment.ProcessorCount == 1
                ? await ReadInlineAsync(batches, instantLeaves).ConfigureAwait(false)
                : await ReadSideBySideAsync(batches, instantLeaves, async).ConfigureAwait(false);
        }
        catch (Exception e) when (e is ParquetFormatException or NotSupportedException)
        {
            throw new DeltaException($"The checkpoint file {path} cannot be read: {e.Message}", e);
        }
        catch (FileNotFoundException e)
        {
            throw new DeltaException($"The checkpoint file {path} disappeared while reading the log.", e);
        }
    }

    private static async ValueTask<List<DeltaAction>> ReadInlineAsync(IAsyncEnumerable<RecordBatch> batches, IReadOnlySet<string>? instantLeaves)
    {
        using var converter = new Converter(instantLeaves);
        List<DeltaAction> actions = [];
        await foreach (RecordBatch batch in batches.ConfigureAwait(false))
        {
            using (batch) converter.Read(batch, actions);
        }
        return actions;
    }

    /// <summary>
    /// Decodes the batches here and makes their actions on the thread pool, at most one batch per core in flight. The
    /// first failure in row order is thrown (as reading the batches one by one would throw it), once every batch in
    /// flight is done. A blocking read makes them as work items instead (a helper of the pool, else this thread, which
    /// runs the oldest when no slot is free, and at the end those no helper has started): never waits for the pool.
    /// </summary>
    private static async ValueTask<List<DeltaAction>> ReadSideBySideAsync(IAsyncEnumerable<RecordBatch> batches, IReadOnlySet<string>? instantLeaves,
        bool async)
    {
        int width = Environment.ProcessorCount;
        using var slots = new SemaphoreSlim(width);
        WorkGroup? items = async ? null : new WorkGroup(new WorkBudget(width));
        Queue<Work> inFlight = [];
        var idle = new ConcurrentBag<Converter>();
        List<Converter> made = [];
        List<Part> parts = [];
        ExceptionDispatchInfo? decodeFailure = null;
        int failed = 0;
        IAsyncEnumerator<RecordBatch> source = batches.GetAsyncEnumerator();
        try
        {
            while (true)
            {
                if (async) await slots.WaitAsync().ConfigureAwait(false);
                else
                    while (inFlight.Count >= width) items!.Wait(inFlight.Dequeue()); // its failure is its part's
                RecordBatch batch;
                try
                {
                    if (Volatile.Read(ref failed) != 0 || !await source.MoveNextAsync().ConfigureAwait(false))
                    {
                        if (async) slots.Release();
                        break;
                    }
                    batch = source.Current;
                }
                catch (Exception e)
                {
                    if (async) slots.Release();
                    decodeFailure = ExceptionDispatchInfo.Capture(e);
                    break;
                }
                if (!idle.TryTake(out Converter? converter)) made.Add(converter = new Converter(instantLeaves));
                var part = new Part(batch.Length);
                parts.Add(part);
                if (async) part.Done = Task.Run(() => Read(batch, converter, part, slots));
                else inFlight.Enqueue(items!.Fork(() => Read(batch, converter, part, null)));
            }
        }
        finally
        {
            // Nothing the batches use is freed while one is read; the parts never throw.
            if (async) await Task.WhenAll(parts.Select(static p => p.Done)).ConfigureAwait(false);
            else
                while (inFlight.TryDequeue(out Work? work)) items!.Wait(work);
            await source.DisposeAsync().ConfigureAwait(false);
            foreach (Converter converter in made) converter.Dispose();
        }

        foreach (Part part in parts) part.Failure?.Throw();
        decodeFailure?.Throw();
        List<DeltaAction> actions = new(parts.Sum(static p => p.Actions.Count));
        foreach (Part part in parts) actions.AddRange(part.Actions);
        return actions;

        void Read(RecordBatch batch, Converter converter, Part part, SemaphoreSlim? slot)
        {
            try
            {
                using (batch) converter.Read(batch, part.Actions);
            }
            catch (Exception e)
            {
                part.Failure = ExceptionDispatchInfo.Capture(e);
                Volatile.Write(ref failed, 1);
            }
            finally
            {
                idle.Add(converter);
                slot?.Release();
            }
        }
    }

    /// <summary>The actions of one batch, or its failure.</summary>
    private sealed class Part(int rows)
    {
        public List<DeltaAction> Actions { get; } = new(rows);

        public Task Done { get; set; } = Task.CompletedTask;

        public ExceptionDispatchInfo? Failure { get; set; }
    }

    /// <summary>
    /// Makes actions from batches on one thread at a time: what the adds share (statistics bytes, partition maps) and
    /// the writer of <c>stats_parsed</c> text are its own.
    /// </summary>
    private sealed class Converter(IReadOnlySet<string>? instantLeaves) : IDisposable
    {
        private readonly ParsedStatsText? _stats = instantLeaves is null ? null : new ParsedStatsText(instantLeaves);
        private readonly CheckpointActions.Shared _shared = new();

        public void Read(RecordBatch batch, List<DeltaAction> actions) => CheckpointActions.Read(batch, _stats, _shared, actions);

        public void Dispose()
        {
            _stats?.Dispose();
            _shared.Dispose();
        }
    }

    private static async ValueTask<ParquetFile> OpenAsync(IFileSystem fileSystem, string path, long size, bool async, CancellationToken cancellationToken)
    {
        FileSystemRandomAccess? source = null;
        if (size <= 0 && fileSystem is ITailReadable { CanReadTails: true } tails)
        {
            // The end read once: the size, and the footer the file opens with (served from the tail it holds).
            FileTail end = await tails.ReadTailAsync(path, ParquetMetadata.TailGuess, async, cancellationToken).ConfigureAwait(false)
                           ?? throw new FileNotFoundException($"{path} does not exist.", path);
            source = new FileSystemRandomAccess(fileSystem, path, end.Size, end.Version, end);
        }
        else if (size > 0) source = new FileSystemRandomAccess(fileSystem, path, size);
        // The file owns the source (and the tail it holds): disposed with it, or when opening fails.
        if (source is not null) return await ParquetFile.OpenOwnedAsync(source, null, null, async, cancellationToken).ConfigureAwait(false);

        // No size to go by (a sidecar the log gives none for, on a store that cannot read tails): the whole file.
        FileBytes bytes = await fileSystem.ReadFileAsync(path, async, cancellationToken).ConfigureAwait(false)
                          ?? throw new FileNotFoundException($"{path} does not exist.", path);
        return ParquetFile.Open(bytes.Memory, owner: bytes); // the file frees the bytes
    }

    /// <summary>The column paths to read: the action columns the file has, whole, except the typed copies in <c>add</c>.</summary>
    private static List<string[]> Projection(Apache.Arrow.Schema schema, CheckpointContent content)
    {
        List<string[]> paths = [];
        foreach (string column in content == CheckpointContent.All ? CheckpointActions.Columns : ["metaData", "protocol"])
        {
            Field? field = schema.FieldsList.FirstOrDefault(f => f.Name == column);
            if (field is null) continue;
            if (column == "add" && field.DataType is Apache.Arrow.Types.StructType add)
            {
                bool hasText = add.Fields.Any(static f => f.Name == "stats");
                foreach (Field child in add.Fields)
                {
                    if (child.Name == "partitionValues_parsed" || (hasText && child.Name == "stats_parsed")) continue;
                    paths.Add(["add", child.Name]);
                }
            }
            else
            {
                paths.Add([column]);
            }
        }
        return paths;
    }

    /// <summary>The leaves of <c>add.stats_parsed</c> stored as INT96 (Spark's timestamps), by their path inside it joined with <c>\0</c>.</summary>
    private static HashSet<string> Int96StatsLeaves(ParquetFile file)
    {
        HashSet<string> leaves = new(StringComparer.Ordinal);
        foreach (var leaf in file.Tree.Leaves)
        {
            if (leaf.Element.Type == ParquetType.Int96 && leaf.Path is ["add", "stats_parsed", _, ..])
                leaves.Add(string.Join('\0', leaf.Path[2..]));
        }
        return leaves;
    }
}
