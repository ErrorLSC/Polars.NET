using Apache.Arrow;

namespace Kaminari.Seseragi.Files.IO.Writing;

/// <summary>
/// A writer of record batches into one output (CSV, JSON, Arrow IPC): batches written, then the output completed, or
/// given up. What the one-call writes and the typed writers drive.
/// </summary>
internal interface IBatchWriter
{
    /// <summary>Whether batches can still be written (not completed, aborted, failed or disposed).</summary>
    bool IsWritable { get; }

    /// <summary>Writes a batch.</summary>
    void Write(RecordBatch batch);

    /// <inheritdoc cref="Write"/>
    ValueTask WriteAsync(RecordBatch batch, CancellationToken cancellationToken = default);

    /// <summary>Completes the output.</summary>
    void Complete();

    /// <inheritdoc cref="Complete"/>
    ValueTask CompleteAsync(CancellationToken cancellationToken = default);

    /// <summary>Gives the output up: it cannot be completed.</summary>
    void Abort();
}

/// <summary>What the batch writers share: their one-call writes, and the sink their typed writers hand batches to.</summary>
internal static class BatchWriters
{
    /// <summary>Refuses an ownership that is none of the two.</summary>
    public static void Check(BatchOwnership ownership)
    {
        if (!Enum.IsDefined(ownership)) throw new ArgumentOutOfRangeException(nameof(ownership), ownership, "Unknown batch ownership.");
    }

    /// <summary>Writes every batch and completes the output; a failure gives the output up and is rethrown.</summary>
    public static void WriteAll(IBatchWriter writer, IEnumerable<RecordBatch> batches)
    {
        ArgumentNullException.ThrowIfNull(batches);
        try
        {
            foreach (RecordBatch batch in batches) writer.Write(batch);
            writer.Complete();
        }
        catch
        {
            writer.Abort();
            throw;
        }
    }

    /// <inheritdoc cref="WriteAll"/>
    public static async Task WriteAllAsync(IBatchWriter writer, IAsyncEnumerable<RecordBatch> batches, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(batches);
        try
        {
            await foreach (RecordBatch batch in batches.WithCancellation(ct).ConfigureAwait(false)) await writer.WriteAsync(batch, ct).ConfigureAwait(false);
            await writer.CompleteAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            writer.Abort();
            throw;
        }
    }

    /// <summary>
    /// Writes every batch to the file <paramref name="writer"/> made at <paramref name="path"/>, completes and closes it; a
    /// failure (the source's, a value's, the disk's) deletes the partial file and is rethrown: a text cut between two rows
    /// would read as a complete one.
    /// </summary>
    public static void WriteFile<TWriter>(TWriter writer, string path, IEnumerable<RecordBatch> batches) where TWriter : IBatchWriter, IDisposable
    {
        try
        {
            WriteAll(writer, batches);
        }
        catch
        {
            writer.Dispose();
            File.Delete(path);
            throw;
        }
        writer.Dispose();
    }

    /// <inheritdoc cref="WriteFile"/>
    public static async Task WriteFileAsync<TWriter>(TWriter writer, string path, IAsyncEnumerable<RecordBatch> batches, CancellationToken ct)
        where TWriter : IBatchWriter, IAsyncDisposable
    {
        try
        {
            await WriteAllAsync(writer, batches, ct).ConfigureAwait(false);
        }
        catch
        {
            await writer.DisposeAsync().ConfigureAwait(false);
            File.Delete(path);
            throw;
        }
        await writer.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// A batch writer as the sink of a typed writer's batches: the writer owns them (several are encoded side by side).
    /// A batch is not cancelled once handed over: its rows are counted already (a write that gave up waiting would drop
    /// them while the output goes on); cancellation stops the rows at their source.
    /// </summary>
    public sealed class Sink(IBatchWriter writer) : IBatchSink
    {
        public bool IsWritable => writer.IsWritable;

        public bool TakesBatches => true;

        public void Abort() => writer.Abort();

        public ValueTask WriteAsync(RecordBatch batch, bool useAsync, CancellationToken ct)
        {
            if (useAsync) return writer.WriteAsync(batch, CancellationToken.None);
            writer.Write(batch);
            return ValueTask.CompletedTask;
        }
    }
}
