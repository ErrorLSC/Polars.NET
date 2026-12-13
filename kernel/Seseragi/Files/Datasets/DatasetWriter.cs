using Apache.Arrow;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// A write of record batches as a dataset of files under a path (a directory, or a prefix of a store), whatever the
/// files' format: each format's writer is one (<c>ParquetDatasetWriter</c>, <c>CsvDatasetWriter</c>, …, made by its
/// <c>Create</c> / <c>CreateAsync</c>). Batches are written, then the write completed (its files published, then,
/// replacing data, the old files deleted) or given up (what it published deleted; <see cref="DatasetWriteException"/>
/// lists what it could not). One thread at a time.
/// </summary>
/// <remarks>
/// Batches are the caller's: each may be disposed once <see cref="Write(RecordBatch)"/> returns. The asynchronous methods
/// group and encode the rows on the calling thread and await the store's work (the files published, listed, deleted); a
/// file's bytes go into its stream blocking (a cloud file waits there while its parts are uploading). A cancellation
/// asked for before a batch is taken, or before the completion publishes the files, gives the write up (what it published
/// deleted) and throws <see cref="OperationCanceledException"/>; once the files are being published, the write completes.
/// </remarks>
/// <typeparam name="TFile">What the write reports of each file it published.</typeparam>
public abstract class DatasetWriter<TFile> : IDisposable, IAsyncDisposable where TFile : DatasetWrittenFile
{
    private readonly DatasetWriting<TFile> _writing;

    private protected DatasetWriter(DatasetWriting<TFile> writing) => _writing = writing;

    /// <summary>The schema of the batches written.</summary>
    public Schema Schema => _writing.Schema;

    /// <summary>The write's id (in the files' default names).</summary>
    public string WriteId => _writing.WriteId;

    /// <summary>Writes a batch's rows (the caller keeps the batch).</summary>
    /// <exception cref="ArgumentException">The batch's columns are not the schema's (nothing is written; the write goes on).</exception>
    public void Write(RecordBatch batch) => _writing.Write(batch);

    /// <inheritdoc cref="Write(RecordBatch)"/>
    public Task WriteAsync(RecordBatch batch, CancellationToken cancellationToken = default) => _writing.WriteAsync(batch, useAsync: true, cancellationToken).AsTask();

    /// <summary>Completes the write: the files closed and published (then, replacing data, the old files deleted).</summary>
    public DatasetWriteResult<TFile> Complete() => _writing.Complete();

    /// <inheritdoc cref="Complete"/>
    public Task<DatasetWriteResult<TFile>> CompleteAsync(CancellationToken cancellationToken = default) =>
        _writing.CompleteAsync(useAsync: true, cancellationToken).AsTask();

    /// <summary>Gives the write up: nothing of it stays (files that cannot be deleted are listed by a <see cref="DatasetWriteException"/>).</summary>
    public void Abort() => _writing.Abort();

    /// <inheritdoc cref="Abort"/>
    public Task AbortAsync() => _writing.AbortAsync(useAsync: true).AsTask();

    /// <summary>Gives the write up unless it completed.</summary>
    public void Dispose() => _writing.Dispose();

    /// <inheritdoc cref="Dispose"/>
    public ValueTask DisposeAsync() => _writing.DisposeAsync(useAsync: true);

    /// <summary>Writes the batches with a writer just made, completes it, and lets it go (the one-call writes of each format).</summary>
    internal static DatasetWriteResult<TFile> WriteAll(DatasetWriter<TFile> writer, IEnumerable<RecordBatch> batches)
    {
        using (writer)
        {
            foreach (RecordBatch batch in batches) writer.Write(batch);
            return writer.Complete();
        }
    }

    /// <inheritdoc cref="WriteAll"/>
    internal static async Task<DatasetWriteResult<TFile>> WriteAllAsync<TWriter>(Task<TWriter> creating, IAsyncEnumerable<RecordBatch> batches,
        CancellationToken ct) where TWriter : DatasetWriter<TFile>
    {
        TWriter writer = await creating.ConfigureAwait(false);
        await using var writerDisposal = writer.ConfigureAwait(false);
        await foreach (RecordBatch batch in batches.WithCancellation(ct).ConfigureAwait(false)) await writer.WriteAsync(batch, ct).ConfigureAwait(false);
        return await writer.CompleteAsync(ct).ConfigureAwait(false);
    }
}
