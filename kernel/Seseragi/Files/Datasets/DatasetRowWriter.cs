using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// A write of rows of <typeparamref name="T"/> (records, classes, structs, F# records) as a dataset of files, whatever the
/// files' format: each format's typed writer is one (<c>ParquetDatasetWriter&lt;T&gt;</c>, <c>CsvDatasetWriter&lt;T&gt;</c>,
/// …), writing the rows as that format's <see cref="DatasetWriter{TFile}"/> writes record batches. The rows are gathered
/// into batches in native memory, each written and freed; the files depend on the rows alone, not on how they were passed
/// nor on the threads. The rows of an array or a <see cref="List{T}"/> are turned into batches on up to
/// the file options' <c>MaxDegreeOfParallelism</c> threads at once; rows given one by one or by a lazy sequence
/// are read as they come, on the caller's thread. One thread at a time.
/// </summary>
/// <remarks>
/// A row the layout refuses (a decimal that does not fit exactly, a value outside its enum) gives the write up: the files
/// it published are deleted (those that cannot be are listed by a <see cref="DatasetWriteException"/> whose inner
/// exception is the refusal), and later calls throw. A null row is refused alone (the write goes on). Disposing a writer
/// that did not complete gives the write up. The asynchronous methods and cancellation are as
/// <see cref="DatasetWriter{TFile}"/>'s; a cancellation stops the rows at their source (the rows handed over are written).
/// </remarks>
/// <typeparam name="T">The rows' type.</typeparam>
/// <typeparam name="TFile">What the write reports of each file it published.</typeparam>
public abstract class DatasetRowWriter<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T, TFile> : IDisposable, IAsyncDisposable
    where TFile : DatasetWrittenFile
{
    private readonly DatasetWriting<TFile> _writing;
    private readonly DatasetRows<T, TFile> _rows;

    /// <param name="writing">The dataset write.</param>
    /// <param name="options">Its options.</param>
    /// <param name="threads">The most threads that make batches.</param>
    /// <param name="format">The format's name, for messages.</param>
    /// <param name="batchRows">The rows of a batch.</param>
    private protected DatasetRowWriter(DatasetWriting<TFile> writing, DatasetWriteOptions options, int threads, string format, int batchRows)
    {
        _writing = writing;
        _rows = new DatasetRows<T, TFile>(writing, options, threads, format, batchRows);
    }

    /// <summary>The Arrow schema the rows are written with.</summary>
    public Schema Schema => _writing.Schema;

    /// <summary>
    /// The partition columns' types, for reading the dataset back (<see cref="DatasetOptions.PartitionSchema"/>): the
    /// paths hold text alone. An enum's column is its member names (strings). Null without partitions.
    /// </summary>
    public Schema? PartitionSchema => _rows.PartitionSchema;

    /// <summary>The write's id (in the files' default names).</summary>
    public string WriteId => _writing.WriteId;

    /// <summary>The rows written so far (those still gathered into the open batch included).</summary>
    public long RowCount => _rows.RowCount;

    /// <summary>Adds a row.</summary>
    /// <exception cref="ArgumentException"><paramref name="row"/> is null (rows of records cannot be null).</exception>
    public void WriteRow(T row) => _rows.WriteRow(row);

    /// <summary>Adds rows (an array or a <see cref="List{T}"/> is read as a span).</summary>
    /// <inheritdoc cref="WriteRow"/>
    public void WriteRows(IEnumerable<T> rows) => DualMode.Sync(_rows.WriteRowsAsync(rows, false, default));

    /// <inheritdoc cref="WriteRows"/>
    public ValueTask WriteRowsAsync(IEnumerable<T> rows, CancellationToken cancellationToken = default) => _rows.WriteRowsAsync(rows, true, cancellationToken);

    /// <inheritdoc cref="WriteRows"/>
    public ValueTask WriteRowsAsync(IAsyncEnumerable<T> rows, CancellationToken cancellationToken = default) => _rows.WriteRowsAsync(rows, cancellationToken);

    /// <summary>
    /// Completes the write: the rows not written yet written, the files closed and published (then, replacing data, the
    /// old files deleted).
    /// </summary>
    public DatasetWriteResult<TFile> Complete() => _rows.Complete();

    /// <inheritdoc cref="Complete"/>
    public Task<DatasetWriteResult<TFile>> CompleteAsync(CancellationToken cancellationToken = default) =>
        _rows.CompleteAsync(useAsync: true, cancellationToken).AsTask();

    /// <summary>Gives the write up: nothing of it stays (files that cannot be deleted are listed by a <see cref="DatasetWriteException"/>).</summary>
    public void Abort() => _rows.Abort();

    /// <inheritdoc cref="Abort"/>
    public Task AbortAsync() => _rows.AbortAsync().AsTask();

    /// <summary>Gives the write up unless it completed.</summary>
    public void Dispose() => _rows.Dispose();

    /// <inheritdoc cref="Dispose"/>
    public ValueTask DisposeAsync() => _rows.DisposeAsync(useAsync: true);

    /// <summary>Writes the rows with a writer just made, completes it, and lets it go (the one-call writes of each format).</summary>
    internal static DatasetWriteResult<TFile> WriteAll(DatasetRowWriter<T, TFile> writer, IEnumerable<T> rows)
    {
        using (writer)
        {
            writer.WriteRows(rows);
            return writer.Complete();
        }
    }

    /// <inheritdoc cref="WriteAll"/>
    internal static async Task<DatasetWriteResult<TFile>> WriteAllAsync<TWriter>(Task<TWriter> creating, IEnumerable<T> rows, CancellationToken ct)
        where TWriter : DatasetRowWriter<T, TFile>
    {
        TWriter writer = await creating.ConfigureAwait(false);
        await using var writerDisposal = writer.ConfigureAwait(false);
        await writer.WriteRowsAsync(rows, ct).ConfigureAwait(false);
        return await writer.CompleteAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc cref="WriteAll"/>
    internal static async Task<DatasetWriteResult<TFile>> WriteAllAsync<TWriter>(Task<TWriter> creating, IAsyncEnumerable<T> rows, CancellationToken ct)
        where TWriter : DatasetRowWriter<T, TFile>
    {
        TWriter writer = await creating.ConfigureAwait(false);
        await using var writerDisposal = writer.ConfigureAwait(false);
        await writer.WriteRowsAsync(rows, ct).ConfigureAwait(false);
        return await writer.CompleteAsync(ct).ConfigureAwait(false);
    }
}
