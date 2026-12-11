using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>How a dataset of Avro files is written: the dataset's options, and those of each file.</summary>
public sealed record AvroDatasetWriteOptions : DatasetWriteOptions
{
    /// <summary>
    /// The options of each file (compression, block size, record name, metadata, a given writer schema). The dataset
    /// decides <see cref="AvroWriteOptions.LeaveOpen"/>.
    /// </summary>
    public AvroWriteOptions Writer { get; init; } = new();
}

/// <summary>
/// Writes record batches as a dataset of Avro object container files (<c>.avro</c>) under a path (a directory, or a
/// prefix of a store): Hive partitions by <see cref="DatasetWriteOptions.PartitionBy"/>, files cut by rows and size, named apart from any other
/// write's, published whole. Files there already are refused, kept or replaced
/// (<see cref="DatasetWriteOptions.ExistingData"/>). A failed write deletes what it published
/// (<see cref="DatasetWriteException"/> lists what it could not). One thread at a time.
/// </summary>
/// <remarks>
/// Batches are the caller's: each may be disposed once <see cref="Write(RecordBatch)"/> returns. The rows a file takes
/// are encoded into its blocks as they come. The asynchronous methods group and encode the rows on the
/// calling thread and await the store's work (the files published, listed, deleted); a file's bytes go into its
/// stream blocking (a cloud file waits there while its parts are uploading).
/// </remarks>
public sealed class AvroDatasetWriter : IDisposable, IAsyncDisposable
{
    private readonly DatasetWriting<DatasetWrittenFile> _writing;

    private AvroDatasetWriter(DatasetWriting<DatasetWrittenFile> writing) => _writing = writing;

    /// <summary>Starts a write of a dataset under <paramref name="path"/> (a path of <see cref="DatasetWriteOptions.Store"/>).</summary>
    /// <exception cref="IOException">Files are there already (<see cref="ExistingData.Error"/>).</exception>
    public static AvroDatasetWriter Create(string path, Schema schema, AvroDatasetWriteOptions? options = null) =>
        new(DualMode.Sync(StartAsync(path, schema, options ?? new AvroDatasetWriteOptions(), default)));

    /// <inheritdoc cref="Create"/>
    public static async Task<AvroDatasetWriter> CreateAsync(string path, Schema schema, AvroDatasetWriteOptions? options = null,
        CancellationToken cancellationToken = default)
        => new(await StartAsync(path, schema, options ?? new AvroDatasetWriteOptions(), cancellationToken).ConfigureAwait(false));

    /// <summary>Starts the dataset write of Avro files (the typed writer's too).</summary>
    internal static async ValueTask<DatasetWriting<DatasetWrittenFile>> StartAsync(string path, Schema schema, AvroDatasetWriteOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options.Writer, nameof(options.Writer));
        return await DatasetWriting<DatasetWrittenFile>.CreateAsync(path, schema, options, new AvroFileFormat(options.Writer),
            static f => new DatasetWrittenFile(f.Path, f.Rows, f.Bytes, f.Partition.Values), cancellationToken).ConfigureAwait(false);
    }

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
    public DatasetWriteResult<DatasetWrittenFile> Complete() => _writing.Complete();

    /// <inheritdoc cref="Complete"/>
    public Task<DatasetWriteResult<DatasetWrittenFile>> CompleteAsync(CancellationToken cancellationToken = default) =>
        _writing.CompleteAsync(useAsync: true, cancellationToken).AsTask();

    /// <summary>Gives the write up: nothing of it stays (files that cannot be deleted are listed by a <see cref="DatasetWriteException"/>).</summary>
    public void Abort() => _writing.Abort();

    /// <inheritdoc cref="Abort"/>
    public Task AbortAsync() => _writing.AbortAsync(useAsync: true).AsTask();

    /// <summary>Gives the write up unless it completed.</summary>
    public void Dispose() => _writing.Dispose();

    /// <inheritdoc cref="Dispose"/>
    public ValueTask DisposeAsync() => _writing.DisposeAsync(useAsync: true);

    /// <summary>Writes the batches as a dataset under <paramref name="path"/>, in one call.</summary>
    public static DatasetWriteResult<DatasetWrittenFile> Write(string path, Schema schema, IEnumerable<RecordBatch> batches, AvroDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(batches);
        using AvroDatasetWriter writer = Create(path, schema, options);
        foreach (RecordBatch batch in batches) writer.Write(batch);
        return writer.Complete();
    }

    /// <inheritdoc cref="Write(string, Schema, IEnumerable{RecordBatch}, AvroDatasetWriteOptions?)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteAsync(string path, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        AvroDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(batches);
        await using AvroDatasetWriter writer = await CreateAsync(path, schema, options, cancellationToken).ConfigureAwait(false);
        await foreach (RecordBatch batch in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
            await writer.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
        return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes rows of <typeparamref name="T"/> as a dataset under <paramref name="path"/>, in one call (<see cref="AvroDatasetWriter{T}"/>).</summary>
    public static DatasetWriteResult<DatasetWrittenFile> WriteRows<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        IEnumerable<T> rows, AvroDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        using AvroDatasetWriter<T> writer = AvroDatasetWriter<T>.Create(path, options);
        writer.WriteRows(rows);
        return writer.Complete();
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, AvroDatasetWriteOptions?)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IEnumerable<T> rows, AvroDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        await using AvroDatasetWriter<T> writer = await AvroDatasetWriter<T>.CreateAsync(path, options, cancellationToken).ConfigureAwait(false);
        await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
        return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, AvroDatasetWriteOptions?)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IAsyncEnumerable<T> rows, AvroDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        await using AvroDatasetWriter<T> writer = await AvroDatasetWriter<T>.CreateAsync(path, options, cancellationToken).ConfigureAwait(false);
        await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
        return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }
}
