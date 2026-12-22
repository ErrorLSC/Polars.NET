using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>How a dataset of Arrow IPC files is written: the dataset's options, and those of each file.</summary>
public sealed record IpcDatasetWriteOptions : DatasetWriteOptions
{
    /// <summary>
    /// The options of each file (the file or the stream format, compression, metadata). The dataset decides
    /// <see cref="IpcWriteOptions.MaxDegreeOfParallelism"/> (<see cref="DatasetWriteOptions.MaxDegreeOfParallelism"/>)
    /// and <see cref="IpcWriteOptions.LeaveOpen"/>; <see cref="IpcWriteOptions.BatchOwnership"/> stays
    /// <see cref="BatchOwnership.Caller"/> (the files take rows of the caller's batches).
    /// </summary>
    public IpcWriteOptions Writer { get; init; } = new();
}

/// <summary>
/// Writes record batches as a dataset of Arrow IPC files under a path (a directory, or a prefix of a store): the file
/// format (<c>.arrow</c>) or the stream format (<c>.arrows</c>), files cut by rows and size, named apart from any other
/// write's, published whole. Files there already are refused, kept or replaced
/// (<see cref="DatasetWriteOptions.ExistingData"/>). A failed write deletes what it published
/// (<see cref="DatasetWriteException"/> lists what it could not). One thread at a time.
/// </summary>
/// <remarks>
/// Each batch (or the part of it a file
/// takes) becomes a record batch of a file.
/// The rest (batches the caller's, the asynchronous methods, cancellation) is <see cref="DatasetWriter{TFile}"/>'s.
/// </remarks>
public sealed class IpcDatasetWriter : DatasetWriter<DatasetWrittenFile>
{
    private IpcDatasetWriter(DatasetWriting<DatasetWrittenFile> writing) : base(writing)
    {
    }

    /// <summary>Starts a write of a dataset under <paramref name="path"/> (a path of <see cref="DatasetWriteOptions.Store"/>).</summary>
    /// <exception cref="IOException">Files are there already (<see cref="ExistingData.Error"/>).</exception>
    public static IpcDatasetWriter Create(string path, Schema schema, IpcDatasetWriteOptions? options = null) =>
        new(DualMode.Sync(StartAsync(path, schema, options ?? new IpcDatasetWriteOptions(), default)));

    /// <inheritdoc cref="Create"/>
    public static async Task<IpcDatasetWriter> CreateAsync(string path, Schema schema, IpcDatasetWriteOptions? options = null,
        CancellationToken cancellationToken = default)
        => new(await StartAsync(path, schema, options ?? new IpcDatasetWriteOptions(), cancellationToken).ConfigureAwait(false));

    /// <summary>Starts the dataset write of Arrow IPC files (the typed writer's too).</summary>
    internal static async ValueTask<DatasetWriting<DatasetWrittenFile>> StartAsync(string path, Schema schema, IpcDatasetWriteOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options.Writer, nameof(options.Writer));
        options.Writer.Validate();
        if (options.Writer.BatchOwnership != BatchOwnership.Caller)
            throw new ArgumentException("The files of a dataset take rows of the caller's batches: leave Writer.BatchOwnership as Caller.", nameof(options));
        return await DatasetWriting<DatasetWrittenFile>.CreateAsync(path, schema, options, new IpcFileFormat(options.Writer),
            static f => new DatasetWrittenFile(f.Path, f.Rows, f.Bytes, f.Partition.Values), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes the batches as a dataset under <paramref name="path"/>, in one call.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static DatasetWriteResult<DatasetWrittenFile> Write(string path, Schema schema, IEnumerable<RecordBatch> batches, IpcDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAll(Create(path, schema, options), batches);
    }

    /// <inheritdoc cref="Write(string, Schema, IEnumerable{RecordBatch}, IpcDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteAsync(string path, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        IpcDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAllAsync(CreateAsync(path, schema, options, cancellationToken), batches, cancellationToken);
    }

    /// <summary>Writes rows of <typeparamref name="T"/> as a dataset under <paramref name="path"/>, in one call (<see cref="IpcDatasetWriter{T}"/>).</summary>
    public static DatasetWriteResult<DatasetWrittenFile> WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        IEnumerable<T> rows, IpcDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAll(IpcDatasetWriter<T>.Create(path, options), rows);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, IpcDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IEnumerable<T> rows, IpcDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAllAsync(IpcDatasetWriter<T>.CreateAsync(path, options, cancellationToken), rows, cancellationToken);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, IpcDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IAsyncEnumerable<T> rows, IpcDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAllAsync(IpcDatasetWriter<T>.CreateAsync(path, options, cancellationToken), rows, cancellationToken);
    }
}
