using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Csv;

/// <summary>
/// How a dataset of CSV files is written: the dataset's options, and those of each file. The partition columns are
/// written into the files too by default (<see cref="DatasetWriteOptions.IncludePartitionColumns"/>): dataframe engines
/// that read CSV without Hive partitions (some engines do) then keep them; every engine reads them either way.
/// </summary>
public sealed record CsvDatasetWriteOptions : DatasetWriteOptions
{
    /// <summary>The options of a dataset write of CSV files, the partition columns written into the files.</summary>
    public CsvDatasetWriteOptions() => IncludePartitionColumns = true;

    /// <summary>
    /// The options of each file (header, separator, quoting, formats, encoding, compression). The dataset decides
    /// <see cref="CsvWriteOptions.MaxDegreeOfParallelism"/> (<see cref="DatasetWriteOptions.MaxDegreeOfParallelism"/>)
    /// and <see cref="CsvWriteOptions.LeaveOpen"/>; <see cref="CsvWriteOptions.BatchOwnership"/> stays
    /// <see cref="BatchOwnership.Caller"/> (the files take rows of the caller's batches).
    /// </summary>
    public CsvWriteOptions Writer { get; init; } = new();
}

/// <summary>
/// Writes record batches as a dataset of CSV files under a path (a directory, or a prefix of a store): <c>.csv</c>,
/// gzip or Zstandard compressed (<c>.csv.gz</c>, <c>.csv.zst</c>) as <see cref="CsvDatasetWriteOptions.Writer"/> says,
/// each with its own header; Hive partitions by the columns <see cref="DatasetWriteOptions.PartitionBy"/> names
/// (<c>key=value</c> directories, the columns kept in the files unless
/// <see cref="DatasetWriteOptions.IncludePartitionColumns"/> is turned off); files cut by rows and size, named apart from
/// any other write's, published whole. Files there already are refused, kept or replaced
/// (<see cref="DatasetWriteOptions.ExistingData"/>). A failed write deletes what it published
/// (<see cref="DatasetWriteException"/> lists what it could not). One thread at a time.
/// </summary>
/// <remarks>
/// Batches are the caller's: each may be disposed once <see cref="Write(RecordBatch)"/> returns. Each file's rows are
/// written as <see cref="CsvWriter"/> writes them. The asynchronous methods group and encode the rows on the
/// calling thread and await the store's work (the files published, listed, deleted); a file's bytes go into its
/// stream blocking (a cloud file waits there while its parts are uploading).
/// </remarks>
public sealed class CsvDatasetWriter : IDisposable, IAsyncDisposable
{
    private readonly DatasetWriting<DatasetWrittenFile> _writing;

    private CsvDatasetWriter(DatasetWriting<DatasetWrittenFile> writing) => _writing = writing;

    /// <summary>Starts a write of a dataset under <paramref name="path"/> (a path of <see cref="DatasetWriteOptions.Store"/>).</summary>
    /// <exception cref="IOException">Files are there already (<see cref="ExistingData.Error"/>).</exception>
    /// <exception cref="NotSupportedException">The schema has a column CSV cannot hold (binary, nested, a time zone not known).</exception>
    public static CsvDatasetWriter Create(string path, Schema schema, CsvDatasetWriteOptions? options = null) =>
        new(DualMode.Sync(StartAsync(path, schema, options ?? new CsvDatasetWriteOptions(), default)));

    /// <inheritdoc cref="Create"/>
    public static async Task<CsvDatasetWriter> CreateAsync(string path, Schema schema, CsvDatasetWriteOptions? options = null,
        CancellationToken cancellationToken = default)
        => new(await StartAsync(path, schema, options ?? new CsvDatasetWriteOptions(), cancellationToken).ConfigureAwait(false));

    /// <summary>Starts the dataset write of CSV files (the typed writer's too).</summary>
    internal static async ValueTask<DatasetWriting<DatasetWrittenFile>> StartAsync(string path, Schema schema, CsvDatasetWriteOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options.Writer, nameof(options.Writer));
        options.Writer.Validate();
        if (options.Writer.BatchOwnership != BatchOwnership.Caller)
            throw new ArgumentException("The files of a dataset take rows of the caller's batches: leave Writer.BatchOwnership as Caller.", nameof(options));
        return await DatasetWriting<DatasetWrittenFile>.CreateAsync(path, schema, options, new CsvFileFormat(options.Writer, schema),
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
    public static DatasetWriteResult<DatasetWrittenFile> Write(string path, Schema schema, IEnumerable<RecordBatch> batches, CsvDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(batches);
        using CsvDatasetWriter writer = Create(path, schema, options);
        foreach (RecordBatch batch in batches) writer.Write(batch);
        return writer.Complete();
    }

    /// <inheritdoc cref="Write(string, Schema, IEnumerable{RecordBatch}, CsvDatasetWriteOptions?)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteAsync(string path, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        CsvDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(batches);
        await using CsvDatasetWriter writer = await CreateAsync(path, schema, options, cancellationToken).ConfigureAwait(false);
        await foreach (RecordBatch batch in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
            await writer.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
        return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes rows of <typeparamref name="T"/> as a dataset under <paramref name="path"/>, in one call (<see cref="CsvDatasetWriter{T}"/>).</summary>
    public static DatasetWriteResult<DatasetWrittenFile> WriteRows<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        IEnumerable<T> rows, CsvDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        using CsvDatasetWriter<T> writer = CsvDatasetWriter<T>.Create(path, options);
        writer.WriteRows(rows);
        return writer.Complete();
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, CsvDatasetWriteOptions?)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IEnumerable<T> rows, CsvDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        await using CsvDatasetWriter<T> writer = await CsvDatasetWriter<T>.CreateAsync(path, options, cancellationToken).ConfigureAwait(false);
        await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
        return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, CsvDatasetWriteOptions?)"/>
    public static async Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IAsyncEnumerable<T> rows, CsvDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        await using CsvDatasetWriter<T> writer = await CsvDatasetWriter<T>.CreateAsync(path, options, cancellationToken).ConfigureAwait(false);
        await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
        return await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }
}
