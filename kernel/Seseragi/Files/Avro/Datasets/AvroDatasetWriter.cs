using Kaminari.Sazanami.Data.Generated;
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
/// The rows a file takes
/// are encoded into its blocks as they come.
/// The rest (batches the caller's, the asynchronous methods, cancellation) is <see cref="DatasetWriter{TFile}"/>'s.
/// </remarks>
public sealed class AvroDatasetWriter : DatasetWriter<DatasetWrittenFile>
{
    private AvroDatasetWriter(DatasetWriting<DatasetWrittenFile> writing) : base(writing)
    {
    }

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

    /// <summary>Writes the batches as a dataset under <paramref name="path"/>, in one call.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static DatasetWriteResult<DatasetWrittenFile> Write(string path, Schema schema, IEnumerable<RecordBatch> batches, AvroDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAll(Create(path, schema, options), batches);
    }

    /// <inheritdoc cref="Write(string, Schema, IEnumerable{RecordBatch}, AvroDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteAsync(string path, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        AvroDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAllAsync(CreateAsync(path, schema, options, cancellationToken), batches, cancellationToken);
    }

    /// <summary>Writes rows of <typeparamref name="T"/> as a dataset under <paramref name="path"/>, in one call (<see cref="AvroDatasetWriter{T}"/>).</summary>
    public static DatasetWriteResult<DatasetWrittenFile> WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        IEnumerable<T> rows, AvroDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAll(AvroDatasetWriter<T>.Create(path, options), rows);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, AvroDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IEnumerable<T> rows, AvroDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAllAsync(AvroDatasetWriter<T>.CreateAsync(path, options, cancellationToken), rows, cancellationToken);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, AvroDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IAsyncEnumerable<T> rows, AvroDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAllAsync(AvroDatasetWriter<T>.CreateAsync(path, options, cancellationToken), rows, cancellationToken);
    }
}
