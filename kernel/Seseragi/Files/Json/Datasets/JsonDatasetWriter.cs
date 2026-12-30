using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Json;

/// <summary>
/// Writes record batches as a dataset of JSON files under a path (a directory, or a prefix of a store): newline-delimited
/// (<c>.jsonl</c>) or documents (<c>.json</c>), gzip or Zstandard compressed (<c>.gz</c>, <c>.zst</c>) as
/// <see cref="JsonWriteOptions.Compression"/> says; Hive partitions by the columns
/// <see cref="DatasetWriteOptions.PartitionBy"/> names (<c>key=value</c> directories, the columns kept in the files
/// unless <see cref="DatasetWriteOptions.IncludePartitionColumns"/> is turned off); files cut by rows and size, named apart from any
/// other write's, published whole. Files there already are refused, kept or replaced
/// (<see cref="DatasetWriteOptions.ExistingData"/>). A failed write deletes what it published
/// (<see cref="DatasetWriteException"/> lists what it could not). One thread at a time.
/// </summary>
/// <remarks>
/// Each file's rows are
/// written as <see cref="JsonWriter"/> writes them.
/// The rest (batches the caller's, the asynchronous methods, cancellation) is <see cref="DatasetWriter{TFile}"/>'s.
/// </remarks>
public sealed class JsonDatasetWriter : DatasetWriter<DatasetWrittenFile>
{
    private JsonDatasetWriter(DatasetWriting<DatasetWrittenFile> writing) : base(writing)
    {
    }

    /// <summary>Starts a write of a dataset under <paramref name="path"/> (a path of <see cref="DatasetWriteOptions.Store"/>).</summary>
    /// <exception cref="IOException">Files are there already (<see cref="ExistingData.Error"/>).</exception>
    public static JsonDatasetWriter Create(string path, Schema schema, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        new(DualMode.Sync(StartAsync(path, schema, options ?? new(), dataset ?? new(), default)));

    /// <inheritdoc cref="Create"/>
    public static async Task<JsonDatasetWriter> CreateAsync(string path, Schema schema, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null,
        CancellationToken cancellationToken = default)
        => new(await StartAsync(path, schema, options ?? new(), dataset ?? new(), cancellationToken).ConfigureAwait(false));

    /// <summary>Starts the dataset write of JSON files (the typed writer's too).</summary>
    internal static async ValueTask<DatasetWriting<DatasetWrittenFile>> StartAsync(string path, Schema schema, JsonWriteOptions options, DatasetWriteOptions dataset,
        CancellationToken cancellationToken)
    {
        options.Validate();
        return await DatasetWriting<DatasetWrittenFile>.CreateAsync(path, schema, dataset, options.MaxDegreeOfParallelism, new JsonFileFormat(options, schema),
            static f => new DatasetWrittenFile(f.Path, f.Rows, f.Bytes, f.Partition.Values), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes the batches as a dataset under <paramref name="path"/>, in one call.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static DatasetWriteResult<DatasetWrittenFile> Write(string path, Schema schema, IEnumerable<RecordBatch> batches, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAll(Create(path, schema, options, dataset), batches);
    }

    /// <inheritdoc cref="Write(string, Schema, IEnumerable{RecordBatch}, JsonWriteOptions?, DatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteAsync(string path, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAllAsync(CreateAsync(path, schema, options, dataset, cancellationToken), batches, cancellationToken);
    }

    /// <summary>Writes rows of <typeparamref name="T"/> as a dataset under <paramref name="path"/>, in one call (<see cref="JsonDatasetWriter{T}"/>).</summary>
    public static DatasetWriteResult<DatasetWrittenFile> WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        IEnumerable<T> rows, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAll(JsonDatasetWriter<T>.Create(path, options, dataset), rows);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, JsonWriteOptions?, DatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IEnumerable<T> rows, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAllAsync(JsonDatasetWriter<T>.CreateAsync(path, options, dataset, cancellationToken), rows, cancellationToken);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, JsonWriteOptions?, DatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IAsyncEnumerable<T> rows, JsonWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAllAsync(JsonDatasetWriter<T>.CreateAsync(path, options, dataset, cancellationToken), rows, cancellationToken);
    }
}
