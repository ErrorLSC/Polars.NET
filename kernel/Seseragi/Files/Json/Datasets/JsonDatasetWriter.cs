using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Json;

/// <summary>
/// How a dataset of JSON files is written: the dataset's options, and those of each file. The partition columns are
/// written into the files too by default (<see cref="DatasetWriteOptions.IncludePartitionColumns"/>): dataframe engines
/// that read JSON without Hive partitions (some engines do) then keep them; every engine reads them either way.
/// </summary>
public sealed record JsonDatasetWriteOptions : DatasetWriteOptions
{
    /// <summary>The options of a dataset write of JSON files, the partition columns written into the files.</summary>
    public JsonDatasetWriteOptions() => IncludePartitionColumns = true;

    /// <summary>
    /// The options of each file (lines or documents, compression). The dataset decides
    /// <see cref="JsonWriteOptions.MaxDegreeOfParallelism"/> (<see cref="DatasetWriteOptions.MaxDegreeOfParallelism"/>)
    /// and <see cref="JsonWriteOptions.LeaveOpen"/>; <see cref="JsonWriteOptions.BatchOwnership"/> stays
    /// <see cref="BatchOwnership.Caller"/> (the files take rows of the caller's batches).
    /// </summary>
    public JsonWriteOptions Writer { get; init; } = new();
}

/// <summary>
/// Writes record batches as a dataset of JSON files under a path (a directory, or a prefix of a store): newline-delimited
/// (<c>.jsonl</c>) or documents (<c>.json</c>), gzip or Zstandard compressed (<c>.gz</c>, <c>.zst</c>) as
/// <see cref="JsonDatasetWriteOptions.Writer"/> says; Hive partitions by the columns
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
    public static JsonDatasetWriter Create(string path, Schema schema, JsonDatasetWriteOptions? options = null) =>
        new(DualMode.Sync(StartAsync(path, schema, options ?? new JsonDatasetWriteOptions(), default)));

    /// <inheritdoc cref="Create"/>
    public static async Task<JsonDatasetWriter> CreateAsync(string path, Schema schema, JsonDatasetWriteOptions? options = null,
        CancellationToken cancellationToken = default)
        => new(await StartAsync(path, schema, options ?? new JsonDatasetWriteOptions(), cancellationToken).ConfigureAwait(false));

    /// <summary>Starts the dataset write of JSON files (the typed writer's too).</summary>
    internal static async ValueTask<DatasetWriting<DatasetWrittenFile>> StartAsync(string path, Schema schema, JsonDatasetWriteOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options.Writer, nameof(options.Writer));
        options.Writer.Validate();
        if (options.Writer.BatchOwnership != BatchOwnership.Caller)
            throw new ArgumentException("The files of a dataset take rows of the caller's batches: leave Writer.BatchOwnership as Caller.", nameof(options));
        return await DatasetWriting<DatasetWrittenFile>.CreateAsync(path, schema, options, new JsonFileFormat(options.Writer, schema),
            static f => new DatasetWrittenFile(f.Path, f.Rows, f.Bytes, f.Partition.Values), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes the batches as a dataset under <paramref name="path"/>, in one call.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static DatasetWriteResult<DatasetWrittenFile> Write(string path, Schema schema, IEnumerable<RecordBatch> batches, JsonDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAll(Create(path, schema, options), batches);
    }

    /// <inheritdoc cref="Write(string, Schema, IEnumerable{RecordBatch}, JsonDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteAsync(string path, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        JsonDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAllAsync(CreateAsync(path, schema, options, cancellationToken), batches, cancellationToken);
    }

    /// <summary>Writes rows of <typeparamref name="T"/> as a dataset under <paramref name="path"/>, in one call (<see cref="JsonDatasetWriter{T}"/>).</summary>
    public static DatasetWriteResult<DatasetWrittenFile> WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        IEnumerable<T> rows, JsonDatasetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAll(JsonDatasetWriter<T>.Create(path, options), rows);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, JsonDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IEnumerable<T> rows, JsonDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAllAsync(JsonDatasetWriter<T>.CreateAsync(path, options, cancellationToken), rows, cancellationToken);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, JsonDatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<DatasetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IAsyncEnumerable<T> rows, JsonDatasetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, DatasetWrittenFile>.WriteAllAsync(JsonDatasetWriter<T>.CreateAsync(path, options, cancellationToken), rows, cancellationToken);
    }
}
