using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>A Parquet file a dataset write published, with its footer.</summary>
/// <param name="Path">Its path in the store.</param>
/// <param name="Rows">Its rows.</param>
/// <param name="Bytes">Its size.</param>
/// <param name="PartitionValues">Its partition's values by column, as rendered in its path; empty without partitions.</param>
/// <param name="Metadata">Its footer, as written.</param>
public sealed record ParquetWrittenFile(string Path, long Rows, long Bytes, IReadOnlyDictionary<string, string?> PartitionValues, ParquetMetadata Metadata)
    : DatasetWrittenFile(Path, Rows, Bytes, PartitionValues);

/// <summary>
/// Writes record batches as a dataset of Parquet files under a path (a directory, or a prefix of a store): files cut by
/// rows and size, named apart from any other write's, published whole (a file appears with its footer or not at all).
/// Files there already are refused, kept or replaced (<see cref="DatasetWriteOptions.ExistingData"/>). A failed write
/// deletes what it published (<see cref="DatasetWriteException"/> lists what it could not). One thread at a time.
/// </summary>
/// <remarks>
/// The rest (batches the caller's, the asynchronous methods, cancellation) is <see cref="DatasetWriter{TFile}"/>'s.
/// </remarks>
public sealed class ParquetDatasetWriter : DatasetWriter<ParquetWrittenFile>
{
    private ParquetDatasetWriter(DatasetWriting<ParquetWrittenFile> writing) : base(writing)
    {
    }

    /// <summary>Starts a write of a dataset under <paramref name="path"/> (a path of <see cref="DatasetWriteOptions.Store"/>).</summary>
    /// <exception cref="IOException">Files are there already (<see cref="ExistingData.Error"/>).</exception>
    public static ParquetDatasetWriter Create(string path, Apache.Arrow.Schema schema, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        new(DualMode.Sync(StartAsync(path, schema, options ?? new(), dataset ?? new(), default)));

    /// <inheritdoc cref="Create"/>
    public static async Task<ParquetDatasetWriter> CreateAsync(string path, Apache.Arrow.Schema schema, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null,
        CancellationToken cancellationToken = default)
        => new(await StartAsync(path, schema, options ?? new(), dataset ?? new(), cancellationToken).ConfigureAwait(false));

    /// <summary>Starts the dataset write of Parquet files (the typed writer's too).</summary>
    internal static async ValueTask<DatasetWriting<ParquetWrittenFile>> StartAsync(string path, Apache.Arrow.Schema schema, ParquetWriteOptions options, DatasetWriteOptions dataset,
        CancellationToken cancellationToken)
    {
        options.Validate();
        // A key on a partition column, constant in each file, leaves each file's declaration (ParquetFileFormat.Prepare).
        foreach (ParquetSortingColumn key in options.SortingColumns ?? [])
        {
            if (!schema.FieldsList.Any(f => f.Name == key.Path[0]))
                throw new ArgumentException($"SortingColumns names '{string.Join('.', key.Path)}', whose column '{key.Path[0]}' is no column of the schema.", nameof(options));
        }
        return await DatasetWriting<ParquetWrittenFile>.CreateAsync(path, schema, dataset, options.MaxDegreeOfParallelism, new ParquetFileFormat(options),
            static f => new ParquetWrittenFile(f.Path, f.Rows, f.Bytes, f.Partition.Values, ((ParquetFooter)f.Footer!).Metadata), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes the batches as a dataset under <paramref name="path"/>, in one call.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{Apache.Arrow.RecordBatch})"/>.</remarks>
    public static DatasetWriteResult<ParquetWrittenFile> Write(string path, Apache.Arrow.Schema schema, IEnumerable<Apache.Arrow.RecordBatch> batches,
        ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAll(Create(path, schema, options, dataset), batches);
    }

    /// <inheritdoc cref="Write(string, Apache.Arrow.Schema, IEnumerable{Apache.Arrow.RecordBatch}, ParquetWriteOptions?, DatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<ParquetWrittenFile>> WriteAsync(string path, Apache.Arrow.Schema schema,
        IAsyncEnumerable<Apache.Arrow.RecordBatch> batches, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(batches);
        return WriteAllAsync(CreateAsync(path, schema, options, dataset, cancellationToken), batches, cancellationToken);
    }

    /// <summary>Writes rows of <typeparamref name="T"/> as a dataset under <paramref name="path"/>, in one call (<see cref="ParquetDatasetWriter{T}"/>).</summary>
    public static DatasetWriteResult<ParquetWrittenFile> WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        IEnumerable<T> rows, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, ParquetWrittenFile>.WriteAll(ParquetDatasetWriter<T>.Create(path, options, dataset), rows);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, ParquetWriteOptions?, DatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<ParquetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IEnumerable<T> rows, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, ParquetWrittenFile>.WriteAllAsync(ParquetDatasetWriter<T>.CreateAsync(path, options, dataset, cancellationToken), rows, cancellationToken);
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, ParquetWriteOptions?, DatasetWriteOptions?)"/>
    public static Task<DatasetWriteResult<ParquetWrittenFile>> WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(
        string path, IAsyncEnumerable<T> rows, ParquetWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return DatasetRowWriter<T, ParquetWrittenFile>.WriteAllAsync(ParquetDatasetWriter<T>.CreateAsync(path, options, dataset, cancellationToken), rows, cancellationToken);
    }
}
