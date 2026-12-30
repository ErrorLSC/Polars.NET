using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Building;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>
/// Writes rows of <typeparamref name="T"/> (records, classes, structs, F# records) as a dataset of Arrow IPC files (the
/// file or the stream format) under a path, as <see cref="IpcDatasetWriter"/> writes record batches: Hive partitions by the columns
/// <see cref="DatasetWriteOptions.PartitionBy"/> names (the members' names), files cut by rows and size, published
/// whole, files there already refused, kept or replaced. The columns are laid out as <see cref="IpcWriter{T}"/> lays
/// them out (<see cref="ArrowRowBuilder{T}"/>: <c>DataFrame.From&lt;T&gt;</c>'s layout; dictionaries as lists of key /
/// value structs). The rows are gathered into batches in native memory (of 64Ki rows without partitions, each a record
/// batch of a file; else of 32Ki rows, the rows the dataset groups by their keys at once), each written and freed; the
/// files depend on the rows alone, not on how they were passed nor on the threads. The rows of an array or a
/// <see cref="List{T}"/> are turned into batches on up to <see cref="IpcWriteOptions.MaxDegreeOfParallelism"/>
/// threads at once; rows given one by one or by a lazy sequence are read as they come, on the caller's thread (a
/// producer may reuse one object for every row). <see cref="IpcDatasetReader{T}"/> reads the rows back (with
/// <see cref="DatasetRowWriter{T, TFile}.PartitionSchema"/> for the partition columns' types). One thread at a time.
/// </summary>
/// <remarks>
/// A row the layout refuses (a decimal that does not fit decimal(38, 18) exactly, a value outside its enum) gives the
/// write up: the files it published are deleted (those that cannot be are listed by a <see cref="DatasetWriteException"/>
/// whose inner exception is the refusal), and later calls throw. A null row is refused alone (the write goes on).
/// Disposing a writer that did not complete gives the write up, as <see cref="IpcDatasetWriter"/> does.
/// </remarks>
public sealed class IpcDatasetWriter<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : DatasetRowWriter<T, DatasetWrittenFile>
{
    // Without partitions a batch of IpcFileFormat.BatchRows rows is a record batch as it is (shorter ones are gathered
    // by a copy). Measured (10M rows, 2026-11-20; batches of 16Ki / 32Ki / 64Ki rows): unpartitioned 160 / 156 /
    // 133 ms, 30 partitions 267 / 267 / 279.
    private IpcDatasetWriter(DatasetWriting<DatasetWrittenFile> writing, DatasetWriteOptions dataset, int threads)
        : base(writing, dataset, threads, "Arrow IPC dataset", dataset.PartitionBy is null or { Count: 0 } ? IpcFileFormat.BatchRows : DatasetWriting<DatasetWrittenFile>.ChunkRows)
    {
    }

    /// <summary>Starts a write of a dataset under <paramref name="path"/> (a path of <see cref="DatasetWriteOptions.Store"/>).</summary>
    /// <exception cref="IOException">Files are there already (<see cref="ExistingData.Error"/>).</exception>
    /// <exception cref="ArgumentException">A partition column is not a column of <typeparamref name="T"/>, or of a type partition paths cannot hold.</exception>
    public static IpcDatasetWriter<T> Create(string path, IpcWriteOptions? options = null, DatasetWriteOptions? dataset = null) =>
        DualMode.Sync(OpenAsync(path, options, dataset, default));

    /// <inheritdoc cref="Create"/>
    public static Task<IpcDatasetWriter<T>> CreateAsync(string path, IpcWriteOptions? options = null, DatasetWriteOptions? dataset = null, CancellationToken cancellationToken = default) =>
        OpenAsync(path, options, dataset, cancellationToken).AsTask();

    /// <summary>Starts the write (<see cref="Create"/> blocking, <see cref="CreateAsync"/>).</summary>
    private static async ValueTask<IpcDatasetWriter<T>> OpenAsync(string path, IpcWriteOptions? options, DatasetWriteOptions? dataset,
        CancellationToken cancellationToken)
    {
        options ??= new();
        dataset ??= new();
        DatasetWriting<DatasetWrittenFile> writing = await IpcDatasetWriter.StartAsync(path, ArrowRowBuilder<T>.Schema, options, dataset, cancellationToken)
            .ConfigureAwait(false);
        return new IpcDatasetWriter<T>(writing, dataset, options.MaxDegreeOfParallelism);
    }
}
