using Apache.Arrow;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari;

/// <summary>A format of files as queries write it, with the options given for one.</summary>
internal abstract class FileFormat
{
    /// <summary>The query bound with the columns of this format's files; refused where the engine does not run it.</summary>
    public virtual FileRows Bind(PlannedRows rows) => FileColumns.Bind(rows, UuidForm.Uuid, null);

    /// <summary>A writer into <paramref name="stream"/>, which stays open.</summary>
    /// <exception cref="NotSupportedException">The format has no place for a column.</exception>
    public abstract BatchOutput Open(Stream stream, FileRows rows);

    /// <summary>The same format for a file of the name <paramref name="path"/> ends in: compressed as it says, where the options say nothing.</summary>
    public virtual FileFormat Named(string path) => this;
}

/// <summary>A format datasets are written in.</summary>
/// <typeparam name="TFile">What a write tells of each file.</typeparam>
internal abstract class FileFormat<TFile> : FileFormat where TFile : DatasetWrittenFile
{
    /// <summary>A writer of a dataset under <paramref name="path"/>; without <paramref name="async"/> the task is done when it returns.</summary>
    public abstract ValueTask<DatasetWriter<TFile>> OpenAsync(string path, FileRows rows, DatasetWriteOptions? dataset, bool async, CancellationToken cancellationToken);
}

/// <summary>A writer of batches as the runs of queries drive it.</summary>
/// <param name="writer">The writer, let go in the end.</param>
/// <param name="write">Writes a batch.</param>
/// <param name="writeAsync">The same, awaited.</param>
/// <param name="complete">Completes the file.</param>
/// <param name="completeAsync">The same, awaited.</param>
/// <param name="abort">Gives the file up: letting the writer go then completes nothing.</param>
/// <param name="takesBatches">Whether the batches are the writer's from then on, also where writing them fails; else they are let go here once written.</param>
internal sealed class BatchOutput(IAsyncDisposable writer, Action<RecordBatch> write, Func<RecordBatch, CancellationToken, ValueTask> writeAsync, Action complete,
    Func<CancellationToken, ValueTask> completeAsync, Action abort, bool takesBatches)
{
    /// <summary>Writes a batch, which is no more the caller's.</summary>
    public async ValueTask WriteAsync(RecordBatch batch, bool async, CancellationToken cancellationToken)
    {
        try
        {
            if (async) await writeAsync(batch, cancellationToken).ConfigureAwait(false);
            else write(batch);
        }
        finally
        {
            if (!takesBatches) batch.Dispose();
        }
    }

    public ValueTask CompleteAsync(bool async, CancellationToken cancellationToken)
    {
        if (async) return completeAsync(cancellationToken);
        complete();
        return ValueTask.CompletedTask;
    }

    public void Abort() => abort();

    public ValueTask DisposeAsync(bool async)
    {
        if (async) return writer.DisposeAsync();
        ((IDisposable)writer).Dispose();
        return ValueTask.CompletedTask;
    }
}

/// <inheritdoc/>
internal sealed class ParquetFiles(ParquetWriteOptions? options) : FileFormat<ParquetWrittenFile>
{
    // The order the rows are known to come in is declared, unless the caller declares one.
    private ParquetWriteOptions Options(FileRows rows)
    {
        ParquetWriteOptions given = options ?? new();
        return given.SortingColumns is null && rows.Order is { Length: > 0 } order ? given with { SortingColumns = order, SortsTheFile = true } : given;
    }

    public override BatchOutput Open(Stream stream, FileRows rows)
    {
        ParquetWriter writer = ParquetWriter.Create(stream, rows.Schema, Options(rows), leaveOpen: true, BatchOwnership.Writer);
        return new(writer, writer.Write, writer.WriteAsync, writer.Complete, writer.CompleteAsync, writer.Abort, takesBatches: true);
    }

    public override async ValueTask<DatasetWriter<ParquetWrittenFile>> OpenAsync(string path, FileRows rows, DatasetWriteOptions? dataset, bool async, CancellationToken cancellationToken) =>
        async ? await ParquetDatasetWriter.CreateAsync(path, rows.Schema, Options(rows), dataset, cancellationToken).ConfigureAwait(false) : ParquetDatasetWriter.Create(path, rows.Schema, Options(rows), dataset);
}

/// <inheritdoc/>
internal sealed class CsvFiles(CsvWriteOptions? options) : FileFormat<DatasetWrittenFile>
{
    // (Guids as their text and decimals with their fewest digits, as rows in memory are written.)
    public override FileRows Bind(PlannedRows rows) => FileColumns.Bind(rows, UuidForm.AsHeld, static (row, schema, nodes) =>
    {
        var (marked, _, refusal) = CsvRowSchema.Of(row, schema, nodes);
        return marked ?? throw new NotSupportedException(refusal);
    });

    public override FileFormat Named(string path) => options?.Compression is null ? new CsvFiles((options ?? new()) with { Compression = TextCompression.Of(path) }) : this;

    public override BatchOutput Open(Stream stream, FileRows rows)
    {
        CsvWriter writer = CsvWriter.Create(stream, rows.Schema, options, leaveOpen: true, BatchOwnership.Writer);
        return new(writer, writer.Write, writer.WriteAsync, writer.Complete, writer.CompleteAsync, writer.Abort, takesBatches: true);
    }

    public override async ValueTask<DatasetWriter<DatasetWrittenFile>> OpenAsync(string path, FileRows rows, DatasetWriteOptions? dataset, bool async, CancellationToken cancellationToken) =>
        async ? await CsvDatasetWriter.CreateAsync(path, rows.Schema, options, dataset, cancellationToken).ConfigureAwait(false) : CsvDatasetWriter.Create(path, rows.Schema, options, dataset);
}

/// <inheritdoc/>
internal sealed class JsonFiles(JsonWriteOptions? options) : FileFormat<DatasetWrittenFile>
{
    // (Guids as their text, dictionaries by texts as objects, as rows in memory are written.)
    public override FileRows Bind(PlannedRows rows) => FileColumns.Bind(rows, UuidForm.AsHeld, static (_, schema, nodes) => JsonRowSchema.Of(schema, nodes, write: true));

    public override FileFormat Named(string path) => options?.Compression is null ? new JsonFiles((options ?? new()) with { Compression = TextCompression.Of(path) }) : this;

    public override BatchOutput Open(Stream stream, FileRows rows)
    {
        JsonWriter writer = JsonWriter.Create(stream, rows.Schema, options, leaveOpen: true, BatchOwnership.Writer);
        return new(writer, writer.Write, writer.WriteAsync, writer.Complete, writer.CompleteAsync, writer.Abort, takesBatches: true);
    }

    public override async ValueTask<DatasetWriter<DatasetWrittenFile>> OpenAsync(string path, FileRows rows, DatasetWriteOptions? dataset, bool async, CancellationToken cancellationToken) =>
        async ? await JsonDatasetWriter.CreateAsync(path, rows.Schema, options, dataset, cancellationToken).ConfigureAwait(false) : JsonDatasetWriter.Create(path, rows.Schema, options, dataset);
}

/// <inheritdoc/>
internal sealed class IpcFiles(IpcWriteOptions? options) : FileFormat<DatasetWrittenFile>
{
    public override BatchOutput Open(Stream stream, FileRows rows)
    {
        IpcWriter writer = IpcWriter.Create(stream, rows.Schema, options, leaveOpen: true, BatchOwnership.Writer);
        return new(writer, writer.Write, writer.WriteAsync, writer.Complete, writer.CompleteAsync, writer.Abort, takesBatches: true);
    }

    public override async ValueTask<DatasetWriter<DatasetWrittenFile>> OpenAsync(string path, FileRows rows, DatasetWriteOptions? dataset, bool async, CancellationToken cancellationToken) =>
        async ? await IpcDatasetWriter.CreateAsync(path, rows.Schema, options, dataset, cancellationToken).ConfigureAwait(false) : IpcDatasetWriter.Create(path, rows.Schema, options, dataset);
}

/// <inheritdoc/>
internal sealed class AvroFiles(AvroWriteOptions? options) : FileFormat<DatasetWrittenFile>
{
    public override BatchOutput Open(Stream stream, FileRows rows)
    {
        AvroWriter writer = AvroWriter.Create(stream, rows.Schema, options, leaveOpen: true);
        return new(writer, writer.Write, writer.WriteAsync, writer.Complete, writer.CompleteAsync, writer.Abort, takesBatches: false);
    }

    public override async ValueTask<DatasetWriter<DatasetWrittenFile>> OpenAsync(string path, FileRows rows, DatasetWriteOptions? dataset, bool async, CancellationToken cancellationToken) =>
        async ? await AvroDatasetWriter.CreateAsync(path, rows.Schema, options, dataset, cancellationToken).ConfigureAwait(false) : AvroDatasetWriter.Create(path, rows.Schema, options, dataset);
}

/// <inheritdoc/>
internal sealed class ExcelFiles(ExcelWriteOptions? options) : FileFormat
{
    public override FileRows Bind(PlannedRows rows) => FileColumns.Bind(rows, UuidForm.Text, null);

    public override BatchOutput Open(Stream stream, FileRows rows)
    {
        ExcelWriter writer = ExcelWriter.Create(stream, rows.Schema, options, leaveOpen: true);
        return new(writer, writer.Write, writer.WriteAsync, writer.Complete, writer.CompleteAsync, static () => { }, takesBatches: false);
    }
}
