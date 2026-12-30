using Kaminari.Sazanami.Data.Generated;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>
/// Writes rows of <typeparamref name="T"/> (records, classes, structs, F# records and tuples) as an Avro object container
/// file: the columns are laid out by <see cref="ArrowRowBuilder{T}"/> (<see cref="Schema"/>) and written as
/// <see cref="AvroWriter"/> writes batches (a <see cref="AvroWriteOptions.WriterSchema"/> given matches them by name or
/// field id). Rows are gathered into batches of <see cref="BatchRows"/>; those of an array or a <see cref="List{T}"/> are
/// turned into batches on every processor. Complete it (or dispose it, which completes) for the file to end with its
/// last block; a failed write gives the file up.
/// </summary>
public sealed class AvroWriter<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : IDisposable, IAsyncDisposable
{
    /// <summary>The rows of a batch handed to the writer.</summary>
    public const int BatchRows = RowBatcher<T>.BatchRows;

    private readonly AvroWriter _writer;
    private readonly RowBatcher<T> _rows;
    private bool _disposed;

    private AvroWriter(AvroWriter writer, AvroWriteOptions? options)
    {
        _writer = writer;
        _rows = new RowBatcher<T>(new Sink(writer), options?.MaxDegreeOfParallelism ?? Environment.ProcessorCount, "Avro");
    }

    private sealed class Sink(AvroWriter writer) : IBatchSink
    {
        public bool IsWritable => writer.IsWritable;

        public void Abort() => writer.Abort();

        // The rows are encoded into the writer's block as the batch is written: the batcher frees the batch after.
        public ValueTask WriteAsync(RecordBatch batch, bool useAsync, CancellationToken ct)
        {
            if (useAsync) return writer.WriteAsync(batch, ct);
            writer.Write(batch);
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>Creates a writer over a stream (from its position; disposed with the writer unless <paramref name="leaveOpen"/>).</summary>
    /// <exception cref="ArgumentException">The options are not valid, or a given writer schema does not match <typeparamref name="T"/>'s columns.</exception>
    /// <param name="stream">The stream written to.</param>
    /// <param name="options">How the file is written; null: as the options are by default.</param>
    /// <param name="leaveOpen">Whether the stream stays open once the writer is disposed.</param>
    public static AvroWriter<T> Create(Stream stream, AvroWriteOptions? options = null, bool leaveOpen = false) =>
        new(AvroWriter.Create(stream, ArrowRowBuilder<T>.Schema, options, leaveOpen), options);

    /// <summary>Creates a writer into a buffer writer (see <see cref="AvroWriter.Create(IBufferWriter{byte}, Schema, AvroWriteOptions?)"/>).</summary>
    /// <inheritdoc cref="Create(Stream, AvroWriteOptions?, bool)" path="/exception"/>
    public static AvroWriter<T> Create(IBufferWriter<byte> output, AvroWriteOptions? options = null) => Create(BufferWriterStream.Over(output), options);

    /// <summary>Creates (or overwrites) a file.</summary>
    /// <inheritdoc cref="Create(Stream, AvroWriteOptions?, bool)" path="/exception"/>
    public static AvroWriter<T> Create(string path, AvroWriteOptions? options = null) => new(AvroWriter.Create(path, ArrowRowBuilder<T>.Schema, options), options);

    /// <summary>The Arrow schema the rows are written with (<see cref="ArrowRowBuilder{T}.Schema"/>).</summary>
    public Schema Schema => _writer.Schema;

    /// <summary>The Avro writer schema written to the file header.</summary>
    public AvroSchema WriterSchema => _writer.WriterSchema;

    /// <summary>The rows written so far (those still gathered into the open batch included).</summary>
    public long RowCount => _rows.RowCount;

    /// <summary>The bytes written to the output so far (the blocks written; rows still gathered not counted).</summary>
    public long BytesWritten => _writer.BytesWritten;

    /// <summary>Adds a row.</summary>
    /// <exception cref="ArgumentException"><paramref name="row"/> is null (rows of records cannot be null).</exception>
    public void WriteRow(T row) => _rows.WriteRow(row);

    /// <summary>Adds rows.</summary>
    public void WriteRows(IEnumerable<T> rows) => DualMode.Sync(_rows.WriteRowsAsync(rows, false, default));

    /// <inheritdoc cref="WriteRows(IEnumerable{T})"/>
    public ValueTask WriteRowsAsync(IEnumerable<T> rows, CancellationToken cancellationToken = default) => _rows.WriteRowsAsync(rows, true, cancellationToken);

    /// <summary>Adds rows as they come.</summary>
    public ValueTask WriteRowsAsync(IAsyncEnumerable<T> rows, CancellationToken cancellationToken = default) => _rows.WriteRowsAsync(rows, cancellationToken);

    /// <summary>Hands the rows gathered so far to the writer (their block is written once full, or on completion).</summary>
    public void Flush() => DualMode.Sync(_rows.FlushAsync(false, default));

    /// <inheritdoc cref="Flush"/>
    public ValueTask FlushAsync(CancellationToken cancellationToken = default) => _rows.FlushAsync(true, cancellationToken);

    /// <summary>Writes the rows gathered and the last block: the file is complete.</summary>
    public void Complete()
    {
        DualMode.Sync(_rows.FlushAsync(false, default));
        _writer.Complete();
    }

    /// <inheritdoc cref="Complete"/>
    public async ValueTask CompleteAsync(CancellationToken cancellationToken = default)
    {
        await _rows.FlushAsync(true, cancellationToken).ConfigureAwait(false);
        await _writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Gives the file up: the rows gathered and the block being filled are not written (the output keeps what was written before).</summary>
    public void Abort() => _writer.Abort();

    /// <summary>Completes the file unless it was given up or a write failed, and releases the output.</summary>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        try
        {
            if (_writer.IsWritable) DualMode.Sync(_rows.FlushAsync(false, default));
        }
        finally
        {
            _writer.Dispose();
            _rows.Dispose();
        }
    }

    /// <inheritdoc cref="Dispose"/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        try
        {
            if (_writer.IsWritable) await _rows.FlushAsync(true, default).ConfigureAwait(false);
        }
        finally
        {
            await _writer.DisposeAsync().ConfigureAwait(false);
            _rows.Dispose();
        }
    }
}
