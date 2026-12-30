using Kaminari.Sazanami.Data.Generated;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography;
using System.Text;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>Options for <see cref="AvroWriter"/>.</summary>
public sealed record AvroWriteOptions
{
    /// <summary>Default target size of a block before compression (1 MiB).</summary>
    public const int DefaultBlockSize = 1 << 20;

    /// <summary>Block compression: <see cref="NoCompression"/> (default), <see cref="DeflateCompression"/>,
    /// <see cref="SnappyCompression"/> or <see cref="ZstandardCompression"/>, each carrying its own level.</summary>
    public IAvroCompression Compression { get; init; } = NoCompression.Instance;

    /// <summary>Name of the top-level record (an Avro name). Nested records are named after their fields.</summary>
    public string RecordName { get; init; } = "topLevelRecord";

    /// <summary>Namespace of the top-level record, or null for none.</summary>
    public string? RecordNamespace { get; init; }

    /// <summary>A block is closed once its encoded rows reach this many bytes (before compression).</summary>
    public int BlockSize { get; init; } = DefaultBlockSize;

    /// <summary>Extra file metadata. Keys starting with <c>avro.</c> are reserved.</summary>
    public IReadOnlyDictionary<string, byte[]>? Metadata { get; init; }

    /// <summary>
    /// Write exactly this Avro schema (record names, defaults, field ids, encodings) instead of mapping the Arrow
    /// schema: each Avro field takes the batch column matched by <see cref="FieldMatching"/>, a field the batches lack
    /// writes its declared default (an error without one), a column the schema lacks is an error. Types follow the
    /// reading rules in reverse (lossless widening; lossy conversions checked per value; different meanings refused);
    /// <see cref="AvroSchema.ToArrowSchema"/> gives the Arrow schema that matches exactly. <see cref="RecordName"/> and
    /// <see cref="RecordNamespace"/> must keep their defaults.
    /// </summary>
    public AvroSchema? WriterSchema { get; init; }

    /// <summary>How the fields of <see cref="WriterSchema"/> find their batch columns: by name (default) or by the
    /// field id in the Arrow field metadata.</summary>
    public AvroFieldMatching FieldMatching { get; init; } = AvroFieldMatching.ByName;

    /// <summary>
    /// The most threads that turn typed rows into batches (<see cref="AvroWriter{T}"/>) and write the files of a dataset
    /// side by side (the processor count by default). One file's rows are encoded on one thread. The bytes written do
    /// not depend on it.
    /// </summary>
    public int MaxDegreeOfParallelism { get; init; } = Environment.ProcessorCount;
}

/// <summary>
/// Writes Arrow record batches as an Avro object container file. Nullable fields become <c>["null", T]</c>
/// unions; other types map as spark-avro does (see the package docs). Values that Avro
/// cannot hold exactly are refused with <see cref="NotSupportedException"/>, never silently changed.
/// </summary>
public sealed class AvroWriter : IAsyncDisposable, IDisposable
{
    private readonly Stream _stream;
    private readonly AvroWriteOptions _options;
    private readonly bool _leaveOpen;
    private readonly AvroCodec _codec;
    private readonly RowEncoder _encoder;
    private readonly int _columnCount;
    private readonly byte[] _sync = new byte[AvroContainer.SyncSize];
    private readonly byte[] _schemaJson;
    private readonly AvroBufferWriter _block; // made last in the constructor: a refusal leaves nothing to release
    private readonly NativeByteBuffer _compressed = new();
    private long _blockRows;
    private bool _headerWritten;
    private bool _completed;
    private bool _faulted;
    private bool _disposed;

    private AvroWriter(Stream stream, Schema schema, AvroWriteOptions options, bool leaveOpen)
    {
        if (options.BlockSize <= 0) throw new ArgumentOutOfRangeException(nameof(options), "BlockSize must be positive.");
        if (options.Metadata?.Keys.FirstOrDefault(k => k.StartsWith("avro.", StringComparison.Ordinal)) is { } reserved)
            throw new ArgumentException($"The metadata key '{reserved}' is reserved by Avro.", nameof(options));
        if (options.MaxDegreeOfParallelism <= 0) throw new ArgumentOutOfRangeException(nameof(options), "MaxDegreeOfParallelism must be positive.");
        _stream = stream;
        _leaveOpen = leaveOpen;
        _options = options;
        _codec = (options.Compression ?? throw new ArgumentNullException(nameof(options), "Compression must not be null.")).CreateAvroCodec();
        AvroSchema avroSchema;
        if (options.WriterSchema is { } given)
        {
            if (options.RecordName != new AvroWriteOptions().RecordName || options.RecordNamespace is not null)
                throw new ArgumentException("RecordName and RecordNamespace cannot be set with a WriterSchema; the schema names its records.", nameof(options));
            avroSchema = given;
            _encoder = AvroGivenSchema.Build(schema, given, options.FieldMatching);
        }
        else
        {
            (avroSchema, _encoder) = AvroWriteSchema.Build(schema, options.RecordName, options.RecordNamespace);
        }
        WriterSchema = avroSchema;
        _columnCount = schema.FieldsList.Count;
        Schema = schema;
        _schemaJson = AvroSchemaJsonWriter.WriteUtf8(avroSchema);
        RandomNumberGenerator.Fill(_sync);
        _block = new();
    }

    /// <summary>The Arrow schema the batches must have.</summary>
    public Schema Schema { get; }

    /// <summary>The Avro writer schema written to the file header.</summary>
    public string WriterSchemaJson => Encoding.UTF8.GetString(_schemaJson);

    /// <summary>The Avro writer schema: <see cref="AvroWriteOptions.WriterSchema"/>, or the one mapped from the Arrow schema.</summary>
    public AvroSchema WriterSchema { get; }

    /// <summary>Creates a writer over a stream. The header is written with the first block (or on completion).</summary>
    /// <param name="stream">The stream written to.</param>
    /// <param name="schema">The columns of the batches.</param>
    /// <param name="options">How the file is written; null: as the options are by default.</param>
    /// <param name="leaveOpen">Whether the stream stays open once the writer is disposed.</param>
    public static AvroWriter Create(Stream stream, Schema schema, AvroWriteOptions? options = null, bool leaveOpen = false) =>
        new(stream, schema, options ?? new(), leaveOpen);

    /// <summary>
    /// Creates a writer into a buffer writer: an array or native buffer writer, a pipe (flushed once a mebibyte is written and on completion, so writing waits while its reader is behind; never completed here). The header is written with the first block (or on completion).
    /// </summary>
    public static AvroWriter Create(IBufferWriter<byte> output, Schema schema, AvroWriteOptions? options = null) =>
        Create(BufferWriterStream.Over(output), schema, options);

    /// <summary>Creates (or overwrites) a file.</summary>
    public static AvroWriter Create(string path, Schema schema, AvroWriteOptions? options = null)
    {
        var stream = OverwrittenFile.Open(path);
        try
        {
            return new(stream, schema, options ?? new(), leaveOpen: false);
        }
        catch
        {
            stream.Dispose();
            throw;
        }
    }

    /// <summary>Writes all batches to a stream and completes the file. If the source fails or is cancelled, the
    /// final block is not written and the error propagates; what reached the stream is the caller's to discard.</summary>
    public static async Task WriteAsync(Stream stream, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        AvroWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        var writer = Create(stream, schema, options, leaveOpen: true);
        await using var writerDisposal = writer.ConfigureAwait(false);
        await writer.WriteAllAsync(batches, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes all batches to a file and completes it. If writing fails (including a failing or cancelled
    /// source), the partial file is deleted: Avro has no footer, so a file cut at a block boundary would read as
    /// complete.</summary>
    public static async Task WriteAsync(string path, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        AvroWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        var writer = Create(path, schema, options);
        try
        {
            await writer.WriteAllAsync(batches, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await writer.DisposeAsync().ConfigureAwait(false);
            File.Delete(path);
            throw;
        }
        await writer.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>Writes all batches to a buffer writer and completes the file. If the source fails or is cancelled, the
    /// final block is not written and the error propagates; what reached the output is the caller's to discard.</summary>
    public static Task WriteAsync(IBufferWriter<byte> output, Schema schema, IAsyncEnumerable<RecordBatch> batches,
        AvroWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        WriteAsync(BufferWriterStream.Over(output), schema, batches, options, cancellationToken);

    /// <summary>Writes all batches to a buffer writer and completes the file synchronously.</summary>
    public static void Write(IBufferWriter<byte> output, Schema schema, IEnumerable<RecordBatch> batches, AvroWriteOptions? options = null) =>
        Write(BufferWriterStream.Over(output), schema, batches, options);

    /// <summary>Writes a stream of batches and completes the file. If the source fails or is cancelled, the
    /// file is left without its final block (incomplete, not silently short).</summary>
    private async Task WriteAllAsync(IAsyncEnumerable<RecordBatch> batches, CancellationToken ct)
    {
        try
        {
            await foreach (var batch in batches.WithCancellation(ct).ConfigureAwait(false))
                await WriteAsync(batch, ct).ConfigureAwait(false);
        }
        catch
        {
            _faulted = true;
            throw;
        }
        await CompleteAsync(ct).ConfigureAwait(false);
    }

    private void WriteAll(IEnumerable<RecordBatch> batches)
    {
        try
        {
            foreach (var batch in batches) Write(batch);
        }
        catch
        {
            _faulted = true;
            throw;
        }
        Complete();
    }

    /// <summary>Writes all batches and completes the file synchronously.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static void Write(Stream stream, Schema schema, IEnumerable<RecordBatch> batches, AvroWriteOptions? options = null)
    {
        using var writer = Create(stream, schema, options, leaveOpen: true);
        writer.WriteAll(batches);
    }

    /// <summary>
    /// Writes <paramref name="rows"/> (records, classes, structs, F# records and tuples: see <see cref="AvroWriter{T}"/>)
    /// to a file and completes it; a failure deletes the partial file.
    /// </summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IEnumerable<T> rows, AvroWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = AvroWriter<T>.Create(path, options);
        try
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        catch
        {
            writer.Abort();
            writer.Dispose(); // its rows gathered let go (the file given up is not completed)
            File.Delete(path);
            throw;
        }
        writer.Dispose();
    }

    /// <summary>Writes <paramref name="rows"/> to a stream (from its position) and completes the file; a failure leaves what reached the stream to the caller.</summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Stream stream, IEnumerable<T> rows, AvroWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        using var writer = AvroWriter<T>.Create(stream, options, leaveOpen: true);
        try
        {
            writer.WriteRows(rows);
        }
        catch
        {
            writer.Abort(); // the file stays without its last block (incomplete, not silently short)
            throw;
        }
        writer.Complete();
    }

    /// <summary>Writes <paramref name="rows"/> to a buffer writer and completes the file.</summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IBufferWriter<byte> output, IEnumerable<T> rows,
        AvroWriteOptions? options = null) =>
        WriteRows(BufferWriterStream.Over(output), rows, options);

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, AvroWriteOptions?)"/>
    public static async Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IAsyncEnumerable<T> rows,
        AvroWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = AvroWriter<T>.Create(path, options);
        try
        {
            await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
            await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            writer.Abort();
            await writer.DisposeAsync().ConfigureAwait(false); // its rows gathered let go (the file given up is not completed)
            File.Delete(path);
            throw;
        }
        await writer.DisposeAsync().ConfigureAwait(false);
    }

    /// <inheritdoc cref="WriteRows{T}(Stream, IEnumerable{T}, AvroWriteOptions?)"/>
    public static async Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Stream stream, IAsyncEnumerable<T> rows,
        AvroWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = AvroWriter<T>.Create(stream, options, leaveOpen: true);
        await using var writerDisposal = writer.ConfigureAwait(false);
        try
        {
            await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            writer.Abort(); // the file stays without its last block (incomplete, not silently short)
            throw;
        }
        await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc cref="WriteRows{T}(IBufferWriter{byte}, IEnumerable{T}, AvroWriteOptions?)"/>
    public static Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IBufferWriter<byte> output, IAsyncEnumerable<T> rows,
        AvroWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        WriteRowsAsync(BufferWriterStream.Over(output), rows, options, cancellationToken);

    /// <summary>Writes all batches to a file and completes it synchronously; a failure deletes the partial file.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static void Write(string path, Schema schema, IEnumerable<RecordBatch> batches, AvroWriteOptions? options = null)
    {
        var writer = Create(path, schema, options);
        try
        {
            writer.WriteAll(batches);
        }
        catch
        {
            writer.Dispose();
            File.Delete(path);
            throw;
        }
        writer.Dispose();
    }

    /// <summary>Appends a batch. Full blocks are written to the stream as they fill.</summary>
    public ValueTask WriteAsync(RecordBatch batch, CancellationToken cancellationToken = default) =>
        WriteCoreAsync(batch, true, cancellationToken);

    /// <summary>Appends a batch synchronously.</summary>
    public void Write(RecordBatch batch) => DualMode.Sync(WriteCoreAsync(batch, false, default));

    /// <summary>Writes the last block (and the header of an empty file) and flushes the stream.</summary>
    public ValueTask CompleteAsync(CancellationToken cancellationToken = default) => CompleteCoreAsync(true, cancellationToken);

    /// <summary>Writes the last block and flushes the stream synchronously.</summary>
    public void Complete() => DualMode.Sync(CompleteCoreAsync(false, default));

    private async ValueTask WriteCoreAsync(RecordBatch batch, bool useAsync, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_completed) throw new InvalidOperationException("The Avro writer has been completed.");
        CheckSchema(batch);
        try
        {
            _encoder.Bind(batch);
            for (int row = 0; row < batch.Length; row++)
            {
                _encoder.Encode(row, _block);
                _blockRows++;
                if (_block.Length >= _options.BlockSize) await FlushBlockAsync(useAsync, ct).ConfigureAwait(false);
            }
        }
        catch
        {
            _faulted = true;
            throw;
        }
        finally
        {
            _encoder.Release();
        }
    }

    private void CheckSchema(RecordBatch batch)
    {
        if (batch.ColumnCount != _columnCount)
            throw new ArgumentException($"The batch has {batch.ColumnCount} columns; the writer schema has {_columnCount}.", nameof(batch));
        if (ReferenceEquals(batch.Schema, Schema)) return;
        for (int i = 0; i < _columnCount; i++)
        {
            var expected = Schema.FieldsList[i].DataType;
            var actual = batch.Column(i).Data.DataType;
            if (!AvroWriteSchema.SameEncoding(expected, actual))
                throw new ArgumentException($"Column {i} ('{Schema.FieldsList[i].Name}') is {ArrowTypes.Describe(actual)} in the batch but {ArrowTypes.Describe(expected)} in the writer schema.", nameof(batch));
        }
    }

    private async ValueTask CompleteCoreAsync(bool useAsync, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_completed) return;
        try
        {
            await FlushBlockAsync(useAsync, ct).ConfigureAwait(false);
            await WriteHeaderAsync(useAsync, ct).ConfigureAwait(false);
            if (useAsync) await _stream.FlushAsync(ct).ConfigureAwait(false);
            else _stream.Flush();
            _completed = true;
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    private async ValueTask WriteHeaderAsync(bool useAsync, CancellationToken ct)
    {
        if (_headerWritten) return;
        using var header = new AvroBufferWriter(4096);
        header.WriteFixed(AvroContainer.Magic);
        List<(string Key, byte[] Value)> metadata =
        [
            ("avro.schema", _schemaJson),
            ("avro.codec", Encoding.UTF8.GetBytes(_codec.Name)),
            .. _options.Metadata?.Select(kv => (kv.Key, kv.Value)) ?? [],
        ];
        header.WriteLong(metadata.Count);
        foreach (var (key, value) in metadata)
        {
            header.WriteBytes(Encoding.UTF8.GetBytes(key));
            header.WriteBytes(value);
        }
        header.WriteLong(0);
        header.WriteFixed(_sync);
        await WriteToStreamAsync(header.WrittenMemory, useAsync, ct).ConfigureAwait(false);
        _headerWritten = true;
    }

    private async ValueTask FlushBlockAsync(bool useAsync, CancellationToken ct)
    {
        if (_blockRows == 0) return;
        await WriteHeaderAsync(useAsync, ct).ConfigureAwait(false);
        ReadOnlyMemory<byte> data;
        if (_codec is NullCodec)
        {
            data = _block.WrittenMemory;
        }
        else
        {
            int n = _codec.Compress(_block.WrittenSpan, _compressed);
            data = _compressed.Memory[..n];
        }
        using (var prefix = new AvroBufferWriter(32))
        {
            prefix.WriteLong(_blockRows);
            prefix.WriteLong(data.Length);
            await WriteToStreamAsync(prefix.WrittenMemory, useAsync, ct).ConfigureAwait(false);
        }
        await WriteToStreamAsync(data, useAsync, ct).ConfigureAwait(false);
        await WriteToStreamAsync(_sync, useAsync, ct).ConfigureAwait(false);
        _block.Clear();
        _blockRows = 0;
    }

    private ValueTask WriteToStreamAsync(ReadOnlyMemory<byte> data, bool useAsync, CancellationToken ct)
    {
        BytesWritten += data.Length;
        if (useAsync) return _stream.WriteAsync(data, ct);
        _stream.Write(data.Span);
        return ValueTask.CompletedTask;
    }

    /// <summary>The bytes written to the stream so far (the header once a block is written, the blocks written).</summary>
    internal long BytesWritten { get; private set; }

    /// <summary>Whether batches may still be written: not completed, failed or disposed.</summary>
    internal bool IsWritable => !_completed && !_faulted && !_disposed;

    /// <summary>The encoded bytes of the block being gathered (not compressed, not written yet).</summary>
    internal long PendingBytes => _block.Length;

    /// <summary>Writes the block being gathered (the header first if not written yet), so that <see cref="BytesWritten"/> counts every row.</summary>
    internal void FlushBlock()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        DualMode.Sync(FlushBlockAsync(false, default));
    }

    /// <summary>Gives the file up: nothing more is written (the stream is left as it is, released unless left open).</summary>
    internal void Abort()
    {
        _faulted = true;
        Dispose();
    }

    private void Release()
    {
        _disposed = true;
        _block.Dispose();
        _compressed.Release();
    }

    /// <summary>Completes the file (unless a write failed) and releases the stream.</summary>
    public void Dispose()
    {
        if (_disposed) return;
        try
        {
            if (!_completed && !_faulted) Complete();
        }
        finally
        {
            Release();
            if (!_leaveOpen) _stream.Dispose();
        }
    }

    /// <inheritdoc cref="Dispose"/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        try
        {
            if (!_completed && !_faulted) await CompleteAsync().ConfigureAwait(false);
        }
        finally
        {
            Release();
            if (!_leaveOpen) await _stream.DisposeAsync().ConfigureAwait(false);
        }
    }
}
