using Kaminari.Sazanami.Data.Generated;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.IO.Writing;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>
/// Writes Arrow record batches as an IPC file (<c>.arrow</c>, Feather v2) or stream (<c>.arrows</c>): metadata V5,
/// little-endian, buffers 64-byte aligned, optional LZ4 frame or Zstandard compression of each buffer. Arrays are
/// written from where they are: sliced arrays as their own rows. Dictionary-encoded columns write their dictionary
/// once, then only what changes: a delta when a batch's dictionary extends the last one, else (the stream format only)
/// a replacement. With compression, each batch is compressed before <see cref="Write(RecordBatch)"/> returns and
/// written to the stream behind, as it is compressed (a cancellation token then covers neither): a failure of the
/// stream then surfaces from the next call (<see cref="Write(RecordBatch)"/>, <see cref="Complete"/>). On a seekable
/// stream, a large record batch is written buffer by buffer while the rest is compressed, its metadata last, over a
/// placeholder. Not thread-safe.
/// </summary>
public sealed class IpcWriter : IDisposable, IAsyncDisposable, IBatchWriter
{
    private static readonly byte[] EndOfStream = [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];
    private static readonly byte[] FileStart = [.. "ARROW1\0\0"u8];

    private readonly Stream _stream;
    private readonly IpcWriteOptions _options;
    private readonly bool _leaveOpen;
    private readonly BatchOwnership _ownership;
    private readonly IpcMessageEncoder _encoder;
    private readonly List<IpcBlock> _dictionaryBlocks = [];
    private readonly List<IpcBlock> _batchBlocks = [];
    private readonly byte[] _prefix = new byte[10]; // a compressed buffer's length written before it; the file's tail
    private long _position;  // bytes written to the stream
    private long _planned;   // where the messages handed over so far end (ahead of _position while one is written behind)
    private Task? _pending;  // the messages of the last batch being written behind (with compression)

    // BatchOwnership.Writer: batches compressed side by side, written in order by a chain of tasks.
    private readonly Queue<(Task Written, long Bytes)> _ahead = [];
    private long _aheadBytes;
    private Task _chain = Task.CompletedTask; // the last batch's write (it waits for every earlier one)
    private volatile bool _stopping;           // aborted or disposed: batches still on their way are not written
    // Blocking calls: work items (a helper of the pool runs one when free, else whoever waits for it). Owned batches:
    // each compressed by an item, queued in order, written by one writer at a time (whoever holds _writeLock: an item
    // of the writes, or a caller waiting), which compresses a batch itself when no one has started it, else writes its
    // messages as the thread compressing them hands them over. The caller's compressed batch: its write an item, joined
    // by the next call. Calls of the other way wait for these first (and the reverse).
    private readonly WorkGroup _compressions = new();
    private readonly WorkGroup _writes = new();
    private readonly object _ownedLock = new();
    private readonly object _writeLock = new();
    private readonly Queue<OwnedBatch> _owned = [];
    private readonly Queue<(OwnedBatch Batch, long Bytes)> _aheadOwned = [];
    private OwnedBatch? _lastOwned;
    private Exception? _ownedFailure;
    private int _pumpWanted, _pumpQueued;
    private Work? _pendingWork;
    private bool _started, _completed, _aborted, _faulted, _disposed;

    private IpcWriter(Stream stream, Schema schema, IpcWriteOptions options, bool leaveOpen, BatchOwnership ownership)
    {
        options.Validate();
        BatchWriters.Check(ownership);
        _leaveOpen = leaveOpen;
        _ownership = ownership;
        Schema = schema;
        _stream = stream;
        _options = options;
        _encoder = new IpcMessageEncoder(schema, options.Compression.IpcCodec, options.Compression.IpcLevel, options.MaxDegreeOfParallelism,
            options.Format == IpcFormat.File, options.ZstdFrameBytes);
    }

    /// <summary>The bytes written to the stream so far (with compression, the last batch may still be on its way).</summary>
    public long BytesWritten => Interlocked.Read(ref _position);

    /// <summary>The schema the batches are written with.</summary>
    public Schema Schema { get; }

    /// <summary>Whether batches can still be written.</summary>
    internal bool IsWritable => !_completed && !_aborted && !_faulted && !_disposed;

    bool IBatchWriter.IsWritable => IsWritable;

    /// <summary>Creates a writer over a stream (nothing is written before the first batch, or <see cref="Complete"/>).</summary>
    /// <exception cref="NotSupportedException">The schema has a type Arrow IPC cannot hold.</exception>
    /// <param name="stream">The stream written to.</param>
    /// <param name="schema">The columns of the batches.</param>
    /// <param name="options">How the file is written; null: as the options are by default.</param>
    /// <param name="leaveOpen">Whether the stream stays open once the writer is disposed.</param>
    /// <param name="ownership">Who owns the batches: the caller, each compressed before Write returns; or the writer, which takes every batch, compresses several side by side and disposes each once written. The bytes are the same.</param>
    public static IpcWriter Create(Stream stream, Schema schema, IpcWriteOptions? options = null, bool leaveOpen = false,
        BatchOwnership ownership = BatchOwnership.Caller)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(schema);
        if (!stream.CanWrite) throw new ArgumentException("The stream is not writable.", nameof(stream));
        return new(stream, schema, options ?? new(), leaveOpen, ownership);
    }

    /// <summary>
    /// Creates a writer into a buffer writer: an array or native buffer writer, a pipe (flushed once a mebibyte is written and on completion, so writing waits while its reader is behind; never completed here). Nothing is written before the first batch, or
    /// <see cref="Complete"/>. A compressed batch is written once compressed whole (the output cannot be written back into).
    /// </summary>
    /// <exception cref="NotSupportedException">The schema has a type Arrow IPC cannot hold.</exception>
    /// <param name="output">The output written to.</param>
    /// <param name="schema">The columns of the batches.</param>
    /// <param name="options">How the file is written; null: as the options are by default.</param>
    /// <param name="ownership">Who owns the batches: the caller, each compressed before Write returns; or the writer, which takes every batch, compresses several side by side and disposes each once written. The bytes are the same.</param>
    public static IpcWriter Create(IBufferWriter<byte> output, Schema schema, IpcWriteOptions? options = null,
        BatchOwnership ownership = BatchOwnership.Caller) =>
        Create(BufferWriterStream.Over(output), schema, options, ownership: ownership);

    /// <summary>Creates (or overwrites) a file.</summary>
    /// <exception cref="NotSupportedException">The schema has a type Arrow IPC cannot hold.</exception>
    /// <param name="path">The file.</param>
    /// <param name="schema">The columns of the batches.</param>
    /// <param name="options">How the file is written; null: as the options are by default.</param>
    /// <param name="ownership">Who owns the batches: the caller, each compressed before Write returns; or the writer, which takes every batch, compresses several side by side and disposes each once written. The bytes are the same.</param>
    public static IpcWriter Create(string path, Schema schema, IpcWriteOptions? options = null,
        BatchOwnership ownership = BatchOwnership.Caller)
    {
        ArgumentNullException.ThrowIfNull(schema);
        var stream = OverwrittenFile.Open(path);
        try
        {
            return new(stream, schema, options ?? new(), leaveOpen: false, ownership);
        }
        catch
        {
            stream.Dispose();
            throw;
        }
    }

    /// <summary>Writes all batches to a stream and completes it. If writing fails, the stream holds what was written so far.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static void Write(Stream stream, Schema schema, IEnumerable<RecordBatch> batches, IpcWriteOptions? options = null)
    {
        using IpcWriter writer = Create(stream, schema, options, leaveOpen: true);
        BatchWriters.WriteAll(writer, batches);
    }

    /// <summary>Writes all batches to a file and completes it. If writing fails, the partial file is deleted.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static void Write(string path, Schema schema, IEnumerable<RecordBatch> batches, IpcWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(batches);
        BatchWriters.WriteFile(Create(path, schema, options), path, batches);
    }

    /// <summary>
    /// Writes rows of <typeparamref name="T"/> to a file and completes it (<see cref="IpcWriter{T}"/>). If writing
    /// fails, the partial file is deleted.
    /// </summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IEnumerable<T> rows,
        IpcWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = IpcWriter<T>.Create(path, options);
        try
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        catch
        {
            writer.Abort();
            writer.Dispose();
            File.Delete(path);
            throw;
        }
        writer.Dispose();
    }

    /// <summary>
    /// Writes rows of <typeparamref name="T"/> to a stream and completes the output (<see cref="IpcWriter{T}"/>). If
    /// writing fails, the stream holds what was written so far.
    /// </summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Stream stream, IEnumerable<T> rows,
        IpcWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        using var writer = IpcWriter<T>.Create(stream, options, leaveOpen: true);
        try
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        catch
        {
            writer.Abort();
            throw;
        }
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, IpcWriteOptions?)"/>
    public static async Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IAsyncEnumerable<T> rows,
        IpcWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = IpcWriter<T>.Create(path, options);
        try
        {
            await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
            await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            writer.Abort();
            await writer.DisposeAsync().ConfigureAwait(false);
            File.Delete(path);
            throw;
        }
        await writer.DisposeAsync().ConfigureAwait(false);
    }

    /// <inheritdoc cref="WriteRows{T}(Stream, IEnumerable{T}, IpcWriteOptions?)"/>
    public static async Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Stream stream, IAsyncEnumerable<T> rows,
        IpcWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = IpcWriter<T>.Create(stream, options, leaveOpen: true);
        await using var writerDisposal = writer.ConfigureAwait(false);
        try
        {
            await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
            await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            writer.Abort();
            throw;
        }
    }

    /// <summary>Writes all batches to a buffer writer and completes the output. If writing fails, the output holds what was written so far.</summary>
    public static void Write(IBufferWriter<byte> output, Schema schema, IEnumerable<RecordBatch> batches, IpcWriteOptions? options = null) =>
        Write(BufferWriterStream.Over(output), schema, batches, options);

    /// <inheritdoc cref="Write(IBufferWriter{byte}, Schema, IEnumerable{RecordBatch}, IpcWriteOptions?)"/>
    public static Task WriteAsync(IBufferWriter<byte> output, Schema schema, IAsyncEnumerable<RecordBatch> batches, IpcWriteOptions? options = null,
        CancellationToken cancellationToken = default) =>
        WriteAsync(BufferWriterStream.Over(output), schema, batches, options, cancellationToken);

    /// <summary>
    /// Writes rows of <typeparamref name="T"/> to a buffer writer and completes the output (<see cref="IpcWriter{T}"/>).
    /// If writing fails, the output holds what was written so far.
    /// </summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IBufferWriter<byte> output, IEnumerable<T> rows,
        IpcWriteOptions? options = null) =>
        WriteRows(BufferWriterStream.Over(output), rows, options);

    /// <inheritdoc cref="WriteRows{T}(IBufferWriter{byte}, IEnumerable{T}, IpcWriteOptions?)"/>
    public static Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IBufferWriter<byte> output, IAsyncEnumerable<T> rows,
        IpcWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        WriteRowsAsync(BufferWriterStream.Over(output), rows, options, cancellationToken);

    /// <inheritdoc cref="Write(Stream, Schema, IEnumerable{RecordBatch}, IpcWriteOptions?)"/>
    public static async Task WriteAsync(Stream stream, Schema schema, IAsyncEnumerable<RecordBatch> batches, IpcWriteOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        IpcWriter writer = Create(stream, schema, options, leaveOpen: true);
        await using var writerDisposal = writer.ConfigureAwait(false);
        await BatchWriters.WriteAllAsync(writer, batches, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc cref="Write(string, Schema, IEnumerable{RecordBatch}, IpcWriteOptions?)"/>
    public static async Task WriteAsync(string path, Schema schema, IAsyncEnumerable<RecordBatch> batches, IpcWriteOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(batches);
        await BatchWriters.WriteFileAsync(Create(path, schema, options), path, batches, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes a batch (and the dictionary batches it needs). By default the batch is not kept: it may be disposed once
    /// this returns. With <see cref="BatchOwnership.Writer"/> the writer takes it (in every case, also when this
    /// fails) and disposes it once written, after this returns.
    /// </summary>
    /// <exception cref="ArgumentException">The batch does not match the schema.</exception>
    /// <exception cref="InvalidOperationException">In the file format, a dictionary changes other than by growing.</exception>
    public void Write(RecordBatch batch) => DualMode.Sync(WriteCoreAsync(batch, null, false, default));

    /// <summary>Writes a batch with custom metadata on its message.</summary>
    public void Write(RecordBatch batch, IReadOnlyDictionary<string, string> metadata) => DualMode.Sync(WriteCoreAsync(batch, metadata, false, default));

    /// <inheritdoc cref="Write(RecordBatch)"/>
    public ValueTask WriteAsync(RecordBatch batch, CancellationToken cancellationToken = default) => WriteCoreAsync(batch, null, true, cancellationToken);

    /// <inheritdoc cref="Write(RecordBatch, IReadOnlyDictionary{string, string})"/>
    public ValueTask WriteAsync(RecordBatch batch, IReadOnlyDictionary<string, string> metadata, CancellationToken cancellationToken = default) =>
        WriteCoreAsync(batch, metadata, true, cancellationToken);

    /// <summary>Writes what is still missing (the schema when no batch came, the end-of-stream marker, a file's footer) and flushes the stream.</summary>
    public void Complete() => DualMode.Sync(CompleteCoreAsync(false, default));

    /// <inheritdoc cref="Complete"/>
    public ValueTask CompleteAsync(CancellationToken cancellationToken = default) => CompleteCoreAsync(true, cancellationToken);

    /// <summary>
    /// Gives the output up: <see cref="Dispose"/> then closes the writer without completing it (the stream keeps what
    /// was written: no end-of-stream marker, no footer). For a failure outside the writer:
    /// <c>try { …; writer.Complete(); } catch { writer.Abort(); throw; }</c>. Writing or completing afterwards throws.
    /// </summary>
    public void Abort()
    {
        if (_completed || _disposed) return;
        _aborted = true;
        _stopping = true; // batches still on their way are freed unwritten
    }

    private void CheckWritable()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_completed) throw new InvalidOperationException("The IPC writer has been completed.");
        if (_aborted) throw new InvalidOperationException("The IPC writer was aborted.");
        if (_faulted) throw new InvalidOperationException("The IPC writer failed earlier; its output cannot be completed.");
    }

    private async ValueTask WriteCoreAsync(RecordBatch batch, IReadOnlyDictionary<string, string>? metadata, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(batch);
        try
        {
            if (useAsync) await AfterBlockingAsync().ConfigureAwait(false);
            else AfterAsynchronous();
        }
        catch
        {
            if (_ownership == BatchOwnership.Writer) batch.Dispose();
            throw;
        }
        if (_ownership == BatchOwnership.Writer)
        {
            await WriteOwnedAsync(batch, metadata, useAsync, ct).ConfigureAwait(false);
            return;
        }
        CheckWritable();
        await StartAsync(useAsync, ct).ConfigureAwait(false);
        if (_options.Compression.IpcCodec != IpcCompression.None)
        {
            await WriteBehindAsync(batch, metadata, useAsync).ConfigureAwait(false);
            return;
        }
        // Encoding refuses a batch that does not fit before anything is written: the output stays valid.
        List<IpcOutgoingMessage> messages = _encoder.Batch(batch, metadata?.ToList(), _planned);
        try
        {
            foreach (IpcOutgoingMessage message in messages)
            {
                (message.IsDictionary ? _dictionaryBlocks : _batchBlocks).Add(new IpcBlock(_planned, message.Metadata.Length, message.BodyLength));
                _planned += message.Size;
                await WriteMessageAsync(message, useAsync, ct).ConfigureAwait(false);
            }
        }
        catch
        {
            _faulted = true;
            throw;
        }
        finally
        {
            foreach (IpcOutgoingMessage message in messages) message.Dispose();
        }
    }

    /// <summary>
    /// <see cref="BatchOwnership.Caller"/> with compression: the batch's messages are compressed here (the caller's
    /// arrays are read until this returns; what is kept of them is copied) and written behind, after the batch before,
    /// each as soon as it is compressed (a large record batch even buffer by buffer: <see cref="Streams"/>). A failure
    /// of the batch before is thrown here, as is a failure of this batch's writing that stops its compression; a later
    /// one surfaces from the next call.
    /// </summary>
    private async ValueTask WriteBehindAsync(RecordBatch batch, IReadOnlyDictionary<string, string>? metadata, bool useAsync)
    {
        // Encoding refuses a batch that does not fit before anything is written: the output stays valid.
        List<IpcOutgoingMessage> messages = _encoder.Prepare(batch, metadata?.ToList());
        if (Streams(messages[^1])) messages[^1].StreamBody();
        if (!useAsync)
        {
            WriteBehindBlocking(messages);
            return;
        }
        Task? previous = _pending;
        var compressed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stop = new CancellationTokenSource();
        CancellationToken token = stop.Token;
        Task written = Task.Run(() => WriteMessagesAsync(previous, compressed.Task, stop, messages, null, useAsync));
        _pending = written;
        try
        {
            IpcOutgoingMessage.CompressAll(messages, _encoder.CompressionSettings, true, token);
        }
        catch
        {
            compressed.SetResult();
            _faulted = true;
            await written.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (written.IsFaulted && token.IsCancellationRequested) await written.ConfigureAwait(false); // the write failed first: its failure
            throw;
        }
        compressed.SetResult();
        if (previous is not null) await WaitAsync(previous, useAsync, default).ConfigureAwait(false);
    }

    // WriteBehindAsync for a blocking call: the write a work item (the caller compresses meanwhile; the item waits for
    // each message, or each buffer, as the caller compresses it), joined by the next call.
    private void WriteBehindBlocking(List<IpcOutgoingMessage> messages)
    {
        Work? previous = _pendingWork;
        var compressed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stop = new CancellationTokenSource();
        CancellationToken token = stop.Token;
        Work written = _writes.Fork(() => WriteMessagesBlocking(previous, null, compressed.Task, stop, messages, null));
        _pendingWork = written;
        try
        {
            IpcOutgoingMessage.CompressAll(messages, _encoder.CompressionSettings, true, token);
        }
        catch
        {
            compressed.SetResult();
            _faulted = true;
            _writes.Wait(written, help: false);
            if (written.Failure is { } failure && token.IsCancellationRequested) ExceptionDispatchInfo.Throw(failure); // the write failed first
            throw;
        }
        compressed.SetResult();
        if (previous is not null) Wait(previous);
    }

    // The batch before written (run here when no one has started it), then the messages, each once compressed (the
    // compression run here when no one has started it, else waited for message by message, buffer by buffer, as the
    // thread compressing hands them over). An earlier failure fails this batch too, unwritten; a failure stops the
    // compression. The messages and the batch (when the writer took it) freed once the compression has ended.
    private void WriteMessagesBlocking(Work? previous, Work? compression, Task? compressedByCaller, CancellationTokenSource stop,
        List<IpcOutgoingMessage> messages, RecordBatch? batch)
    {
        try
        {
            if (previous is not null) _writes.Join(previous, help: false); // rethrows the earlier failure
            if (_stopping) return;
            if (compression is not null) _compressions.TryRun(compression);
            DualMode.Sync(WriteMessagesCoreAsync(messages, useAsync: false));
        }
        catch
        {
            stop.Cancel();
            throw;
        }
        finally
        {
            if (compression is not null) WorkGroup.Drop(compression); // not started: never; running: ends, stopped
            else compressedByCaller?.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult(); // the caller compressing
            foreach (IpcOutgoingMessage message in messages) message.Dispose();
            batch?.Dispose();
            stop.Dispose();
        }
    }

    /// <summary>
    /// <see cref="BatchOwnership.Writer"/>: takes the batch; once it is checked and its dictionaries settled (in
    /// order, here), its messages are compressed on the thread pool and written after the batches before it, by a task
    /// that then frees them and the batch. Up to <see cref="IpcWriteOptions.MaxDegreeOfParallelism"/> batches (and
    /// <see cref="IpcWriteOptions.InFlightBytes"/> of their buffers, one batch at least) are on their way at once;
    /// beyond, this waits for the oldest to be written.
    /// </summary>
    private async ValueTask WriteOwnedAsync(RecordBatch batch, IReadOnlyDictionary<string, string>? metadata, bool useAsync, CancellationToken ct)
    {
        List<IpcOutgoingMessage> messages;
        try
        {
            CheckWritable();
            await StartAsync(useAsync, ct).ConfigureAwait(false);
            // Encoding refuses a batch that does not fit before anything is written: the output stays valid.
            messages = _encoder.Prepare(batch, metadata?.ToList());
        }
        catch
        {
            batch.Dispose();
            throw;
        }
        long bytes = messages.Sum(m => m.RawBytes);
        if (!useAsync)
        {
            WriteOwnedBlocking(batch, messages, bytes);
            return;
        }
        try
        {
            while (_ahead.Count >= _options.MaxDegreeOfParallelism || _ahead.Count > 0 && _aheadBytes + bytes > _options.InFlightBytes)
            {
                var (written, oldest) = _ahead.Dequeue();
                _aheadBytes -= oldest;
                await WaitAsync(written, useAsync, ct).ConfigureAwait(false);
            }
        }
        catch
        {
            foreach (IpcOutgoingMessage message in messages) message.Dispose();
            batch.Dispose();
            throw;
        }
        if (Streams(messages[^1])) messages[^1].StreamBody();
        var settings = _encoder.CompressionSettings;
        var stop = new CancellationTokenSource();
        CancellationToken token = stop.Token;
        Task compressed = Task.Run(() => IpcOutgoingMessage.CompressAll(messages, settings, false, token));
        Task previous = _chain;
        _chain = Task.Run(() => WriteMessagesAsync(previous, compressed, stop, messages, batch, useAsync));
        _ahead.Enqueue((_chain, bytes));
        _aheadBytes += bytes;
    }

    // An owned batch of a blocking call: its messages, compressed by an item, written in order by the writer of the moment.
    private sealed class OwnedBatch(List<IpcOutgoingMessage> messages, RecordBatch batch, Work compression, CancellationTokenSource stop)
    {
        public readonly List<IpcOutgoingMessage> Messages = messages;
        public readonly RecordBatch Batch = batch;
        public readonly Work Compression = compression;
        public readonly CancellationTokenSource Stop = stop;
        public bool Written; // under _ownedLock
    }

    // WriteOwnedAsync for a blocking call: room made (the oldest batches written, here when no one writes them), then
    // the batch's compression forked and the batch queued, written behind.
    private void WriteOwnedBlocking(RecordBatch batch, List<IpcOutgoingMessage> messages, long bytes)
    {
        try
        {
            while (_aheadOwned.Count >= _options.MaxDegreeOfParallelism || _aheadOwned.Count > 0 && _aheadBytes + bytes > _options.InFlightBytes)
            {
                var (oldest, oldestBytes) = _aheadOwned.Dequeue();
                _aheadBytes -= oldestBytes;
                WaitWritten(oldest, quietly: false);
            }
        }
        catch
        {
            foreach (IpcOutgoingMessage message in messages) message.Dispose();
            batch.Dispose();
            throw;
        }
        if (Streams(messages[^1])) messages[^1].StreamBody();
        var settings = _encoder.CompressionSettings;
        var stop = new CancellationTokenSource();
        CancellationToken token = stop.Token;
        Work compression = _compressions.Fork(() => IpcOutgoingMessage.CompressAll(messages, settings, false, token));
        var owned = new OwnedBatch(messages, batch, compression, stop);
        lock (_ownedLock) _owned.Enqueue(owned);
        _lastOwned = owned;
        _aheadOwned.Enqueue((owned, bytes));
        _aheadBytes += bytes;
        WriteBehind();
    }

    // The owned batches queued written by an item of the writes (a helper of the pool when one is free, else whoever
    // waits next): one is queued unless one is queued already (one running looks once more before it ends).
    private void WriteBehind()
    {
        Interlocked.Exchange(ref _pumpWanted, 1);
        if (Interlocked.CompareExchange(ref _pumpQueued, 1, 0) == 0)
            _writes.Fork(() =>
            {
                Volatile.Write(ref _pumpQueued, 0);
                Interlocked.Exchange(ref _pumpWanted, 1);
                while (Volatile.Read(ref _pumpWanted) == 1 && Monitor.TryEnter(_writeLock))
                {
                    try
                    {
                        Volatile.Write(ref _pumpWanted, 0);
                        WriteOwned(until: null);
                    }
                    finally
                    {
                        Monitor.Exit(_writeLock);
                    }
                    Interlocked.MemoryBarrier();
                }
            });
    }

    // The owned batches queued, written in order up to `until` (null: all) by the holder of _writeLock: compressed here
    // when no one has started that, else written as the thread compressing hands their messages over. After a failure
    // (or once the writer stops) the rest are dropped. Each freed once its compression has ended.
    private void WriteOwned(OwnedBatch? until)
    {
        while (true)
        {
            OwnedBatch? next;
            lock (_ownedLock)
                if (!_owned.TryPeek(out next) || until is { Written: true }) return;
            try
            {
                if (_stopping || Volatile.Read(ref _ownedFailure) is not null) next.Stop.Cancel();
                else
                {
                    _compressions.TryRun(next.Compression);
                    DualMode.Sync(WriteMessagesCoreAsync(next.Messages, useAsync: false));
                }
            }
            catch (Exception e)
            {
                next.Stop.Cancel();
                Interlocked.CompareExchange(ref _ownedFailure, e, null);
            }
            finally
            {
                try
                {
                    WorkGroup.Drop(next.Compression); // not started: never; running: ends (stopped after a failure)
                    foreach (IpcOutgoingMessage message in next.Messages) message.Dispose();
                    next.Batch.Dispose();
                    next.Stop.Dispose();
                }
                catch (Exception e)
                {
                    Interlocked.CompareExchange(ref _ownedFailure, e, null);
                }
                finally
                {
                    // Written (or given up) whatever failed: its waiters always wake.
                    lock (_ownedLock)
                    {
                        _owned.Dequeue();
                        next.Written = true;
                        Monitor.PulseAll(_ownedLock);
                    }
                }
            }
        }
    }

    // Until an owned batch is written: written here (with those before it) unless a writer is at it, else waited for
    // batch by batch (that writer is running; it may go on past this batch, this call does not wait for that). A failure
    // of it or of one before faults the writer and is thrown (unless quietly).
    private void WaitWritten(OwnedBatch batch, bool quietly)
    {
        while (true)
        {
            lock (_ownedLock)
                if (batch.Written) break;
            if (Monitor.TryEnter(_writeLock))
            {
                try
                {
                    WriteOwned(until: batch);
                }
                finally
                {
                    Monitor.Exit(_writeLock);
                }
                continue;
            }
            lock (_ownedLock)
                if (!batch.Written) Monitor.Wait(_ownedLock, 5); // pulsed per batch; the timeout covers a writer that let the lock go
        }
        bool more;
        lock (_ownedLock) more = _owned.Count > 0;
        if (more) WriteBehind(); // a writer item that found the lock taken may have left them
        if (!quietly && Volatile.Read(ref _ownedFailure) is { } failure)
        {
            _faulted = true;
            ExceptionDispatchInfo.Throw(failure);
        }
    }

    // Every owned batch of blocking calls written (Complete); a failure faults the writer and is thrown.
    private void WaitOwned()
    {
        _aheadOwned.Clear();
        if (_lastOwned is { } last) WaitWritten(last, quietly: false);
        _lastOwned = null;
    }

    /// <summary>A blocking call's wait for the caller's batch written behind (run here when no one has started it); its failure faults the writer and is thrown here.</summary>
    private void Wait(Work written)
    {
        try
        {
            _writes.Join(written, help: false);
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    // A blocking call after asynchronous ones: their writes waited for first (the order written kept; a writer called
    // both ways waits here for tasks of the pool).
    private void AfterAsynchronous()
    {
        if (_pending is not null) DualMode.Sync(WaitBehindAsync(false));
        if (!_chain.IsCompleted) DualMode.Sync(WaitChainAsync(false));
    }

    // An asynchronous call after blocking ones: their writes waited for first (owned batches on a task of the pool).
    private async ValueTask AfterBlockingAsync()
    {
        if (_pendingWork is { } pending)
        {
            _pendingWork = null;
            try
            {
                await _writes.JoinAsync(pending).ConfigureAwait(false);
            }
            catch
            {
                _faulted = true;
                throw;
            }
        }
        if (_lastOwned is not null) await Task.Run(WaitOwned).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether a record batch is written as its buffers are compressed (<see cref="WriteStreamedAsync"/>): compressed,
    /// large enough, and an output that can go back to write its metadata.
    /// </summary>
    private bool Streams(IpcOutgoingMessage recordBatch) =>
        _options.Compression.IpcCodec != IpcCompression.None && _stream.CanSeek && recordBatch.RawBytes >= _options.StreamBodyFrom;

    /// <summary>
    /// Writes a batch's messages after the batches before it (an earlier failure fails it too, unwritten), each once
    /// compressed (a streamed one buffer by buffer), framing them where they land. A failure stops the compression.
    /// Once the compression has ended, frees the messages and the batch (when the writer took it).
    /// </summary>
    private async Task WriteMessagesAsync(Task? previous, Task compressed, CancellationTokenSource stop, List<IpcOutgoingMessage> messages,
        RecordBatch? batch, bool useAsync)
    {
        try
        {
            if (previous is not null)
            {
                await previous.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                if (previous.IsFaulted) await previous.ConfigureAwait(false); // rethrows the earlier failure
            }
            if (_stopping) return;
            await WriteMessagesCoreAsync(messages, useAsync).ConfigureAwait(false);
        }
        catch
        {
            stop.Cancel();
            throw;
        }
        finally
        {
            await compressed.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            foreach (IpcOutgoingMessage message in messages) message.Dispose();
            batch?.Dispose();
            stop.Dispose();
        }
    }

    // The messages, each once compressed (blocking: waited for, the thread compressing them at work), framed where they land.
    private async ValueTask WriteMessagesCoreAsync(List<IpcOutgoingMessage> messages, bool useAsync)
    {
        foreach (IpcOutgoingMessage message in messages)
        {
            if (message.Streamed is not null)
            {
                await WriteStreamedAsync(message, useAsync).ConfigureAwait(false);
                continue;
            }
            if (useAsync) await message.Compressed.ConfigureAwait(false);
            else message.Compressed.GetAwaiter().GetResult();
            message.Frame(_planned);
            (message.IsDictionary ? _dictionaryBlocks : _batchBlocks).Add(new IpcBlock(_planned, message.Metadata.Length, message.BodyLength));
            _planned += message.Size;
            await WriteMessageAsync(message, useAsync, CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// A record batch written as its buffers are compressed: a placeholder metadata (as long as the real one), then each
    /// buffer as soon as it and those before it are compressed, freed once written; then the metadata over the
    /// placeholder. The bytes are those written once compressed.
    /// </summary>
    private async ValueTask WriteStreamedAsync(IpcOutgoingMessage message, bool useAsync)
    {
        IpcBodyStream body = message.Streamed!;
        long origin = _stream.Position, start = _planned;
        byte[] placeholder = message.Placeholder(start);
        await WriteBytesAsync(placeholder, useAsync, CancellationToken.None).ConfigureAwait(false);
        long at = 0, next = 0; // where the bytes written end, where the next buffer goes (as IpcBatchEncoder.Layout)
        for (int i = 0; i < body.Count; i++)
        {
            IpcStreamedBuffer buffer = useAsync ? await body.Ready(i).ConfigureAwait(false) : body.Ready(i).GetAwaiter().GetResult();
            IpcPiece piece = buffer.Piece;
            long offset = next;
            next = (offset + piece.Size + IpcBatchEncoder.Alignment - 1) / IpcBatchEncoder.Alignment * IpcBatchEncoder.Alignment;
            if (piece.Size == 0) continue;
            await PadAsync(offset - at, useAsync, CancellationToken.None).ConfigureAwait(false);
            if (piece.Prefixed)
            {
                BinaryPrimitives.WriteInt64LittleEndian(_prefix, piece.Prefix);
                await WriteBytesAsync(_prefix.AsMemory(0, 8), useAsync, CancellationToken.None).ConfigureAwait(false);
            }
            if (buffer.Pieces is not { } pieces) await WriteNativeAsync(piece.Pointer, piece.Length, useAsync, CancellationToken.None).ConfigureAwait(false);
            else
            {
                // Compressed: its units' bytes one after the other (LZ4 blocks inside their frame).
                if (buffer.Framed) await WriteBytesAsync(IpcBodyStream.Lz4FrameHeader, useAsync, CancellationToken.None).ConfigureAwait(false);
                foreach (IpcChunkPiece unit in pieces) await WriteNativeAsync(unit.Pointer, unit.Length, useAsync, CancellationToken.None).ConfigureAwait(false);
                if (buffer.Framed) await WriteBytesAsync(IpcBodyStream.Lz4FrameEnd, useAsync, CancellationToken.None).ConfigureAwait(false);
            }
            body.Release(i);
            at = offset + piece.Size;
        }
        await PadAsync(next - at, useAsync, CancellationToken.None).ConfigureAwait(false);
        if (useAsync) await message.Compressed.ConfigureAwait(false);
        else message.Compressed.GetAwaiter().GetResult();
        message.Frame(start);
        if (message.Metadata.Length != placeholder.Length || message.BodyLength != next)
            throw new InvalidOperationException($"The record batch was laid out otherwise than written: metadata {message.Metadata.Length} bytes for "
                + $"{placeholder.Length}, body {message.BodyLength} bytes for {next}.");
        long end = _stream.Position;
        _stream.Seek(origin, SeekOrigin.Begin);
        await WriteBytesAsync(message.Metadata, useAsync, CancellationToken.None, counted: false).ConfigureAwait(false);
        _stream.Seek(end, SeekOrigin.Begin);
        _batchBlocks.Add(new IpcBlock(start, message.Metadata.Length, message.BodyLength));
        _planned += message.Size;
    }

    /// <summary>Waits for a batch's write; its failure faults the writer and is thrown here.</summary>
    private async ValueTask WaitAsync(Task written, bool useAsync, CancellationToken ct)
    {
        try
        {
            if (useAsync) await written.WaitAsync(ct).ConfigureAwait(false);
            else written.GetAwaiter().GetResult();
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested && !written.IsCompleted)
        {
            throw; // the caller gave up waiting: the writer is still sound
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    /// <summary>Waits for every batch on its way (<see cref="BatchOwnership.Writer"/>); a failure faults the writer and is thrown.</summary>
    private async ValueTask WaitChainAsync(bool useAsync)
    {
        _ahead.Clear();
        _aheadBytes = 0;
        if (!useAsync) WaitOwned();
        await WaitAsync(_chain, useAsync, default).ConfigureAwait(false);
    }

    /// <summary>Stops the batches on their way (they are freed unwritten) and waits for them, whatever they end with.</summary>
    private void StopChain()
    {
        _stopping = true;
        _ahead.Clear();
        _aheadOwned.Clear();
        if (_lastOwned is { } last) WaitWritten(last, quietly: true);
        _lastOwned = null;
        _chain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
    }

    /// <summary>Waits for the batch being written behind; its failure faults the writer and is thrown here.</summary>
    private async ValueTask WaitBehindAsync(bool useAsync)
    {
        if (!useAsync && _pendingWork is { } behind)
        {
            _pendingWork = null;
            Wait(behind);
        }
        if (_pending is not { } pending) return;
        _pending = null;
        try
        {
            if (useAsync) await pending.ConfigureAwait(false);
            else pending.GetAwaiter().GetResult();
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    /// <summary>Waits for the batch being written behind, whatever it ends with (the writer is closing without completing).</summary>
    private void WaitBehindQuietly()
    {
        if (_pendingWork is { } behind)
        {
            _pendingWork = null;
            _writes.Wait(behind, help: false); // its failure kept
        }
        if (_pending is not { } pending) return;
        _pending = null;
        pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
    }

    /// <summary>The file's magic and the schema message, once.</summary>
    private async ValueTask StartAsync(bool useAsync, CancellationToken ct)
    {
        if (_started) return;
        _started = true;
        try
        {
            if (_options.Format == IpcFormat.File) await WriteBytesAsync(FileStart, useAsync, ct).ConfigureAwait(false);
            using IpcOutgoingMessage schema = _encoder.SchemaMessage(_position, null);
            await WriteMessageAsync(schema, useAsync, ct).ConfigureAwait(false);
            _planned = _position;
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    private async ValueTask WriteMessageAsync(IpcOutgoingMessage message, bool useAsync, CancellationToken ct)
    {
        await WriteBytesAsync(message.Metadata, useAsync, ct).ConfigureAwait(false);
        if (message.Body is not { } body) return;
        long at = 0;
        for (int i = 0; i < body.Buffers.Count; i++)
        {
            IpcPiece piece = body.Buffers[i];
            IpcBuffer place = message.Layout[i];
            if (place.Length == 0) continue;
            await PadAsync(place.Offset - at, useAsync, ct).ConfigureAwait(false);
            if (piece.Prefixed)
            {
                BinaryPrimitives.WriteInt64LittleEndian(_prefix, piece.Prefix);
                await WriteBytesAsync(_prefix.AsMemory(0, 8), useAsync, ct).ConfigureAwait(false);
            }
            await WriteNativeAsync(piece.Pointer, piece.Length, useAsync, ct).ConfigureAwait(false);
            at = place.Offset + place.Length;
        }
        await PadAsync(message.BodyLength - at, useAsync, ct).ConfigureAwait(false);
    }

    private static readonly byte[] Zeros = new byte[IpcBatchEncoder.Alignment];

    private async ValueTask PadAsync(long count, bool useAsync, CancellationToken ct)
    {
        while (count > 0)
        {
            int n = (int)Math.Min(count, Zeros.Length);
            await WriteBytesAsync(Zeros.AsMemory(0, n), useAsync, ct).ConfigureAwait(false);
            count -= n;
        }
    }

    /// <summary>Writes bytes, counted in <see cref="BytesWritten"/> unless they overwrite bytes written before.</summary>
    private async ValueTask WriteBytesAsync(ReadOnlyMemory<byte> bytes, bool useAsync, CancellationToken ct, bool counted = true)
    {
        if (useAsync) await _stream.WriteAsync(bytes, ct).ConfigureAwait(false);
        else _stream.Write(bytes.Span);
        if (counted) Interlocked.Add(ref _position, bytes.Length);
    }

    private async ValueTask WriteNativeAsync(nint pointer, long length, bool useAsync, CancellationToken ct)
    {
        for (long done = 0; done < length;)
        {
            int n = (int)Math.Min(length - done, 1 << 30);
            await WriteBytesAsync(Memory(pointer + (nint)done, n), useAsync, ct).ConfigureAwait(false);
            done += n;
        }

        static unsafe ReadOnlyMemory<byte> Memory(nint p, int n) => PointerMemory.Of((byte*)p, n);
    }

    private async ValueTask CompleteCoreAsync(bool useAsync, CancellationToken ct)
    {
        CheckWritable();
        try
        {
            if (useAsync) await AfterBlockingAsync().ConfigureAwait(false);
            await StartAsync(useAsync, ct).ConfigureAwait(false);
            await WaitBehindAsync(useAsync).ConfigureAwait(false);
            await WaitChainAsync(useAsync).ConfigureAwait(false);
            await WriteBytesAsync(EndOfStream, useAsync, ct).ConfigureAwait(false);
            if (_options.Format == IpcFormat.File)
            {
                byte[] footer = IpcMetadataWriter.Footer(_encoder.Schema, _dictionaryBlocks, _batchBlocks, _options.Metadata?.ToList());
                await WriteBytesAsync(footer, useAsync, ct).ConfigureAwait(false);
                BinaryPrimitives.WriteInt32LittleEndian(_prefix, footer.Length); // the tail: the footer's length and the magic
                "ARROW1"u8.CopyTo(_prefix.AsSpan(4));
                await WriteBytesAsync(_prefix.AsMemory(0, 10), useAsync, ct).ConfigureAwait(false);
            }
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

    /// <summary>Completes the output unless writing failed or the writer was aborted, and closes the stream unless asked not to.</summary>
    public void Dispose()
    {
        if (_disposed) return;
        try
        {
            if (!_completed && !_faulted && !_aborted) Complete();
        }
        finally
        {
            _disposed = true;
            WaitBehindQuietly(); // aborted or failed: the batch on its way still finishes before the stream closes
            StopChain();
            _encoder.Dispose();
            if (!_leaveOpen) _stream.Dispose();
        }
    }

    /// <inheritdoc cref="Dispose"/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        try
        {
            if (!_completed && !_faulted && !_aborted) await CompleteAsync().ConfigureAwait(false);
        }
        finally
        {
            _disposed = true;
            if (_pending is { } pending)
            {
                _pending = null;
                await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
            _stopping = true;
            _ahead.Clear();
            await _chain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (_pendingWork is { } behind) await _writes.JoinAsync(behind).AsTask().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            _aheadOwned.Clear();
            if (_lastOwned is { } last) await Task.Run(() => WaitWritten(last, quietly: true)).ConfigureAwait(false);
            _lastOwned = null;
            _encoder.Dispose();
            if (!_leaveOpen) await _stream.DisposeAsync().ConfigureAwait(false);
        }
    }
}
