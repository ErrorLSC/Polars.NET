using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>
/// Reads an Arrow IPC stream (the stream format: <c>.arrows</c>, or what a socket or pipe carries) forward, message
/// by message: the schema first, then dictionary batches (replacements and deltas) and record batches, until the
/// end-of-stream marker or the end of the data. Only the selected columns' buffers are kept: the rest of each body is
/// skipped. Every array is checked before it is returned. Batches own their memory: dispose them. Not thread-safe.
/// </summary>
/// <remarks>
/// With <see cref="IpcReadOptions.MaxDegreeOfParallelism"/> above 1 the stream is read ahead, from the first read on
/// (messages in order, never past the end-of-stream marker or the message that reaches
/// <see cref="IpcReadOptions.MaxRows"/>): begun by <see cref="ReadNext"/>, by a thread of the reader's own (not one of
/// the thread pool) reading the stream blocking; begun by <see cref="ReadNextAsync"/>, by a task reading it
/// asynchronously (a blocking read of such a reader then waits for that task). The batches it reads are decoded in
/// parallel, up to that many ahead of the consumer, by helpers of the thread pool when free, else by the consumer when
/// it reaches them. A batch is delivered as soon as it is decoded: the reader never waits for later messages. Until the stream ends, its position is therefore past the batches delivered; with
/// <see cref="IpcReadOptions.FilterRows"/> and a row limit, the reader may read past the batch that reaches the limit.
/// Disposing the reader cancels a read in progress (a stream the reader owns is closed first) and waits for it to end,
/// up to a second: a stream whose reads ignore cancellation and block finishes that read in the background, the
/// batches read ahead and the dictionaries released after it (a stream left open must then not be read meanwhile). Read-ahead holds up to that many batches, while their bodies stay within 512 MiB.
/// </remarks>
public sealed class IpcStreamReader : IDisposable, IAsyncDisposable
{
    private const int SkipChunk = 1 << 16;

    private readonly Stream _stream;
    private readonly bool _leaveOpen;
    private readonly IpcReadOptions _options;
    private readonly IpcSchema _schema;
    private readonly IpcDecoding _decoding;
    private readonly IpcDictionaries _dictionaries = new();
    private readonly NativeByteBuffer _prefix = IpcIO.Scratch(8); // a message's prefix: one reader of the stream at a time
    private long _left;
    private long _next; // the rows of the batches delivered or passed over (the row index of the next)
    private bool _ended;
    private bool _disposed;

    // Reading ahead (more than one thread): the producer (a thread of the reader's own, reading blocking; or a task,
    // reading asynchronously) reads the stream and forks each record batch's decoding as an item of _decodes; the items
    // queue in order (under _aheadLock) for the consumer, which runs one itself when no helper has started it.
    private bool _producing;
    private readonly TaskCompletionSource _produced = new(TaskCreationOptions.RunContinuationsAsynchronously); // the producer has ended
    private CancellationTokenSource? _cancel;
    private readonly WorkGroup _decodes = new();
    private readonly object _aheadLock = new();
    private readonly Queue<Ahead> _queue = [];
    private readonly SemaphoreSlim _queued = new(0); // an item queued (the producer's end and its failure included)
    private readonly SemaphoreSlim _taken = new(0);  // an item taken: room for the producer, maybe
    private long _aheadBytes;                        // body bytes of the batches queued (under _aheadLock)
    private bool _producerEnded, _releaseOnEnd;      // under _aheadLock

    private IpcStreamReader(Stream stream, bool leaveOpen, IpcReadOptions options, IpcSchema schema, IReadOnlyList<KeyValuePair<string, string>>? metadata)
    {
        _stream = stream;
        _leaveOpen = leaveOpen;
        _options = options;
        _schema = schema;
        _decoding = new IpcDecoding(schema, options);
        _left = options.MaxRows ?? long.MaxValue;
        SchemaMessageMetadata = IpcIO.Metadata(metadata);
    }

    /// <summary>The schema of the batches (the selected columns), with the schema's custom metadata.</summary>
    public Schema Schema => _decoding.OutputSchema;

    /// <inheritdoc cref="IpcReader.FiltersExactly"/>
    public bool FiltersExactly => _decoding.FiltersExactly;

    /// <summary>The custom metadata of the schema message (empty when it has none).</summary>
    public IReadOnlyDictionary<string, string> SchemaMessageMetadata { get; }

    /// <summary>The custom metadata of the message of the batch read last (empty when it had none).</summary>
    public IReadOnlyDictionary<string, string> BatchMetadata { get; private set; } = FrozenDictionary<string, string>.Empty;

    /// <summary>
    /// Opens a stream, reading its schema message. Unless <paramref name="leaveOpen"/>, the stream is disposed with the
    /// reader, or when opening fails. Data in memory opens with <see cref="IpcFile.Open(ReadOnlyMemory{byte})"/>, which
    /// reads the stream format too (at offsets).
    /// </summary>
    /// <exception cref="IpcFormatException">The data is not an Arrow IPC stream, or its schema is damaged.</exception>
    /// <exception cref="ArgumentException">A column named in the options is not in the stream.</exception>
    public static IpcStreamReader Open(Stream stream, IpcReadOptions? options = null, bool leaveOpen = false)
    {
        options = Validated(stream, options, leaveOpen);
        return DualMode.Sync(OpenCoreAsync(stream, _ => options, leaveOpen, false, default));
    }

    /// <summary>The options checked before anything is read (a stream the reader would own is disposed when they are out of range).</summary>
    internal static IpcReadOptions Validated(Stream stream, IpcReadOptions? options, bool leaveOpen)
    {
        ArgumentNullException.ThrowIfNull(stream);
        options ??= new IpcReadOptions();
        try
        {
            options.Validate();
        }
        catch when (!leaveOpen)
        {
            stream.Dispose();
            throw;
        }
        return options;
    }

    /// <inheritdoc cref="Open"/>
    public static ValueTask<IpcStreamReader> OpenAsync(Stream stream, IpcReadOptions? options = null, bool leaveOpen = false,
        CancellationToken cancellationToken = default)
    {
        options = Validated(stream, options, leaveOpen);
        return OpenCoreAsync(stream, _ => options, leaveOpen, true, cancellationToken);
    }

    /// <summary>Opens a stream, its options chosen once its schema is read (<see cref="IpcStreamReader{T}"/> selects its members' columns).</summary>
    internal static async ValueTask<IpcStreamReader> OpenCoreAsync(Stream stream, Func<Schema, IpcReadOptions> choose, bool leaveOpen, bool useAsync,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(stream);
        try
        {
            IpcMessage message;
            using (NativeByteBuffer prefix = IpcIO.Scratch(8))
                message = await ReadMessageAsync(stream, prefix, first: true, useAsync, ct).ConfigureAwait(false) ?? throw IpcIO.EmptyStream();
            if (message.Kind != IpcMessageKind.Schema) throw IpcIO.NotStartingWithSchema(message.Kind);
            if (message.BodyLength != 0) await SkipAsync(stream, message.BodyLength, useAsync, ct).ConfigureAwait(false);
            IpcReadOptions options = choose(message.Schema!.Schema);
            options.Validate();
            return new IpcStreamReader(stream, leaveOpen, options, message.Schema!, message.Metadata);
        }
        catch when (!leaveOpen)
        {
            await stream.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Reads the next record batch (applying the dictionary batches before it); null at the end of the stream or after <see cref="IpcReadOptions.MaxRows"/>.</summary>
    /// <exception cref="IpcFormatException">A message is damaged or invalid, or the stream ends inside one.</exception>
    public RecordBatch? ReadNext() => DualMode.Sync(ReadNextCoreAsync(false, default));

    /// <inheritdoc cref="ReadNext"/>
    public ValueTask<RecordBatch?> ReadNextAsync(CancellationToken cancellationToken = default) => ReadNextCoreAsync(true, cancellationToken);

    /// <summary>Reads the remaining batches in order.</summary>
    public IEnumerable<RecordBatch> ReadBatches()
    {
        while (ReadNext() is { } batch) yield return batch;
    }

    /// <inheritdoc cref="ReadBatches"/>
    public async IAsyncEnumerable<RecordBatch> ReadBatchesAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        while (await ReadNextAsync(cancellationToken).ConfigureAwait(false) is { } batch) yield return batch;
    }

    /// <summary>The remaining batches as an Arrow stream that owns them (each disposed when the next is read).</summary>
    public Apache.Arrow.Ipc.IArrowArrayStream ReadArrowStream() => new IpcReader.OwningBatchStream(Schema, ReadBatches());

    private async ValueTask<RecordBatch?> ReadNextCoreAsync(bool useAsync, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_options.MaxDegreeOfParallelism > 1) return await TakeAheadAsync(useAsync, ct).ConfigureAwait(false);
        while (!_ended && _left > 0)
        {
            IpcMessage? message = await ReadMessageAsync(_stream, _prefix, first: false, useAsync, ct).ConfigureAwait(false);
            if (message is null)
            {
                _ended = true;
                break;
            }
            if (message.Kind == IpcMessageKind.DictionaryBatch)
            {
                await ApplyDictionaryAsync(message, useAsync, ct).ConfigureAwait(false);
                continue;
            }
            CheckRecordBatch(message);
            IpcBody body = await ReadBodyAsync(message, _decoding.Plan(message), useAsync, ct).ConfigureAwait(false);
            RecordBatch batch = _decoding.Deliver(_decoding.Decode(message, body, _dictionaries, _left), ref _next);
            if (_decoding.PassOver(batch)) continue;
            _left -= batch.Length;
            BatchMetadata = IpcIO.Metadata(message.Metadata);
            return batch;
        }
        return null;
    }

    /// <summary>A record batch, or the error for a message that is neither it nor a dictionary batch.</summary>
    private static void CheckRecordBatch(IpcMessage message)
    {
        if (message.Kind != IpcMessageKind.RecordBatch) throw IpcIO.Unexpected(message.Kind);
    }

    /// <summary>Applies a dictionary batch (one no selected column uses is skipped).</summary>
    private async ValueTask ApplyDictionaryAsync(IpcMessage message, bool useAsync, CancellationToken ct)
    {
        if (!_decoding.DictionaryIds.Contains(IpcIO.DictionaryBatch(message).Id))
        {
            await SkipAsync(_stream, message.BodyLength, useAsync, ct).ConfigureAwait(false);
            return;
        }
        IpcBody body = await ReadBodyAsync(message, IpcIO.DictionaryPlan(_schema, message), useAsync, ct).ConfigureAwait(false);
        IpcIO.Dictionary(_schema, message, body, _dictionaries, _options.ValidateUtf8, replacements: true);
    }

    /// <summary>A decoded batch and the custom metadata of its message.</summary>
    private sealed record Delivered(IpcDecoded Batch, IReadOnlyDictionary<string, string> Metadata);

    /// <summary>
    /// A batch read ahead: its decoding (a work item, read ahead for blocking reads; a task of the pool, read ahead for
    /// asynchronous ones, whose awaiting consumer may then go on on the thread that decoded it), the snapshot of the
    /// dictionaries and the body it decodes from (freed by whoever drops the item unstarted), the body bytes it counts
    /// against <see cref="IpcReadOptions.InFlightBytes"/>. Or the producer's failure, or its end (no decoding).
    /// </summary>
    private sealed record Ahead(Work<Delivered>? Decoding, Task<Delivered>? Pending, IpcDictionaries? Snapshot, IpcBody? Body, long Bytes,
        Exception? Failure)
    {
        public bool IsBatch => Decoding is not null || Pending is not null;
    }

    /// <summary>The next batch the producer read and the decodes made (starting it on the first call); null at the end.</summary>
    private async ValueTask<RecordBatch?> TakeAheadAsync(bool useAsync, CancellationToken ct)
    {
        if (!_producing) StartAhead(useAsync);
        while (!_ended && _left > 0)
        {
            if (useAsync) await _queued.WaitAsync(ct).ConfigureAwait(false);
            else _queued.Wait(ct);
            Ahead next;
            lock (_aheadLock)
            {
                next = _queue.Dequeue();
                _aheadBytes -= next.Bytes;
            }
            _taken.Release(); // room for the producer
            if (!next.IsBatch)
            {
                _ended = true;
                if (next.Failure is { } failure) ExceptionDispatchInfo.Throw(failure);
                break;
            }
            Delivered delivered;
            if (next.Pending is { } pending) delivered = useAsync ? await pending.ConfigureAwait(false) : pending.GetAwaiter().GetResult(); // read ahead asynchronously
            else if (useAsync) delivered = await _decodes.JoinAsync(next.Decoding!).ConfigureAwait(false);
            else delivered = _decodes.Join(next.Decoding!, help: false); // run here when no helper has started it
            RecordBatch batch = _decoding.Deliver(delivered.Batch, ref _next);
            if (_decoding.PassOver(batch)) continue;
            BatchMetadata = delivered.Metadata;
            if (batch.Length >= _left) _cancel!.Cancel(); // the last batch wanted: stop reading (a filter cannot tell the producer)
            if (batch.Length <= _left)
            {
                _left -= batch.Length;
                return batch;
            }
            int rows = (int)_left;
            _left = 0;
            return ArrowBatches.Head(batch, rows);
        }
        _ended = true;
        return null;
    }

    /// <summary>Done once the producer has ended and, after a dispose that left it blocked in a read, freed what it held (tests).</summary>
    internal Task Produced => _produced.Task;

    /// <summary>The batches read ahead and not taken yet (tests).</summary>
    internal int AheadQueued
    {
        get
        {
            lock (_aheadLock) return _queue.Count(a => a.IsBatch);
        }
    }

    /// <summary>Starts the producer: on a thread of the reader's own for a blocking first read, else as a task.</summary>
    private void StartAhead(bool useAsync)
    {
        _producing = true;
        _cancel = new CancellationTokenSource();
        CancellationToken token = _cancel.Token;
        if (useAsync)
        {
            _ = Task.Run(() => ProduceAsync(useAsync: true, token));
            return;
        }
        _ = DedicatedThreads.Run(() => DualMode.Sync(ProduceAsync(useAsync: false, token))); // its end is _produced
    }

    /// <summary>
    /// Reads the stream ahead (messages in order): dictionary batches applied here, record batches forked to be decoded
    /// against a snapshot of the dictionaries, queued in order (up to <see cref="IpcReadOptions.MaxDegreeOfParallelism"/>
    /// of them, and while their bodies stay within <see cref="IpcReadOptions.InFlightBytes"/>: at least one). A failure
    /// is queued after the batches before it, for the consumer to meet in its place; the end is queued last.
    /// </summary>
    private async ValueTask ProduceAsync(bool useAsync, CancellationToken ct)
    {
        long left = _decoding.Filters ? long.MaxValue : _left; // the rows the batches read hold (unknown with a filter)
        Exception? failure = null;
        try
        {
            while (left > 0)
            {
                ct.ThrowIfCancellationRequested(); // stopped: no further message read from a stream left open
                IpcMessage? message = await ReadMessageAsync(_stream, _prefix, first: false, useAsync, ct).ConfigureAwait(false);
                if (message is null) break;
                if (message.Kind == IpcMessageKind.DictionaryBatch)
                {
                    await ApplyDictionaryAsync(message, useAsync, ct).ConfigureAwait(false);
                    continue;
                }
                CheckRecordBatch(message);
                await RoomAsync(message.BodyLength, useAsync, ct).ConfigureAwait(false);
                IpcBody body = await ReadBodyAsync(message, _decoding.Plan(message), useAsync, ct).ConfigureAwait(false);
                long rows = left;
                if (!_decoding.Filters) left -= Math.Min(left, message.RecordBatch!.Length);
                IpcDictionaries snapshot = _dictionaries.Snapshot();
                IReadOnlyDictionary<string, string> metadata = IpcIO.Metadata(message.Metadata);
                Delivered Decode()
                {
                    using (snapshot) return new Delivered(_decoding.Decode(message, body, snapshot, rows), metadata);
                }
                Queue(useAsync
                    ? new Ahead(null, Task.Run(Decode), null, null, message.BodyLength, null)
                    : new Ahead(_decodes.Fork(Decode), null, snapshot, body, message.BodyLength, null));
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Disposed, or the consumer has its rows.
        }
        catch (Exception e)
        {
            failure = e;
        }
        Queue(new Ahead(null, null, null, null, 0, failure)); // the end (with the failure, if one ended it)
        bool release;
        lock (_aheadLock)
        {
            _producerEnded = true;
            release = _releaseOnEnd;
        }
        try
        {
            if (release) ReleaseAhead(); // the reader was disposed while a read blocked
        }
        catch (Exception)
        {
            // Nobody is left to report it to (on the reader's own thread it would end the process).
        }
        _produced.TrySetResult();
    }

    /// <summary>
    /// Waits until a batch of <paramref name="bytes"/> body bytes may be read ahead (the consumer signals each batch it
    /// takes), then counts it.
    /// </summary>
    private async ValueTask RoomAsync(long bytes, bool useAsync, CancellationToken ct)
    {
        while (true)
        {
            lock (_aheadLock)
            {
                if (_queue.Count < _options.MaxDegreeOfParallelism && (_aheadBytes == 0 || _aheadBytes + bytes <= _options.InFlightBytes))
                {
                    _aheadBytes += bytes;
                    return;
                }
            }
            if (useAsync) await _taken.WaitAsync(ct).ConfigureAwait(false);
            else _taken.Wait(ct);
        }
    }

    private void Queue(Ahead ahead)
    {
        lock (_aheadLock) _queue.Enqueue(ahead);
        _queued.Release();
    }

    /// <summary>A batch nobody will take: its decoding dropped (waited for when a helper runs it), what it holds freed.</summary>
    private static void Drop(Ahead ahead)
    {
        if (ahead.Pending is { } pending)
        {
            ((Task)pending).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult(); // the task always runs
            if (pending.IsCompletedSuccessfully) pending.Result.Batch.Dispose();
            return;
        }
        if (ahead.Decoding is not { } decoding) return;
        WorkGroup.Drop(decoding);
        if (!decoding.Ran)
        {
            ahead.Snapshot!.Dispose();
            ahead.Body!.Memory.Sealed();
        }
        else if (decoding.Failure is null) decoding.Result.Batch.Dispose();
    }

    /// <summary>How long disposing waits for the producer to end once cancelled (it ends at once unless a read blocks).</summary>
    private static readonly TimeSpan StopWait = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Stops reading ahead and releases the dictionaries: cancels the producer (closing the stream first when the
    /// reader owns it) and waits for it up to <see cref="StopWait"/>: a stream may block in a read that ignores
    /// cancellation until more data comes, and is then left to it; once it ends, the batches it queued are freed and the
    /// dictionaries released.
    /// </summary>
    private async ValueTask StopAheadAsync(bool useAsync)
    {
        _cancel!.Cancel();
        if (!_leaveOpen)
        {
            if (useAsync) await _stream.DisposeAsync().ConfigureAwait(false);
            else _stream.Dispose();
        }
        // A producer not blocked in a read ends at once: wait for it, so that a caller reusing its stream (left open)
        // finds no read of ours in progress. One blocked in a read is left to finish, and releases what it holds then.
        if (useAsync) await Task.WhenAny(_produced.Task, Task.Delay(StopWait)).ConfigureAwait(false);
        else _produced.Task.Wait(StopWait);
        lock (_aheadLock)
        {
            if (!_producerEnded)
            {
                _releaseOnEnd = true;
                return;
            }
        }
        ReleaseAhead();
    }

    /// <summary>Frees the batches queued and the dictionaries, once the producer has ended.</summary>
    private void ReleaseAhead()
    {
        Ahead[] left;
        lock (_aheadLock)
        {
            left = [.. _queue];
            _queue.Clear();
        }
        foreach (Ahead ahead in left) Drop(ahead);
        _dictionaries.Dispose();
        ((IDisposable)_prefix).Dispose();
        _cancel!.Dispose();
        _queued.Dispose();
        _taken.Dispose();
    }

    /// <summary>
    /// Reads the next message's prefix and metadata; null at the end-of-stream marker or at the end of the data (the
    /// format lets a writer end a stream by closing it).
    /// </summary>
    private static async ValueTask<IpcMessage?> ReadMessageAsync(Stream stream, NativeByteBuffer prefixBuffer, bool first, bool useAsync, CancellationToken ct)
    {
        nint prefix = IpcIO.At(prefixBuffer);
        long got = await ReadAsync(stream, prefix, 4, useAsync, ct).ConfigureAwait(false);
        if (got == 0)
        {
            if (first) throw IpcIO.EmptyStream();
            return null;
        }
        if (got < 4) throw new IpcFormatException(first ? "The data is too short to be an Arrow IPC stream." : "The Arrow IPC stream ends inside a message prefix.");
        if (first && Starts(prefix, IpcFraming.FileMagic[..4]))
            throw new IpcFormatException("The data is an Arrow IPC file, not a stream: open it with IpcFile.");
        if (first && Starts(prefix, "FEA1"u8))
            throw new IpcFormatException("The data is a Feather v1 file, which is not supported: write it again as Feather v2 (an Arrow IPC file).");
        if (Continued(prefix) && await ReadAsync(stream, prefix + 4, 4, useAsync, ct).ConfigureAwait(false) < 4)
            throw new IpcFormatException("The Arrow IPC stream ends inside a message prefix.");
        int length = MetadataLength(prefix);
        if (length == 0) return null;
        (nint metadata, long got2) = await ReadGrowingAsync(stream, length, useAsync, ct).ConfigureAwait(false);
        try
        {
            if (got2 < length) throw new IpcFormatException("The Arrow IPC stream ends inside a message's metadata.");
            return Parse(metadata, length);
        }
        finally
        {
            Free(metadata);
        }

        static bool Starts(nint p, ReadOnlySpan<byte> magic) => IpcIO.Bytes(p, 4).SequenceEqual(magic);
        static bool Continued(nint p) => IpcFraming.HasContinuation(IpcIO.Bytes(p, 4));

        static int MetadataLength(nint p)
        {
            try
            {
                return IpcFraming.MetadataLength(IpcIO.Bytes(p, 4), IpcIO.Bytes(p + 4, 4), out _);
            }
            catch (InvalidDataException e)
            {
                throw IpcIO.Format(e);
            }
        }

        static IpcMessage Parse(nint p, int length)
        {
            try
            {
                return IpcMetadata.ParseMessage(IpcIO.Bytes(p, length));
            }
            catch (InvalidDataException e)
            {
                throw IpcIO.Format(e);
            }
        }
    }

    /// <summary>The body of a message: the ranges holding the needed buffers read into native memory, the rest skipped.</summary>
    private async ValueTask<IpcBody> ReadBodyAsync(IpcMessage message, bool[] needed, bool useAsync, CancellationToken ct)
    {
        IpcRecordBatch header = message.RecordBatch ?? message.DictionaryBatch!.Data;
        long length = message.BodyLength;
        if (_stream.CanSeek && length > _stream.Length - _stream.Position)
            throw new IpcFormatException($"The Arrow IPC stream ends inside a message body ({length} bytes declared).");
        List<(long Start, long Length)> ranges = IpcFraming.Ranges(header.Buffers, needed, IpcIO.Gap);
        var memory = new IpcBodyMemory();
        try
        {
            var segments = new IpcBodySegment[ranges.Count];
            long at = 0;
            for (int i = 0; i < ranges.Count; i++)
            {
                (long start, long n) = ranges[i];
                await SkipAsync(_stream, start - at, useAsync, ct).ConfigureAwait(false);
                (nint p, long got) = await ReadGrowingAsync(_stream, n, useAsync, ct).ConfigureAwait(false);
                Adopt(memory, p);
                if (got < n) throw new IpcFormatException("The Arrow IPC stream ends inside a message body.");
                segments[i] = new IpcBodySegment(start, p, n);
                at = start + n;
            }
            await SkipAsync(_stream, length - at, useAsync, ct).ConfigureAwait(false);
            return new IpcBody(memory, length, segments);
        }
        catch
        {
            memory.Sealed();
            throw;
        }

        static unsafe void Adopt(IpcBodyMemory memory, nint p) => memory.Adopt((byte*)p);
    }

    /// <summary>
    /// Reads up to <paramref name="length"/> bytes into a <see cref="NativeMemoryPool"/> block that grows (from 1 MiB,
    /// doubling) as the bytes arrive: a forged length allocates no more than twice what the stream holds. The caller
    /// owns the block; fewer bytes only at the end of the stream.
    /// </summary>
    private static async ValueTask<(nint Block, long Read)> ReadGrowingAsync(Stream stream, long length, bool useAsync, CancellationToken ct)
    {
        long capacity = Math.Min(length, 1 << 20);
        nint block = Alloc(capacity);
        long done = 0;
        try
        {
            while (true)
            {
                done += await ReadAsync(stream, block + (nint)done, capacity - done, useAsync, ct).ConfigureAwait(false);
                if (done < capacity || capacity == length) return (block, done);
                long grown = Math.Min(length, capacity * 2);
                nint larger = Alloc(grown);
                Copy(block, larger, done);
                Free(block);
                (block, capacity) = (larger, grown);
            }
        }
        catch
        {
            Free(block);
            throw;
        }

        static unsafe void Copy(nint from, nint to, long n) => System.Runtime.InteropServices.NativeMemory.Copy((void*)from, (void*)to, (nuint)n);
    }

    /// <summary>Reads up to <paramref name="length"/> bytes into native memory; fewer only at the end of the stream.</summary>
    private static async ValueTask<long> ReadAsync(Stream stream, nint destination, long length, bool useAsync, CancellationToken ct)
    {
        long done = 0;
        while (done < length)
        {
            int want = (int)Math.Min(1 << 30, length - done);
            int n = useAsync
                ? await stream.ReadAsync(Memory(destination + (nint)done, want), ct).ConfigureAwait(false)
                : Read(stream, destination + (nint)done, want);
            if (n == 0) break;
            done += n;
        }
        return done;

        static unsafe Memory<byte> Memory(nint p, int n) => new PointerMemory((byte*)p, n).Memory;
        static unsafe int Read(Stream stream, nint p, int n) => stream.Read(new Span<byte>((void*)p, n));
    }

    private static async ValueTask SkipAsync(Stream stream, long count, bool useAsync, CancellationToken ct)
    {
        if (count <= 0) return;
        if (stream.CanSeek)
        {
            if (count > stream.Length - stream.Position) throw new IpcFormatException("The Arrow IPC stream ends inside a message body.");
            stream.Seek(count, SeekOrigin.Current);
            return;
        }
        using NativeByteBuffer scratch = IpcIO.Scratch(SkipChunk);
        while (count > 0)
        {
            long n = await ReadAsync(stream, IpcIO.At(scratch), Math.Min(count, SkipChunk), useAsync, ct).ConfigureAwait(false);
            if (n == 0) throw new IpcFormatException("The Arrow IPC stream ends inside a message body.");
            count -= n;
        }
    }

    // A block of the pool a message's metadata or body range is read into (a body's is then adopted by its IpcBodyMemory,
    // which frees it to the pool).
    private static unsafe nint Alloc(long bytes) => (nint)NativeMemoryPool.Alloc(Math.Max(bytes, 1));

    private static unsafe void Free(nint p) => NativeMemoryPool.Free((void*)p);

    /// <summary>What a reader that read on the caller's thread holds (one that read ahead releases it with what it read ahead).</summary>
    private void ReleaseReading()
    {
        _dictionaries.Dispose();
        ((IDisposable)_prefix).Dispose();
    }

    /// <summary>Releases the dictionaries and, unless it was left open, the stream (batches already read keep what they use).</summary>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        if (_producing) DualMode.Sync(StopAheadAsync(useAsync: false));
        else ReleaseReading();
        if (!_leaveOpen) _stream.Dispose();
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        if (_producing) await StopAheadAsync(useAsync: true).ConfigureAwait(false);
        else ReleaseReading();
        if (!_leaveOpen) await _stream.DisposeAsync().ConfigureAwait(false);
    }
}
