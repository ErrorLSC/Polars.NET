using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using static Kaminari.Sazanami.Concurrency.DualMode;

namespace Kaminari.Seseragi.Files.IO.Writing;

/// <summary>What a text format writes: its rows, and what follows the last.</summary>
internal interface IRowEncoder<TCell>
{
    /// <summary>
    /// Rows [<paramref name="start"/>, <paramref name="end"/>) of a batch's cells appended to <paramref name="buffer"/>,
    /// the first of them row <paramref name="first"/> of all written. A value the format cannot hold fails naming its row.
    /// </summary>
    void EncodeRows(TCell[] cells, NativeBufferWriter buffer, int start, int end, long first);

    /// <summary>The bytes after the last row (none: empty), given the rows written.</summary>
    ReadOnlySpan<byte> Tail(long rows);
}

/// <summary>How a <see cref="RowWriter{TCell}"/> works (its format's options, checked).</summary>
/// <param name="Format">The format's name, for messages ("JSON", "CSV").</param>
/// <param name="MaxDegreeOfParallelism">How many pieces are encoded at once, in all (a small batch the caller encodes inline aside).</param>
/// <param name="Ownership">Who owns the batches written.</param>
/// <param name="Compression">The pieces' compression.</param>
/// <param name="CompressionLevel">The compression level (the codec's default when null).</param>
/// <param name="PieceBytes">The encoded bytes a piece aims at.</param>
/// <param name="InFlightBytes">The bytes of encoded pieces on their way at most (one batch goes beyond alone).</param>
/// <param name="RowBytes">The first guess of a row's encoded bytes (pieces are sized by it until rows are measured).</param>
/// <param name="Window">The pieces encoded (or being encoded) and not yet written, at most (the first not written always starts).</param>
/// <param name="WindowBytes">
/// When positive, the window's bytes at most instead: as many pieces as fit (by the pieces' target size, each batch),
/// at least two per thread, at most <paramref name="Window"/>.
/// </param>
/// <param name="Budget">
/// The threads this writer shares with others (a dataset's files written side by side; caller's batches only): the
/// caller encodes holding one, its batch's pieces are encoded by helpers on those free, up to MaxDegreeOfParallelism.
/// Null: the writer's own MaxDegreeOfParallelism threads.
/// </param>
internal readonly record struct RowWriterSettings(
    string Format, int MaxDegreeOfParallelism, BatchOwnership Ownership, PieceCompression Compression, int? CompressionLevel,
    int PieceBytes, long InFlightBytes, double RowBytes, int Window, long WindowBytes = 0, EncodeBudget? Budget = null);

/// <summary>
/// The engine of the text writers (JSON, CSV): batches cut into pieces of rows encoded on several threads into native
/// memory and written in order as they come (the bytes do not depend on the threads); small batches and rows appended a
/// few at a time encoded inline into the piece being filled; failures reported in order; the output completed, aborted
/// or closed. Memory stays bounded: every piece has a number (in the order written), and piece n starts only once fewer
/// than the window's pieces before it are still unwritten. The format gives the cells of a batch's columns and encodes
/// rows of them (<see cref="IRowEncoder{TCell}"/>).
/// <para>
/// Blocking calls never wait for work only the pool would do: their pieces are work items (a helper of the pool encodes
/// one when free, else whoever waits for it), queued in the order written; whoever finds the oldest ones encoded writes
/// them (the encoder of a piece once it is done, a caller waiting for room or for the end). Asynchronous calls write by
/// a chain of tasks. A writer called both ways lets the other way's pieces be written before going on.
/// </para>
/// </summary>
internal sealed class RowWriter<TCell>
{
    private readonly ByteSink _sink;
    private readonly IRowEncoder<TCell> _encoder;
    private readonly Func<ArrayData, Field, Pins, TCell> _cell;
    private readonly RowWriterSettings _settings;
    private readonly NativeBufferWriter?[] _spare;           // buffers of pieces written, used again (no lock: slots taken by exchange)
    private readonly Action<NativeBufferWriter> _giveBack;
    // A batch's pieces are encoded side by side by workers taking them in turn, within the window, and written in order
    // by a chain of tasks (each batch's write waits for the one before) as they are encoded: the queue holds each
    // batch's write, for the budget of batches on their way.
    private readonly Queue<(Task Written, long Bytes)> _ahead = [];
    private readonly PieceWindow _window;
    // The owned batches' pieces still to take, in order, and the workers taking them (at most MaxDegreeOfParallelism).
    private readonly Queue<PieceRun> _runs = [];
    private readonly object _runsLock = new();
    private int _workers;
    private int _encoding, _peakEncoding;    // pieces being encoded now, the most at once
    private long _encoded;                   // pieces encoded (or being encoded) so far
    private NativeBufferWriter? _open; // rows encoded by AppendRows, not handed to the writes yet
    private long _aheadBytes, _rows, _written, _numbered;
    private Task _chain = Task.CompletedTask;
    private Exception? _failure;             // what failed a piece or a write (the chain drops the pieces after it)
    private volatile bool _stopping;         // aborted or disposed: pieces still on their way are dropped
    private double _rowBytes;
    private bool _completed, _aborted, _faulted, _disposed;
    // Blocking calls: the pieces not settled yet, in the order written; the owned batches' pieces past the window, forked
    // as it moves; the writes ahead (the last piece of each, its bytes); the items encoding (helpers of the pool or the
    // caller). Whoever holds _writeLock writes the oldest pieces encoded (_pumpWanted: one more look asked for).
    private readonly object _orderLock = new();
    private readonly Queue<Ordered> _order = [];
    private readonly Queue<Ordered> _unforked = [];
    private readonly Queue<(long Last, long Bytes)> _aheadOrdered = [];
    private readonly object _writeLock = new();
    private readonly List<Ordered> _writing = [];
    private readonly List<ReadOnlyMemory<byte>> _ready = [];
    private readonly WorkGroup _work;
    private readonly WorkGroup _writes = new(); // the writes behind: outside the encoders' threads, as the chain of tasks is
    private long _aheadOrderedBytes;
    private int _pumpWanted, _pumpQueued;

    public RowWriter(ByteSink sink, Schema schema, IRowEncoder<TCell> encoder, Func<ArrayData, Field, Pins, TCell> cell, RowWriterSettings settings)
    {
        _sink = sink;
        _encoder = encoder;
        _cell = cell;
        _settings = settings;
        Schema = schema;
        _rowBytes = settings.RowBytes;
        _giveBack = Spare;
        _window = new PieceWindow(Math.Max(1, settings.Window));
        _work = new WorkGroup(new WorkBudget(Math.Max(1, settings.MaxDegreeOfParallelism)));
        // Buffers kept for the pieces to come: a writer sharing its threads keeps a single thread's (many files at once).
        _spare = new NativeBufferWriter?[Math.Min(4 * (settings.Budget is null ? settings.MaxDegreeOfParallelism : 1), Math.Max(1, settings.Window) + 1)];
    }

    /// <summary>The schema the batches are written with.</summary>
    public Schema Schema { get; }

    /// <summary>Whether batches can still be written.</summary>
    public bool IsWritable => !_completed && !_aborted && !_faulted && !_disposed;

    /// <summary>The bytes handed to the output so far.</summary>
    public long BytesWritten => Interlocked.Read(ref _written);

    /// <summary>The cells of a batch (its buffers pinned until released).</summary>
    public BatchCells<TCell> Cells(RecordBatch batch, bool owned) => new(batch, Schema, owned, _cell);

    public void Write(RecordBatch batch) => Sync(WriteCoreAsync(batch, false, default));

    public ValueTask WriteAsync(RecordBatch batch, CancellationToken cancellationToken) => WriteCoreAsync(batch, true, cancellationToken);

    public void Flush() => Sync(FlushCoreAsync(false, default));

    public ValueTask FlushAsync(CancellationToken cancellationToken) => FlushCoreAsync(true, cancellationToken);

    private async ValueTask FlushCoreAsync(bool useAsync, CancellationToken ct)
    {
        CheckWritable();
        await HandOffAsync(useAsync).ConfigureAwait(false);
        await DrainAsync(useAsync).ConfigureAwait(false);
        ThrowIfFailed();
        await _sink.CompleteAsync(useAsync, ct).ConfigureAwait(false);
    }

    public void Complete() => Sync(CompleteCoreAsync(false, default));

    public ValueTask CompleteAsync(CancellationToken cancellationToken) => CompleteCoreAsync(true, cancellationToken);

    public void Abort()
    {
        if (_completed || _disposed) return;
        _aborted = true;
        _stopping = true;
    }

    private void CheckWritable()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_completed) throw new InvalidOperationException($"The {_settings.Format} writer has been completed.");
        if (_aborted) throw new InvalidOperationException($"The {_settings.Format} writer was aborted.");
        if (_faulted) throw new InvalidOperationException($"The {_settings.Format} writer failed earlier; its output cannot be completed.");
    }

    private void CheckBatch(RecordBatch batch)
    {
        IReadOnlyList<Field> fields = Schema.FieldsList;
        if (batch.ColumnCount != fields.Count)
            throw new ArgumentException($"The batch has {batch.ColumnCount} columns, the schema {fields.Count}.", nameof(batch));
        for (int i = 0; i < fields.Count; i++)
            if (!ArrowTypes.SameType(batch.Column(i).Data.DataType, fields[i].DataType))
                throw new ArgumentException($"Column '{fields[i].Name}' is {batch.Column(i).Data.DataType.Name} in the batch, {fields[i].DataType.Name} in the schema.", nameof(batch));
    }

    private async ValueTask WriteCoreAsync(RecordBatch batch, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(batch);
        bool owned = _settings.Ownership == BatchOwnership.Writer;
        BatchCells<TCell> cells;
        try
        {
            ct.ThrowIfCancellationRequested(); // the call's own token: the rows of a batch taken are written whatever comes after
            CheckWritable();
            CheckBatch(batch);
            if (batch.Length == 0)
            {
                if (owned) batch.Dispose();
                return;
            }
            cells = Cells(batch, owned);
        }
        catch
        {
            if (owned) batch.Dispose();
            throw;
        }
        // Pieces of about a piece's bytes, smaller when that leaves threads idle on this batch (four per thread at least).
        int threads = _settings.MaxDegreeOfParallelism, length = batch.Length;
        double rowBytes = Math.Max(1, Volatile.Read(ref _rowBytes));
        long target = Math.Min(_settings.PieceBytes, Math.Max((long)(rowBytes * length) / (4 * threads), Math.Min(_settings.PieceBytes, MinPieceBytes)));
        int pieceRows = (int)Math.Clamp(target / rowBytes, 1, length);
        int pieces = (length + pieceRows - 1) / pieceRows;
        if (_settings.WindowBytes > 0 && pieces > 1)
        {
            int most = Math.Max(1, _settings.Window);
            _window.Resize((int)Math.Clamp(_settings.WindowBytes / Math.Max(1, target), Math.Min(2 * threads, most), most));
        }
        long bytes = (long)(rowBytes * length);
        if (pieces == 1)
        {
            // A batch of one piece: encoded here, after the rows appended before, into the piece being filled (one
            // worker would encode it alone, the caller waiting): small batches cost no task and no write each.
            bool full;
            try
            {
                full = await AppendHoldingAsync(cells, 0, length, useAsync).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                await ThrowFirstAsync(e, useAsync).ConfigureAwait(false);
                throw;
            }
            finally
            {
                cells.Expect(1);
                cells.Release();
            }
            if (full) await HandOffAsync(useAsync).ConfigureAwait(false);
            return;
        }
        try
        {
            await HandOffAsync(useAsync).ConfigureAwait(false); // rows appended before go first
        }
        catch
        {
            cells.Expect(1);
            cells.Release();
            throw;
        }
        cells.Expect(pieces);
        if (!useAsync)
        {
            WriteOrdered(cells, owned, pieceRows, length, pieces, bytes);
            return;
        }
        try
        {
            await AfterBlockingAsync().ConfigureAwait(false);
            // Room for the batch: the writes ahead within the budget (one batch goes beyond alone).
            while (_ahead.Count > 0 && (_ahead.Count >= 4 || _aheadBytes + bytes > _settings.InFlightBytes))
            {
                var (written, done) = _ahead.Dequeue();
                _aheadBytes -= done;
                if (useAsync) await written.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                else written.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
                ThrowIfFailed();
            }
        }
        catch
        {
            for (int k = 0; k < pieces; k++) cells.Release();
            throw;
        }
        long first = _rows, number = _numbered;
        _rows += length;
        _numbered += pieces;
        var slots = new TaskCompletionSource<EncodedPiece?>[pieces];
        for (int k = 0; k < pieces; k++) slots[k] = new TaskCompletionSource<EncodedPiece?>(TaskCreationOptions.RunContinuationsAsynchronously);
        _chain = WriteInOrderAsync(_chain, slots, useAsync);
        _ahead.Enqueue((_chain, bytes));
        _aheadBytes += bytes;
        var run = new PieceRun(cells, slots, null, pieceRows, length, first, number);
        if (owned)
        {
            // Owned batches: their pieces queued behind those of the batches before, taken in order by at most
            // MaxDegreeOfParallelism workers in all (started as needed; each stops once the queue is empty).
            int start;
            lock (_runsLock)
            {
                _runs.Enqueue(run);
                start = Math.Min(threads - _workers, pieces);
                _workers += start;
            }
            for (int w = 0; w < start; w++) _ = Task.Run(WorkAsync);
        }
        else
        {
            // The caller's batch (encoded alone: the batches before it are): the caller, waiting for its pieces anyway,
            // encodes them with the workers — sharing threads, the caller holding one, helpers on those free now.
            EncodeBudget? budget = _settings.Budget;
            if (budget is not null)
            {
                if (useAsync) await budget.EnterAsync().ConfigureAwait(false);
                else budget.Enter();
            }
            Task[] tasks;
            try
            {
                int helpers = Math.Min(threads, pieces) - 1;
                if (budget is not null)
                {
                    int free = 0;
                    while (free < helpers && budget.TryEnter()) free++;
                    helpers = free;
                }
                tasks = new Task[helpers];
                for (int w = 0; w < tasks.Length; w++) tasks[w] = Task.Run(budget is null ? () => EncodeRunAsync(run, true) : () => HelpAsync(run, budget));
                if (useAsync) await EncodeRunAsync(run, true).ConfigureAwait(false);
                else EncodeRunAsync(run, false).GetAwaiter().GetResult();
            }
            finally
            {
                budget?.Exit();
            }
            Task encoded = Task.WhenAll(tasks);
            // The caller's batch is free once its pieces are encoded (they are written behind); a piece's failure fails
            // this call (the first in order).
            if (useAsync) await encoded.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            else encoded.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
            foreach (TaskCompletionSource<EncodedPiece?> slot in slots)
                if (slot.Task.Result?.Error is { } error)
                {
                    Interlocked.CompareExchange(ref _failure, error, null);
                    break;
                }
        }
        ThrowIfFailed();
    }

    // A caller's batch's pieces taken in turn by the caller and its workers.
    private async Task EncodeRunAsync(PieceRun run, bool asynchronous)
    {
        for (int k; (k = Interlocked.Increment(ref run.Next) - 1) < run.Count;) await EncodePieceAsync(run, k, asynchronous).ConfigureAwait(false);
    }

    // A helper on a thread of the budget: a caller's batch's pieces taken in turn, then the thread given back.
    private async Task HelpAsync(PieceRun run, EncodeBudget budget)
    {
        try
        {
            await EncodeRunAsync(run, true).ConfigureAwait(false);
        }
        finally
        {
            budget.Exit();
        }
    }

    // A worker of the owned batches: the queued pieces taken in order until none is left.
    private async Task WorkAsync()
    {
        while (true)
        {
            PieceRun? run;
            int k;
            lock (_runsLock)
            {
                while (_runs.TryPeek(out run) && run.Next >= run.Count) _runs.Dequeue();
                if (run is null)
                {
                    _workers--;
                    return;
                }
                k = run.Next++;
            }
            await EncodePieceAsync(run, k, true).ConfigureAwait(false);
        }
    }

    // A piece encoded once the window lets it start; after a failure in order (or once the writer stops) dropped, not
    // encoded. Every piece taken is settled (its slot set, the batch released once).
    private async ValueTask EncodePieceAsync(PieceRun run, int k, bool asynchronous)
    {
        Task admitted = _window.WaitAsync(run.Number + k);
        if (!admitted.IsCompleted)
        {
            if (asynchronous) await admitted.ConfigureAwait(false);
            else admitted.GetAwaiter().GetResult();
        }
        if (_stopping || Volatile.Read(ref _failure) is not null)
        {
            run.Cells.Release();
            run.Slots![k].SetResult(null);
            return;
        }
        int from = k * run.PieceRows;
        run.Slots![k].SetResult(Encode(run.Cells, from, Math.Min(run.Length, from + run.PieceRows), run.First + from));
    }

    /// <summary>
    /// A batch's pieces: rows [k × PieceRows, +PieceRows) each, the first row <see cref="First"/> of all written, piece k
    /// numbered <see cref="Number"/> + k; <see cref="Next"/> the next not taken. Asynchronous calls settle piece k by its
    /// <see cref="Slots"/>, blocking ones by its place in the order written (<see cref="Ordered"/>).
    /// </summary>
    private sealed class PieceRun(BatchCells<TCell> cells, TaskCompletionSource<EncodedPiece?>[]? slots, Ordered[]? ordered, int pieceRows, int length,
        long first, long number)
    {
        public readonly BatchCells<TCell> Cells = cells;
        public readonly TaskCompletionSource<EncodedPiece?>[]? Slots = slots;
        public readonly Ordered[]? Ordered = ordered;
        public readonly int PieceRows = pieceRows, Length = length;
        public readonly long First = first, Number = number;
        public int Next;

        public int Count => Slots?.Length ?? Ordered!.Length;
    }

    /// <summary>
    /// A piece of a blocking call in the order written, numbered <see cref="Number"/>: rows of a batch (<see cref="Run"/>,
    /// piece <see cref="K"/>; owned ones encoded by <see cref="Work"/> once the window lets them start) or rows appended,
    /// encoded already. <see cref="Done"/> once encoded or dropped (<see cref="Piece"/> null). Fields under _orderLock.
    /// </summary>
    private sealed class Ordered(long number, PieceRun? run, int k)
    {
        public readonly long Number = number;
        public readonly PieceRun? Run = run;
        public readonly int K = k;
        public Work? Work;
        public EncodedPiece? Piece;
        public bool Done;
    }

    // A blocking call's batch of several pieces: queued in the order written (the writes ahead within the budget first),
    // owned ones encoded by items forked as the window lets them start (written behind), the caller's by the caller and
    // helpers on threads free, the caller waiting for those running (its batch is free once they are encoded).
    private void WriteOrdered(BatchCells<TCell> cells, bool owned, int pieceRows, int length, int pieces, long bytes)
    {
        try
        {
            AfterAsynchronous();
            WaitForAhead(bytes);
        }
        catch
        {
            for (int k = 0; k < pieces; k++) cells.Release();
            throw;
        }
        long first = _rows, number = _numbered;
        _rows += length;
        _numbered += pieces;
        var ordered = new Ordered[pieces];
        var run = new PieceRun(cells, null, ordered, pieceRows, length, first, number);
        lock (_orderLock)
        {
            for (int k = 0; k < pieces; k++)
            {
                ordered[k] = new Ordered(number + k, run, k);
                _order.Enqueue(ordered[k]);
                if (owned) _unforked.Enqueue(ordered[k]);
            }
            if (owned) ForkAdmitted();
        }
        _aheadOrdered.Enqueue((number + pieces - 1, bytes));
        _aheadOrderedBytes += bytes;
        if (owned) return;
        EncodeBudget? budget = _settings.Budget;
        budget?.Enter();
        Work[] helpers;
        try
        {
            helpers = new Work[Math.Min(_settings.MaxDegreeOfParallelism, pieces) - 1];
            for (int w = 0; w < helpers.Length; w++) helpers[w] = _work.Fork(() => Help(run, budget));
            EncodeTaken(run);
        }
        finally
        {
            budget?.Exit();
        }
        foreach (Work helper in helpers) WorkGroup.Drop(helper); // those not started skipped, those running waited for
        foreach (Ordered piece in ordered)
            if (piece.Piece?.Error is { } error)
            {
                Interlocked.CompareExchange(ref _failure, error, null);
                break;
            }
        ThrowIfFailed();
    }

    // A helper of a caller's batch: its pieces taken in turn, on a thread of the shared budget when one is free now.
    private void Help(PieceRun run, EncodeBudget? budget)
    {
        if (budget is not null && !budget.TryEnter()) return;
        try
        {
            EncodeTaken(run);
        }
        finally
        {
            budget?.Exit();
        }
    }

    // A caller's batch's pieces taken in turn, each once the window lets it start (the pieces before it are taken by
    // threads running already, and written by whoever finds them encoded).
    private void EncodeTaken(PieceRun run)
    {
        for (int k; (k = Interlocked.Increment(ref run.Next) - 1) < run.Count;)
        {
            long number = run.Number + k;
            if (!_window.Admits(number)) WaitOrdered(() => _window.Admits(number));
            EncodeOrdered(run.Ordered![k]);
        }
    }

    // A piece of a blocking call encoded (dropped after a failure or once the writer stops), then, when it is the oldest
    // not settled, the pieces encoded written behind (never by an encoder: a slow output would hold the encoding). A
    // piece done after the oldest waits for it: the oldest one's encoder, or the writes going on, take it along.
    private void EncodeOrdered(Ordered piece)
    {
        PieceRun run = piece.Run!;
        EncodedPiece? encoded = null;
        if (_stopping || Volatile.Read(ref _failure) is not null) run.Cells.Release();
        else
        {
            int from = piece.K * run.PieceRows;
            encoded = Encode(run.Cells, from, Math.Min(run.Length, from + run.PieceRows), run.First + from);
        }
        bool oldest;
        lock (_orderLock)
        {
            piece.Piece = encoded;
            piece.Done = true;
            oldest = _order.Peek() == piece;
            Monitor.PulseAll(_orderLock);
        }
        if (oldest) WriteBehind();
    }

    // The oldest pieces encoded written by an item of the writes (a helper of the pool when one is free, else whoever
    // waits next): one is queued unless one is queued already (one running looks once more before it ends).
    private void WriteBehind()
    {
        Interlocked.Exchange(ref _pumpWanted, 1);
        if (Interlocked.CompareExchange(ref _pumpQueued, 1, 0) == 0)
            _writes.Fork(() =>
            {
                Volatile.Write(ref _pumpQueued, 0);
                Pump(wait: false);
            });
    }

    // The owned pieces the window lets start now, forked (under _orderLock).
    private void ForkAdmitted()
    {
        while (_unforked.TryPeek(out Ordered? piece) && _window.Admits(piece.Number))
        {
            _unforked.Dequeue();
            piece.Work = _work.Fork(() => EncodeOrdered(piece));
        }
    }

    // Room for a blocking call's bytes: the writes ahead within the budget (one batch goes beyond alone).
    private void WaitForAhead(long bytes)
    {
        while (_aheadOrdered.Count > 0 && (_aheadOrdered.Count >= 4 || _aheadOrderedBytes + bytes > _settings.InFlightBytes))
        {
            var (last, done) = _aheadOrdered.Dequeue();
            _aheadOrderedBytes -= done;
            if (_window.Settled <= last) WaitOrdered(() => _window.Settled > last);
            ThrowIfFailed();
        }
    }

    // Waits until `done` holds (checked under _orderLock), writing the oldest pieces encoded meanwhile, encoding the
    // oldest owned one when no one has started it and a thread of the writer's is free, else waiting for the threads
    // encoding or writing: never for a piece no running thread works on or will take next.
    private void WaitOrdered(Func<bool> done)
    {
        while (true)
        {
            Pump(wait: true);
            Work? oldest;
            lock (_orderLock)
            {
                if (done()) return;
                if (!_order.TryPeek(out Ordered? first)) throw new InvalidOperationException("A piece waited for is not on its way.");
                if (first.Done) continue; // written by the next look
                if (first.Work is null)
                {
                    Monitor.Wait(_orderLock); // a caller's piece, being encoded by a thread that took it
                    continue;
                }
                oldest = first.Work;
            }
            _work.WaitWithin(oldest); // within the writer's threads: run here only on one free
        }
    }

    // Writes the oldest pieces encoded: waiting for the thread writing them now (wait), else leaving them to it (it looks
    // once more before letting go).
    private void Pump(bool wait)
    {
        Interlocked.Exchange(ref _pumpWanted, 1);
        bool taken = false;
        if (wait) Monitor.Enter(_writeLock, ref taken);
        else taken = Monitor.TryEnter(_writeLock);
        while (taken)
        {
            try
            {
                Volatile.Write(ref _pumpWanted, 0);
                WriteEncoded();
            }
            finally
            {
                Monitor.Exit(_writeLock);
            }
            Interlocked.MemoryBarrier();
            taken = Volatile.Read(ref _pumpWanted) == 1 && Monitor.TryEnter(_writeLock);
        }
    }

    // The oldest pieces encoded, written together as one write (up to a failure: those after it dropped), then settled:
    // freed, counted out of the window, the owned pieces it now lets start forked. Under _writeLock.
    private void WriteEncoded()
    {
        while (true)
        {
            _writing.Clear();
            lock (_orderLock)
                foreach (Ordered piece in _order)
                {
                    if (!piece.Done || _writing.Count == 64) break;
                    _writing.Add(piece);
                }
            if (_writing.Count == 0) return;
            _ready.Clear();
            long bytes = 0;
            foreach (Ordered piece in _writing)
            {
                if (piece.Piece is not { } encoded || _stopping || Volatile.Read(ref _failure) is not null) break;
                if (encoded.Error is { } error)
                {
                    Interlocked.CompareExchange(ref _failure, error, null);
                    break;
                }
                _ready.Add(encoded.Bytes);
                bytes += encoded.Bytes.Length;
            }
            if (_ready.Count > 0)
            {
                try
                {
                    if (_sink is FileSink file) file.WriteAll(_ready, bytes);
                    else
                        foreach (ReadOnlyMemory<byte> piece in _ready) Sync(_sink.WriteAsync(piece, false, CancellationToken.None));
                    Interlocked.Add(ref _written, bytes);
                }
                catch (Exception e)
                {
                    Interlocked.CompareExchange(ref _failure, e, null);
                }
            }
            try
            {
                foreach (Ordered piece in _writing) piece.Piece?.Dispose(); // freed (or kept) before the pieces after them start
            }
            catch (Exception e)
            {
                Interlocked.CompareExchange(ref _failure, e, null);
            }
            finally
            {
                // Settled whatever failed: their waiters always wake.
                lock (_orderLock)
                {
                    foreach (Ordered _ in _writing)
                    {
                        _order.Dequeue();
                        _window.Settle();
                    }
                    ForkAdmitted();
                    Monitor.PulseAll(_orderLock);
                }
            }
        }
    }

    // Blocking: every piece of the blocking calls settled (asynchronous calls' writes waited for first).
    private void DrainOrdered()
    {
        AfterAsynchronous();
        _aheadOrdered.Clear();
        _aheadOrderedBytes = 0;
        bool pending;
        lock (_orderLock) pending = _order.Count > 0;
        if (pending) WaitOrdered(() => _order.Count == 0);
    }

    // Asynchronously: every piece of the blocking calls settled (their oldest owned piece encoded here when no one has
    // started it); those written by a caller's batch are encoded before its call returns.
    private async ValueTask DrainOrderedAsync()
    {
        _aheadOrdered.Clear();
        _aheadOrderedBytes = 0;
        while (true)
        {
            Pump(wait: true);
            Work? oldest;
            lock (_orderLock)
            {
                if (!_order.TryPeek(out Ordered? first)) return;
                if (first.Done) continue;
                oldest = first.Work ?? throw new InvalidOperationException("A caller's piece outlived its call.");
            }
            await _work.JoinAsync(oldest).ConfigureAwait(false);
        }
    }

    // A blocking call after asynchronous ones: their writes waited for first (the order written kept). Calls of one way
    // never wait: a writer called both ways waits here for tasks of the pool.
    private void AfterAsynchronous()
    {
        if (_chain.IsCompleted) return;
        _ahead.Clear();
        _aheadBytes = 0;
        _chain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
    }

    // An asynchronous call after blocking ones: their pieces written first (the order written kept).
    private ValueTask AfterBlockingAsync()
    {
        lock (_orderLock)
            if (_order.Count == 0) return default;
        return DrainOrderedAsync();
    }

    // A failure met behind (a piece's, a write's) fails the writer at the next call.
    private void ThrowIfFailed()
    {
        if (Volatile.Read(ref _failure) is not { } failure) return;
        _faulted = true;
        ExceptionDispatchInfo.Throw(failure);
    }

    // Writes a batch's pieces in order once the batches before are written, each run of pieces encoded by then in one
    // write as soon as the first of it is (dropped after a failure, or once the writer stops). Every piece is settled:
    // freed and counted out of the window.
    private async Task WriteInOrderAsync(Task previous, TaskCompletionSource<EncodedPiece?>[] slots, bool useAsync)
    {
        await previous.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        int k = 0, n = slots.Length;
        try
        {
            // The pieces up to a failure, written as the caller writes (an output may take asynchronous writes only).
            List<ReadOnlyMemory<byte>> ready = new(Math.Min(n, 64));
            while (k < n)
            {
                await slots[k].Task.ConfigureAwait(false);
                ready.Clear();
                long bytes = 0;
                int j = k;
                bool stop = false;
                for (; j < n && slots[j].Task.IsCompleted; j++)
                {
                    EncodedPiece? piece = slots[j].Task.Result;
                    if (piece is null || _stopping || Volatile.Read(ref _failure) is not null)
                    {
                        stop = true;
                        break;
                    }
                    if (piece.Error is { } error)
                    {
                        Volatile.Write(ref _failure, error);
                        stop = true;
                        break;
                    }
                    ready.Add(piece.Bytes);
                    bytes += piece.Bytes.Length;
                }
                if (ready.Count > 0)
                {
                    if (_sink is FileSink file) file.WriteAll(ready, bytes);
                    else
                        foreach (ReadOnlyMemory<byte> piece in ready) await _sink.WriteAsync(piece, useAsync, CancellationToken.None).ConfigureAwait(false);
                    Interlocked.Add(ref _written, bytes);
                }
                for (; k < j; k++) Settle(slots[k].Task.Result);
                if (stop) break;
            }
        }
        catch (Exception e)
        {
            Volatile.Write(ref _failure, e);
        }
        finally
        {
            // The pieces not written: freed once encoded (or dropped).
            for (; k < n; k++) Settle(await slots[k].Task.ConfigureAwait(false));
        }
    }

    // A piece written or dropped: its buffer freed (or kept), the window moved on.
    private void Settle(EncodedPiece? piece)
    {
        piece?.Dispose();
        _window.Settle();
    }

    // Rows [start, end) of a batch, compressed as asked. A failure is the piece's, reported in order: never thrown (the
    // piece's waiters always wake), the batch always released.
    private EncodedPiece Encode(BatchCells<TCell> cells, int start, int end, long first)
    {
        Interlocked.Increment(ref _encoded);
        int encoding = Interlocked.Increment(ref _encoding);
        for (int peak; encoding > (peak = Volatile.Read(ref _peakEncoding)) && Interlocked.CompareExchange(ref _peakEncoding, encoding, peak) != peak;) { }
        _settings.Budget?.Encoding(+1);
        NativeBufferWriter? buffer = null;
        try
        {
            buffer = Rent(end - start);
            EncodeRows(cells.Cells, buffer, start, end, first);
            return Piece(buffer);
        }
        catch (Exception e)
        {
            if (buffer is not null) Spare(buffer);
            return new EncodedPiece(null, e);
        }
        finally
        {
            cells.Release();
            Interlocked.Decrement(ref _encoding);
            _settings.Budget?.Encoding(-1);
        }
    }

    /// <summary>The most pieces encoded at once so far (never more than MaxDegreeOfParallelism).</summary>
    internal int PeakEncoding => Volatile.Read(ref _peakEncoding);

    /// <summary>The pieces encoded (or being encoded) so far (tests: the window's reach).</summary>
    internal long PiecesEncoded => Interlocked.Read(ref _encoded);

    // The format's rows, their bytes measured (pieces are sized by them).
    private void EncodeRows(TCell[] cells, NativeBufferWriter buffer, int start, int end, long first)
    {
        int before = buffer.WrittenCount;
        _encoder.EncodeRows(cells, buffer, start, end, first);
        Volatile.Write(ref _rowBytes, (double)(buffer.WrittenCount - before) / (end - start));
    }

    // A buffer for about `rows` rows: a spare one, else a new one.
    private NativeBufferWriter Rent(int rows)
    {
        NativeBufferWriter? buffer = null;
        for (int k = 0; k < _spare.Length && buffer is null; k++) buffer = Interlocked.Exchange(ref _spare[k], null);
        return buffer ?? new NativeBufferWriter((int)Math.Min(1 << 24, (long)(Volatile.Read(ref _rowBytes) * rows * 1.25) + 64));
    }

    // Encoded rows as a piece to write: compressed as asked (one gzip member or Zstandard frame of its own).
    private EncodedPiece Piece(NativeBufferWriter buffer) => _settings.Compression == PieceCompression.None
        ? new EncodedPiece(buffer, null, _giveBack)
        : new EncodedPiece(EncodedPiece.Compress(buffer, _settings.Compression, _settings.CompressionLevel), null);

    /// <summary>
    /// Whether <paramref name="rows"/> rows of a caller's batch written as a batch (<see cref="Write"/>) would be encoded
    /// on several threads: they make two pieces at least (by the rows' bytes measured so far) and a thread is free to
    /// help (one of the writer's own, or of the budget it shares). Fewer are better appended (<see cref="AppendRows"/>).
    /// </summary>
    public bool EncodesApart(int rows)
    {
        if (_settings.MaxDegreeOfParallelism < 2 || (_settings.Budget is { } budget && !budget.CanHelp)) return false;
        return Math.Max(1, Volatile.Read(ref _rowBytes)) * rows >= 2 * Math.Min(_settings.PieceBytes, MinPieceBytes);
    }

    /// <summary>The smallest piece a batch is cut into (unless the writer's pieces are smaller).</summary>
    private const long MinPieceBytes = 16L << 10;

    /// <summary>
    /// Rows [<paramref name="start"/>, +<paramref name="count"/>) of the batch <paramref name="cells"/> read, encoded on
    /// this thread into the piece being filled (the caller's batch is free once this returns): the piece is written once
    /// it holds a piece's bytes, or before anything written after it (Write, Flush, Complete). Rows a few at a time (a
    /// partition's rows of each batch of a dataset written side by side) cost no write each, nor a copy before encoding.
    /// A value the format cannot hold fails the writer.
    /// </summary>
    public void AppendRows(BatchCells<TCell> cells, int start, int count)
    {
        CheckWritable();
        if (count == 0)
        {
            ThrowIfFailed();
            return;
        }
        bool full;
        try
        {
            full = AppendHoldingAsync(cells, start, count, useAsync: false).GetAwaiter().GetResult();
        }
        catch (Exception e)
        {
            Sync(ThrowFirstAsync(e, false));
            throw;
        }
        if (full) Sync(HandOffAsync(false));
    }

    // Rows encoded on this thread (Append), holding a thread of the budget when the writer shares its threads.
    private async ValueTask<bool> AppendHoldingAsync(BatchCells<TCell> cells, int start, int count, bool useAsync)
    {
        if (_settings.Budget is not { } budget) return Append(cells, start, count);
        if (useAsync) await budget.EnterAsync().ConfigureAwait(false);
        else budget.Enter();
        budget.Encoding(+1);
        try
        {
            return Append(cells, start, count);
        }
        finally
        {
            budget.Encoding(-1);
            budget.Exit();
        }
    }

    // Rows encoded here failed: rows before them still on their way (owned batches' pieces) may have failed too, and
    // the first failure in order is the one reported — waited for, then thrown (else this one).
    private async ValueTask ThrowFirstAsync(Exception failure, bool useAsync)
    {
        if (useAsync)
        {
            await _chain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await AfterBlockingAsync().ConfigureAwait(false);
        }
        else DrainOrdered();
        if (Volatile.Read(ref _failure) is { } earlier && earlier != failure) ExceptionDispatchInfo.Throw(earlier);
        ExceptionDispatchInfo.Throw(failure);
    }

    // Rows encoded on this thread into the piece being filled; true once it holds a piece's bytes (to hand off).
    private bool Append(BatchCells<TCell> cells, int start, int count)
    {
        ThrowIfFailed();
        NativeBufferWriter open = _open ??= Rent(count);
        try
        {
            EncodeRows(cells.Cells, open, start, start + count, _rows);
        }
        catch
        {
            _faulted = true; // the piece holds part of a row
            throw;
        }
        _rows += count;
        return open.WrittenCount >= _settings.PieceBytes;
    }

    /// <summary>
    /// Bytes before every row (a byte order mark, a header): put in the piece being filled, so the first written (with
    /// the first rows, or by <see cref="Complete"/> when there are none). Called before anything is written.
    /// </summary>
    public void Prepend(ReadOnlySpan<byte> bytes)
    {
        NativeBufferWriter open = _open ??= Rent(1);
        bytes.CopyTo(open.GetSpan(bytes.Length));
        open.Advance(bytes.Length);
    }

    /// <summary>The bytes encoded by <see cref="AppendRows"/>, not handed to the writes yet.</summary>
    public long OpenBytes => _open?.WrittenCount ?? 0;

    /// <summary>Hands the rows encoded by <see cref="AppendRows"/> to the writes (to hold less memory), without waiting for them.</summary>
    public void HandOff()
    {
        CheckWritable();
        Sync(HandOffAsync(false));
    }

    // The piece being filled, written after those before (the writes ahead within the budget first).
    private async ValueTask HandOffAsync(bool useAsync)
    {
        if (_open is not { WrittenCount: > 0 } open) return;
        if (useAsync) await AfterBlockingAsync().ConfigureAwait(false);
        else AfterAsynchronous();
        _open = null;
        EncodedPiece piece = Piece(open);
        long bytes = piece.Bytes.Length;
        if (!useAsync)
        {
            HandOffOrdered(piece, bytes);
            return;
        }
        try
        {
            while (_ahead.Count > 0 && (_ahead.Count >= 4 || _aheadBytes + bytes > _settings.InFlightBytes))
            {
                var (written, done) = _ahead.Dequeue();
                _aheadBytes -= done;
                if (useAsync) await written.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                else written.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
                ThrowIfFailed();
            }
        }
        catch
        {
            piece.Dispose();
            throw;
        }
        var slot = new TaskCompletionSource<EncodedPiece?>(TaskCreationOptions.RunContinuationsAsynchronously);
        slot.SetResult(piece);
        _chain = WriteInOrderAsync(_chain, [slot], useAsync);
        _ahead.Enqueue((_chain, bytes));
        _aheadBytes += bytes;
        // The rows appended next wait while the window is full (the piece's memory is held already).
        Task admitted = _window.WaitAsync(_numbered++);
        if (!admitted.IsCompleted)
        {
            if (useAsync) await admitted.ConfigureAwait(false);
            else admitted.GetAwaiter().GetResult();
        }
    }

    // A blocking call's rows appended, handed to the writes: written here when nothing is before them, else along with
    // the pieces before them (by whoever writes those); the rows appended next wait while the window is full.
    private void HandOffOrdered(EncodedPiece piece, long bytes)
    {
        try
        {
            WaitForAhead(bytes);
        }
        catch
        {
            piece.Dispose();
            throw;
        }
        var ordered = new Ordered(_numbered++, null, 0) { Piece = piece, Done = true };
        bool oldest;
        lock (_orderLock)
        {
            _order.Enqueue(ordered);
            oldest = _order.Peek() == ordered;
        }
        _aheadOrdered.Enqueue((ordered.Number, bytes));
        _aheadOrderedBytes += bytes;
        // The oldest: written here unless the writes are going on (as a chain of tasks idle would, on this thread: the
        // bytes still in its cache); else written along with the pieces before it.
        if (oldest) Pump(wait: false);
        if (!_window.Admits(ordered.Number)) WaitOrdered(() => _window.Admits(ordered.Number));
    }

    // A buffer written, kept for the next pieces (as many as may be on their way at once; the others go).
    private void Spare(NativeBufferWriter buffer)
    {
        buffer.ResetWrittenCount();
        if (!_disposed)
            for (int k = 0; k < _spare.Length; k++)
                if (Interlocked.CompareExchange(ref _spare[k], buffer, null) is null) return;
        buffer.Dispose();
    }

    // Every piece's write, waited for.
    private async ValueTask DrainAsync(bool useAsync)
    {
        _ahead.Clear();
        _aheadBytes = 0;
        if (useAsync)
        {
            await _chain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await DrainOrderedAsync().ConfigureAwait(false);
        }
        else DrainOrdered();
    }

    private async ValueTask CompleteCoreAsync(bool useAsync, CancellationToken ct)
    {
        CheckWritable();
        await HandOffAsync(useAsync).ConfigureAwait(false);
        await DrainAsync(useAsync).ConfigureAwait(false);
        ThrowIfFailed();
        ReadOnlySpan<byte> tail = _encoder.Tail(_rows);
        if (!tail.IsEmpty)
        {
            var end = new NativeBufferWriter(Math.Max(8, tail.Length));
            tail.CopyTo(end.GetSpan(tail.Length));
            end.Advance(tail.Length);
            await WriteLastAsync(end, useAsync, ct).ConfigureAwait(false);
        }
        else if (_settings.Compression != PieceCompression.None && Interlocked.Read(ref _written) == 0)
        {
            // No rows: one empty member (or frame), for the output to be a compressed file still.
            await WriteLastAsync(new NativeBufferWriter(1), useAsync, ct).ConfigureAwait(false);
        }
        _completed = true;
        await _sink.CompleteAsync(useAsync, ct).ConfigureAwait(false);
    }

    // Bytes after every piece (compressed as asked), written at once.
    private async ValueTask WriteLastAsync(NativeBufferWriter raw, bool useAsync, CancellationToken ct)
    {
        using var last = new EncodedPiece(EncodedPiece.Compress(raw, _settings.Compression, _settings.CompressionLevel), null);
        try { await _sink.WriteAsync(last.Bytes, useAsync, ct).ConfigureAwait(false); }
        catch
        {
            _faulted = true;
            throw;
        }
        _written += last.Bytes.Length;
    }

    private void FreeSpare()
    {
        for (int k = 0; k < _spare.Length; k++) Interlocked.Exchange(ref _spare[k], null)?.Dispose();
        _open?.Dispose(); // rows appended, not written (an aborted or failed writer)
        _open = null;
    }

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
            _stopping = true;
            Sync(DrainAsync(false));
            FreeSpare();
            Sync(_sink.CloseAsync(false));
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        try
        {
            if (!_completed && !_faulted && !_aborted) await CompleteAsync(default).ConfigureAwait(false);
        }
        finally
        {
            _disposed = true;
            _stopping = true;
            await DrainAsync(true).ConfigureAwait(false);
            FreeSpare();
            await _sink.CloseAsync(true).ConfigureAwait(false);
        }
    }
}

/// <summary>
/// The window of a writer's pieces: piece n (numbered in the order written) may start once fewer than the window's
/// pieces before it are still unsettled (written or dropped). The first unsettled piece always may.
/// </summary>
internal sealed class PieceWindow(int size)
{
    private readonly object _lock = new();
    private readonly List<(long Number, TaskCompletionSource Admitted)> _waiting = [];
    private long _settled;
    private int _size = size;

    /// <summary>Completes once piece <paramref name="number"/> may start.</summary>
    public Task WaitAsync(long number)
    {
        lock (_lock)
        {
            if (number < _settled + _size) return Task.CompletedTask;
            var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiting.Add((number, admitted));
            return admitted.Task;
        }
    }

    /// <summary>The next piece in order is written or dropped.</summary>
    public void Settle() => Admit(settled: 1, size: 0);

    /// <summary>Whether piece <paramref name="number"/> may start now.</summary>
    public bool Admits(long number)
    {
        lock (_lock) return number < _settled + _size;
    }

    /// <summary>The pieces settled so far (pieces 0 .. Settled − 1).</summary>
    public long Settled
    {
        get
        {
            lock (_lock) return _settled;
        }
    }

    /// <summary>
    /// The window made <paramref name="size"/> pieces (pieces started before stay started; at least one: the first
    /// unsettled piece always may start).
    /// </summary>
    public void Resize(int size) => Admit(settled: 0, Math.Max(1, size));

    // Settles pieces and resizes (size 0: kept), then lets start the pieces waiting that now may.
    private void Admit(int settled, int size)
    {
        List<TaskCompletionSource>? admitted = null;
        lock (_lock)
        {
            _settled += settled;
            if (size > 0) _size = size;
            for (int k = _waiting.Count - 1; k >= 0; k--)
                if (_waiting[k].Number < _settled + _size)
                {
                    (admitted ??= []).Add(_waiting[k].Admitted);
                    _waiting.RemoveAt(k);
                }
        }
        if (admitted is not null)
            foreach (TaskCompletionSource waiter in admitted) waiter.SetResult();
    }
}
