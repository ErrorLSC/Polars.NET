using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// Rows stored in an order and read from the last to the first, each run of rows equal in the order's first keys turned back: what a stable
/// sort by those keys the other way round gives of the rows as they are stored. The input is stages of its own, run as the rows are asked
/// for; the pipeline that reads them enters its stage with them.
/// </summary>
/// <param name="Input">The stages that give the rows, last to first.</param>
/// <param name="InputSchema">Their columns.</param>
/// <param name="Keys">Where the keys lie among them.</param>
/// <param name="Columns">Which of them the reading pipeline has, in its order.</param>
/// <param name="Most">The most rows it takes; null: no limit says so.</param>
/// <param name="MayEnd">Whether it may stop long before the last of them.</param>
internal sealed record TurnedInput(Stage[] Input, Schema InputSchema, int[] Keys, int[] Columns, long? Most, bool MayEnd) : BatchEntry
{
    public override IBatchStream Open(EngineOptions options) => new TurnedRows(this, options);
}

/// <summary>One run of a <see cref="TurnedInput"/>.</summary>
/// <remarks>
/// <para>
/// The thread that reads the rows reads the input too, and cuts each batch in two: the rows up to where its last run begins, whose runs are
/// whole in it, and that run, which may go on in the next batch. The first are an item, turned run by run by any thread
/// (<see cref="ArrowReverse.ReverseRuns"/>), or handed on as they lie where no two of them tie. A run is over where a row of another key
/// comes: its pieces, the one read last first, each turned round, are items too. The items' rows are taken in order
/// (<see cref="OrderedQueue{T}"/>, one for each thread ahead, none begun while more than <see cref="EngineOptions.AheadBytes"/> are held).
/// With one thread there are none ahead.
/// </para>
/// <para>
/// Which row of a run is its first only its end tells: a run is held whole, one as long as the table too, as a sort holds it. Of a run no more
/// than the rows a limit asks for are held, which are those read last; it is read to its end all the same.
/// </para>
/// </remarks>
internal sealed class TurnedRows : IBatchStream
{
    /// <summary>
    /// The rows from which on what is turned is written past the caches, which do not hold it beside what the other threads write (measured
    /// with four columns of 6M rows: 27.6 ms for 32 on 16 threads, 26.4 for 29.3 on 8, the same on one).
    /// </summary>
    private const int PastCachesFrom = 8192;

    private readonly TurnedInput _turned;
    private readonly long _most; // of the rows given, those anyone looks at
    private readonly int _itemRows; // from which on a piece of a run is an item by itself: shorter ones go together
    private readonly ResultStream _input;
    private readonly ByteBudget? _budget; // what the batches of the items and the rows made of them may hold; null with one thread
    private readonly OrderedQueue<Made>? _ahead; // the items at work; null: one thread turns, as it reads
    private readonly StopFlag _stop = new();
    private readonly Queue<RecordBatch> _ready = new(); // rows to hand on, before all others
    private readonly Queue<Piece[]> _cut = new(); // items not begun yet
    private readonly List<Piece> _open = []; // the run whose end is not read yet, as it was read
    private long _openRows;
    private bool _ended;
    private ExceptionDispatchInfo? _failed; // what the input failed with, thrown once the items of the rows before it are taken

    public TurnedRows(TurnedInput turned, EngineOptions options)
    {
        (_turned, _most, _itemRows) = (turned, turned.Most ?? long.MaxValue, options.PassRows);
        Schema = new([.. turned.Columns.Select(c => turned.InputSchema.FieldsList[c])], null);
        if (options.Workers > 1)
        {
            _budget = new(options.AheadBytes);
            _ahead = new(options.Workers, options.Workers, help: false, opened: false, dropped: Drop);
        }
        _input = new(turned.Input, turned.InputSchema, options with { MayEnd = options.MayEnd || turned.MayEnd }, feeds: true, ResultStream.Ahead(_budget));
    }

    public Schema Schema { get; }

    public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => DualMode.Sync(ReadAsync(async: false, cancellationToken));

    public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => ReadAsync(async: true, cancellationToken);

    private async ValueTask<RecordBatch?> ReadAsync(bool async, CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration stopping = _stop.On(cancellationToken);
        while (true)
        {
            if (_ready.TryDequeue(out RecordBatch? next)) return next;
            if (_ahead is null)
            {
                if (_cut.TryDequeue(out Piece[]? item)) Hand(Run(item));
                else if (_ended) break;
                else await CutAsync(async, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                while (_ahead.HasRoom)
                {
                    if (_cut.TryDequeue(out Piece[]? item)) _ahead.Fork(() => Run(item));
                    // (Whatever is held, the item the reader waits for is begun, and the rows are read that tell where it ends.)
                    else if (_ended || _ahead.Count > 0 && !_budget!.HasRoom) break;
                    else await CutAsync(async, cancellationToken).ConfigureAwait(false);
                }
                if (_ahead.Count == 0) break;
                Hand(await _ahead.TakeAsync(async).ConfigureAwait(false));
            }
            if (_stop.IsSet) throw new OperationCanceledException(cancellationToken);
        }
        _failed?.Throw();
        return null;
    }

    private void Hand(Made made)
    {
        _budget?.Give(made.Bytes); // the reader's from here
        foreach (RecordBatch rows in made.Rows) _ready.Enqueue(rows);
    }

    // Reads a batch: what of it and of the run before it can be turned is cut into items.
    private async ValueTask CutAsync(bool async, CancellationToken cancellationToken)
    {
        HeldBatch? batch = null;
        try
        {
            batch = await HeldBatch.NextAsync(_input, _turned.Keys, _budget, wholeColumns: false, check: null, async, cancellationToken).ConfigureAwait(false);
            if (batch is null)
            {
                _ended = true;
                Close();
                return;
            }
            int head = _open is [.., var above] ? batch.Keys.EqualPrefix(above.Batch.Keys, above.Batch.Rows - 1) : 0;
            if (head > 0) Open(batch, 0, head);
            if (head == batch.Rows) return;
            Close();
            int tail = batch.Keys.LastRun(head);
            if (tail > head)
            {
                batch.Hold();
                _cut.Enqueue([new(batch, head, tail, OneRun: false)]);
            }
            Open(batch, tail, batch.Rows);
        }
        catch (Exception e) when (!cancellationToken.IsCancellationRequested)
        {
            // The rows before it come first, or their failure; the open run, whose end is not known, never.
            _failed = ExceptionDispatchInfo.Capture(e);
            _ended = true;
        }
        finally
        {
            batch?.Release();
        }
    }

    // More rows of the open run, or the first of one.
    private void Open(HeldBatch batch, int from, int to)
    {
        batch.Hold();
        _open.Add(new(batch, from, to, OneRun: true));
        _openRows += to - from;
        // The rows read last are the run's first ones: of the others no more are wanted.
        while (_openRows - _open[0].Rows >= _most)
        {
            _openRows -= _open[0].Rows;
            _open[0].Batch.Release();
            _open.RemoveAt(0);
        }
    }

    // The open run is read to its end: its pieces from the last to the first, short ones together.
    private void Close()
    {
        List<Piece> item = [];
        int rows = 0;
        for (int p = _open.Count - 1; p >= 0; p--)
        {
            item.Add(_open[p]);
            if ((rows += _open[p].Rows) < _itemRows && p > 0) continue;
            _cut.Enqueue([.. item]);
            item.Clear();
            rows = 0;
        }
        _open.Clear();
        _openRows = 0;
    }

    // On any thread: the rows of an item, turned; those made so far where no one wants them any more.
    private Made Run(Piece[] pieces)
    {
        List<RecordBatch> made = [];
        long bytes = 0;
        try
        {
            foreach (Piece piece in pieces)
            {
                if (_stop.IsSet) break;
                made.Add(Turned(piece));
                if (_budget is null) continue;
                long more = (long)((double)piece.Batch.Bytes * made[^1].Length / piece.Batch.Rows);
                _budget.Take(more);
                bytes += more;
            }
            return new(made, bytes);
        }
        catch
        {
            Drop(new(made, bytes));
            throw;
        }
        finally
        {
            foreach (Piece piece in pieces) piece.Batch.Release();
        }
    }

    private RecordBatch Turned(Piece piece)
    {
        HeldBatch batch = piece.Batch;
        // The last rows of a run are its first ones; of several runs the first are.
        int rows = piece.OneRun ? (int)Math.Min(piece.Rows, _most) : piece.Rows, from = piece.To - rows;
        // Who shares strings holds the whole batch: not for a few rows of it.
        bool share = rows >= batch.Rows * ArrowFilter.ShareViewDataFrom, pastCaches = rows >= PastCachesFrom;
        RecordBatch lying = ArrowBatches.SliceShared(Schema, [.. _turned.Columns.Select(batch.Batch.Column)], from, rows);
        bool handedOn = false;
        try
        {
            if (piece.OneRun && share) return ArrowReverse.Reverse(lying, pastCaches);
            using NativeArray<ulong> mask = new(Masks.Words(rows));
            Span<ulong> starts = mask.AsSpan(0, Masks.Words(rows));
            if (piece.OneRun) starts.Clear();
            else
            {
                batch.Keys.RunStarts(from, rows, starts);
                starts[0] |= 1; // whatever is above it: another key's
                if (share && Masks.Count(starts) == rows)
                {
                    handedOn = true;
                    return lying;
                }
            }
            return ArrowReverse.ReverseRuns(lying, starts, (int)Math.Min(rows, _most), share && rows <= _most, pastCaches);
        }
        finally
        {
            if (!handedOn) lying.Dispose();
        }
    }

    // Rows no one takes.
    private void Drop(Made made)
    {
        _budget?.Give(made.Bytes);
        foreach (RecordBatch rows in made.Rows) rows.Dispose();
    }

    public void Dispose()
    {
        _stop.Set();
        _ahead?.Dispose(); // no thread is at work after it: an item not begun ends at its first look at the flag
        while (_ready.TryDequeue(out RecordBatch? rows)) rows.Dispose();
        while (_cut.TryDequeue(out Piece[]? item))
        {
            foreach (Piece piece in item) piece.Batch.Release();
        }
        foreach (Piece piece in _open) piece.Batch.Release();
        _open.Clear();
        _input.Dispose();
    }

    /// <summary>Rows of a batch turned together, those from <paramref name="From"/> to before <paramref name="To"/>: all of one run, or whole runs. Whoever has one holds its batch.</summary>
    private readonly record struct Piece(HeldBatch Batch, int From, int To, bool OneRun)
    {
        public int Rows => To - From;
    }

    /// <summary>The rows of an item, and the bytes they are counted as while they wait.</summary>
    private readonly record struct Made(List<RecordBatch> Rows, long Bytes);
}
