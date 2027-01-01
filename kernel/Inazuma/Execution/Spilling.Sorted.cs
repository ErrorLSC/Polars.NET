using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A sort of more rows than there is memory for: runs of them, as many as have room, each sorted and written (<see cref="Add"/>), then read range by range of the order, from all runs at once
/// (<see cref="SortedSpill"/>).
/// </summary>
/// <remarks>
/// Rows tied stay in the order they came: a run's come before the next one's. The first row of every batch written is kept in memory: sorted together these tell where the order is to be cut so that
/// each range has about as many bytes as may be read at a time, also between rows of one key.
/// </remarks>
internal sealed class SortedRuns : IDisposable
{
    /// <summary>How many times the memory of the rows a sort of them takes beside them: a copy of them, and the words it compares.</summary>
    public const double More = 1.5;

    /// <summary>The bytes of a batch in the file, about.</summary>
    private const long BatchBytes = 1 << 20;

    private const int Step = 2048;

    private readonly KeptColumn[] _inputs;
    private readonly int[] _keysAt, _at;
    private readonly SortKey[] _orders;
    private readonly long _most;
    private readonly QueryMemory _memory;
    private readonly Schema _schema;
    private readonly SpillFile _file;
    private readonly BlockAppender _firsts; // the keys of the first row of each batch, run after run
    private readonly List<SpilledBatch[]> _runs = [];

    /// <param name="inputs">The columns of the rows.</param>
    /// <param name="keysAt">Which of them are the keys.</param>
    /// <param name="orders">How each is sorted.</param>
    /// <param name="at">Where each column of the result lies among them; -1: it is not read.</param>
    /// <param name="most">How many rows are asked for, the first of them.</param>
    /// <param name="memory">Says how many bytes are read at a time, and where the file goes.</param>
    public SortedRuns(KeptColumn[] inputs, int[] keysAt, SortKey[] orders, int[] at, long most, QueryMemory memory)
    {
        (_inputs, _keysAt, _orders, _at, _most, _memory) = (inputs, keysAt, orders, at, most, memory);
        _schema = KeptColumns.SchemaOf(inputs);
        _firsts = new(KeptColumns.SchemaOf([.. keysAt.Select(k => inputs[k])]));
        _file = memory.NewFile();
    }

    /// <summary>Sorts the rows of <paramref name="pieces"/>, its own from now on, which come behind those added before, and writes them.</summary>
    public void Add(List<RecordBatch> pieces, int threads)
    {
        using var limited = NativeMemoryLedger.Limit(_memory.EndOfLots); // (what makes room is not to fail for want of it)
        long bytes = pieces.Sum(ArrowSizes.AboutBytes);
        if (_memory.Watch is { } watch) Interlocked.Increment(ref watch.Sorted);
        using IRowBlocks sorted = SortedRows.Of(pieces, _inputs, _keysAt, _orders, [.. Enumerable.Range(0, _inputs.Length)], _most, threads);
        if (sorted.Rows == 0) return;
        // As many rows as take so many bytes, whole words of a mask.
        long wanted = Math.Min(BatchBytes, Math.Max(1, _memory.Lot(1) / 4));
        int rows = (int)Math.Clamp(wanted * sorted.Rows / Math.Max(1, bytes) & ~63L, 64, 65536);
        var batches = new SpilledBatch[(sorted.Rows + rows - 1) / rows];
        int[] all = [.. Enumerable.Range(0, _inputs.Length)];
        WorkGroup.For(0, batches.Length, threads, b =>
        {
            using BlockAppender appender = new(_schema);
            using BlockScratch scratch = new();
            int end = Math.Min(sorted.Rows, (b + 1) * rows);
            for (int start = b * rows; start < end; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, end - start);
                Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(all.Length);
                sorted.Blocks(all, start, length, scratch, columns);
                appender.Append(columns, length, scratch, share: false);
            }
            using RecordBatch batch = appender.Take();
            batches[b] = _file.Write(batch);
        });
        using BlockScratch reading = new();
        for (int b = 0; b < batches.Length; b++)
        {
            reading.Reset();
            Span<ColumnBlock> keys = reading.Rent<ColumnBlock>(_keysAt.Length);
            sorted.Blocks(_keysAt, b * rows, 1, reading, keys);
            _firsts.Append(keys, 1, reading, share: false);
        }
        _runs.Add(batches);
    }

    /// <summary>All the rows, in order: the file is the result's from now on, and this over.</summary>
    public SpilledRows Finish(int threads)
    {
        using RecordBatch firsts = _firsts.Take();
        SortKeys keys = new(firsts, [.. Enumerable.Range(0, _keysAt.Length)], _orders, threads);
        try
        {
            NativeArray<int> order = new(Math.Max(1, firsts.Length));
            Span<int> sorted = order.AsSpan(0, firsts.Length);
            RowSort.Order(keys.Columns, _orders, firsts.Length, sorted, threads);
            int[] starts = new int[_runs.Count + 1]; // the number of each run's first batch
            for (int r = 0; r < _runs.Count; r++) starts[r + 1] = starts[r] + _runs[r].Length;
            // A range ends before the batch that would make it too large.
            long lot = _memory.Lot(1 + More), held = 0;
            List<int> cuts = [];
            for (int place = 0; place < sorted.Length; place++)
            {
                int run = KeptPieces.PieceOf(starts, sorted[place]);
                long bytes = _runs[run][sorted[place] - starts[run]].Bytes;
                if (held > 0 && held + bytes > lot)
                {
                    cuts.Add(place);
                    held = 0;
                }
                held += bytes;
            }
            cuts.Add(sorted.Length);
            SortedSpill rows = new(_file, _schema, [.. _runs], starts, keys, order, [.. cuts], _inputs, _keysAt, _orders, _at, _most, _memory.EndOfLots);
            _finished = true;
            return rows;
        }
        catch
        {
            keys.Dispose();
            throw;
        }
        finally
        {
            Dispose();
        }
    }

    private bool _finished;

    public void Dispose()
    {
        _firsts.Dispose();
        if (!_finished) _file.Dispose();
    }
}

/// <summary>The keys of some rows as they are sorted and compared by, in memory of their own: those of lists, maps and structs as binaries that sort as their values do, a column of nulls alone left out, which orders nothing.</summary>
internal sealed class SortKeys : IDisposable
{
    private readonly SortColumns _columns;
    private readonly RecordBatch _held;

    /// <param name="rows">The rows, which stay the caller's.</param>
    /// <param name="at">Where the keys lie among their columns.</param>
    /// <param name="orders">How each is sorted.</param>
    /// <param name="threads">The threads that work.</param>
    public SortKeys(RecordBatch rows, int[] at, SortKey[] orders, int threads)
    {
        _held = ArrowBatches.SliceShared(new Schema([.. at.Select(rows.Schema.GetFieldByIndex)], null), [.. at.Select(rows.Column)], 0, rows.Length);
        try
        {
            _columns = new(_held.Arrays, threads);
            int[] compared = [.. Enumerable.Range(0, at.Length).Where(k => _columns.Columns[k].Data.DataType is not NullType)];
            Orders = [.. compared.Select(k => orders[k])];
            Compared = compared.Length == 0 ? null : new([.. compared.Select(k => _columns.Columns[k])]);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>Each key's column.</summary>
    public IArrowArray[] Columns => _columns.Columns;

    /// <summary>The keys that order something, to be compared by <see cref="Orders"/>; null: none does.</summary>
    public MergeKeys? Compared { get; }

    public SortKey[] Orders { get; } = [];

    public void Dispose()
    {
        _columns.Dispose();
        _held.Dispose();
    }
}

/// <summary>The rows of a sort in a file, sorted run by run: read a range of the order at a time, each of those sorted once more.</summary>
/// <param name="file">The file, its own.</param>
/// <param name="schema">The columns of its batches.</param>
/// <param name="runs">The batches of each run, in order.</param>
/// <param name="starts">The number of each run's first batch among those of all.</param>
/// <param name="firsts">The keys of the first row of each batch, by its number: its own.</param>
/// <param name="order">The batches by their first rows, in the order of the sort: its own.</param>
/// <param name="cuts">Where each range ends among those: the next one begins with the first row of the batch there; the last one ends behind them all.</param>
/// <param name="inputs">The columns.</param>
/// <param name="keysAt">Which of them are the keys.</param>
/// <param name="orders">How each is sorted.</param>
/// <param name="at">Where each column of the result lies among them; -1: it is not read.</param>
/// <param name="most">How many rows are asked for, the first of them.</param>
/// <param name="end">The bytes the process may hold while a range is sorted (<see cref="QueryMemory.EndOfLots"/>).</param>
internal sealed class SortedSpill(SpillFile file, Schema schema, SpilledBatch[][] runs, int[] starts, SortKeys firsts, NativeArray<int> order, int[] cuts, KeptColumn[] inputs, int[] keysAt, SortKey[] orders, int[] at, long most, long end) : SpilledRows
{
    public override long Count { get; } = Math.Min(most, runs.Sum(static r => r.Sum(static b => (long)b.Rows)));

    /// <summary>The ranges it is read in.</summary>
    public int Ranges => cuts.Length;

    public override IStageEntry Start(EngineOptions options) => new Reading(this, options.Workers);

    public override void Dispose()
    {
        firsts.Dispose();
        order.Dispose();
        file.Dispose();
    }

    /// <summary>A place in a run: a batch, and a row of it.</summary>
    private readonly record struct Place(int Batch, int Row);

    // Where each run is cut behind range `range`: at its first row that comes behind all rows of the ranges up to it. `before`: for each run how many of its batches begin before this range, and then, before the next one.
    private Place[] CutBehind(int range, int[] before, int threads)
    {
        for (int place = range == 0 ? 0 : cuts[range - 1]; place < cuts[range]; place++) before[KeptPieces.PieceOf(starts, order[place])]++;
        if (range == cuts.Length - 1) return [.. runs.Select(static r => new Place(r.Length, 0))];
        int first = order[cuts[range]];
        int own = KeptPieces.PieceOf(starts, first);
        var places = new Place[runs.Length];
        WorkGroup.For(0, runs.Length, threads, run =>
        {
            // The last batch that begins before that row may go on behind it. Tied rows of the runs before that row's come before it.
            if (run == own || before[run] == 0) places[run] = new(before[run], 0);
            else
            {
                SpilledBatch batch = runs[run][before[run] - 1];
                int row = run < own ? batch.Rows : 0;
                if (firsts.Compared is { } wanted)
                {
                    using RecordBatch keys = file.Read(batch, new Schema([.. keysAt.Select(schema.GetFieldByIndex)], null), keysAt);
                    using SortKeys read = new(keys, [.. Enumerable.Range(0, keysAt.Length)], orders, threads: 1);
                    row = read.Compared!.Reach(0, wanted, first, firsts.Orders, behindTies: run < own);
                }
                places[run] = row == batch.Rows ? new(before[run], 0) : new(before[run] - 1, row);
            }
        });
        return places;
    }

    // The rows between two cuts, run after run.
    private List<RecordBatch> Read(Place[] from, Place[] to, int threads)
    {
        List<(SpilledBatch Batch, int From, int To)> parts = [];
        for (int run = 0; run < runs.Length; run++)
        {
            for (int b = from[run].Batch; b < runs[run].Length && (b < to[run].Batch || b == to[run].Batch && to[run].Row > 0); b++)
            {
                int start = b == from[run].Batch ? from[run].Row : 0, end = b == to[run].Batch ? to[run].Row : runs[run][b].Rows;
                if (end > start) parts.Add((runs[run][b], start, end));
            }
        }
        var rows = new RecordBatch?[parts.Count];
        try
        {
            WorkGroup.For(0, parts.Count, threads, p =>
            {
                var (batch, start, end) = parts[p];
                RecordBatch whole = file.Read(batch, schema);
                if (end - start == batch.Rows) rows[p] = whole;
                else using (whole) rows[p] = ArrowBatches.SliceShared(schema, [.. whole.Arrays], start, end - start);
            });
        }
        catch
        {
            foreach (RecordBatch? batch in rows) batch?.Dispose();
            throw;
        }
        return [.. rows.OfType<RecordBatch>()];
    }

    private sealed class Reading(SortedSpill rows, int threads) : IStageEntry
    {
        private Place[] _from = new Place[rows.Runs];
        private readonly int[] _before = new int[rows.Runs];
        private int _range;
        private long _left = rows.Count;

        public ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            while (_range < rows.Ranges && _left > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Place[] to = rows.CutBehind(_range++, _before, threads);
                using var limited = NativeMemoryLedger.Limit(rows.End);
                List<RecordBatch> pieces = rows.Read(_from, to, threads);
                _from = to;
                if (pieces.Count == 0) continue;
                IRowBlocks sorted = SortedRows.Of(pieces, rows.Inputs, rows.KeysAt, rows.Orders, rows.At, _left, threads);
                _left -= sorted.Rows;
                return new(new SharedRows(sorted, sorted.Rows));
            }
            return new((SharedRows?)null);
        }

        public void Dispose()
        {
        }
    }

    private long End => end;

    private int Runs => runs.Length;

    private KeptColumn[] Inputs => inputs;

    private int[] KeysAt => keysAt;

    private SortKey[] Orders => orders;

    private int[] At => at;
}
