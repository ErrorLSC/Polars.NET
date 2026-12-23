using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>The rows in the order of <paramref name="keys"/>, those tied in the order they came: all, or the first <paramref name="most"/>.</summary>
internal sealed class SortSink(KeptColumn[] columns, (KeptColumn Column, SortKey Order)[] keys, long most = long.MaxValue, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) != false).Concat(keys.Select(static k => k.Column)).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= [.. _inputs.Select(static c => c.Register)];

    public override StageSink Pruned(IReadOnlySet<int> read) => new SortSink(columns, keys, most, read);

    /// <summary>The same, of which only the first <paramref name="rows"/> are asked for.</summary>
    public SortSink Leading(long rows) => new(columns, keys, Math.Min(most, rows), read);

    /// <summary>The rows up to which each thread keeps the first of its own (<see cref="TopGathering"/>); of more all are kept and sorted.</summary>
    private const int FewRows = 16384;

    /// <summary>What the threads of a run know of the first rows by the first key: of numbers, and only when few are asked for.</summary>
    public FirstImages? First { get; private init; }

    public override StageSink ForRun() => Merges && most > 0 && OrderedPrefix.HasValue(ValueTypes.IsBytes(keys[0].Column.Type) ? StorageType.Views : StorageTypes.Of(keys[0].Column.Type))
        ? new SortSink(columns, keys, most, read) { First = new((int)most) } : this;

    public override void Dispose() => First?.Dispose();

    public override IGathering Start() => Merges ? new TopGathering(this, (int)most) : new Gathering(this);

    public override bool Merges => most <= FewRows;

    /// <summary>What is kept of each row.</summary>
    public KeptColumn[] Kept => _inputs;

    /// <summary>Where each key lies among that.</summary>
    public IEnumerable<int> KeysAt => keys.Select(k => At(k.Column));

    public IEnumerable<SortKey> Orders => keys.Select(static k => k.Order);

    private int At(KeptColumn column) => Inputs.IndexOf(column.Register);

    private sealed class Gathering(SortSink sort) : IGathering, IOrderedSink
    {
        private readonly RowGatherer _rows = new(sort._inputs);

        public Schema Schema => _rows.Schema;

        public long MostRows => _rows.MostRows;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => _rows.Append(columns, length, scratch, share);

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true) =>
            _rows.Append(columns, length, keep, kept, scratch, share);

        public void Append(RecordBatch piece) => _rows.Append(piece);

        public IRowBlocks Finish(int threads, StopFlag stop)
        {
            IRowBlocks sorted = sort.Sorted(_rows.Take(threads), [.. sort.KeysAt], [.. sort.Orders], threads);
            Dispose();
            return sorted;
        }

        public void Dispose() => _rows.Dispose();
    }

    /// <summary>The first rows of the batch, the result's from now on, by the columns <paramref name="keysAt"/>: this sort's, and more that tell tied rows apart.</summary>
    public IRowBlocks Sorted(RecordBatch batch, int[] keysAt, SortKey[] orders, int threads)
    {
        NativeArray<int>? order = null;
        try
        {
            int rows = (int)Math.Min(batch.Length, most);
            order = new(Math.Max(1, rows));
            bool asTheyCame = RowSort.Order([.. keysAt.Select(batch.Column)], orders, batch.Length, order.AsSpan(0, rows), threads);
            int[] at = [.. columns.Select((column, c) => read?.Contains(c) == false ? -1 : At(column))];
            if (asTheyCame && rows == batch.Length)
            {
                order.Dispose();
                return new KeptRows(batch, at);
            }
            if (rows >= batch.Length * ArrowFilter.ShareViewDataFrom) return new SortedRows(batch, order, rows, at);
            // A few of the rows do not hold all of them.
            TakenRows few = new(batch, order.AsSpan(0, rows), [.. Enumerable.Range(0, batch.ColumnCount)], at);
            order.Dispose();
            batch.Dispose();
            return few;
        }
        catch
        {
            order?.Dispose();
            batch.Dispose();
            throw;
        }
    }
}

/// <summary>Rows of a batch in an order of their own: they stay where they are, and are taken by whoever reads them, on its thread.</summary>
internal sealed unsafe class SortedRows : IRowBlocks
{
    private readonly KeptRows _rows;
    private readonly NativeArray<int> _order;
    private readonly BlockScratch _lasting = new();
    private readonly ColumnBlock[] _columns; // each whole

    /// <param name="batch">The rows, this one's from now on.</param>
    /// <param name="order">The numbers of those to give, its own from now on.</param>
    /// <param name="rows">How many.</param>
    /// <param name="at">Where each column lies in the batch; -1: it is not read.</param>
    public SortedRows(RecordBatch batch, NativeArray<int> order, int rows, int[] at)
    {
        (_order, Rows) = (order, rows);
        _rows = new(batch, [.. Enumerable.Range(0, batch.ColumnCount)]);
        _columns = [.. at.Select(c => c < 0 ? ColumnBlock.Nulls(batch.Length) : _rows.Block(c, 0, batch.Length, _lasting))];
    }

    public int Rows { get; }

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
    {
        fixed (int* rows = _order.AsSpan(start, length)) return BlockKernels.Take(_columns[column], rows, length, nullRows: false, scratch); // native memory
    }

    public void Dispose()
    {
        _rows.Dispose();
        _order.Dispose();
        _lasting.Dispose();
    }
}
