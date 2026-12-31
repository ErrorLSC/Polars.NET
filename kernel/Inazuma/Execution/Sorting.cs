using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// Key columns as a sort takes them: those of lists, maps and structs as binaries that sort as their values do
/// (<see cref="NestedKeys.Encoded"/>), made here and gone with this; the others as they are.
/// </summary>
internal readonly struct SortColumns : IDisposable
{
    private readonly List<IArrowArray>? _made;

    public SortColumns(IEnumerable<IArrowArray> keys, int threads)
    {
        List<IArrowArray>? made = null;
        try
        {
            Columns = [.. keys.Select(key =>
            {
                if (!NestedKeys.Are(key.Data.DataType)) return key;
                IArrowArray bytes = NestedKeys.Encoded(key, threads);
                (made ??= []).Add(bytes);
                return bytes;
            })];
        }
        catch
        {
            made?.ForEach(static m => m.Dispose());
            throw;
        }
        _made = made;
    }

    public IArrowArray[] Columns { get; }

    public void Dispose() => _made?.ForEach(static m => m.Dispose());
}

/// <summary>The rows in the order of <paramref name="keys"/>, those tied in the order they came: all, or the first <paramref name="most"/>, or, <paramref name="ofEnd"/>, the last (few of them: see <see cref="Trailing"/>).</summary>
internal sealed class SortSink(KeptColumn[] columns, (KeptColumn Column, SortKey Order)[] keys, long most = long.MaxValue, IReadOnlySet<int>? read = null, bool ofEnd = false, KeptColumn[]? given = null) : StageSink
{
    private readonly KeptColumn[] _inputs = given ?? [.. columns.Where((_, c) => read?.Contains(c) != false).Concat(keys.Select(static k => k.Column)).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= KeptColumns.Registers(_inputs);

    public override StageSink Pruned(IReadOnlySet<int> read) => new SortSink(columns, keys, most, read, ofEnd);

    /// <summary>All rows by the number each has, <paramref name="number"/>: given as <paramref name="given"/>, asked for as <paramref name="columns"/>, of which those of <paramref name="read"/> (null: all).</summary>
    public static SortSink Of(KeptColumn[] columns, KeptColumn[] given, KeptColumn number, IReadOnlySet<int>? read) => new(columns, [(number, default)], read: read, given: given);

    /// <summary>The same, of which only the first <paramref name="rows"/> are asked for.</summary>
    public SortSink Leading(long rows) => new(columns, keys, Math.Min(most, rows), read);

    /// <summary>The same, of which only the last <paramref name="rows"/> are asked for; null where they are too many to be told from the others as they come, or some are asked for already.</summary>
    public SortSink? Trailing(long rows) => rows <= FewRows && most == long.MaxValue ? new(columns, keys, rows, read, ofEnd: true) : null;

    /// <summary>Whether it is the last rows that are asked for, not the first.</summary>
    public bool OfEnd => ofEnd;

    /// <summary>The rows up to which each thread keeps the first of its own (<see cref="TopGathering"/>); of more all are kept and sorted.</summary>
    private const int FewRows = 16384;

    /// <summary>What the threads of a run know of the first rows by the first key: of numbers, and only when few are asked for.</summary>
    public FirstImages? First { get; private init; }

    public override StageSink ForRun() => Merges && most > 0 && !NestedKeys.Are(keys[0].Column.Type) && OrderedPrefix.HasValue(StorageTypes.InBlocks(keys[0].Column.Type))
        ? new SortSink(columns, keys, most, read, ofEnd) { First = new((int)most) } : this;

    /// <summary>The first key's register and order, by which <see cref="First"/> tells the first rows: turned round where the last ones are asked for.</summary>
    public (int Register, SortKey Order) FirstKey => (keys[0].Column.Register, ofEnd ? new(!keys[0].Order.Descending, !keys[0].Order.NullsFirst) : keys[0].Order);

    public override void Dispose() => First?.Dispose();

    public override IGathering Start() => Merges ? new TopGathering(this, (int)most) : new Gathering(this, null, 1);

    public override IGathering Start(EngineOptions options) => Merges ? Start() : new Gathering(this, options.Memory, options.Workers);

    public override bool Merges => most <= FewRows;

    /// <summary>Rows to be sorted in a file, written as they are added.</summary>
    public SortedRuns Runs(QueryMemory memory) => new(_inputs, [.. KeysAt], [.. Orders], Places, most, memory);

    /// <summary>What is kept of each row.</summary>
    public KeptColumn[] Kept => _inputs;

    /// <summary>Where each key lies among that.</summary>
    public IEnumerable<int> KeysAt => keys.Select(k => At(k.Column));

    public IEnumerable<SortKey> Orders => keys.Select(static k => k.Order);

    /// <summary>The rows of a piece where one thread gathers them all: they need not lie together.</summary>
    private const int PieceRows = 65536;

    private int At(KeptColumn column) => Inputs.IndexOf(column.Register);

    private sealed class Gathering(SortSink sort, QueryMemory? memory, int threads) : RowGathering(sort._inputs, memory?.PieceRows ?? PieceRows, memory: memory, more: SortedRuns.More)
    {
        private SortedRuns? _runs;

        protected override void Write()
        {
            _runs ??= sort.Runs(Memory!);
            _runs.Add(Rows.TakePieces(), threads);
        }

        public override IRowBlocks Finish(int threads, StopFlag stop)
        {
            IRowBlocks sorted;
            if (_runs is null) sorted = sort.Sorted(Rows.TakePieces(), [.. sort.KeysAt], [.. sort.Orders], threads);
            else
            {
                if (Rows.Count > 0) Write();
                sorted = _runs.Finish(threads);
                _runs = null;
            }
            Dispose();
            return sorted;
        }

        public override void Dispose()
        {
            _runs?.Dispose();
            base.Dispose();
        }
    }

    // Where each column lies among what is kept of a row.
    private int[] Places => KeptColumns.Places(columns, Inputs, read);

    /// <summary>The first rows of <paramref name="pieces"/>, one behind another, the result's from now on, by the columns <paramref name="keysAt"/>: this sort's, and more that tell tied rows apart.</summary>
    public IRowBlocks Sorted(List<RecordBatch> pieces, int[] keysAt, SortKey[] orders, int threads) => SortedRows.Of(pieces, _inputs, keysAt, orders, Places, most, threads);
}

/// <summary>
/// Rows in an order of their own, taken by whoever reads them, on its thread: from the batch they are in, or, where many values would lie far apart, from rows laid out for it
/// (<see cref="InterleavedRows"/>).
/// </summary>
internal sealed unsafe class SortedRows : IRowBlocks
{
    private readonly KeptRows? _rows;
    private readonly NativeArray<int> _order;
    private readonly BlockScratch _lasting = new();
    private readonly ColumnBlock[] _columns = []; // each whole
    private readonly InterleavedRows? _together; // null: they stay in the batch

    private SortedRows(NativeArray<int> order, int rows) => (_order, Rows) = (order, rows);

    /// <param name="batch">The rows, this one's from now on (unless this throws).</param>
    /// <param name="order">The numbers of those to give, its own from now on (unless this throws).</param>
    /// <param name="rows">How many.</param>
    /// <param name="at">Where each column lies in the batch; -1: it is not read.</param>
    public SortedRows(RecordBatch batch, NativeArray<int> order, int rows, int[] at) : this(order, rows)
    {
        _rows = new(batch);
        _columns = Whole(_rows, at, _lasting);
    }

    /// <summary>The same with the rows laid out by up to <paramref name="threads"/> threads, from pieces that lie one behind another.</summary>
    public SortedRows(List<RecordBatch> pieces, NativeArray<int> order, int rows, int[] at, int threads) : this(order, rows)
    {
        using BlockScratch scratch = new();
        List<KeptRows> kept = [];
        try
        {
            foreach (RecordBatch piece in pieces) kept.Add(new(piece));
            _together = new([.. kept.Select(k => new InterleavedRows.Piece(Whole(k, at, scratch), k.Rows))], threads);
        }
        finally
        {
            foreach (KeptRows piece in kept) piece.Dispose();
        }
    }

    /// <summary>The rows of <paramref name="pieces"/>, one behind another, the result's from now on (also where this fails), sorted, those tied as they came.</summary>
    /// <param name="pieces">The rows: one piece at least.</param>
    /// <param name="inputs">Their columns.</param>
    /// <param name="keysAt">Which of them are the keys.</param>
    /// <param name="orders">How each is sorted.</param>
    /// <param name="at">Where each column of the result lies among them; -1: it is not read.</param>
    /// <param name="most">How many rows are asked for, the first of them.</param>
    /// <param name="threads">The threads that work.</param>
    public static IRowBlocks Of(List<RecordBatch> pieces, KeptColumn[] inputs, int[] keysAt, SortKey[] orders, int[] at, long most, int threads)
    {
        NativeArray<int>? order = null;
        try
        {
            int length = pieces.Sum(static p => p.Length), rows = (int)Math.Min(length, most);
            order = new(Math.Max(1, rows));
            bool mayPay = InterleavedRows.MayPay([.. at.Where(static c => c >= 0).Distinct().Select(c => ValueTypes.IsBytes(inputs[c].Type) && inputs[c].Type is not FixedSizeBinaryType ? StorageType.Views : StorageTypes.Carried(inputs[c].Type) ?? StorageTypes.Of(inputs[c].Type))], length, rows);
            bool asTheyCame;
            if (mayPay && pieces.Count > 1)
            {
                // Then the keys alone are needed in one piece.
                using RecordBatch keys = RowGatherer.Together([.. pieces.Select(p => Columns(p, keysAt))], threads);
                using SortColumns columns = new(Enumerable.Range(0, keysAt.Length).Select(keys.Column), threads);
                asTheyCame = RowSort.Order(columns.Columns, orders, length, order.AsSpan(0, rows), threads);
            }
            else
            {
                pieces = Together();
                using SortColumns columns = new(keysAt.Select(pieces[0].Column), threads);
                asTheyCame = RowSort.Order(columns.Columns, orders, length, order.AsSpan(0, rows), threads);
            }
            if (!asTheyCame && mayPay && InterleavedRows.AreScattered(order.AsSpan(0, rows))) return new SortedRows(pieces, order, rows, at, threads);
            pieces = Together();
            RecordBatch batch = pieces[0];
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
            foreach (RecordBatch piece in pieces) piece.Dispose();
            throw;
        }

        List<RecordBatch> Together()
        {
            if (pieces.Count == 1) return pieces;
            RecordBatch whole = RowGatherer.Together(pieces, threads);
            foreach (RecordBatch piece in pieces) piece.Dispose();
            return [whole];
        }

        // Not to be disposed: they stay the piece's.
        static RecordBatch Columns(RecordBatch piece, int[] at) => new(new Schema([.. at.Select(c => piece.Schema.GetFieldByIndex(c))], null), at.Select(piece.Column), piece.Length);
    }

    private static ColumnBlock[] Whole(KeptRows rows, int[] at, BlockScratch lasting) => [.. at.Select(c => c < 0 ? ColumnBlock.Nulls(rows.Rows) : rows.Block(c, 0, rows.Rows, lasting))];

    public int Rows { get; }

    // As many as the lists of the batch have on average: which rows these are is written one by one.
    public long Items(int column, int start, int length) =>
        _together is null && _columns[column] is { Storage: StorageType.List, Length: > 0 and var rows, Items.Length: var items } ? (long)((double)items * length / rows) : 0;

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
    {
        ColumnBlock block = default;
        Blocks(new(in column), start, length, scratch, new(ref block));
        return block;
    }

    public void Blocks(ReadOnlySpan<int> columns, int start, int length, BlockScratch scratch, Span<ColumnBlock> blocks)
    {
        fixed (int* rows = _order.AsSpan(start, length)) // native memory
        {
            if (_together is not null) _together.Take(columns, rows, length, scratch, blocks);
            else for (int c = 0; c < columns.Length; c++) blocks[c] = BlockKernels.Take(_columns[columns[c]], rows, length, nullRows: false, scratch);
        }
    }

    public void Dispose()
    {
        _together?.Dispose();
        _rows?.Dispose();
        _order.Dispose();
        _lasting.Dispose();
    }
}
