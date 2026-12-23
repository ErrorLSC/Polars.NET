using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Execution;

/// <summary>A column of the rows a stage keeps: its register, and its type in the batch they are gathered in.</summary>
internal readonly record struct KeptColumn(int Register, IArrowType Type);

/// <summary>All rows as they come, in order: for several stages to read, or for one that numbers them.</summary>
internal sealed class KeepSink(KeptColumn[] columns, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) != false).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= [.. _inputs.Select(static c => c.Register)];

    public override StageSink Pruned(IReadOnlySet<int> read) => new KeepSink(columns, read);

    public override IGathering Start() => new Gathering(this);

    public override bool Merges => false;

    private sealed class Gathering(KeepSink sink) : IGathering, IOrderedSink
    {
        private readonly RowGatherer _rows = new(sink._inputs);

        public Schema Schema => _rows.Schema;

        public long MostRows => _rows.MostRows;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => _rows.Append(columns, length, scratch, share);

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true) =>
            _rows.Append(columns, length, keep, kept, scratch, share);

        public void Append(RecordBatch piece) => _rows.Append(piece);

        public IRowBlocks Finish(int threads, StopFlag stop)
        {
            KeptRows rows = new(_rows.Take(threads), sink.Positions());
            Dispose();
            return rows;
        }

        public void Dispose() => _rows.Dispose();
    }

    /// <summary>For each column its place among the inputs; -1 where it is not read.</summary>
    private int[] Positions() => [.. columns.Select((column, c) => read?.Contains(c) == false ? -1 : Inputs.IndexOf(column.Register))];
}

/// <summary>The rows of a batch, which it disposes, their columns found by number.</summary>
internal sealed class KeptRows : IRowBlocks
{
    private readonly ArrowBlocks _blocks = new();
    private readonly RecordBatch _batch;
    private readonly int[] _at;

    /// <param name="batch">The batch, its own from now on.</param>
    /// <param name="at">Where each column lies in it; -1: it is not read.</param>
    public KeptRows(RecordBatch batch, int[] at)
    {
        (_batch, _at) = (batch, at);
        try
        {
            _blocks.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public int Rows => _batch.Length;

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) => _blocks.Block(_at[column], start, length, scratch);

    public void Dispose()
    {
        _blocks.Dispose();
        _batch.Dispose();
    }
}

/// <summary>Rows of a batch in an order of their own, copied out of it.</summary>
internal sealed class TakenRows : IRowBlocks
{
    private readonly ArrowBlocks _blocks = new();
    private readonly IArrowArray[] _taken;
    private readonly int[] _at;

    /// <param name="batch">The batch, which stays the caller's.</param>
    /// <param name="rows">The rows to take.</param>
    /// <param name="inputs">The columns to take.</param>
    /// <param name="at">Where each column asked for lies among those; -1: it is not read.</param>
    public TakenRows(RecordBatch batch, ReadOnlySpan<int> rows, int[] inputs, int[] at)
    {
        (Rows, _at, _taken) = (rows.Length, at, new IArrowArray[inputs.Length]);
        try
        {
            for (int c = 0; c < inputs.Length; c++) _taken[c] = ArrowTake.Take(batch.Column(inputs[c]), rows);
            _blocks.Open(_taken, views: true);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public int Rows { get; }

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) => _blocks.Block(_at[column], start, length, scratch);

    public void Dispose()
    {
        _blocks.Dispose();
        foreach (IArrowArray? array in _taken) array?.Dispose();
    }
}

/// <summary>Rows gathered in order into one batch, from blocks or from batches that threads put together. More than a column's buffer holds are refused.</summary>
internal sealed class RowGatherer : IDisposable
{
    private readonly BlockAppender _rows;
    private readonly List<RecordBatch> _pieces = []; // before those in _rows
    private long _count;
    private readonly long _pieceRows;

    /// <param name="columns">The columns.</param>
    /// <param name="pieceRows">The rows after which a piece ends that blocks were gathered in: for one who takes the pieces, and need not have them in one.</param>
    public RowGatherer(KeptColumn[] columns, long pieceRows = long.MaxValue)
    {
        _pieceRows = pieceRows;
        _rows = new(new Schema([.. columns.Select(static (c, i) => new Field($"{i}", c.Type, true))], null));
        // A buffer has at most 2^31 - 1 bytes, and is given in whole blocks of 64.
        MostRows = (int.MaxValue - 63) / columns.Select(static c => WidthOf(c.Type)).Append(1).Max();

        static int WidthOf(IArrowType type) => type is FixedSizeBinaryType f and not Decimal128Type ? f.ByteWidth
            : StorageTypes.Size(ValueTypes.IsBytes(type) ? StorageType.Views : StorageTypes.Of(type));
    }

    public Schema Schema => _rows.Schema;

    /// <summary>The most rows a batch of these columns holds.</summary>
    public long MostRows { get; }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share)
    {
        Count(length);
        _rows.Append(columns, length, scratch, share);
        Cut();
    }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
    {
        Count(kept);
        _rows.Append(columns, length, keep, kept, scratch, share);
        Cut();
    }

    private void Cut()
    {
        if (_rows.Rows >= _pieceRows) _pieces.Add(_rows.Take());
    }

    /// <summary>Appends the rows of <paramref name="piece"/>, which is the gatherer's from now on.</summary>
    public void Append(RecordBatch piece)
    {
        try
        {
            Count(piece.Length);
            if (_rows.Rows > 0) _pieces.Add(_rows.Take());
        }
        catch
        {
            piece.Dispose();
            throw;
        }
        _pieces.Add(piece);
    }

    private void Count(int length) => Check(_count += length, MostRows);

    /// <exception cref="NotSupportedException">There are more rows than one batch holds.</exception>
    public static void Check(long rows, long most)
    {
        if (rows > most) throw new NotSupportedException($"A query that holds more than {most} rows at once (a sort, a join's build side, or rows read more than once): one of their columns would pass 2 GB.");
    }

    /// <summary>All of the rows, put together by up to <paramref name="threads"/> threads (the gatherer starts empty again).</summary>
    public RecordBatch Take(int threads)
    {
        _count = 0;
        if (_pieces.Count == 0) return _rows.Take();
        if (_rows.Rows > 0) _pieces.Add(_rows.Take());
        RecordBatch whole = Together(_pieces, threads);
        if (_pieces.Count > 1) Clear();
        _pieces.Clear();
        return whole;
    }

    /// <summary>The same as they were gathered: at least one piece, the caller's from now on.</summary>
    public List<RecordBatch> TakePieces()
    {
        _count = 0;
        if (_rows.Rows > 0 || _pieces.Count == 0) _pieces.Add(_rows.Take());
        List<RecordBatch> pieces = [.. _pieces];
        _pieces.Clear();
        return pieces;
    }

    /// <summary>The rows of <paramref name="pieces"/> in one: itself where it is alone, else copied, and the pieces stay the caller's.</summary>
    public static RecordBatch Together(List<RecordBatch> pieces, int threads) => pieces.Count == 1 ? pieces[0]
        : pieces[0].ColumnCount == 0 ? new(pieces[0].Schema, [], pieces.Sum(static p => p.Length))
        : ArrowConcat.Concatenate(pieces, threads);

    private void Clear()
    {
        foreach (RecordBatch piece in _pieces) piece.Dispose();
        _pieces.Clear();
    }

    public void Dispose()
    {
        Clear();
        _rows.Dispose();
    }
}

/// <summary>Rows gathered into batches: of a few rows a join may make any number.</summary>
/// <param name="schema">Their columns.</param>
/// <param name="pieceRows">The rows of a batch, about.</param>
/// <param name="made">Told of the rows of each as it is made: there may be more of them than anyone takes.</param>
internal sealed class PieceGatherer(Schema schema, int pieceRows, Action<long> made) : ISelectingBlockSink, IDisposable
{
    private readonly BlockAppender _rows = new(schema);
    private List<RecordBatch> _pieces = [];

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        _rows.Append(columns, length, scratch, share);
        Cut();
    }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true)
    {
        _rows.Append(columns, length, keep, kept, scratch, share);
        Cut();
    }

    private void Cut()
    {
        if (_rows.Rows < pieceRows) return;
        made(_rows.Rows);
        _pieces.Add(_rows.Take());
    }

    /// <summary>The batches, in order (the gatherer starts empty again).</summary>
    public List<RecordBatch> Take()
    {
        if (_rows.Rows > 0) _pieces.Add(_rows.Take());
        List<RecordBatch> pieces = _pieces;
        _pieces = [];
        return pieces;
    }

    public void Dispose()
    {
        foreach (RecordBatch piece in _pieces) piece.Dispose();
        _pieces.Clear();
        _rows.Dispose();
    }
}
