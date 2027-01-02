using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Execution;

/// <summary>A column of the rows a stage keeps: its register, and its type in the batch they are gathered in.</summary>
internal readonly record struct KeptColumn(int Register, IArrowType Type);

/// <summary>All rows as they come, in order: for several stages to read, or for one that numbers them; or, <paramref name="turned"/>, from the last to the first.</summary>
internal sealed class KeepSink(KeptColumn[] columns, bool turned = false, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) != false).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= KeptColumns.Registers(_inputs);

    /// <summary>What is kept of each row.</summary>
    public KeptColumn[] Kept => _inputs;

    public override StageSink Pruned(IReadOnlySet<int> read) => new KeepSink(columns, turned, read);

    public override IGathering Start() => new Gathering(this);

    public override bool Merges => false;

    public override IGathering Start(EngineOptions options) => new Gathering(this, options.Memory, options.Workers);

    // (Nothing more is made of the rows: they are written once others need the room too.)
    private sealed class Gathering(KeepSink sink, QueryMemory? memory = null, int threads = 1) : RowGathering(sink._inputs, memory?.PieceRows ?? KeptPieces.MostRows, inPieces: true, memory, more: 0.25)
    {
        private SpillFile? _file;
        private readonly List<SpilledBatch> _written = [];

        protected override void Write()
        {
            _file ??= Memory!.NewFile();
            KeptSpill.Write(_file, Rows.TakePieces(), _written, threads);
            if (Memory!.Watch is { } watch) Interlocked.Increment(ref watch.Kept);
        }

        public override IRowBlocks Finish(int threads, StopFlag stop)
        {
            IRowBlocks rows;
            if (_file is null) rows = KeptPieces.Of(Rows.TakePieces(), sink.Positions(), threads, sink.Turned);
            else
            {
                if (Rows.Count > 0) Write();
                rows = new KeptSpill(_file, Schema, _written, sink.Positions(), sink.Turned);
                _file = null;
            }
            Dispose();
            return rows;
        }

        public override void Dispose()
        {
            _file?.Dispose();
            base.Dispose();
        }
    }

    private bool Turned => turned;

    /// <summary>For each column its place among the inputs; -1 where it is not read.</summary>
    private int[] Positions() => KeptColumns.Places(columns, Inputs, read);
}

/// <summary>The rows of a sink that keeps them as they come, column beside column, until it makes of them what it gives.</summary>
/// <param name="inputs">The columns kept.</param>
/// <param name="pieceRows">The rows of a piece where one thread gathers them all (<see cref="RowGatherer"/>).</param>
/// <param name="inPieces">Whether they are never put into one batch.</param>
/// <param name="memory">Where the sink writes rows to a file once they have no room (<see cref="Write"/>): says when; null: it holds them all.</param>
/// <param name="more">How many times the memory of the rows what is made of them at the end takes beside them.</param>
internal abstract class RowGathering(KeptColumn[] inputs, long pieceRows = long.MaxValue, bool inPieces = false, QueryMemory? memory = null, double more = 0) : IGathering, IOrderedSink
{
    private long _look; // the bytes of rows held at which they are looked at next

    // Rows with lists are written before the items of a column pass what one buffer holds.
    private readonly long _mostBytes = inputs.Any(static c => StorageTypes.IsNested(StorageTypes.InBlocks(c.Type))) ? 1L << 30 : long.MaxValue;

    /// <summary>What the rows are written by; null: they are not.</summary>
    protected QueryMemory? Memory => memory;

    /// <summary>The rows so far, but for those written.</summary>
    protected RowGatherer Rows { get; } = new(inputs, pieceRows, inPieces) { CountsBytes = memory is not null };

    public Schema Schema => Rows.Schema;

    public long MostRows => memory is null ? Rows.MostRows : long.MaxValue;

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        Rows.Append(columns, length, scratch, share);
        Look();
    }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true)
    {
        Rows.Append(columns, length, keep, kept, scratch, share);
        Look();
    }

    public void Append(RecordBatch piece)
    {
        Rows.Append(piece);
        Look();
    }

    /// <summary>Whether so many rows are to be written whatever room there is.</summary>
    protected virtual bool Asks(RowGatherer rows) => false;

    private void Look()
    {
        if (memory is null || Rows.Bytes < _look && !Asks(Rows) && Rows.Count < Rows.MostRows / 2) return;
        if (Rows.Bytes > 0 && (Rows.Bytes >= _mostBytes || Rows.Count >= Rows.MostRows / 2 || Asks(Rows) || memory.IsFull(Rows.Bytes, more, last: true)))
        {
            using (NativeMemoryLedger.Limit(memory.EndOfLots)) Write();
        }
        _look = Rows.Bytes + memory.LookEvery;
    }

    /// <summary>Writes the rows held to a file, and holds none then: only asked of a gathering with a memory.</summary>
    protected virtual void Write() => throw new NotSupportedException();

    public abstract IRowBlocks? Finish(int threads, StopFlag stop);

    public virtual void Dispose() => Rows.Dispose();
}

/// <summary>What a sink that keeps rows says of its columns.</summary>
internal static class KeptColumns
{
    /// <summary>The register of each column.</summary>
    public static int[] Registers(KeptColumn[] columns) => [.. columns.Select(static c => c.Register)];

    /// <summary>The bytes a row takes of a column's first buffer of values.</summary>
    public static int WidthOf(IArrowType type) => type is FixedSizeBinaryType f and not (Decimal64Type or Decimal128Type) ? f.ByteWidth
        : StorageTypes.InBlocks(type) is var storage && StorageTypes.IsNested(storage) ? sizeof(long) // (a list's offsets; its items are counted where they are appended: BlockAppender says when a batch holds too many)
        : StorageTypes.Size(storage);

    /// <summary>The columns as those of a batch: named by their numbers, each with nulls.</summary>
    public static Schema SchemaOf(KeptColumn[] columns) => new([.. columns.Select(static (c, i) => new Field($"{i}", c.Type, true))], null);

    /// <summary>For each column its place among the registers <paramref name="inputs"/>; -1 for one that <paramref name="read"/> (null: all are read) leaves out.</summary>
    public static int[] Places(KeptColumn[] columns, int[] inputs, IReadOnlySet<int>? read = null) =>
        [.. columns.Select((column, c) => read?.Contains(c) == false ? -1 : inputs.IndexOf(column.Register))];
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
            _blocks.Open(batch, views: true);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>The same with every column where it lies in the batch.</summary>
    public KeptRows(RecordBatch batch) : this(batch, [.. Enumerable.Range(0, batch.ColumnCount)])
    {
    }

    public int Rows => _batch.Length;

    public long LeastBytes => ArrowSizes.NumberBytes(_batch);

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) => _blocks.Block(_at[column], start, length, scratch);

    public long Items(int column, int start, int length) => _blocks.Items(_at[column], start, length);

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

    public long Items(int column, int start, int length) => _blocks.Items(_at[column], start, length);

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

    /// <summary>Whether <see cref="Bytes"/> is asked.</summary>
    public bool CountsBytes { get; init; }

    /// <summary>The bytes of the rows in pieces, about: not of those gathered for the next one.</summary>
    public long Bytes { get; private set; }

    private void Piece(RecordBatch piece)
    {
        _pieces.Add(piece);
        if (CountsBytes) Bytes += ArrowSizes.AboutBytes(piece);
    }

    /// <param name="columns">The columns.</param>
    /// <param name="pieceRows">The rows after which a piece ends that blocks were gathered in: for one who takes the pieces, and need not have them in one.</param>
    /// <param name="inPieces">Whether they are never put into one: then one batch need not hold them all.</param>
    public RowGatherer(KeptColumn[] columns, long pieceRows = long.MaxValue, bool inPieces = false)
    {
        _pieceRows = pieceRows;
        _rows = new(KeptColumns.SchemaOf(columns));
        // A buffer has at most 2^31 - 1 bytes, and is given in whole blocks of 64.
        MostRows = inPieces ? int.MaxValue : (int.MaxValue - 63) / columns.Select(static c => KeptColumns.WidthOf(c.Type)).Append(1).Max();
    }

    public Schema Schema => _rows.Schema;

    /// <summary>The most rows there may be: what a batch of these columns holds, or what rows are numbered by.</summary>
    public long MostRows { get; }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share)
    {
        Add(length);
        _rows.Append(columns, length, scratch, share);
        Cut();
    }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
    {
        Add(kept);
        _rows.Append(columns, length, keep, kept, scratch, share);
        Cut();
    }

    private void Cut()
    {
        if (_rows.Rows >= _pieceRows) Piece(_rows.Take());
    }

    /// <summary>Appends the rows of <paramref name="piece"/>, which is the gatherer's from now on.</summary>
    public void Append(RecordBatch piece)
    {
        try
        {
            Add(piece.Length);
            if (_rows.Rows > 0) Piece(_rows.Take());
        }
        catch
        {
            piece.Dispose();
            throw;
        }
        Piece(piece);
    }

    /// <summary>The rows it holds.</summary>
    public long Count => _count;

    /// <summary>
    /// Lets go of the first pieces, as many as may go with the last <paramref name="rows"/> rows still held; once a piece's
    /// rows too many are there, not a small piece at a time.
    /// </summary>
    public void KeepLast(long rows)
    {
        if (_count - rows < _pieceRows) return;
        int gone = 0;
        while (gone < _pieces.Count && _count - _pieces[gone].Length >= rows)
        {
            _count -= _pieces[gone].Length;
            _pieces[gone++].Dispose();
        }
        _pieces.RemoveRange(0, gone);
    }

    private void Add(int length) => Check(_count += length, MostRows);

    /// <exception cref="NotSupportedException">There are more rows than one batch holds.</exception>
    public static void Check(long rows, long most)
    {
        if (rows > most) throw new NotSupportedException($"A query that holds more than {most} rows at once (a sort, a join's build side, or rows read more than once): one of their columns would pass 2 GB.");
    }

    /// <summary>All of the rows, put together by up to <paramref name="threads"/> threads (the gatherer starts empty again).</summary>
    public RecordBatch Take(int threads)
    {
        (_count, Bytes) = (0, 0);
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
        (_count, Bytes) = (0, 0);
        if (_rows.Rows > 0 || _pieces.Count == 0) _pieces.Add(_rows.Take());
        List<RecordBatch> pieces = [.. _pieces];
        _pieces.Clear();
        return pieces;
    }

    /// <summary>The rows of <paramref name="pieces"/> in one: itself where it is alone, else copied, and the pieces stay the caller's.</summary>
    /// <exception cref="NotSupportedException">The items of a column of lists would pass <paramref name="itemBytes"/> (what a buffer holds) in the one batch.</exception>
    public static RecordBatch Together(List<RecordBatch> pieces, int threads, long itemBytes = BlockAppender.MostItemBytes)
    {
        if (pieces.Count == 1) return pieces[0];
        if (pieces[0].ColumnCount == 0) return new(pieces[0].Schema, [], pieces.Sum(static p => p.Length));
        for (int c = 0; c < pieces[0].ColumnCount; c++)
        {
            if (ArrowConcat.ItemsPast(itemBytes, pieces[0].Column(c).Data.DataType, [.. pieces.Select(p => p.Column(c).Data)]) is not var (items, width)) continue;
            throw new NotSupportedException($"A query that holds {items} items of lists at once, of {width} bytes each (in a sort, a join's build side, or rows read more than once): a column of them would pass 2 GB.");
        }
        return ArrowConcat.Concatenate(pieces, threads);
    }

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
internal sealed class PieceGatherer : ISelectingBlockSink, IDisposable
{
    private readonly int _pieceRows;
    private readonly Action<long> _made;
    private readonly BlockAppender _rows;
    private List<RecordBatch> _pieces = [];

    /// <param name="schema">Their columns.</param>
    /// <param name="pieceRows">The rows of a batch, about.</param>
    /// <param name="made">Told of the rows of each as it is made: there may be more of them than anyone takes.</param>
    /// <param name="itemBytes">The bytes the items of a column of lists take at most in a batch: one ends before its rows where they would pass that.</param>
    public PieceGatherer(Schema schema, int pieceRows, Action<long> made, long itemBytes = BlockAppender.MostItemBytes)
    {
        (_pieceRows, _made) = (pieceRows, made);
        _rows = new(schema, Full, itemBytes);

        void Full(RecordBatch piece)
        {
            _pieces.Add(piece);
            _made(piece.Length);
        }
    }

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
        if (_rows.Rows < _pieceRows) return;
        _made(_rows.Rows);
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

/// <summary>
/// Before a sink of rows that are a source's, some left out (<see cref="Stage.PassesKept"/>): the blocks of a morsel whose rows are
/// all kept are not copied but remembered, and a morsel kept whole is handed on by its caller as one piece of the source's batch,
/// which shares its memory (<see cref="End"/> says so). Once a row of it is left out, what was remembered is copied as it would have
/// been, block by block, and the rest goes on as it comes: a morsel is one piece or all copied, never cut where rows are left out
/// (pieces of a few thousand rows cost whoever reads them more than their copy). One thread's.
/// </summary>
/// <param name="sink">Takes the rows that are copied; not its own.</param>
/// <param name="columns">Where the sink's columns lie among those a block of the source is read by (<see cref="Pipeline.GivenAt"/>).</param>
/// <param name="options">The rows of a block (<see cref="EngineOptions.BlockRows"/>), and those a morsel has at least to be handed on as it is (<see cref="EngineOptions.PassRows"/>), or items in its lists.</param>
internal sealed class KeptMorsel(ISelectingBlockSink sink, int[] columns, EngineOptions options) : ISelectingBlockSink, IDisposable
{
    private readonly int _blockRows = options.BlockRows;
    private readonly BlockScratch _scratch = new();
    private SharedRows? _rows; // the batch at hand, while every row of the morsel so far was kept and it can be handed on
    private int _start, _end; // the morsel
    private int _block, _length; // the block at hand: its first row in the batch, and its rows
    private int _to; // the rows from _start on that were all kept
    private ulong[] _shared = []; // of each block remembered, whether its strings might have been shared (Workers.Shares)

    /// <summary>Takes the rows that are copied; not its own.</summary>
    public ISelectingBlockSink Sink => sink;

    /// <summary>The rows to come are those of <paramref name="morsel"/>, block after block (<see cref="Block"/>).</summary>
    public void Begin(in Morsel morsel)
    {
        // Few rows are worth no piece of their own: they go on as they come.
        _rows = morsel.Rows.Passed is null || morsel.Length < options.PassRows && Items(morsel) < options.PassItems ? null : morsel.Rows;
        (_start, _end) = (morsel.Start, morsel.Start + morsel.Length);
        _to = _start;
        int blocks = (morsel.Length + _blockRows - 1) / _blockRows;
        if (_rows is not null && _shared.Length * 64 < blocks) _shared = new ulong[(blocks + 63) / 64];
    }

    private long Items(in Morsel morsel)
    {
        long items = 0;
        foreach (int column in columns) items += morsel.Rows.Blocks.Items(column, morsel.Start, morsel.Length);
        return items;
    }

    /// <summary>The rows appended next are those kept of <paramref name="length"/> rows of the batch, from <paramref name="start"/> on.</summary>
    public void Block(int start, int length) => (_block, _length) = (start, length);

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        if (Whole(length, share)) return;
        sink.Append(columns, length, scratch, share);
    }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true)
    {
        if (kept == length && Whole(length, share)) return;
        if (_rows is not null) Copy(); // rows are left out: what was remembered comes before these
        sink.Append(columns, length, keep, kept, scratch, share);
    }

    /// <summary>
    /// Whether <paramref name="length"/> rows to append are remembered instead, and their columns not needed: as many as the block
    /// has, which follows those remembered: none was left out, and they are the batch's as they lie. Else what was remembered is
    /// copied first (a block without a row kept in between appended nothing), and the rows are to be appended.
    /// </summary>
    public bool Whole(int length, bool share)
    {
        if (_rows is null) return false;
        if (length != _length || _to != _block)
        {
            Copy();
            return false;
        }
        int block = (_block - _start) / _blockRows;
        if (share) _shared[block >> 6] |= 1UL << (block & 63);
        else _shared[block >> 6] &= ~(1UL << (block & 63));
        _to = _block + _length;
        return true;
    }

    // The blocks remembered, read again and appended each as it would have been.
    private void Copy()
    {
        IRowBlocks rows = _rows!.Blocks;
        _rows = null;
        for (int at = _start, block = 0; at < _to; at += _blockRows, block++)
        {
            int length = Math.Min(_blockRows, _to - at);
            _scratch.Reset();
            Span<ColumnBlock> blocks = _scratch.Rent<ColumnBlock>(columns.Length);
            rows.Blocks(columns, at, length, _scratch, blocks);
            sink.Append(blocks, length, _scratch, share: (_shared[block >> 6] >> (block & 63) & 1) != 0);
        }
        _scratch.Reset();
    }

    /// <summary>
    /// At the morsel's end: whether every row of it was kept, and none appended: the caller hands it on as a piece of the batch. Else
    /// all its rows kept are in the sink. (Not called for a morsel left before its end: <see cref="Begin"/> forgets what was remembered.)
    /// </summary>
    public bool End()
    {
        if (_rows is null) return false;
        if (_to == _end)
        {
            _rows = null;
            return true;
        }
        Copy();
        return false;
    }

    public void Dispose() => _scratch.Dispose();
}
