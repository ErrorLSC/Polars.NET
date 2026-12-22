using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Joining;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The rows of a join's build side, kept in order, and the table that finds them by <paramref name="keys"/>. Later stages
/// probe it: at the end of a pipeline (<see cref="JoinProbe"/>), or in a step that keeps rows (<see cref="JoinStep"/>). The
/// keys are compared as <paramref name="types"/>, both sides' (a key of nulls alone may have no type of its own).
/// </summary>
internal sealed class JoinSink(KeptColumn[] columns, KeptColumn[] keys, IArrowType[] types, bool nullsEqual, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) == true).Concat(keys).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= [.. _inputs.Select(static c => c.Register)];

    public override StageSink Pruned(IReadOnlySet<int> read) => new JoinSink(columns, keys, types, nullsEqual, read);

    public override IGathering Start() => new Gathering(this);

    public override bool Merges => false;

    private int[] Places(KeptColumn[] of) => [.. of.Select(c => Inputs.IndexOf(c.Register))];

    private sealed class Gathering(JoinSink sink) : IGathering, IOrderedSink
    {
        private readonly RowGatherer _rows = new(sink._inputs);

        public Schema Schema => _rows.Schema;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => _rows.Append(columns, length, scratch, share);

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true) =>
            _rows.Append(columns, length, keep, kept, scratch, share);

        public void Append(RecordBatch piece) => _rows.Append(piece);

        public IRowBlocks Finish(int threads)
        {
            JoinRows rows = new(_rows.Take(threads), sink.Places(sink.Columns), sink.Places(sink.Keys), new(sink.Types, sink.NullsEqual), threads);
            Dispose();
            return rows;
        }

        public void Dispose() => _rows.Dispose();
    }

    private KeptColumn[] Columns => columns;

    private KeptColumn[] Keys => keys;

    private IArrowType[] Types => types;

    private bool NullsEqual => nullsEqual;
}

/// <summary>The rows of a join's build side with their table.</summary>
internal sealed unsafe class JoinRows : IRowBlocks
{
    private readonly KeptRows _rows;
    private readonly BlockScratch _lasting = new();
    private readonly ColumnBlock[] _columns; // each whole; one that is not read: as nulls
    private readonly ColumnBlock[] _copied; // the same, their long strings held by no one: who takes them copies them

    /// <param name="batch">The rows, this one's from now on.</param>
    /// <param name="at">Where each column lies in the batch; -1: it is not read.</param>
    /// <param name="keysAt">Where each key does.</param>
    /// <param name="keys">How the keys are compared.</param>
    /// <param name="threads">The threads that build the table.</param>
    public JoinRows(RecordBatch batch, int[] at, int[] keysAt, JoinKeys keys, int threads)
    {
        _rows = new(batch, [.. Enumerable.Range(0, batch.ColumnCount)]);
        try
        {
            ColumnBlock[] all = [.. Enumerable.Range(0, batch.ColumnCount).Select(c => _rows.Block(c, 0, batch.Length, _lasting))];
            _columns = [.. at.Select(c => c < 0 ? ColumnBlock.Nulls(batch.Length) : all[c])];
            _copied = [.. _columns.Select(Unheld)];
            Table = new(keys, [.. keysAt.Select(c => all[c])], batch.Length, threads);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public JoinTable? Table { get; private set; }

    public int Rows => _rows.Rows;

    private ColumnBlock Unheld(ColumnBlock block)
    {
        if (block.BufferCount == 0) return block;
        var buffers = new Span<BytesBuffer>(_lasting.RentPointer<BytesBuffer>(block.BufferCount), block.BufferCount);
        for (int b = 0; b < buffers.Length; b++) buffers[b] = new(block.Buffers[b].Pointer, block.Buffers[b].Length);
        fixed (BytesBuffer* unheld = buffers) block.Buffers = unheld; // scratch: native memory, whose address holds
        return block;
    }

    /// <summary>All rows of a column; <paramref name="share"/>: what is made of them may hold this side's memory rather than copy long strings.</summary>
    public ColumnBlock Column(int column, bool share) => share ? _columns[column] : _copied[column];

    ColumnBlock IRowBlocks.Block(int column, int start, int length, BlockScratch scratch) => throw new InvalidOperationException("A join's build side is read by row.");

    public void Dispose()
    {
        Table?.Dispose();
        Table = null;
        _lasting.Dispose();
        _rows.Dispose();
    }
}

/// <summary>
/// Where a pipeline ends in an inner or left join: each of its rows goes on with the build side's rows of its key, one after
/// another in their order. The next pipeline's columns are this one's output, then the build side's.
/// </summary>
/// <param name="Table">The stage that built the table.</param>
/// <param name="Keys">The registers of the keys.</param>
/// <param name="KeepsUnmatched">Whether a row without a match goes on once, with nulls (a left join); else it is left out.</param>
/// <param name="Built">The columns of the build side that go on.</param>
/// <param name="Number">Its place among the joins of its pipeline.</param>
internal sealed record JoinProbe(int Table, int[] Keys, bool KeepsUnmatched, int[] Built, int Number);

/// <summary>Keeps the rows that have a match in a join's build side, or those that have none (a semi or an anti join).</summary>
internal sealed unsafe class JoinStep(int[] keys, bool anti, int number) : SelectingStep
{
    /// <summary>The stage that built the table: set once the stages are known.</summary>
    public int Table { get; set; } = -1;

    /// <summary>Whether a row needs a match to be kept.</summary>
    public bool NeedsMatch => !anti;

    public override IEnumerable<int> Reads => keys;

    public override void Run(Worker worker)
    {
        int length = worker.Length;
        int* counts = worker.Find(Table, keys, number, out _);
        Span<ulong> keep = worker.Scratch.RentMask(length);
        JoinMasks.Matched(counts, length, keep);
        if (anti) Masks.Not(keep, length);
        worker.Keep(keep, this);
    }
}

internal static unsafe class JoinMasks
{
    /// <summary>The rows whose count is not zero, as a mask; how many they are.</summary>
    public static int Matched(int* counts, int length, Span<ulong> mask)
    {
        int matched = 0;
        for (int start = 0; start < length; start += 64)
        {
            ulong word = 0;
            for (int i = 0, rows = Math.Min(64, length - start); i < rows; i++) word |= (ulong)JoinKeys.One(counts[start + i] != 0) << i;
            mask[start >> 6] = word;
            matched += System.Numerics.BitOperations.PopCount(word);
        }
        return matched;
    }
}
