using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Joining;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// A batch of rows that come sorted by keys (a side of a join that merges, the input of a grouping done as the rows come) while its
/// rows are read: the last one to let go of it frees it. Read by any number of threads at once.
/// </summary>
internal sealed class HeldBatch
{
    private readonly RecordBatch _batch;
    private readonly ByteBudget? _budget;
    private readonly BlockScratch? _lasting;
    private readonly ColumnBlock[]? _columns; // each whole
    private readonly ColumnBlock[]? _copied; // the same, their long strings held by no one: who takes them copies them
    private int _holders = 1;

    /// <param name="batch">The batch, this one's from now on.</param>
    /// <param name="keys">Where the keys lie in it.</param>
    /// <param name="budget">Counts the bytes of its rows while it is held; null: no one does.</param>
    /// <param name="wholeColumns">Whether <see cref="Column"/> is asked.</param>
    /// <param name="lead">How many of the first keys <see cref="Lead"/> is of.</param>
    public HeldBatch(RecordBatch batch, int[] keys, ByteBudget? budget, bool wholeColumns, int lead = 0)
    {
        _batch = batch;
        try
        {
            Blocks.Open(batch, views: true);
            if (wholeColumns)
            {
                BlockScratch lasting = _lasting = new();
                _columns = [.. Enumerable.Range(0, batch.ColumnCount).Select(c => Blocks.Block(c, 0, batch.Length, lasting))];
                _copied = [.. _columns.Select(c => JoinRows.Unheld(c, lasting))];
            }
            Keys = new([.. keys.Select(batch.Column)], pins: Blocks.Pins); // after the blocks are open: opening lets go of what was held in place
            if (lead > 0) Lead = new([.. keys.Take(lead).Select(batch.Column)], pins: Blocks.Pins);
            if (budget is null) return;
            Bytes = ArrowSizes.AboutBytes(batch);
            (_budget = budget).Take(Bytes);
        }
        catch
        {
            Free();
            throw;
        }
    }

    /// <summary>The next batch of <paramref name="stream"/> that has rows, looked at by <paramref name="check"/> first (it throws where something is wrong; null: nothing is looked at); null at the end.</summary>
    public static async ValueTask<HeldBatch?> NextAsync(IBatchStream stream, int[] keys, ByteBudget? budget, bool wholeColumns, Action<RecordBatch>? check, bool async, CancellationToken cancellationToken, int lead = 0)
    {
        while (await stream.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
        {
            if (batch.Length == 0)
            {
                batch.Dispose();
                continue;
            }
            try
            {
                check?.Invoke(batch);
            }
            catch
            {
                batch.Dispose();
                throw;
            }
            return new(batch, keys, budget, wholeColumns, lead); // its own from here, also where that fails
        }
        return null;
    }

    /// <summary>The bytes of its rows, about, where they are counted.</summary>
    public long Bytes { get; }

    /// <summary>The rows themselves, this one's as long as it is held.</summary>
    public RecordBatch Batch => _batch;

    public ArrowBlocks Blocks { get; } = new();

    /// <summary>Compared by several threads at once (<see cref="MergeKeys.Compare"/>, <see cref="MergeKeys.Ties"/>, the runs' ends): nothing that writes to them.</summary>
    public MergeKeys Keys { get; }

    /// <summary>The first of them alone, where some are asked for apart.</summary>
    public MergeKeys? Lead { get; }

    public int Rows => _batch.Length;

    /// <summary>All rows of a column; <paramref name="share"/>: what is made of them may hold the batch rather than copy long strings.</summary>
    public ColumnBlock Column(int column, bool share) => share ? _columns![column] : _copied![column];

    public void Hold() => Interlocked.Increment(ref _holders);

    public void Release()
    {
        if (Interlocked.Decrement(ref _holders) == 0) Free();
    }

    /// <summary>Lets go of one that is held, if any, and forgets it.</summary>
    public static void Release(ref HeldBatch? held)
    {
        held?.Release();
        held = null;
    }

    private void Free()
    {
        _budget?.Give(Bytes);
        _lasting?.Dispose();
        Blocks.Dispose();
        _batch.Dispose();
    }
}
