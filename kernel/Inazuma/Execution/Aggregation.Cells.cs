using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Inazuma.Execution;

// Aggregates of the rows of one value each (`SUM(x) FILTER (WHERE m = 1), SUM(x) FILTER (WHERE m = 2), ...`: a PIVOT): a state for each group
// and value, of which a row finds its one, instead of a column and a state for each value that every row is tested for.

/// <summary>The rows an aggregate is of: those with the number <paramref name="Place"/> in <paramref name="Register"/>, which numbers the values asked for from 0 (<see cref="PlaceStep"/>) and has their count <paramref name="Places"/> for a row of none.</summary>
internal readonly record struct Cell(int Register, int Place, int Places);

/// <summary>The aggregates of one numbering, as those of the cells: the columns' inputs, a cell's aggregates each once.</summary>
/// <param name="Input">Where the numbers lie among the sink's inputs.</param>
/// <param name="Places">How many values there are.</param>
/// <param name="Sink">The aggregates of a cell, over the same inputs, without a key.</param>
internal sealed record CellSet(int Input, int Places, AggregateSink Sink)
{
    /// <summary>The cells of a group: one for each value, and one for all other rows, which nobody reads. (Leaving those out would be a test for each row, and a copy of all it reads.)</summary>
    public int Width => Places + 1;
}

/// <summary>The sets of a sink's aggregates that are of cells, and for each aggregate which set it is of and which aggregate of a cell (-1: none).</summary>
internal sealed record SinkCells(CellSet[] Sets, (int Set, int Aggregate)[] Of);

internal sealed unsafe partial class AggregateTable
{
    /// <summary>The cells that count as one group where a table's size is judged: a group has a key, its hash and a slot beside its states. (With 2 and with 8 the times were the same.)</summary>
    private const int CellsOfARow = 8;

    /// <summary>
    /// The cells of each set: tables without keys, whose "group" <c>g * width + place</c> is a cell of group g. Settled they lie place after
    /// place (<c>place * groups + g</c>), so that a column is a stretch of them; the cells of no value are gone then.
    /// </summary>
    private readonly AggregateTable[] _cells;

    private bool _cellsSettled;

    private AggregateTable CellsOf(int set) => new(_sink.Cells.Sets[set].Sink, null, isCells: true);

    private void AddCells(ReadOnlySpan<ColumnBlock> columns, int length, int* groups, int only, int known, Int128* places, BlockScratch scratch)
    {
        for (int s = 0; s < _cells.Length; s++)
        {
            CellSet set = _sink.Cells.Sets[s];
            int width = set.Width, first = only * width;
            int* place = (int*)BlockKernels.Flatten(columns[set.Input], StorageType.Int32, scratch).Values, cell = scratch.RentPointer<int>(length);
            if (groups == null) for (int row = 0; row < length; row++) cell[row] = first + place[row];
            else for (int row = 0; row < length; row++) cell[row] = groups[row] * width + place[row];
            AggregateTable cells = _cells[s];
            (cells._row, cells._late, cells._newest) = (_row, _late, _newest);
            ulong* listed = null;
            if (cells._distincts.Count + cells._collected.Count > 0)
            {
                // What keeps values keeps none of the rows nobody asks for.
                int words = Masks.Words(length), none = set.Places;
                listed = scratch.RentPointer<ulong>(words);
                new Span<ulong>(listed, words).Clear();
                for (int row = 0; row < length; row++) listed[row >> 6] |= (place[row] != none ? 1UL : 0) << (row & 63);
            }
            cells.Add(columns, length, cell, 0, known * width, places, scratch, listed);
        }
    }

    // The values of some rows, null on the others.
    private static ColumnBlock Among(in ColumnBlock block, ulong* rows, BlockScratch scratch)
    {
        if (block.Storage == StorageType.Null) return block;
        ColumnBlock flat = BlockKernels.Flatten(block, block.Storage, scratch);
        Span<ulong> valid = scratch.RentMask(block.Length);
        if (flat.LoadValid(valid)) Masks.Fill(valid, block.Length, true);
        Masks.And(valid, new(rows, valid.Length));
        fixed (ulong* bits = valid) flat.Valid = bits; // scratch: native memory, whose address holds
        return flat;
    }

    private void MergeCells(AggregateTable other, int first, ReadOnlySpan<int> groups)
    {
        for (int s = 0; s < _cells.Length; s++)
        {
            if (other._cellsSettled) throw new InvalidOperationException("The cells of a table that is settled are merged with no others.");
            int width = _sink.Cells.Sets[s].Width;
            using NativeArray<int> map = Spread(groups, width);
            _cells[s].MergeStates(other._cells[s], first * width, map.AsSpan(0, groups.Length * width));
        }
    }

    /// <summary>The cells group after group, the groups in the order they are about to get.</summary>
    private void ReorderCells(ReadOnlySpan<int> order)
    {
        for (int s = 0; s < _cells.Length; s++)
        {
            int width = _sink.Cells.Sets[s].Width;
            using NativeArray<int> map = Spread(order, width);
            _cells[s].PutInOrder(map.AsSpan(0, order.Length * width));
        }
    }

    // The cells of groups, those of a group side by side.
    private static NativeArray<int> Spread(ReadOnlySpan<int> groups, int width)
    {
        NativeArray<int> cells = new(Math.Max(1, groups.Length * width));
        int* to = cells.Pointer;
        foreach (int group in groups)
        {
            for (int place = 0; place < width; place++) *to++ = group * width + place;
        }
        return cells;
    }

    /// <summary>The cells place after place, the groups in the order they are about to get (empty: as they are).</summary>
    private void SettleCells(ReadOnlySpan<int> order, int threads)
    {
        for (int s = 0; s < _cells.Length; s++)
        {
            int width = _sink.Cells.Sets[s].Width, asked = _count * (width - 1);
            using NativeArray<int> map = new(Math.Max(1, asked));
            int* to = map.Pointer;
            for (int place = 0; place < width - 1; place++)
            {
                if (order.IsEmpty) for (int g = 0; g < _count; g++) *to++ = g * width + place;
                else foreach (int group in order) *to++ = group * width + place;
            }
            _cells[s].SettleStates(map.AsSpan(0, asked), true, threads);
        }
        _cellsSettled = true;
    }

    /// <summary>The groups of a common size that take as much memory as the cells.</summary>
    private int CellRows
    {
        get
        {
            long cells = 0;
            foreach (CellSet set in _sink.Cells.Sets) cells += (long)_count * set.Width;
            return (int)Math.Min(int.MaxValue, cells / CellsOfARow);
        }
    }
}
