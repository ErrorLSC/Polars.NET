using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The first rows of a <see cref="SortSink"/> that asks for few, of those one thread sees: rows are kept until there are several times
/// as many as asked for, then all but the first are dropped. The last one left is a bound: a row whose first key is behind
/// its own is not kept at all. Where that key is a number the threads share what they know (<see cref="FirstImages"/>): the bound
/// is that of the rows all of them saw. Each row has its place among all with it, by which tied ones are told apart.
/// By one key alone a thread that has as many rows as asked for needs no other that ties with the last of them: its rows come in their order, so that one is behind.
/// Of a sort that asks for the last rows they are the first by every key turned round, the places too.
/// </summary>
internal sealed unsafe class TopGathering : IPartialGathering
{
    /// <summary>How many times the rows asked for are kept before they are cut, and at least how many.</summary>
    private const int Times = 4, Least = 4096;

    private readonly SortSink _sort;
    private readonly int _most;
    private readonly int[] _keys; // where each lies among the columns
    private readonly SortKey[] _orders;
    private readonly KeptColumn[] _columns; // the sort's, then the number of each row's morsel and its own in there
    private readonly RowGatherer _rows;
    private readonly long _full;
    private long _count, _morsel, _row;
    private FilterProgram? _bound; // of the first key: what may still be among the first rows
    private ulong _boundImage = ulong.MaxValue; // what it was made of, where the threads share theirs
    private readonly FilterProgram.State _tested = new(); // what the bound `_testedBy` says of a dictionary's entries, for the blocks that share it
    private FilterProgram? _testedBy;
    private readonly FirstImages? _first; // theirs
    private ulong? _last; // of this thread's rows the last one asked for, where a row that ties with it is behind it
    private readonly NativeArray<ulong> _images = new(); // of rows kept, not told to the others yet
    private int _untold;

    public TopGathering(SortSink sort, int most)
    {
        (_sort, _most, _full) = (sort, most, Math.Max(Least, (long)Times * most));
        _columns = [.. sort.Kept, new(-1, Int64Type.Default), new(-2, Int64Type.Default)];
        _keys = [.. sort.KeysAt, _columns.Length - 2, _columns.Length - 1];
        _orders = [.. sort.Orders, default, default];
        if (sort.OfEnd) _orders = [.. _orders.Select(static o => new SortKey(!o.Descending, !o.NullsFirst))];
        _rows = new(_columns);
        _first = sort.First;
    }

    public int Rows => (int)_count;

    public void Begin(long number, IPartialGathering? after = null) => (_morsel, _row) = (number, 0);

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        Span<ColumnBlock> all = scratch.Rent<ColumnBlock>(_columns.Length);
        columns.CopyTo(all);
        long* morsel = scratch.RentPointer<long>(1);
        *morsel = _morsel;
        all[^2] = ColumnBlock.Flat(StorageType.Int64, morsel, null, length);
        all[^2].Encoding = BlockEncoding.Constant;
        long start = _row;
        _row += length;
        int kept = length;
        Span<ulong> isTrue = default;
        if (_first is not null && _first.Bound is var least && least != _boundImage && !(_last <= least)) (_boundImage, _bound) = (least, Bound(least));
        if (_bound is not null)
        {
            isTrue = scratch.RentMask(length);
            if (_bound != _testedBy)
            {
                _tested.Dispose(); // (emptied, to be used on)
                _testedBy = _bound;
            }
            _bound.Outcomes(all.Slice(_keys[0], 1), length, scratch, isTrue, scratch.RentMask(length), _tested);
            kept = Masks.Count(isTrue);
            if (kept == 0) return;
        }
        // The number of each row in its morsel, of a block some row of which is kept: every value is written.
        long* rows = scratch.RentPointer<long>(length);
        for (int i = 0; i < length; i++) rows[i] = start + i;
        all[^1] = ColumnBlock.Flat(StorageType.Int64, rows, null, length);
        if (_bound is null) _rows.Append(all, length, scratch, share: false);
        else
        {
            _rows.Append(all, length, isTrue, kept, scratch, share: false);
            if (_first is not null) all[_keys[0]] = BlockKernels.Compact(all[_keys[0]], isTrue, kept, scratch);
        }
        if (_first is not null) Tell(_first, all[_keys[0]], scratch);
        _count += kept;
        if (_count > _full) Cut();
    }

    // The first keys of rows just kept, for the bound of all.
    private void Tell(FirstImages first, in ColumnBlock key, BlockScratch scratch)
    {
        _images.Grow(_untold + key.Length, _untold);
        OrderedPrefix.Write(BlockKernels.Flatten(key, key.Storage, scratch), _orders[0], _images.AsSpan(_untold, key.Length));
        _untold += key.Length;
        if (_untold < first.Worth) return;
        first.Add(_images.AsSpan(0, _untold));
        _untold = 0;
    }

    // The rows whose first key is not above a number of theirs.
    private FilterProgram Bound(ulong image)
    {
        IArrowType type = _columns[_keys[0]].Type;
        return Bound(type, OrderedPrefix.Value(image, StorageTypes.Of(type), _orders[0].Descending), _orders[0], alone: false);
    }

    // (With alone, not one equal to it.)
    private static FilterProgram Bound(IArrowType type, StoredScalar value, SortKey order, bool alone)
    {
        FilterNode node = new FilterNode.Compare(0, (order.Descending, alone) switch { (true, true) => CompareOp.Gt, (true, false) => CompareOp.GtEq, (false, true) => CompareOp.Lt, _ => CompareOp.LtEq }, value);
        if (order.NullsFirst) node = new FilterNode.Or([new FilterNode.IsNull(0), node]);
        return FilterProgram.Create([new FilterColumn(["key"], type)], node);
    }

    // The first rows alone.
    private void Cut()
    {
        using RecordBatch batch = _rows.Take(threads: 1);
        int rows = Math.Min(_most, batch.Length);
        using NativeArray<int> order = new(Math.Max(1, rows));
        using (SortColumns columns = new(_keys.Select(batch.Column), threads: 1)) RowSort.Order(columns.Columns, _orders, batch.Length, order.AsSpan(0, rows), threads: 1);
        IArrowArray[] first = new IArrowArray[batch.ColumnCount];
        try
        {
            // Long strings are copied: a few rows do not hold those dropped.
            for (int c = 0; c < first.Length; c++) first[c] = ArrowTake.Take(batch.Column(c), order.AsSpan(0, rows), shareViewData: false);
            if (rows == _most) Bind(first[_keys[0]], rows - 1);
        }
        catch
        {
            foreach (IArrowArray? column in first) column?.Dispose();
            throw;
        }
        _rows.Append(new RecordBatch(_rows.Schema, first, rows));
        _count = rows;
    }

    // What the last of the rows asked for tells of those to come.
    private void Bind(IArrowArray key, int row)
    {
        bool alone = _keys.Length == 3 && !_sort.OfEnd;
        if (_first is null)
        {
            _bound = Bound(key, row, _orders[0], alone);
            return;
        }
        IArrowType type = _columns[_keys[0]].Type;
        StorageType storage = StorageTypes.Of(type);
        if (!alone || key.IsNull(row) || !OrderedPrefix.HasValue(storage)) return; // (a number of 128 bits may be another than its image says)
        using BlockScratch scratch = new();
        using ArrowBlocks last = new();
        last.Open([key]);
        Span<ulong> image = stackalloc ulong[1];
        OrderedPrefix.Write(BlockKernels.Flatten(last.Block(0, row, 1, scratch), storage, scratch), _orders[0], image);
        if (image[0] <= _first.Bound) (_last, _bound) = (image[0], Bound(type, OrderedPrefix.Value(image[0], storage, _orders[0].Descending), _orders[0], alone));
    }

    /// <summary>The rows whose string is not behind that of <paramref name="row"/>; null where every row may be before it, or for values not worth a bound (two booleans).</summary>
    private static FilterProgram? Bound(IArrowArray key, int row, SortKey order, bool alone)
    {
        if (key is not (BinaryViewArray or BinaryArray)) return null;
        if (!key.IsNull(row)) return Bound(key.Data.DataType, StoredScalar.Bytes(ArrowBytes.Of(key, row).ToArray()), order, alone);
        // Nulls last: anything is before it.
        return order.NullsFirst ? FilterProgram.Create([new FilterColumn(["key"], key.Data.DataType)], new FilterNode.IsNull(0)) : null;
    }

    public void Merge(IPartialGathering other)
    {
        TopGathering from = (TopGathering)other;
        if (from._count == 0) return;
        _rows.Append(from._rows.Take(threads: 1));
        _count += from._count;
        from._count = 0;
        if (_count > _full) Cut();
    }

    public IRowBlocks Finish(int threads, StopFlag stop)
    {
        SortKey[] orders = _orders;
        if (_sort.OfEnd)
        {
            // The rows are chosen by the order turned round, then given in the sort's own.
            if (_count > _most) Cut();
            orders = [.. _sort.Orders, default, default];
        }
        IRowBlocks rows = _sort.Sorted(_rows.TakePieces(), _keys, orders, threads);
        Dispose();
        return rows;
    }

    public void Dispose()
    {
        _rows.Dispose();
        _tested.Dispose();
        _images.Dispose();
    }
}
