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
/// its own is not kept at all. Each row has its place among all with it, by which tied ones are told apart.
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

    public TopGathering(SortSink sort, int most)
    {
        (_sort, _most, _full) = (sort, most, Math.Max(Least, (long)Times * most));
        _columns = [.. sort.Kept, new(-1, Int64Type.Default), new(-2, Int64Type.Default)];
        _keys = [.. sort.KeysAt, _columns.Length - 2, _columns.Length - 1];
        _orders = [.. sort.Orders, default, default];
        _rows = new(_columns);
    }

    public int Rows => (int)_count;

    public void Begin(long number, IPartialGathering? after = null) => (_morsel, _row) = (number, 0);

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        Span<ColumnBlock> all = scratch.Rent<ColumnBlock>(_columns.Length);
        columns.CopyTo(all);
        long* morsel = scratch.RentPointer<long>(1), rows = scratch.RentPointer<long>(length);
        *morsel = _morsel;
        for (int i = 0; i < length; i++) rows[i] = _row + i;
        _row += length;
        all[^2] = ColumnBlock.Flat(StorageType.Int64, morsel, null, length);
        all[^2].Encoding = BlockEncoding.Constant;
        all[^1] = ColumnBlock.Flat(StorageType.Int64, rows, null, length);
        int kept = length;
        if (_bound is null) _rows.Append(all, length, scratch, share: false);
        else
        {
            Span<ulong> isTrue = scratch.RentMask(length), isFalse = scratch.RentMask(length);
            _bound.Outcomes(all.Slice(_keys[0], 1), length, scratch, isTrue, isFalse);
            kept = Masks.Count(isTrue);
            if (kept == 0) return;
            _rows.Append(all, length, isTrue, kept, scratch, share: false);
        }
        _count += kept;
        if (_count > _full) Cut();
    }

    // The first rows alone.
    private void Cut()
    {
        using RecordBatch batch = _rows.Take(threads: 1);
        int rows = Math.Min(_most, batch.Length);
        using NativeArray<int> order = new(Math.Max(1, rows));
        RowSort.Order([.. _keys.Select(batch.Column)], _orders, batch.Length, order.AsSpan(0, rows), threads: 1);
        IArrowArray[] first = new IArrowArray[batch.ColumnCount];
        try
        {
            // Long strings are copied: a few rows do not hold those dropped.
            for (int c = 0; c < first.Length; c++) first[c] = ArrowTake.Take(batch.Column(c), order.AsSpan(0, rows), shareViewData: false);
            if (rows == _most) _bound = Bound(first[_keys[0]], rows - 1, _orders[0]);
        }
        catch
        {
            foreach (IArrowArray? column in first) column?.Dispose();
            throw;
        }
        _rows.Append(new RecordBatch(_rows.Schema, first, rows));
        _count = rows;
    }

    /// <summary>The rows whose value is not behind that of <paramref name="row"/>; null where every row may be before it, or that is not told by a comparison.</summary>
    private static FilterProgram? Bound(IArrowArray key, int row, SortKey order)
    {
        IArrowType type = key.Data.DataType;
        FilterNode isNull = new FilterNode.IsNull(0);
        FilterNode? node = null;
        if (type is NullType) return null;
        if (key.IsNull(row)) node = order.NullsFirst ? isNull : null; // nulls last: anything is before it
        else if (Value(key, row) is { } value)
        {
            node = new FilterNode.Compare(0, order.Descending ? CompareOp.GtEq : CompareOp.LtEq, value);
            if (order.NullsFirst) node = new FilterNode.Or([isNull, node]);
        }
        return node is null ? null : FilterProgram.Create([new FilterColumn(["key"], type)], node);
    }

    private static StoredScalar? Value(IArrowArray key, int row) => key switch
    {
        BooleanArray => null, // two values: no bound worth looking at
        BinaryViewArray or BinaryArray => StoredScalar.Bytes(ArrowBytes.Of(key, row).ToArray()),
        HalfFloatArray a => StoredScalar.Float((double)a.Values[row]),
        FloatArray a => StoredScalar.Float(a.Values[row]),
        DoubleArray a => StoredScalar.Float(a.Values[row]),
        Int8Array a => StoredScalar.Integer(a.Values[row]),
        Int16Array a => StoredScalar.Integer(a.Values[row]),
        Int32Array a => StoredScalar.Integer(a.Values[row]),
        Int64Array a => StoredScalar.Integer(a.Values[row]),
        UInt8Array a => StoredScalar.Integer(a.Values[row]),
        UInt16Array a => StoredScalar.Integer(a.Values[row]),
        UInt32Array a => StoredScalar.Integer(a.Values[row]),
        UInt64Array a => StoredScalar.Integer(a.Values[row]),
        Date32Array a => StoredScalar.Integer(a.Values[row]),
        Date64Array a => StoredScalar.Integer(a.Values[row]),
        TimestampArray a => StoredScalar.Integer(a.Values[row]),
        _ when key.Data.DataType is Decimal128Type => StoredScalar.Integer(System.Runtime.InteropServices.MemoryMarshal.Cast<byte, Int128>(key.Data.Buffers[1].Span)[key.Data.Offset + row]),
        _ => null,
    };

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
        IRowBlocks rows = _sort.Sorted(_rows.Take(threads), _keys, _orders, threads);
        Dispose();
        return rows;
    }

    public void Dispose() => _rows.Dispose();
}
