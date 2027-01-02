using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// Rows of an <see cref="AggregateSink"/> that are not grouped yet, only put in order of partitions: where grouping them would make
/// hardly fewer, a table of each thread's own is work done twice. The table a partition ends in takes them.
/// </summary>
internal sealed unsafe class PartitionedRows : IPartialGathering, IPartitionedPiece
{
    /// <summary>The rows it takes, for each group a table would (<see cref="EngineOptions.RowsApart"/>).</summary>
    public const int RowsPerGroup = 4;

    /// <summary>How many of these come after one another before a table looks again whether the rows have become ones to group.</summary>
    private const int MostInARow = 15;

    private readonly AggregateSink _sink;
    private readonly RowGatherer _rows;
    private readonly int[] _starts = new int[KeyGroups.Partitions + 1];
    /// <summary>
    /// Takes the rows of partitions that have far more than others, as they are partitioned: of keys that very many rows have, which are worth grouping though most are not. Null: none is looked for.
    /// </summary>
    public AggregateTable? Hot { get; set; }

    /// <summary>The part of the rows a partition has at least for that: sixteen times as many as if all had as many.</summary>
    private const int HotShare = KeyGroups.Partitions / 16;

    private readonly int _before; // how many came before it
    private readonly List<(int Row, Int128 Place)> _runs = []; // where the places of the rows do not follow from the one before: from which row on, and its place
    private readonly NativeArray<int> _order = new(); // of the rows by partition, where their places are asked for
    private TakenRows? _sorted;
    private int _count;
    private long _bytes; // of long strings

    public PartitionedRows(AggregateSink sink, int before = 0)
    {
        (_sink, _before) = (sink, before);
        _rows = new(ColumnsOf(sink));
    }

    /// <summary>What is kept of a row: the sink's inputs.</summary>
    private static KeptColumn[] ColumnsOf(AggregateSink sink)
    {
        return [.. sink.Inputs.Select(r => new KeptColumn(r, TypeOf(r)))];

        // (What is neither a key, a value, the number of one (Cell) nor a column of a step over a list's rows is a condition.)
        IArrowType TypeOf(int register) => ValueTypes.AsViews(sink.Keys.Where(k => k.Register == register).Select(static k => k.Type).FirstOrDefault()
            ?? sink.Aggregates.FirstOrDefault(a => a.Input == register)?.InputType
            ?? (sink.Aggregates.Any(a => a.Cell?.Register == register) ? Int32Type.Default : null)
            ?? sink.Aggregates.SelectMany(static a => a.Steps).SelectMany(static s => s.Columns).Where(k => k.Register == register).Select(static k => k.Type).FirstOrDefault() ?? BooleanType.Default);
    }

    public int Rows => _count / RowsPerGroup;

    /// <summary>Known once it is partitioned.</summary>
    public long Held => Math.Max(Rows, _bytes / IPartialGathering.BytesOfARow);

    public bool Partitions => true;

    /// <summary>The place of the row that comes next.</summary>
    public Int128 NextPlace => _next ?? (_runs is [.., var (row, place)] ? place + (_count - row) : 0);

    private Int128? _next; // the same once rows are gone

    public void Begin(long number, IPartialGathering? after = null) => _runs.Add((_count, AggregateTable.PlaceOf(number, after)));

    public IPartialGathering Next() => _before + 1 < MostInARow ? new PartitionedRows(_sink, _before + 1) : new AggregateTable(_sink);

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        _rows.Append(columns, length, scratch, share);
        _count += length;
    }

    public void Partition()
    {
        using NativeArray<int> order = new(Math.Max(1, _count));
        Span<int> rows = order.AsSpan(0, _count);
        using RecordBatch batch = _rows.Take(threads: 1);
        if (_count > 0)
        {
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            using KeyGroups hashing = new(_sink.Keys.Length) { Lead = _sink.Lead, Packing = _sink.Packing };
            blocks.Open(batch, views: true);
            hashing.Partition([.. _sink.Keys.Select(k => blocks.Block(_sink.Inputs.IndexOf(k.Register), 0, _count, scratch))], [.. _sink.Keys.Select(static k => k.Type)], rows, _starts, scratch);
        }
        int[] all = [.. Enumerable.Range(0, batch.ColumnCount)];
        if (_sink.ReadsOrder)
        {
            _order.Reserve(Math.Max(1, _count));
            rows.CopyTo(_order.Span);
        }
        Bytes = ArrowSizes.AboutBytes(batch);
        if (Hot is not null && _count > 0) rows = Without(batch, rows, Hot);
        _sorted = new(batch, rows, all, all);
        using (BlockScratch reading = new())
        {
            foreach (int c in all) _bytes += _count == 0 ? 0 : BlockKernels.LongBytes(_sorted.Block(c, 0, _count, reading));
        }
    }

    // Gives the rows of large partitions to a table: those left, by partition.
    private Span<int> Without(RecordBatch batch, Span<int> rows, AggregateTable hot)
    {
        int all = _count, kept = 0;
        using ArrowBlocks blocks = new();
        using BlockScratch scratch = new(), lasting = new();
        blocks.Open(batch, views: true);
        ColumnBlock[] whole = [.. Enumerable.Range(0, _sink.Inputs.Length).Select(c => blocks.Block(c, 0, all, lasting))];
        for (int p = 0; p < KeyGroups.Partitions; p++)
        {
            var (from, end) = (_starts[p], _starts[p + 1]);
            _starts[p] = kept;
            if (end - from < Math.Max(HotShare, all / HotShare))
            {
                rows[from..end].CopyTo(rows[kept..]);
                kept += end - from;
                continue;
            }
            for (int start = from; start < end; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, end - start);
                Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(_sink.Inputs.Length);
                fixed (int* some = rows.Slice(start, length)) // native memory
                {
                    for (int c = 0; c < columns.Length; c++) columns[c] = BlockKernels.Take(whole[c], some, length, nullRows: false, scratch);
                }
                hot.Append(columns, length, _sink.ReadsOrder ? Places(start, length, scratch) : null, scratch);
            }
        }
        _starts[^1] = kept;
        if (kept == all) return rows;
        Bytes = Bytes * kept / all;
        _next = NextPlace;
        _count = kept;
        rows = rows[..kept];
        if (_sink.ReadsOrder) rows.CopyTo(_order.Span);
        return rows;
    }

    /// <summary>The rows of the partitions from <paramref name="low"/> to before <paramref name="high"/> into their table; from any thread.</summary>
    public void AppendTo(AggregateTable table, int low, int high)
    {
        using BlockScratch scratch = new();
        for (int start = _starts[low]; start < _starts[high]; start += Step)
        {
            scratch.Reset();
            int length = Math.Min(Step, _starts[high] - start);
            Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(_sink.Inputs.Length);
            for (int c = 0; c < columns.Length; c++) columns[c] = _sorted!.Block(c, start, length, scratch);
            table.Append(columns, length, _sink.ReadsOrder ? Places(start, length, scratch) : null, scratch);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Rows on their way to a file and back (<see cref="PartitionedRuns"/>)

    public ReadOnlySpan<int> Starts => _starts;

    /// <summary>The bytes of the rows, about, once it is partitioned.</summary>
    public long Bytes { get; private set; }

    /// <summary>The columns rows are written in: the sink's inputs, and their places as two numbers where those are asked for.</summary>
    public static Schema WrittenSchema(AggregateSink sink) => KeptColumns.SchemaOf([.. ColumnsOf(sink), .. sink.ReadsOrder ? (KeptColumn[])[new(-1, Int64Type.Default), new(-1, Int64Type.Default)] : []]);

    public void Blocks(int start, int length, BlockScratch scratch, Span<ColumnBlock> columns)
    {
        int inputs = _sink.Inputs.Length;
        for (int c = 0; c < inputs; c++) columns[c] = _sorted!.Block(c, start, length, scratch);
        if (!_sink.ReadsOrder) return;
        Int128* places = Places(start, length, scratch);
        long* runs = scratch.RentPointer<long>(length), rows = scratch.RentPointer<long>(length);
        for (int i = 0; i < length; i++) (runs[i], rows[i]) = ((long)(places[i] >> 64), (long)places[i]);
        columns[inputs] = ColumnBlock.Flat(StorageType.Int64, runs, null, length);
        columns[inputs + 1] = ColumnBlock.Flat(StorageType.Int64, rows, null, length);
    }

    /// <summary>The <paramref name="length"/> rows from <paramref name="start"/> on of a batch written so, into the table of their partitions.</summary>
    public static void AppendWritten(AggregateSink sink, ArrowBlocks rows, int start, int length, AggregateTable table, BlockScratch scratch)
    {
        int inputs = sink.Inputs.Length;
        for (int end = start + length; start < end; start += Step)
        {
            scratch.Reset();
            int count = Math.Min(Step, end - start);
            Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(inputs);
            for (int c = 0; c < inputs; c++) columns[c] = rows.Block(c, start, count, scratch);
            Int128* places = null;
            if (sink.ReadsOrder)
            {
                long* runs = (long*)rows.Block(inputs, start, count, scratch).Values, numbers = (long*)rows.Block(inputs + 1, start, count, scratch).Values;
                places = scratch.RentPointer<Int128>(count);
                for (int i = 0; i < count; i++) places[i] = ((Int128)runs[i] << 64) + numbers[i];
            }
            table.Append(columns, count, places, scratch);
        }
    }

    // The places of rows by partition. Those of a partition are in the order they came: so are the runs they are of.
    private Int128* Places(int start, int length, BlockScratch scratch)
    {
        Int128* places = scratch.RentPointer<Int128>(length);
        ReadOnlySpan<(int Row, Int128 Place)> runs = CollectionsMarshal.AsSpan(_runs);
        int* order = _order.Pointer + start;
        var (from, place) = runs[0];
        int next = runs.Length > 1 ? runs[1].Row : int.MaxValue; // where the run after the one at hand begins
        for (int i = 0, run = 0; i < length; i++)
        {
            int row = order[i];
            if (row < from || row >= next)
            {
                if (row < from) run = 0; // the next partition
                while (run + 1 < runs.Length && runs[run + 1].Row <= row) run++;
                (from, place) = runs[run];
                next = run + 1 < runs.Length ? runs[run + 1].Row : int.MaxValue;
            }
            places[i] = place + (row - from);
        }
        return places;
    }

    private const int Step = 2048;

    public IGathering? Combine(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        using AggregateTable none = new(_sink);
        return none.Combine(parts, threads, stop);
    }

    public double ShareLeft(IReadOnlyList<IPartialGathering> parts, StopFlag stop) => AggregateTable.ShareLeft(_sink, parts, stop);

    public IReadOnlyList<IPartialGathering>? Condense(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        using AggregateTable none = new(_sink);
        return none.Condense(parts, threads, stop);
    }

    public void Merge(IPartialGathering other) => throw new NotSupportedException();

    public IRowBlocks Finish(int threads, StopFlag stop) => throw new NotSupportedException();

    public void Dispose()
    {
        _rows.Dispose();
        _order.Dispose();
        _sorted?.Dispose();
    }
}
