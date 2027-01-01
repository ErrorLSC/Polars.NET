using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Ordering;
using Kaminari.Sazanami.Windowing;

namespace Kaminari.Inazuma.Execution;

// Windows whose partitions have no room themselves (one over all rows, or of a key that very many rows have): the rows are sorted by the partitions and their order in a file, and gone through from the
// first to the last, some at a time. What a function made of the rows before goes on with the next ones; what reads a few rows around its own finds them beside the rows at hand.
internal sealed partial class WindowSink
{
    /// <summary>What a function hands from some rows of a partition to the next ones.</summary>
    private sealed class Carried : IDisposable
    {
        /// <summary>The state of a fold, a <see cref="StrongBox{T}"/>; that of a method with a state: what calls it.</summary>
        public object? State { get; set; }

        /// <summary>The row that is the state, by its number among those at hand, of a fold that picks one (a first or a last row, a text); -1: none, or the state is no row.</summary>
        public int Row
        {
            get => State is StrongBox<int> row ? row.Value : -1;
            set => ((StrongBox<int>)State!).Value = value;
        }

        public void Dispose() => (State as IDisposable)?.Dispose();
    }

    /// <summary>The functions worked out over the rows in one order, as it is or from its end.</summary>
    private sealed record Pass(int Order, bool Reversed, List<int> Functions);

    // The passes that work out some functions: one for each order, and end it is gone through from. What takes all rows of a partition alike goes with any that has its partitions.
    private List<Pass> Passes(List<int> of)
    {
        List<Pass> passes = [];
        foreach (int f in of.OrderBy(f => functions[f].OfWhole && !functions[f].ReadsOrder))
        {
            WindowFunction function = functions[f];
            Pass? known = passes.Find(p => p.Order == function.Order && p.Reversed == function.Reversed
                || function.OfWhole && !function.ReadsOrder && orders[p.Order].PartitionBy.SequenceEqual(orders[function.Order].PartitionBy));
            if (known is null) passes.Add(new(function.Order, function.Reversed, [f]));
            else known.Functions.Add(f);
        }
        return passes;
    }

    /// <summary>The columns of rows, with those of functions behind them.</summary>
    private KeptColumn[] With(KeptColumn[] rows, List<int> of, Func<int, int> register) => [.. rows, .. of.Select(f => new KeptColumn(register(f), ValueTypes.AsViews(functions[f].Of.Type)))];

    /// <summary>
    /// Works out <paramref name="of"/> over the rows of <paramref name="entry"/>, whole partitions of all of them, and hands the rows with their values on to <paramref name="to"/>. False once no one wants them.
    /// </summary>
    /// <param name="entry">The rows, to be read any number of times.</param>
    /// <param name="rows">Their columns: the sink's inputs, the rows' numbers, and what was worked out before.</param>
    /// <param name="of">The functions.</param>
    /// <param name="register">The register of each function's column.</param>
    /// <param name="number">That of the rows' numbers.</param>
    /// <param name="inOrder">Whether the rows come as they are numbered.</param>
    /// <param name="isSorted">Whether they come as the first pass has them.</param>
    /// <param name="wanted">The columns to hand on, of those and the functions'.</param>
    /// <param name="to">Takes the rows.</param>
    /// <param name="options">How to work.</param>
    /// <param name="stop">Set once no one wants the rows.</param>
    private bool Walk(StageEntry entry, KeptColumn[] rows, List<int> of, Func<int, int> register, int number, bool inOrder, bool isSorted, KeptColumn[] wanted, IOrderedSink to, EngineOptions options, StopFlag stop)
    {
        List<Pass> passes = Passes(of);
        // Every pass but the last one hands its rows to the sort of the next.
        IGathering? sorting = null;
        SharedRows? sorted = null;
        try
        {
            for (int p = 0; p < passes.Count; p++)
            {
                Pass pass = passes[p];
                if (p > 0 || !(isSorted || inOrder && IsAsTheyCome(pass)))
                {
                    if (p == 0)
                    {
                        sorting = Sorting(pass, rows, number).Start(options);
                        using IBatchStream all = Reading(entry, rows, options);
                        while (all.ReadNextRecordBatch() is { } batch)
                        {
                            if (stop.IsSet)
                            {
                                batch.Dispose();
                                return false;
                            }
                            ((IOrderedSink)sorting).Append(batch);
                        }
                    }
                    IRowBlocks found = sorting!.Finish(options.Workers, stop)!;
                    sorting = null;
                    sorted?.Release();
                    sorted = new(found, found.Rows);
                    entry = new HeldEntry(sorted);
                }
                bool last = p == passes.Count - 1;
                KeptColumn[] next = With(rows, pass.Functions, register);
                if (!last) sorting = Sorting(passes[p + 1], next, number).Start(options);
                using Walker walker = new(this, pass, rows, next, last ? KeptColumns.Places(wanted, KeptColumns.Registers(next)) : null, last ? to : (IOrderedSink)sorting!, options, stop);
                if (!walker.Run(entry)) return false;
                rows = next;
            }
            return true;
        }
        finally
        {
            sorting?.Dispose();
            sorted?.Release();
        }
    }

    // Whether the rows of a pass over all of them are in its order as they come.
    private bool IsAsTheyCome(Pass pass) => !pass.Reversed && orders[pass.Order] is { PartitionBy: [], OrderBy: [] };

    // The rows by the partitions of a pass, and in its order; tied ones as they are numbered.
    private SortSink Sorting(Pass pass, KeptColumn[] rows, int number)
    {
        WindowOrder order = orders[pass.Order];
        return new(rows, [.. order.PartitionBy.Select(static k => (k, default(SortKey))), .. order.OrderBy.Select(o => (o.Column, Turned(o.Order, pass.Reversed))), (new KeptColumn(number, Int64Type.Default), new(pass.Reversed, pass.Reversed))], given: rows);
    }

    private static SortKey Turned(SortKey order, bool reversed) => reversed ? new(!order.Descending, !order.NullsFirst) : order;

    // The rows of an entry, as batches of their columns, in order.
    private static ResultStream Reading(StageEntry entry, KeptColumn[] rows, EngineOptions options) => // (however small the query's own batches are to be)
        new([new([SpilledJoin.Reading(entry, SpilledJoin.ColumnsOf(rows), KeptColumns.Registers(rows))], null)], KeptColumns.SchemaOf(rows), options with { BatchRows = Math.Max(options.BatchRows, options.MorselRows) });

    /// <summary>One pass over sorted rows.</summary>
    /// <param name="sink">The windows.</param>
    /// <param name="pass">The functions.</param>
    /// <param name="rows">The columns of the rows.</param>
    /// <param name="next">The same with the functions' behind them.</param>
    /// <param name="at">Which of those each column is that <paramref name="to"/> takes; null: they are the same.</param>
    /// <param name="to">Takes the rows.</param>
    /// <param name="options">How to work.</param>
    /// <param name="stop">Set once no one wants the rows.</param>
    private sealed unsafe class Walker(WindowSink sink, Pass pass, KeptColumn[] rows, KeptColumn[] next, int[]? at, IOrderedSink to, EngineOptions options, StopFlag stop) : IDisposable
    {
        /// <summary>How many times the memory of the rows at hand is taken beside them: a copy of them, the functions' columns, the rows as they are handed on.</summary>
        private const double MoreOfRows = 4;

        /// <summary>The rows of a batch handed on.</summary>
        private const int PieceRows = 65536;

        private const int BlockRows = 2048;

        private readonly WindowOrder _order = sink.Orders[pass.Order];
        private readonly WindowSink _some = new(rows, sink.Orders, [.. pass.Functions.Select(f => sink.Functions[f])]);
        private readonly Carried[] _carried = [.. pass.Functions.Select(static _ => new Carried())];
        private readonly Schema _schema = KeptColumns.SchemaOf(rows);
        private readonly int[] _whole = [.. Enumerable.Range(0, pass.Functions.Count).Where(f => sink.Functions[pass.Functions[f]].OfWhole)];
        private KeptRows? _groups; // a row for each partition, in their order: the values of what takes all of its rows
        private RowsBefore _before; // what came before the next row, if that goes on with the same partition and peers
        private int _begun; // the partitions of the rows handed on
        private int _held; // the rows at hand that are only the states of folds: the first ones
        private int _done; // the rows behind them that are handed on already

        /// <summary>False once no one wants the rows.</summary>
        public bool Run(StageEntry entry)
        {
            if (_whole.Length > 0 && !Group(entry)) return false;
            using IBatchStream stream = Reading(entry, rows, options);
            RecordBatch? hand = null;
            try
            {
                long lot = options.Memory!.Lot(MoreOfRows);
                bool ended = false;
                int times = 1;
                while (!ended)
                {
                    if (stop.IsSet) return false;
                    List<RecordBatch> pieces = hand is null ? [] : [hand];
                    try
                    {
                        long bytes = 0;
                        while (bytes < lot * times && !ended)
                        {
                            if (stream.ReadNextRecordBatch() is not { } batch) ended = true;
                            else
                            {
                                pieces.Add(batch);
                                bytes += ArrowSizes.AboutBytes(batch);
                            }
                        }
                        if (pieces.Count == 0) break; // there is no row
                        RecordBatch whole = RowGatherer.Together(pieces, options.Workers);
                        if (pieces.Count == 1) pieces.Clear();
                        hand = whole;
                    }
                    catch
                    {
                        hand = null; // (one of the pieces)
                        throw;
                    }
                    finally
                    {
                        foreach (RecordBatch piece in pieces) piece.Dispose();
                    }
                    RecordBatch all = hand;
                    hand = null; // the step's
                    (hand, bool moved) = Step(all, ended);
                    // Where the rows at hand say nothing of any yet, twice as many come next: each is then looked at a few times at most.
                    times = moved ? 1 : Math.Min(times * 2, 1 << 20);
                }
                return !stop.IsSet;
            }
            finally
            {
                hand?.Dispose();
            }
        }

        // The values of what takes all rows of a partition: the groups come in the order of their first rows, as the partitions do.
        private bool Group(StageEntry entry)
        {
            AggregateSink sinkOf = new([.. _order.PartitionBy.Select(static k => new GroupKey(k.Register, k.Type, StorageTypes.InBlocks(k.Type)))], [.. _whole.Select(f => _some.Functions[f].Of)], inOrder: true);
            KeptColumn[] groups = [.. _order.PartitionBy.Select(static (k, c) => new KeptColumn(c, ValueTypes.AsViews(k.Type))), .. _whole.Select((f, c) => new KeptColumn(_order.PartitionBy.Length + c, ValueTypes.AsViews(_some.Functions[f].Of.Type)))];
            Stage grouping = new([SpilledJoin.Reading(entry, SpilledJoin.ColumnsOf(rows), sinkOf.Inputs)], sinkOf);
            Stage reading = new([SpilledJoin.Reading(null, SpilledJoin.ColumnsOf(groups), KeptColumns.Registers(groups)) with { Reads = 0 }], null);
            using ResultStream stream = new([grouping, reading], KeptColumns.SchemaOf(groups), options);
            using RowGatherer gathered = new(groups);
            while (stream.ReadNextRecordBatch() is { } batch)
            {
                gathered.Append(batch);
                if (stop.IsSet) return false;
            }
            _groups = new(gathered.Take(options.Workers));
            return true;
        }

        /// <summary>
        /// Hands on what can be told of <paramref name="batch"/>, which is this method's from now on, and gives the rows that the next ones need: those not handed on, and before them those they read
        /// (null at the end); and whether it handed on any.
        /// </summary>
        private (RecordBatch? Next, bool Moved) Step(RecordBatch batch, bool ended)
        {
            WindowRows? result = null;
            List<IDisposable> mine = [];
            try
            {
                int count = batch.Length - _held;
                result = new(batch, [.. Enumerable.Range(0, rows.Length)], _some.Functions.Length);
                if (count == _done) return (null, true);
                RowPartitions all = Partitions(batch, count);
                mine.Add(all);
                WindowWork work = new(_some, batch, result, options.Workers, stop);
                Dictionary<FrameDistances, RowFrames> frames = [];
                foreach (FrameDistances distances in _some.Functions.Select(static f => f.Frame).OfType<FrameDistances>().Distinct())
                {
                    RowFrames made = work.Frames(distances, _order, all);
                    mine.Add(made);
                    frames.Add(distances, made);
                }
                int end = ended ? count : Told(all, frames, work);
                if (end <= _done) return (ArrowBatches.SliceShared(_schema, [.. batch.Arrays], 0, batch.Length), false);
                // Whether the first of the rows goes on with what came before: the last one of those is beside it.
                bool goesOn = _done > 0 && all.Starts[all.PartitionAt(_done)] < _done;
                bool isTied = goesOn && all.PeerStarts[RowPartitions.At(all.PeerStarts, all.PeerCount, _done)] < _done;
                RowsBefore before = !goesOn ? default : isTied ? _before : new(_before.Rows, _before.Peers + 1, 0);
                RowPartitions own = all.Between(_done, end, shift: 0, before);
                mine.Add(own);
                for (int f = 0; f < _some.Functions.Length; f++)
                {
                    if (stop.IsSet) return (null, false);
                    WindowFunction function = _some.Functions[f];
                    result.Set(f, function.OfWhole ? new GroupsColumn(_groups!.Block(_order.PartitionBy.Length + _whole.IndexOf(f), 0, _groups.Rows, result.Lasting), GroupOf(own, batch.Length, mine))
                        : function.Frame is { } distances ? work.Walked(function, all, frames[distances], null)
                        : function.Kind is WindowKind.Shift or WindowKind.ShiftNonNull ? work.Walked(function, all, null, null)
                        : work.Walked(function, own, null, _carried[f]));
                }
                work.Forget();
                Give(result, _held + _done, end - _done);
                _begun += own.Count - (goesOn ? 1 : 0);
                _before = own.Behind();
                if (ended) return (null, true);
                int from = From(all, frames, work, end);
                RecordBatch rest = Keep(batch, from);
                _done = end - from;
                return (rest, true);
            }
            finally
            {
                foreach (IDisposable made in mine) made.Dispose();
                if (result is not null) result.Dispose();
                else batch.Dispose();
            }
        }

        // The partitions of the rows at hand behind those held.
        private RowPartitions Partitions(RecordBatch batch, int count)
        {
            KeptColumn[] keys = [.. _order.PartitionBy, .. _order.OrderBy.Select(static o => o.Column)];
            int[] places = KeptColumns.Places(keys, _some.Inputs);
            using RecordBatch own = ArrowBatches.SliceShared(new Schema([.. places.Select(_schema.GetFieldByIndex)], null), [.. places.Select(batch.Column)], _held, count);
            using SortColumns columns = new(own.Arrays, options.Workers);
            int by = _order.PartitionBy.Length;
            using RowPartitions found = RowPartitions.Of(columns.Columns.AsSpan(0, by), columns.Columns.AsSpan(by), [.. _order.OrderBy.Select(o => Turned(o.Order, pass.Reversed))], count, options.Workers, sorted: true);
            return found.Between(0, count, _held);
        }

        // The number of rows from the first on whose values the rows at hand tell, whatever comes behind them.
        private int Told(RowPartitions all, Dictionary<FrameDistances, RowFrames> frames, WindowWork work)
        {
            long told = all.Rows;
            bool byPeers = false;
            foreach (WindowFunction function in _some.Functions)
            {
                switch (function)
                {
                    case { OfWhole: true }: break;
                    case { Frame: { } distances }:
                        told = Math.Min(told, frames[distances].Told());
                        break;
                    case { Kind: WindowKind.Shift, Offset: < 0 and var offset }:
                        told = Math.Min(told, Math.Max(0, all.Rows + Math.Max(offset, -all.Rows)));
                        break;
                    case { Kind: WindowKind.ShiftNonNull, Offset: < 0 and var offset }:
                        told = Math.Min(told, Math.Max(0, work.Counted(function.Of.Input, all, all.Rows, -offset)));
                        break;
                    case { Span: WindowSpan.ToPeers } or { Kind: WindowKind.Rank, Tied: TiedRanks.Greatest or TiedRanks.Average }:
                        byPeers = true;
                        break;
                }
            }
            // Peers stay together, and more of the last ones may come.
            return byPeers ? all.PeerStarts[RowPartitions.At(all.PeerStarts, all.PeerCount, (int)Math.Min(told, all.Rows - 1))] : (int)told;
        }

        // The first row that those from `end` on read, or the one before them.
        private int From(RowPartitions all, Dictionary<FrameDistances, RowFrames> frames, WindowWork work, int end)
        {
            long from = end - 1, start = all.Starts[all.PartitionAt(end - 1)];
            foreach (WindowFunction function in _some.Functions)
            {
                switch (function)
                {
                    case { OfWhole: true }: break;
                    case { Frame: { } distances }:
                        from = Math.Min(from, frames[distances].LowAt(end - 1));
                        break;
                    case { Kind: WindowKind.Shift, Offset: > 0 and var offset }:
                        from = Math.Min(from, end - Math.Min(offset, end));
                        break;
                    case { Kind: WindowKind.ShiftNonNull, Offset: > 0 and var offset }:
                        from = Math.Min(from, Math.Max(0, work.Counted(function.Of.Input, all, end, offset)));
                        break;
                }
            }
            return (int)Math.Max(from, start);
        }

        // The rows from a place on, and before them, each once, those that are the states of folds: numbered anew.
        private RecordBatch Keep(RecordBatch batch, int from)
        {
            RecordBatch rest = ArrowBatches.SliceShared(_schema, [.. batch.Arrays], _held + from, batch.Length - _held - from);
            int[] held = [.. _carried.Select(static c => c.Row).Where(static r => r >= 0).Distinct()];
            _held = held.Length;
            if (held.Length == 0) return rest;
            foreach (Carried state in _carried)
            {
                if (state.Row >= 0) state.Row = held.IndexOf(state.Row);
            }
            using (rest)
            using (RecordBatch states = ArrowTake.Take(batch, held, shareViewData: false)) return RowGatherer.Together([states, rest], options.Workers);
        }

        // The number of each row's partition among all of the pass, by row.
        private int* GroupOf(RowPartitions own, int length, List<IDisposable> mine)
        {
            if (_order.PartitionBy.Length == 0) return null;
            NativeArray<int> groups = new(length);
            mine.Add(groups);
            int* group = groups.Pointer, order = own.Order, starts = own.Starts;
            int first = _begun - (own.Before.Rows > 0 ? 1 : 0);
            RowPartitions.Each(own.Rows, options.Workers, (low, high) =>
            {
                for (int p = own.PartitionAt(low), i = low; i < high; p++)
                {
                    for (int end = Math.Min(high, starts[p + 1]); i < end; i++) group[order[i]] = first + p;
                }
            });
            return group;
        }

        // Hands on some of the rows, with the functions' values.
        private void Give(WindowRows result, int from, int count)
        {
            KeptColumn[] columns = at is null ? next : [.. at.Select(c => next[c])];
            int[] places = at ?? [.. Enumerable.Range(0, next.Length)];
            Schema schema = KeptColumns.SchemaOf(columns);
            var pieces = new RecordBatch?[(count + PieceRows - 1) / PieceRows];
            try
            {
                WorkGroup.For(0, pieces.Length, options.Workers, p =>
                {
                    using BlockAppender appender = new(schema);
                    using BlockScratch scratch = new();
                    int end = from + (int)Math.Min(count, (p + 1L) * PieceRows);
                    for (int start = from + p * PieceRows; start < end; start += BlockRows)
                    {
                        scratch.Reset();
                        int length = Math.Min(BlockRows, end - start);
                        Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(places.Length);
                        for (int c = 0; c < blocks.Length; c++) blocks[c] = result.Block(places[c], start, length, scratch);
                        appender.Append(blocks, length, scratch, share: false);
                    }
                    pieces[p] = appender.Take();
                });
                for (int p = 0; p < pieces.Length; p++)
                {
                    RecordBatch piece = pieces[p]!;
                    pieces[p] = null; // the sink's
                    to.Append(piece);
                }
            }
            finally
            {
                foreach (RecordBatch? piece in pieces) piece?.Dispose();
            }
        }

        public void Dispose()
        {
            _groups?.Dispose();
            foreach (Carried state in _carried) state.Dispose();
        }
    }
}

/// <summary>Rows that lie in memory or in a file, for as long as this is read held by someone else.</summary>
internal sealed record HeldEntry(SharedRows Rows) : RowsEntry
{
    public override IStageEntry Start(EngineOptions options) => Rows.Blocks is SpilledRows spilled ? spilled.Start(options) : new Once(Rows);

    private sealed class Once(SharedRows rows) : IStageEntry
    {
        private bool _given;

        public ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            if (_given || rows.Count == 0) return new((SharedRows?)null);
            _given = true;
            rows.Hold();
            return new(rows);
        }

        public void Dispose()
        {
        }
    }
}
