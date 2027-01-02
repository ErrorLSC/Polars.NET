using System.Collections.Concurrent;
using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;
using Kaminari.Sazanami.Windowing;

namespace Kaminari.Inazuma.Execution;

/// <summary>How a <see cref="WindowFunction"/> comes to the value of a row.</summary>
internal enum WindowKind
{
    /// <summary>It aggregates rows of the partition.</summary>
    Aggregate,

    /// <summary>It is the row's rank: in the order, or (with an input) of its value among those that are not null.</summary>
    Rank,

    /// <summary>It is the value of a row some places before.</summary>
    Shift,

    /// <summary>The same, where only rows with a value count.</summary>
    ShiftNonNull,

    /// <summary>It is what a user's method makes of the row and of a state, which it hands from each row to the next one.</summary>
    Scan,
}

/// <summary>
/// Which rows of its partition a row reads: those from <paramref name="Start"/> to <paramref name="Finish"/> away from it, both with it, null being the partition's end on that side; without those <paramref name="Excluded"/>.
/// </summary>
internal sealed record FrameDistances(FrameUnit Unit, long? Start, long? Finish, ExcludedRows Excluded = ExcludedRows.None);

/// <summary>The least (<paramref name="Greatest"/>: the greatest) values that are not null, <paramref name="Most"/> at most, or with <paramref name="Once"/> as many different ones.</summary>
internal sealed record FrameEnd(bool Greatest, int Most, bool Once);

/// <summary>A function of the rows around each row, in the order <paramref name="Order"/> (by number) of a <see cref="WindowSink"/>.</summary>
/// <param name="Kind">What it does.</param>
/// <param name="Of">The aggregate, or at least the input and the type of the values.</param>
/// <param name="Order">The order.</param>
internal sealed record WindowFunction(WindowKind Kind, Aggregate Of, int Order = -1)
{
    /// <summary>The rows an aggregate reads, but for a <see cref="Frame"/>.</summary>
    public WindowSpan Span { get; init; }

    /// <summary>The rows an aggregate reads where they begin or end at a distance; values are those of the one key of the order.</summary>
    public FrameDistances? Frame { get; init; }

    /// <summary>Whether those are told from the partition's end, against the order.</summary>
    public bool Reversed { get; init; }

    /// <summary>Whether a row without an input has no value, whatever the others give.</summary>
    public bool NullWhereInputIs { get; init; }

    /// <summary>How many places a shift goes back.</summary>
    public long Offset { get; init; }

    public TiedRanks Tied { get; init; }

    /// <summary>Of a list over a frame: its least or greatest values alone, in order, so many at most; null where there are none.</summary>
    public FrameEnd? Ends { get; init; }

    /// <summary>The method of a scan, and what it is given.</summary>
    public ScannedBy? Scan { get; init; }

    /// <summary>Whether it depends on the order of the rows within their partition.</summary>
    public bool ReadsOrder => !OfWhole || Of.Picks && !Of.ByGrouping;

    /// <summary>Whether it takes all rows of a partition alike: it can be worked out as a grouping's aggregates are.</summary>
    public bool OfWhole => Kind == WindowKind.Aggregate && Span == WindowSpan.Partition && Frame is null;

    /// <summary>Whether it gives the same values as <paramref name="other"/>, whatever their texts.</summary>
    public bool IsSame(WindowFunction other) => this with { Of = other.Of } == other && Of.IsSameAs(other.Of);
}

/// <summary>Rows equal in <paramref name="PartitionBy"/> (none: all) in the order of <paramref name="OrderBy"/> (none: as they came).</summary>
internal sealed record WindowOrder(KeptColumn[] PartitionBy, (KeptColumn Column, SortKey Order)[] OrderBy);

/// <summary>All rows as they come, and behind their columns one for each of <paramref name="functions"/>: values worked out over other rows.</summary>
internal sealed partial class WindowSink(KeptColumn[] columns, WindowOrder[] orders, WindowFunction[] functions, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) != false)
        .Concat(functions.Where((_, f) => IsRead(read, columns.Length + f)).SelectMany(f => InputsOf(f, orders[f.Order]))).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= KeptColumns.Registers(_inputs);

    public override StageSink Pruned(IReadOnlySet<int> read) => new WindowSink(columns, orders, functions, read);

    public override IGathering Start() => new Gathering(this);

    public override bool Merges => false;

    /// <summary>
    /// What leaves out rows on their way here when only those are asked for whose value of column <paramref name="column"/> is at most <paramref name="most"/>; null where
    /// that takes no effect, or would change other values. A rank counts rows before the row, or tied with it: where it is at most
    /// that number, all of those stay; where it is not, enough of them do.
    /// </summary>
    public LeadingStep? Leading(int column, long most)
    {
        if (column < columns.Length || most is < 1 or > int.MaxValue || !CountsRows(functions[column - columns.Length], alsoDense: false)) return null;
        int by = functions[column - columns.Length].Order;
        if (!functions.All(f => f.Order == by && CountsRows(f, alsoDense: true))) return null;
        WindowOrder order = orders[by];
        if (order.OrderBy is [var (lead, _), ..] && !LeadingStep.Takes(lead.Type)) return null;
        // Without an order all rows are tied: only what goes by their places tells one from another.
        if (order.OrderBy.Length == 0 && !functions.All(static f => f.Kind == WindowKind.Rank ? f.Tied == TiedRanks.Ordinal : f.Span == WindowSpan.ToRow)) return null;
        return new(order.PartitionBy, order.OrderBy is [var (first, key), ..] ? (first.Register, key) : null, (int)most);
    }

    // Whether a function is a rank, or counts the rows up to the row: a dense rank may stay low however many rows come before.
    private static bool CountsRows(WindowFunction function, bool alsoDense) => function switch
    {
        { Kind: WindowKind.Rank } => alsoDense || function.Tied != TiedRanks.Dense,
        { Kind: WindowKind.Aggregate, Of.Input: < 0, Frame: null, Reversed: false } => function.Span != WindowSpan.Partition,
        _ => false,
    };

    private static bool IsRead(IReadOnlySet<int>? read, int column) => read?.Contains(column) != false;

    private static IEnumerable<KeptColumn> InputsOf(WindowFunction function, WindowOrder order) =>
        [.. order.PartitionBy, .. order.OrderBy.Select(static o => o.Column), .. function.Of.Input < 0 ? (KeptColumn[])[] : [new(function.Of.Input, ValueTypes.AsViews(function.Of.InputType))],
            .. function.Scan?.Inputs ?? [], .. function.Of.Keep < 0 ? (KeptColumn[])[] : [new(function.Of.Keep, BooleanType.Default)], .. function.Of.Steps.SelectMany(static s => s.Columns).Select(static k => new KeptColumn(k.Register, k.Type))];

    private sealed class Gathering(WindowSink sink) : RowGathering(sink._inputs)
    {
        public override IRowBlocks? Finish(int threads, StopFlag stop) => sink.Finished(this, Rows, threads, stop);
    }

    // The rows gathered with their functions worked out; null once no one wants them.
    private WindowRows? Finished(IGathering gathering, RowGatherer gathered, int threads, StopFlag stop)
    {
        RecordBatch batch = gathered.Take(threads);
        WindowRows? rows = null;
        bool done = false;
        try
        {
            rows = new(batch, Positions(), functions.Length);
            done = new WindowWork(this, batch, rows, threads, stop).Run();
            if (!done) return null;
            gathering.Dispose();
            return rows;
        }
        finally
        {
            if (rows is null) batch.Dispose();
            else if (!done) rows.Dispose();
        }
    }

    private int[] Positions() => KeptColumns.Places(columns, Inputs, read);

    private int At(KeptColumn column) => Inputs.IndexOf(column.Register);

    /// <summary>One run's: the columns of the functions, worked out one order of the rows after another.</summary>
    private sealed unsafe partial class WindowWork(WindowSink sink, RecordBatch batch, WindowRows result, int threads, StopFlag stop)
    {
        private readonly int _rows = batch.Length;
        private readonly WindowOrder[] _orders = sink.Orders;
        private readonly ColumnBlock?[] _blocks = new ColumnBlock?[sink._inputs.Length]; // those asked for so far, whole

        /// <summary>False, with some of them left out, once no one wants them.</summary>
        public bool Run()
        {
            if (_rows == 0) return true;
            // By the order they are worked out in; the others as a grouping's.
            List<(int At, WindowFunction Function)>[] sorted = [.. _orders.Select(static _ => (List<(int, WindowFunction)>)[])], whole = [.. _orders.Select(static _ => (List<(int, WindowFunction)>)[])];
            List<(int Order, List<(int At, WindowFunction Function)> Functions)>[] finer = [.. _orders.Select(static _ => (List<(int, List<(int, WindowFunction)>)>)[])];
            foreach (var (f, function) in sink.Functions.Index())
            {
                if (IsRead(sink.Read, sink.Columns + f)) (function.OfWhole ? whole : sorted)[function.Order].Add((f, function));
            }
            // Those without an order last: they may go by the rows as another one has them.
            foreach (int o in Enumerable.Range(0, _orders.Length).OrderBy(o => _orders[o].OrderBy.Length == 0))
            {
                if (whole[o].Count == 0) continue;
                // Where the rows of these partitions are put together anyway, that is used: in this order, or, by what looks at none, in another one.
                int shared = sorted[o].Count > 0 ? o : _orders.Index().Where(x => sorted[x.Index].Count > 0 && x.Item.PartitionBy.SequenceEqual(_orders[o].PartitionBy)).Select(static x => x.Index).Append(-1).First();
                List<(int, WindowFunction)> grouped = [];
                foreach (var function in whole[o])
                {
                    int by = function.Function.Of.ByGrouping || function.Function.ReadsOrder && shared != o ? -1 : shared;
                    (by < 0 ? grouped : sorted[by]).Add(function);
                }
                // What only a grouping computes is computed by one: where there are many partitions, over the rows of each together.
                List<(int, WindowFunction)> collecting = [.. grouped.Where(static f => f.Item2.Of.ByGrouping)];
                if (collecting.Count > 0)
                {
                    grouped.RemoveAll(static f => f.Item2.Of.ByGrouping);
                    if (Grouped(_orders[o], collecting) is not { } few || !few && !Collected(_orders[o], collecting)) return false;
                }
                if (grouped.Count == 0) continue;
                // (Each partition is a stretch of one of another order's, which is sorted first by what this one is partitioned by besides.)
                if (_orders.Index().Where(x => sorted[x.Index].Count > 0 && Further(_orders[o], x.Item) is not null).Select(static x => x.Index).Append(-1).First() is >= 0 and var coarser
                    && grouped.All(static f => !f.Item2.ReadsOrder)) finer[coarser].Add((o, grouped));
                else if (_orders[o].OrderBy.Length > 0) sorted[o].AddRange(grouped);
                else if (Grouped(_orders[o], grouped) is not { } there) return false;
                else if (!there) sorted[o].AddRange(grouped);
            }
            for (int o = 0; o < _orders.Length; o++)
            {
                if (sorted[o].Count == 0) continue;
                if (stop.IsSet) return false;
                WindowOrder order = _orders[o];
                using SortColumns by = new(order.PartitionBy.Select(Array), threads), ordered = new(order.OrderBy.Select(x => Array(x.Column)), threads);
                using RowPartitions partitions = RowPartitions.Of(by.Columns, ordered.Columns, [.. order.OrderBy.Select(static x => x.Order)], _rows, threads);
                RowPartitions? reversed = null;
                Dictionary<FrameDistances, RowFrames> known = [];
                try
                {
                    foreach (var (at, function) in sorted[o])
                    {
                        if (stop.IsSet) return false;
                        RowFrames? frames = null;
                        if (function.Frame is { } distances && !known.TryGetValue(distances, out frames)) known.Add(distances, frames = Frames(distances, order, partitions));
                        result.Set(at, Sorted(function, new(function.Reversed ? reversed ??= partitions.Reversed(threads) : partitions, frames)));
                    }
                    Forget();
                    foreach (var (of, functions) in finer[o])
                    {
                        if (stop.IsSet) return false;
                        using RowPartitions stretches = Stretches(partitions, Further(_orders[of], order)!);
                        foreach (var (at, function) in functions) result.Set(at, Sorted(function, new(stretches, null)));
                        Forget();
                    }
                }
                finally
                {
                    reversed?.Dispose();
                    Forget();
                    foreach (RowFrames frames in known.Values) frames.Dispose();
                }
            }
            return !stop.IsSet;
        }

        // What an order is partitioned by beyond another one, if that is what the rows of each of the other's partitions are sorted by first (in whatever sequence), in numbers that are equal only where they are
        // the same; null: it is something else, or nothing.
        private static KeptColumn[]? Further(WindowOrder order, WindowOrder coarser)
        {
            int more = order.PartitionBy.Length - coarser.PartitionBy.Length;
            if (more <= 0 || more > coarser.OrderBy.Length || !coarser.PartitionBy.All(order.PartitionBy.Contains)) return null;
            KeptColumn[] further = [.. coarser.OrderBy.Take(more).Select(static k => k.Column)];
            return further.All(k => order.PartitionBy.Contains(k) && !coarser.PartitionBy.Contains(k) && ValueTypes.IsNumeric(k.Type) && !ValueTypes.IsFloating(ValueTypes.ValueType(k.Type))) && further.Distinct().Count() == more ? further : null;
        }

        private RowPartitions Stretches(RowPartitions partitions, KeptColumn[] further)
        {
            RowPartitions stretches = partitions;
            foreach (KeptColumn column in further)
            {
                ColumnBlock values = Block(column.Register);
                RowPartitions cut = ValueTypes.Visit<Cut, RowPartitions>(column.Type, new(stretches, values, Valid(values), threads));
                if (stretches != partitions) stretches.Dispose();
                stretches = cut;
            }
            return stretches;
        }

        private readonly struct Cut(RowPartitions partitions, ColumnBlock values, ulong* valid, int threads) : INumericVisitor<RowPartitions>
        {
            public RowPartitions Visit<T>(bool floating) where T : unmanaged, INumber<T> => partitions.Finer((T*)values.Values, new(valid), threads);
        }

        private IArrowArray Array(KeptColumn column) => batch.Column(sink.At(column));

        private ref readonly ColumnBlock Block(int register)
        {
            ref ColumnBlock? block = ref _blocks[sink.Inputs.IndexOf(register)];
            block ??= result.Whole(sink.Inputs.IndexOf(register));
            return ref Nullable.GetValueRefOrDefaultRef(in block);
        }

        private Carried? _carried; // of the function at hand, where the rows are some of many

        /// <summary>
        /// The values of a function for the rows of <paramref name="partitions"/> alone, some of the batch's in their order: with those of <paramref name="carried"/>, which goes on to the next ones, those
        /// before them (<see cref="RowPartitions.Before"/>) count too.
        /// </summary>
        public WindowColumn Walked(WindowFunction function, RowPartitions partitions, RowFrames? frames, Carried? carried)
        {
            _carried = carried;
            return Sorted(function, new(partitions, frames));
        }

        /// <summary>The place, before <paramref name="end"/>, of the <paramref name="count"/>-th last row with a value; -1: there are fewer.</summary>
        public int Counted(int register, RowPartitions partitions, int end, long count)
        {
            ValidRows valid = new(Valid(Block(register)));
            int* order = partitions.Order;
            int place = end - 1;
            for (; place >= 0; place--)
            {
                if (valid[order[place]] && --count == 0) break;
            }
            return place;
        }

        public RowFrames Frames(FrameDistances distances, WindowOrder order, RowPartitions partitions)
        {
            var (unit, start, finish, excluded) = distances;
            if (unit.IsRows) return RowFrames.OfRows(partitions, start, finish, excluded);
            if (unit.IsGroups) return RowFrames.OfPeers(partitions, start, finish, threads, excluded);
            var (key, by) = order.OrderBy.Single();
            ColumnBlock keys = Block(key.Register);
            return ValueTypes.Visit<Distant, RowFrames>(key.Type, new(partitions, keys, Valid(keys), by.Descending, start, finish, threads, excluded));
        }

        private readonly struct Distant(RowPartitions partitions, ColumnBlock keys, ulong* valid, bool descending, long? start, long? finish, int threads, ExcludedRows excluded) : INumericVisitor<RowFrames>
        {
            public RowFrames Visit<T>(bool floating) where T : unmanaged, INumber<T> =>
                RowFrames.OfValues(partitions, (T*)keys.Values, new(valid), descending, start, finish, threads, excluded);
        }

        // The rows a condition is true for.
        private ulong* True(int condition)
        {
            ulong* rows = result.Lasting.RentPointer<ulong>(Masks.Words(_rows));
            BlockKernels.LoadTrue(Block(condition), new(rows, Masks.Words(_rows)), result.Lasting);
            return rows;
        }

        // The rows with a value; null: all.
        private ulong* Valid(in ColumnBlock block)
        {
            if (block.Storage != StorageType.Null) return block.Valid;
            ulong* none = result.Lasting.RentPointer<ulong>(Masks.Words(_rows));
            new Span<ulong>(none, Masks.Words(_rows)).Clear();
            return none;
        }

        // -----------------------------------------------------------------------------------------------------------
        // As a grouping's aggregates

        /// <summary>The groups up to which a thread's table of them is faster than putting the rows of each together.</summary>
        private const int MostGroups = 32768;

        /// <summary>The rows after which a thread looks whether there will be more: three quarters of them have a group of their own then.</summary>
        private const int ProbedRows = 16384;

        private sealed class Lane(AggregateTable table) : IDisposable
        {
            private bool _taken;

            public AggregateTable Table => table;

            /// <summary>How many rows it took.</summary>
            public long Rows { get; set; }

            /// <summary>The table, which is the caller's to dispose from now on.</summary>
            public AggregateTable Take()
            {
                _taken = true;
                return table;
            }

            public BlockScratch Scratch { get; } = new();

            /// <summary>The number each of its groups has among all.</summary>
            public NativeArray<int> Map { get; } = new();

            public void Dispose()
            {
                if (!_taken) table.Dispose();
                Scratch.Dispose();
                Map.Dispose();
            }
        }

        /// <summary>The functions' columns by the group of each row; false where there are too many groups for a table of each thread's, or no room for these, null once no one wants them.</summary>
        private bool? Grouped(WindowOrder order, List<(int At, WindowFunction Function)> functions)
        {
            AggregateSink aggregates = SinkOf(order, functions);
            int[] inputs = [.. aggregates.Inputs.Select(r => sink.Inputs.IndexOf(r))];
            NativeArray<int>? ids = order.PartitionBy.Length == 0 ? null : new(_rows);
            int* groupOf = ids is null ? null : ids.Pointer;
            int chunks = RowPartitions.Chunks(_rows);
            Lane[] laneOf = new Lane[chunks];
            ConcurrentBag<Lane> lanes = [];
            bool many = false;
            try
            {
                WorkGroup.For(0, chunks, threads, init: () =>
                {
                    Lane lane = new(new(aggregates));
                    lanes.Add(lane);
                    return lane;
                }, (c, lane) =>
                {
                    laneOf[c] = lane;
                    lane.Table.Begin(c);
                    for (long at = (long)c * RowPartitions.ChunkRows, end = Math.Min(_rows, at + RowPartitions.ChunkRows); at < end && !Volatile.Read(ref many) && !stop.IsSet; at += Step)
                    {
                        int start = (int)at, length = (int)Math.Min(Step, end - at);
                        lane.Scratch.Reset();
                        Span<ColumnBlock> blocks = lane.Scratch.Rent<ColumnBlock>(inputs.Length);
                        for (int i = 0; i < inputs.Length; i++) blocks[i] = result.Kept(inputs[i], start, length, lane.Scratch);
                        lane.Table.Append(blocks, length, null, lane.Scratch, groupOf == null ? null : groupOf + start);
                        bool probed = lane.Rows < ProbedRows && (lane.Rows += length) >= ProbedRows;
                        if (lane.Table.Groups > (probed ? ProbedRows / 4 * 3 : MostGroups)) Volatile.Write(ref many, true);
                    }
                }, static _ => { });
                if (stop.IsSet) return null;
                if (many) return false;
                Lane[] parts = [.. lanes];
                foreach (Lane part in parts) part.Map.Reserve(Math.Max(1, part.Table.Groups));
                // (Many distinct values, of few groups: several threads merge them, each some of the values.)
                bool shares = parts.Length > 1 && AggregateTable.Shares(aggregates) && parts.Sum(static p => (long)((IPartialGathering)p.Table).Rows) > AggregateTable.SharedValues;
                AggregateTable all;
                if (shares)
                {
                    List<AggregateTable> shared = [.. AggregateTable.Shared(aggregates, [.. parts.Select(static p => (p.Table, 0, p.Table.Groups))], threads, [.. parts.Select(static p => p.Map)])];
                    result.Hold(all = shared[0]);
                    shared.RemoveAt(0);
                    all.TakeCounts(shared);
                }
                else
                {
                    foreach (Lane part in parts.AsSpan(1)) parts[0].Table.Merge(part.Table, part.Map.AsSpan(0, part.Table.Groups));
                    result.Hold(all = parts[0].Take());
                }
                if (groupOf != null && parts.Length > 1) WorkGroup.For(0, chunks, threads, c =>
                {
                    if (!shares && laneOf[c] == parts[0]) return;
                    int* map = laneOf[c].Map.Pointer;
                    for (int i = c * RowPartitions.ChunkRows, end = (int)Math.Min(_rows, (long)i + RowPartitions.ChunkRows); i < end; i++) groupOf[i] = map[groupOf[i]];
                });
                IRowBlocks groups = all.Finish(threads, stop);
                for (int f = 0; f < functions.Count; f++)
                    result.Set(functions[f].At, new GroupsColumn(groups.Block(order.PartitionBy.Length + f, 0, groups.Rows, result.Lasting), groupOf));
                if (ids is not null) result.Hold(ids);
                ids = null;
                return true;
            }
            catch (MemoryLimitException) when (order.PartitionBy.Length > 0)
            {
                return false; // (each thread's table may hold most of the groups' values: with the rows of a group together they are there once)
            }
            finally
            {
                ids?.Dispose();
                foreach (Lane lane in lanes) lane.Dispose();
            }
        }

        private const int Step = 2048;

        private static AggregateSink SinkOf(WindowOrder order, List<(int At, WindowFunction Function)> functions) =>
            new([.. order.PartitionBy.Select(static k => new GroupKey(k.Register, k.Type, StorageTypes.InBlocks(k.Type)))], [.. functions.Select(static f => f.Function.Of)], inOrder: false);

        /// <summary>The same where there are many groups: the rows of each are put together first, and every group is one thread's: none is merged. False once no one wants them.</summary>
        private bool Collected(WindowOrder order, List<(int At, WindowFunction Function)> functions)
        {
            using SortColumns by = new(order.PartitionBy.Select(Array), threads);
            using RowPartitions partitions = RowPartitions.Of(by.Columns, [], [], _rows, threads);
            AggregateSink aggregates = SinkOf(order, functions);
            var inputs = new ColumnBlock[aggregates.Inputs.Length];
            for (int i = 0; i < inputs.Length; i++) inputs[i] = Block(aggregates.Inputs[i]);
            KeptColumn[] values = [.. functions.Select(static (f, i) => new KeptColumn(i, ValueTypes.AsViews(f.Function.Of.Type)))];
            int keys = order.PartitionBy.Length, pieces = (int)Math.Min(partitions.Count, 8L * threads);
            var found = new RecordBatch?[pieces];
            NativeArray<int> ids = new(_rows);
            result.Hold(ids);
            int* groupOf = ids.Pointer, starts = partitions.Starts, places = partitions.Order;
            RecordBatch whole;
            try
            {
                WorkGroup.For(0, pieces, threads, p =>
                {
                    // The partitions that begin among these places.
                    int partition = From(p), last = From(p + 1);
                    using AggregateTable table = new(aggregates);
                    using BlockScratch scratch = new();
                    table.Begin(p);
                    for (int at = starts[partition], end = starts[last], next = partition; at < end && !stop.IsSet;)
                    {
                        scratch.Reset();
                        int length = Math.Min(Step, end - at), begun = 0;
                        Span<int> begins = scratch.Rent<int>(length);
                        for (; next < last && starts[next] < at + length; next++) begins[begun++] = starts[next] - at;
                        Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(inputs.Length);
                        for (int i = 0; i < blocks.Length; i++) blocks[i] = BlockKernels.Take(inputs[i], places + at, length, nullRows: false, scratch);
                        table.AppendRuns(blocks, length, begins[..begun], scratch);
                        at += length;
                    }
                    if (stop.IsSet) return;
                    for (int g = partition; g < last; g++)
                    {
                        for (int i = starts[g]; i < starts[g + 1]; i++) groupOf[places[i]] = g;
                    }
                    IRowBlocks groups = table.Finish(1, stop);
                    using BlockAppender appender = new(KeptColumns.SchemaOf(values));
                    for (int start = 0; start < table.Groups; start += Step)
                    {
                        scratch.Reset();
                        int length = Math.Min(Step, table.Groups - start);
                        Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(values.Length);
                        for (int c = 0; c < blocks.Length; c++) blocks[c] = groups.Block(keys + c, start, length, scratch);
                        appender.Append(blocks, length, scratch, share: false);
                    }
                    found[p] = appender.Take();
                });
                if (stop.IsSet) return false;
                List<RecordBatch> all = [.. found.OfType<RecordBatch>()];
                whole = RowGatherer.Together(all, threads);
                if (all.Count == 1) System.Array.Clear(found); // it is the whole
            }
            finally
            {
                foreach (RecordBatch? batch in found) batch?.Dispose();
            }
            KeptRows kept = new(whole);
            result.Hold(kept);
            for (int f = 0; f < functions.Count; f++) result.Set(functions[f].At, new GroupsColumn(kept.Block(f, 0, kept.Rows, result.Lasting), groupOf));
            return true;

            // The first partition that begins at the first place of a piece or behind it.
            int From(int piece)
            {
                if (piece == pieces) return partitions.Count;
                int place = (int)((long)piece * _rows / pieces), at = new ReadOnlySpan<int>(starts, partitions.Count).BinarySearch(place);
                return at >= 0 ? at : ~at;
            }
        }

        // -----------------------------------------------------------------------------------------------------------
        // Over the rows of each partition together

        /// <summary>The rows in their partitions, and the frames of them that a function reads, if it does.</summary>
        private sealed record Around(RowPartitions Partitions, RowFrames? Frames);

        private WindowColumn Sorted(WindowFunction function, Around around)
        {
            Aggregate of = function.Of;
            RowPartitions partitions = around.Partitions;
            if (function.Scan is { } scan) return Scanned(scan, of.Type, partitions);
            if (of.Input < 0)
            {
                if (function is { Kind: WindowKind.Rank, Tied: TiedRanks.Average }) return Written<double>(null, column => WindowRanks.Averages(partitions, column.Values, threads));
                return Written<uint>(null, column =>
                {
                    if (function.Kind == WindowKind.Rank) WindowRanks.Ranks(partitions, function.Tied, column.Values, threads);
                    else Sizes(column.Values);
                });
            }
            ColumnBlock input = Block(of.Input);
            ulong* valid = Valid(input);
            switch (function.Kind)
            {
                case WindowKind.Rank when function.Tied == TiedRanks.Average:
                    return Written<double>(valid, column => WindowRanks.Averages(partitions, column.Values, threads));
                case WindowKind.Rank:
                    return Written<uint>(valid, column => WindowRanks.Ranks(partitions, function.Tied, column.Values, threads));
                case WindowKind.Shift:
                    return Rows(input, rows => WindowRanks.Shifted(partitions, function.Offset, rows, threads));
                case WindowKind.ShiftNonNull:
                    return Rows(input, rows => WindowRanks.ShiftedAmong(partitions, new(valid), function.Offset, rows, threads));
            }
            AggKind kind = of.Kind;
            if (function.Ends is { } ends) return Ends(function, ends, around, input, valid);
            if (of.Lists) return Lists(of, around, input, of.Keep < 0 ? null : True(of.Keep));
            if (of.Collects || of.Distinct && kind.IsCount) return OfAllValues(function, around, input, valid);
            if (of.Picks && (of.Keep >= 0 || of.Steps.Length > 0))
            {
                bool isLast = kind.IsLast || kind.IsLastNonNull;
                ulong* taken = of.Keep < 0 ? null : True(of.Keep);
                if (kind.IsFirstNonNull || kind.IsLastNonNull)
                {
                    if (taken == null) taken = valid;
                    else if (valid != null) Masks.And(new Span<ulong>(taken, Masks.Words(_rows)), new(valid, Masks.Words(_rows)));
                }
                if (of.Steps is not [{ Columns: var keys }]) return Rows(input, rows => Fold<RowOf, int, int>(function, around, new(new(taken), isLast != function.Reversed), rows, null));
                // By the places the rows have in the order of the keys: those tied there have one.
                using NativeArray<int> ranks = new(_rows);
                using (SortColumns by = new(keys.Select(k => Array(new(k.Register, k.Type))), threads))
                using (RowPartitions ordered = RowPartitions.Of([], by.Columns, [.. keys.Select(static k => k.Order)], _rows, threads))
                {
                    int* rankOf = ranks.Pointer, order = ordered.Order, ties = ordered.PeerStarts;
                    for (int tie = 0; tie < ordered.PeerCount; tie++)
                    {
                        for (int place = ties[tie]; place < ties[tie + 1]; place++) rankOf[order[place]] = isLast ? -tie : tie;
                    }
                }
                RankedRow best = new(ranks.Pointer, new(taken), isLast != function.Reversed);
                return Rows(input, rows => Fold<RankedRow, int, int>(function, around, best, rows, null));
            }
            if (of.Picks)
            {
                // From the other end the first one is the last.
                RowOf fold = new(new(kind.IsFirstNonNull || kind.IsLastNonNull ? valid : null), last: (kind.IsLast || kind.IsLastNonNull) != function.Reversed);
                return Rows(input, rows =>
                {
                    if (around.Frames is { } frames && (valid == null || kind.IsFirst || kind.IsLast)) frames.Edges(kind.IsLast || kind.IsLastNonNull, rows, threads);
                    else Fold<RowOf, int, int>(function, around, fold, rows, null);
                });
            }
            if (kind.IsCount && valid == null && _carried is null) return Written<uint>(null, column => Sizes(column.Values));
            if (kind.IsCount) return Folded<ValueCount, uint, uint>(new(new(valid)), nullable: false);
            if (input.Storage == StorageType.Views)
            {
                TextExtreme fold = new(input, new(valid), Extrema.IsGreatest(kind));
                return Rows(input, rows =>
                {
                    Fold<TextExtreme, int, int>(function, around, fold, rows, null);
                    if (!function.NullWhereInputIs || valid == null) return;
                    ValidRows own = new(valid);
                    RowPartitions.Each(_rows, threads, (start, end) =>
                    {
                        for (int i = start; i < end; i++) rows[i] = own[i] ? rows[i] : -1;
                    });
                });
            }
            if (input.Storage == StorageType.Bit)
            {
                byte* bytes = result.Lasting.RentPointer<byte>(_rows);
                Masks.ToBytes(input.Bits, _rows, new(bytes, _rows));
                return kind.IsSum || kind.IsSumOrNull ? Folded<IntegerSum<byte, uint>, Total<long>, uint>(new(bytes, new(valid), kind.IsSumOrNull), nullable: !kind.IsSum)
                    : Extrema.Visit<ExtremeOf, byte, WindowColumn>(kind, floating: false, new(this, function, around, bytes, valid, bits: true));
            }
            if (of.Relates)
            {
                if (!NestedBlocks.Pairs(input, result.Lasting, out double* y, out double* x, out ulong* both))
                {
                    // No row has a pair, and none is read.
                    Span<ulong> none = new(both = result.Lasting.RentPointer<ulong>(Masks.Words(_rows)), Masks.Words(_rows));
                    none.Clear();
                }
                return Folded<Related, Regression, double>(new(y, x, new(both), Aggregate.MeasureOf(kind)), nullable: true);
            }
            if (of.Measures)
            {
                NumberStatistic statistic = Aggregate.StatisticOf(kind);
                double* numbers = (double*)input.Values;
                return Aggregate.IsOfShape(statistic) ? Folded<Measured<Shape>, Shape, double>(new(numbers, new(valid), statistic), nullable: true)
                    : Folded<Measured<Tally>, Tally, double>(new(numbers, new(valid), statistic), nullable: true);
            }
            return ValueTypes.Visit<Numbers, WindowColumn>(of.InputType, new(this, function, around, input, valid));

            void Sizes(uint* counts)
            {
                if (around.Frames is { } frames) frames.Sizes(counts, threads);
                else WindowRanks.Rows(partitions, function.Span, counts, threads);
            }

            WindowColumn Folded<TFold, TState, TValue>(TFold fold, bool nullable, bool bits = false) where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged =>
                of.Distinct ? FoldedOnce<TFold, TState, TValue>(function, around, fold) : this.Folded<TFold, TState, TValue>(function, around, fold, nullable, valid, bits);
        }

        private readonly struct Numbers(WindowWork work, WindowFunction function, Around around, ColumnBlock input, ulong* valid) : INumericVisitor<WindowColumn>
        {
            public WindowColumn Visit<T>(bool floating) where T : unmanaged, INumber<T>
            {
                Aggregate of = function.Of;
                AggKind kind = of.Kind;
                T* values = (T*)input.Values;
                if (kind is AggKind.Std std) return Folded<Spread<T>, Deviation, double>(new(values, new(valid), std.ddof, root: true), nullable: true);
                if (kind is AggKind.Var var) return Folded<Spread<T>, Deviation, double>(new(values, new(valid), var.ddof, root: false), nullable: true);
                if (kind.IsMean) return Folded<RealSum<T, double>, Total<double>, double>(new(values, new(valid), orNull: true, mean: true), nullable: true);
                if (kind.IsSum || kind.IsSumOrNull)
                {
                    bool orNull = kind.IsSumOrNull;
                    if (typeof(T) == typeof(Int128)) return Folded<DecimalSum<Int128>, WideTotal, Int128>(new((Int128*)input.Values, new(valid), orNull, () => AggregateTable.TooLarge(of.Shown)), orNull);
                    if (typeof(T) == typeof(long) && of.InputType is Decimal64Type) return Folded<DecimalSum<long>, WideTotal, Int128>(new((long*)input.Values, new(valid), orNull, () => AggregateTable.TooLarge(of.Shown)), orNull);
                    if (floating) return Folded<RealSum<T, T>, Total<double>, T>(new(values, new(valid), orNull, mean: false), orNull);
                    return StorageTypes.Of(of.Type) switch // the sum wraps in its type
                    {
                        StorageType.Int32 => Folded<IntegerSum<T, int>, Total<long>, int>(new(values, new(valid), orNull), orNull),
                        StorageType.UInt32 => Folded<IntegerSum<T, uint>, Total<long>, uint>(new(values, new(valid), orNull), orNull),
                        StorageType.UInt64 => Folded<IntegerSum<T, ulong>, Total<long>, ulong>(new(values, new(valid), orNull), orNull),
                        _ => Folded<IntegerSum<T, long>, Total<long>, long>(new(values, new(valid), orNull), orNull),
                    };
                }
                return Extrema.Visit<ExtremeOf, T, WindowColumn>(kind, floating, new(work, function, around, values, valid, bits: false));
            }

            private WindowColumn Folded<TFold, TState, TValue>(TFold fold, bool nullable) where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged =>
                function.Of.Distinct ? work.FoldedOnce<TFold, TState, TValue>(function, around, fold) : work.Folded<TFold, TState, TValue>(function, around, fold, nullable, valid, bits: false);
        }

        // The least or the greatest of numbers, or of booleans as the bytes 0 and 1 (`bits`: read as bits again).
        private readonly struct ExtremeOf(WindowWork work, WindowFunction function, Around around, void* values, ulong* valid, bool bits) : IExtremumVisitor<WindowColumn>
        {
            public WindowColumn Visit<T, TPick>(bool floating) where T : unmanaged, INumber<T> where TPick : struct, IExtremum =>
                work.Folded<Extreme<T, TPick>, Found<T>, T>(function, around, new((T*)values, new(valid)), nullable: true, valid, bits);
        }

        // Where every row reads one at least, all have a value without nulls (a variance wants more than one).
        private WindowColumn Folded<TFold, TState, TValue>(WindowFunction function, Around around, TFold fold, bool nullable, ulong* valid, bool bits)
            where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
        {
            ValuesColumn<TValue> column = new(_rows, nullable && (valid != null || function.Of.Spreads || function.Of.Relates || function.Of.Measures || around.Frames is { HoldsRow: false }) && !function.NullWhereInputIs, function.NullWhereInputIs ? valid : null) { AsBits = bits };
            return Made(column, c => Fold<TFold, TState, TValue>(function, around, fold, c.Values, c.Valid));
        }

        private void Fold<TFold, TState, TValue>(WindowFunction function, Around around, TFold fold, TValue* values, byte* valid)
            where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
        {
            if (around.Frames is { } frames) WindowFolds.Run<TFold, TState, TValue>(around.Partitions, frames, fold, values, valid, threads);
            else WindowFolds.Run(around.Partitions, function.Span, fold, values, valid, threads, _carried is null ? null : (StrongBox<TState>)(_carried.State ??= new StrongBox<TState>(fold.None)));
        }

        private ValuesColumn<T> Written<T>(ulong* mask, Action<ValuesColumn<T>> write) where T : unmanaged => Made(new ValuesColumn<T>(_rows, nullable: false, mask), write);

        private RowsColumn Rows(ColumnBlock input, RowsOf write) => Made(new RowsColumn(input, _rows), column => write(column.Rows));

        private delegate void RowsOf(int* rows);

        private static TColumn Made<TColumn>(TColumn column, Action<TColumn> write) where TColumn : WindowColumn
        {
            try
            {
                write(column);
                return column;
            }
            catch
            {
                column.Dispose();
                throw;
            }
        }
    }

    private WindowOrder[] Orders => orders;

    private WindowFunction[] Functions => functions;

    private int Columns => columns.Length;

    private IReadOnlySet<int>? Read => read;
}

/// <summary>The rows of a batch, which it disposes, and columns worked out for each of them.</summary>
internal sealed class WindowRows : IRowBlocks
{
    private readonly KeptRows _kept;
    private readonly int[] _at;
    private readonly WindowColumn?[] _computed;
    private readonly List<IDisposable> _held = [];

    /// <param name="batch">The batch, its own from now on (unless this throws).</param>
    /// <param name="at">Where each of the first columns lies in it; -1: it is not read.</param>
    /// <param name="computed">How many columns come behind those.</param>
    public WindowRows(RecordBatch batch, int[] at, int computed)
    {
        (_at, _computed) = (at, new WindowColumn?[computed]);
        _kept = new(batch);
    }

    public int Rows => _kept.Rows;

    public long LeastBytes => _kept.LeastBytes + _computed.Sum(static c => c?.LeastBytes ?? 0);

    /// <summary>Memory that lives as long as the rows.</summary>
    public BlockScratch Lasting { get; } = new();

    /// <summary>A column of the batch, all of it.</summary>
    public ColumnBlock Whole(int input) => _kept.Block(input, 0, _kept.Rows, Lasting);

    /// <summary>Some rows of a column of the batch.</summary>
    public ColumnBlock Kept(int input, int start, int length, BlockScratch scratch) => _kept.Block(input, start, length, scratch);

    /// <summary>Gives the computed column <paramref name="number"/>, which is the rows' from now on.</summary>
    public void Set(int number, WindowColumn column) => _computed[number] = column;

    /// <summary>Keeps what a column reads until the rows are gone.</summary>
    public void Hold(IDisposable memory) => _held.Add(memory);

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) =>
        column < _at.Length ? _kept.Block(_at[column], start, length, scratch) : _computed[column - _at.Length]!.Block(start, length, scratch);

    public long Items(int column, int start, int length) => column < _at.Length ? _kept.Items(_at[column], start, length) : _computed[column - _at.Length]?.Items(start, length) ?? 0;

    public void Dispose()
    {
        foreach (WindowColumn? column in _computed) column?.Dispose();
        foreach (IDisposable memory in _held) memory.Dispose();
        _kept.Dispose();
        Lasting.Dispose();
    }
}
