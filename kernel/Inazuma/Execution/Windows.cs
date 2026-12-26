using System.Collections.Concurrent;
using System.Numerics;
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
}

/// <summary>
/// Which rows of its partition a row reads: those from <paramref name="Start"/> to <paramref name="Finish"/> away from it, both with it, null being the partition's end on that side.
/// </summary>
internal sealed record FrameDistances(FrameUnit Unit, long? Start, long? Finish);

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

    /// <summary>Whether it depends on the order of the rows within their partition.</summary>
    public bool ReadsOrder => !OfWhole || Of.Picks;

    /// <summary>Whether it takes all rows of a partition alike: it can be worked out as a grouping's aggregates are.</summary>
    public bool OfWhole => Kind == WindowKind.Aggregate && Span == WindowSpan.Partition && Frame is null;

    /// <summary>Whether it gives the same values as <paramref name="other"/>, whatever their texts.</summary>
    public bool IsSame(WindowFunction other) => this with { Of = other.Of } == other && Of.Input == other.Of.Input && Of.Kind.Equals(other.Of.Kind) && Of.Distinct == other.Of.Distinct;
}

/// <summary>Rows equal in <paramref name="PartitionBy"/> (none: all) in the order of <paramref name="OrderBy"/> (none: as they came).</summary>
internal sealed record WindowOrder(KeptColumn[] PartitionBy, (KeptColumn Column, SortKey Order)[] OrderBy);

/// <summary>All rows as they come, and behind their columns one for each of <paramref name="functions"/>: values worked out over other rows.</summary>
internal sealed class WindowSink(KeptColumn[] columns, WindowOrder[] orders, WindowFunction[] functions, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) != false)
        .Concat(functions.Where((_, f) => IsRead(read, columns.Length + f)).SelectMany(f => InputsOf(f, orders[f.Order]))).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= [.. _inputs.Select(static c => c.Register)];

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
        [.. order.PartitionBy, .. order.OrderBy.Select(static o => o.Column), .. function.Of.Input < 0 ? (KeptColumn[])[] : [new(function.Of.Input, Kept(function.Of.InputType))]];

    // As a batch keeps it: strings as views.
    private static IArrowType Kept(IArrowType type) => type switch
    {
        StringType => StringViewType.Default,
        BinaryType => BinaryViewType.Default,
        _ => type,
    };

    private sealed class Gathering(WindowSink sink) : IGathering, IOrderedSink
    {
        private readonly RowGatherer _rows = new(sink._inputs);

        public Schema Schema => _rows.Schema;

        public long MostRows => _rows.MostRows;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => _rows.Append(columns, length, scratch, share);

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true) =>
            _rows.Append(columns, length, keep, kept, scratch, share);

        public void Append(RecordBatch piece) => _rows.Append(piece);

        public IRowBlocks? Finish(int threads, StopFlag stop)
        {
            RecordBatch batch = _rows.Take(threads);
            WindowRows? rows = null;
            bool done = false;
            try
            {
                rows = new(batch, [.. sink.Positions()], sink.Functions.Length);
                done = new WindowWork(sink, batch, rows, threads, stop).Run();
                if (!done) return null;
                Dispose();
                return rows;
            }
            finally
            {
                if (rows is null) batch.Dispose();
                else if (!done) rows.Dispose();
            }
        }

        public void Dispose() => _rows.Dispose();
    }

    private IEnumerable<int> Positions() => columns.Select((column, c) => IsRead(read, c) ? At(column) : -1);

    private int At(KeptColumn column) => Inputs.IndexOf(column.Register);

    /// <summary>One run's: the columns of the functions, worked out one order of the rows after another.</summary>
    private sealed unsafe class WindowWork(WindowSink sink, RecordBatch batch, WindowRows result, int threads, StopFlag stop)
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
                    int by = function.Function.Of.Distinct || function.Function.Of.Collects || function.Function.ReadsOrder && shared != o ? -1 : shared;
                    (by < 0 ? grouped : sorted[by]).Add(function);
                }
                // A median or a quantile is picked from a partition's values in their own order, whatever that of its rows: by a grouping always.
                List<(int, WindowFunction)> collecting = [.. grouped.Where(static f => f.Item2.Of.Collects)];
                if (collecting.Count > 0)
                {
                    grouped.RemoveAll(static f => f.Item2.Of.Collects);
                    if (Grouped(_orders[o], collecting) is null) return false;
                }
                if (grouped.Count == 0) continue;
                if (_orders[o].OrderBy.Length > 0) sorted[o].AddRange(grouped);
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
                }
                finally
                {
                    reversed?.Dispose();
                    foreach (RowFrames frames in known.Values) frames.Dispose();
                }
            }
            return true;
        }

        private IArrowArray Array(KeptColumn column) => batch.Column(sink.At(column));

        private ref readonly ColumnBlock Block(int register)
        {
            ref ColumnBlock? block = ref _blocks[sink.Inputs.IndexOf(register)];
            block ??= result.Whole(sink.Inputs.IndexOf(register));
            return ref Nullable.GetValueRefOrDefaultRef(in block);
        }

        private RowFrames Frames(FrameDistances distances, WindowOrder order, RowPartitions partitions)
        {
            var (unit, start, finish) = distances;
            if (unit.IsRows) return RowFrames.OfRows(partitions, start, finish);
            if (unit.IsGroups) return RowFrames.OfPeers(partitions, start, finish, threads);
            var (key, by) = order.OrderBy.Single();
            ColumnBlock keys = Block(key.Register);
            return ValueTypes.Visit<Distant, RowFrames>(key.Type, new(partitions, keys, Valid(keys), by.Descending, start, finish, threads));
        }

        private readonly struct Distant(RowPartitions partitions, ColumnBlock keys, ulong* valid, bool descending, long? start, long? finish, int threads) : INumericVisitor<RowFrames>
        {
            public RowFrames Visit<T>(bool floating) where T : unmanaged, INumber<T> =>
                RowFrames.OfValues(partitions, (T*)keys.Values, new(valid), descending, start, finish, threads);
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

        /// <summary>The functions' columns by the group of each row; false where there are too many groups, null once no one wants them.</summary>
        private bool? Grouped(WindowOrder order, List<(int At, WindowFunction Function)> functions)
        {
            // What only a grouping does is done by one, however many groups there are.
            bool must = functions.Any(static f => f.Function.Of.Distinct || f.Function.Of.Collects);
            int most = must ? int.MaxValue : MostGroups;
            AggregateSink aggregates = new([.. order.PartitionBy.Select(static k => new GroupKey(k.Register, k.Type, ValueTypes.IsBytes(k.Type) ? StorageType.Views : StorageTypes.Carried(k.Type) ?? StorageTypes.Of(k.Type)))],
                [.. functions.Select(static f => f.Function.Of)], inOrder: false);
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
                        if (lane.Table.Groups > (probed && !must ? ProbedRows / 4 * 3 : most)) Volatile.Write(ref many, true);
                    }
                }, static _ => { });
                if (stop.IsSet) return null;
                if (many) return false;
                Lane[] parts = [.. lanes];
                foreach (Lane part in parts.AsSpan(1))
                {
                    part.Map.Reserve(Math.Max(1, part.Table.Groups));
                    parts[0].Table.Merge(part.Table, part.Map.AsSpan(0, part.Table.Groups));
                }
                if (groupOf != null && parts.Length > 1) WorkGroup.For(0, chunks, threads, c =>
                {
                    if (laneOf[c] == parts[0]) return;
                    int* map = laneOf[c].Map.Pointer;
                    for (int i = c * RowPartitions.ChunkRows, end = (int)Math.Min(_rows, (long)i + RowPartitions.ChunkRows); i < end; i++) groupOf[i] = map[groupOf[i]];
                });
                AggregateTable all = parts[0].Take();
                result.Hold(all);
                IRowBlocks groups = all.Finish(threads, stop);
                for (int f = 0; f < functions.Count; f++)
                    result.Set(functions[f].At, new GroupsColumn(groups.Block(order.PartitionBy.Length + f, 0, groups.Rows, result.Lasting), groupOf));
                if (ids is not null) result.Hold(ids);
                ids = null;
                return true;
            }
            finally
            {
                ids?.Dispose();
                foreach (Lane lane in lanes) lane.Dispose();
            }
        }

        private const int Step = 2048;

        // -----------------------------------------------------------------------------------------------------------
        // Over the rows of each partition together

        /// <summary>The rows in their partitions, and the frames of them that a function reads, if it does.</summary>
        private sealed record Around(RowPartitions Partitions, RowFrames? Frames);

        private WindowColumn Sorted(WindowFunction function, Around around)
        {
            Aggregate of = function.Of;
            RowPartitions partitions = around.Partitions;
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
            if (kind.IsCount && valid == null) return Written<uint>(null, column => Sizes(column.Values));
            if (kind.IsCount) return Folded<ValueCount, uint, uint>(new(new(valid)), nullable: false);
            if (input.Storage == StorageType.Views)
            {
                TextExtreme fold = new(input, new(valid), greatest: kind.IsMax || kind.IsMaxNanLargest);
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
                    : kind.IsMin || kind.IsMinNanLargest ? Folded<Extreme<byte, AggregateKernels.Least>, Found<byte>, byte>(new(bytes, new(valid)), nullable: true, bits: true)
                    : Folded<Extreme<byte, AggregateKernels.GreatestNanLargest>, Found<byte>, byte>(new(bytes, new(valid)), nullable: true, bits: true);
            }
            return ValueTypes.Visit<Numbers, WindowColumn>(of.InputType, new(this, function, around, input, valid));

            void Sizes(uint* counts)
            {
                if (around.Frames is { } frames) frames.Sizes(counts, threads);
                else WindowRanks.Rows(partitions, function.Span, counts, threads);
            }

            WindowColumn Folded<TFold, TState, TValue>(TFold fold, bool nullable, bool bits = false) where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged =>
                this.Folded<TFold, TState, TValue>(function, around, fold, nullable, valid, bits);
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
                    if (typeof(T) == typeof(Int128)) return Folded<DecimalSum, WideTotal, Int128>(new((Int128*)input.Values, new(valid), orNull, TooLarge(of.Shown)), orNull);
                    if (floating) return Folded<RealSum<T, T>, Total<double>, T>(new(values, new(valid), orNull, mean: false), orNull);
                    return StorageTypes.Of(of.Type) switch // the sum wraps in its type
                    {
                        StorageType.Int32 => Folded<IntegerSum<T, int>, Total<long>, int>(new(values, new(valid), orNull), orNull),
                        StorageType.UInt32 => Folded<IntegerSum<T, uint>, Total<long>, uint>(new(values, new(valid), orNull), orNull),
                        StorageType.UInt64 => Folded<IntegerSum<T, ulong>, Total<long>, ulong>(new(values, new(valid), orNull), orNull),
                        _ => Folded<IntegerSum<T, long>, Total<long>, long>(new(values, new(valid), orNull), orNull),
                    };
                }
                // Without NaN the two orders are one.
                return kind.IsMin ? Extreme<T, AggregateKernels.Least>()
                    : kind.IsMax ? floating ? Extreme<T, AggregateKernels.Greatest>() : Extreme<T, AggregateKernels.GreatestNanLargest>()
                    : kind.IsMinNanLargest ? floating ? Extreme<T, AggregateKernels.LeastNanLargest>() : Extreme<T, AggregateKernels.Least>()
                    : Extreme<T, AggregateKernels.GreatestNanLargest>();
            }

            private WindowColumn Extreme<T, TPick>() where T : unmanaged, INumber<T> where TPick : struct, IExtremum =>
                Folded<Extreme<T, TPick>, Found<T>, T>(new((T*)input.Values, new(valid)), nullable: true);

            private WindowColumn Folded<TFold, TState, TValue>(TFold fold, bool nullable) where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged =>
                work.Folded<TFold, TState, TValue>(function, around, fold, nullable, valid, bits: false);

            private static Func<Exception> TooLarge(ScalarExpr shown) => () => new OverflowException($"A total has more than the {DecimalMath.MaxDigits} digits a decimal holds: {ExactExpressions.Text(shown)}");
        }

        // Where every row reads one at least, all have a value without nulls (a variance wants more than one).
        private WindowColumn Folded<TFold, TState, TValue>(WindowFunction function, Around around, TFold fold, bool nullable, ulong* valid, bool bits)
            where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
        {
            ValuesColumn<TValue> column = new(_rows, nullable && (valid != null || function.Of.Spreads || around.Frames is { HoldsRow: false }) && !function.NullWhereInputIs, function.NullWhereInputIs ? valid : null) { AsBits = bits };
            return Made(column, c => Fold<TFold, TState, TValue>(function, around, fold, c.Values, c.Valid));
        }

        private void Fold<TFold, TState, TValue>(WindowFunction function, Around around, TFold fold, TValue* values, byte* valid)
            where TFold : struct, IFold<TState, TValue> where TState : unmanaged where TValue : unmanaged
        {
            if (around.Frames is { } frames) WindowFolds.Run<TFold, TState, TValue>(around.Partitions, frames, fold, values, valid, threads);
            else WindowFolds.Run<TFold, TState, TValue>(around.Partitions, function.Span, fold, values, valid, threads);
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
        _kept = new(batch, [.. Enumerable.Range(0, batch.ColumnCount)]);
    }

    public int Rows => _kept.Rows;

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

    public void Dispose()
    {
        foreach (WindowColumn? column in _computed) column?.Dispose();
        foreach (IDisposable memory in _held) memory.Dispose();
        _kept.Dispose();
        Lasting.Dispose();
    }
}
