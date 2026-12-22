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
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Inazuma.Execution;

/// <summary>A key rows are grouped by: its register, the type of its values and how they are stored.</summary>
internal readonly record struct GroupKey(int Register, IArrowType Type, StorageType Storage);

/// <summary>
/// An aggregate of the values of a register (-1: of the rows). <paramref name="Digits"/> are the most an unscaled
/// decimal of its input has; <paramref name="Shown"/> is what it computes, in the plan's own columns.
/// </summary>
internal sealed record Aggregate(AggKind Kind, int Input, IArrowType InputType, int Digits, IArrowType Type, ScalarExpr Shown)
{
    /// <summary>Whether equal values count once (of a Count; null is none).</summary>
    public bool Distinct { get; init; }
}

/// <summary>
/// The rows in groups of equal keys (without keys: one group, also of no rows) and aggregates of each: the columns of the
/// next stage are the keys, then the aggregates. The groups come in order of first appearance where <paramref name="inOrder"/>
/// asks for it, else in any.
/// </summary>
internal sealed class AggregateSink(GroupKey[] keys, Aggregate[] aggregates, bool inOrder, IReadOnlySet<int>? read = null) : StageSink
{
    public GroupKey[] Keys => keys;

    public Aggregate[] Aggregates => aggregates;

    /// <summary>Whether anyone reads an aggregate.</summary>
    public bool Reads(int aggregate) => read?.Contains(keys.Length + aggregate) != false;

    /// <summary>Whether the groups must come in order of first appearance.</summary>
    public bool InOrder => inOrder && keys.Length > 0;

    public override int[] Inputs => field ??=
        [.. keys.Select(static k => k.Register).Concat(aggregates.Where((a, i) => a.Input >= 0 && Reads(i)).Select(static a => a.Input)).Distinct()];

    public override StageSink Pruned(IReadOnlySet<int> read) => new AggregateSink(keys, aggregates, inOrder, read);

    public override IGathering Start() => new AggregateTable(this);

    public override bool Merges => true;
}

/// <summary>
/// The groups seen so far and what their aggregates need: the rows of each, the nulls of each input, and sums and
/// extremes by kind. Counts are rows less nulls, and an aggregate over no values is told by them; equal states are kept
/// once. One thread's at a time; what it holds as rows any number may read. Groups are numbered as they appear; of rows
/// that came by morsels the first row of each group is known too where their order is asked for, and they are put in it at the end.
/// </summary>
internal sealed unsafe class AggregateTable : IPartialGathering, IRowBlocks
{
    private readonly AggregateSink _sink;
    private readonly int[] _keyInputs; // where each key and
    private readonly int[] _inputs;    // each aggregate's values lie among the blocks appended (-1: it has none, or is not read)
    private readonly IArrowType[] _keyTypes;
    private readonly KeyGroups? _groups;
    private int[]? _starts; // once it is partitioned: where the groups of each partition start
    private readonly NativeArray<long> _rows = new();
    private readonly NativeArray<long>?[] _nulls; // by input; null: it has none so far
    private readonly WideSums _wide = new();
    private readonly Sums<long> _longs = new();
    private readonly Sums<double> _doubles = new();
    private readonly List<Extremes> _extremes = [];
    private readonly List<Distincts> _distincts = [];
    private NativeArray<Int128>? _firsts; // the first row of each group in the order of all: its morsel's number, then its own there; null: they are numbered in it
    private Int128 _row;         // the next row's place in it
    private long _newest = -1;  // the last morsel begun so far: a later one opens groups, and is the first row of no other
    private bool _late;         // whether the rows at hand are of one before that
    private readonly int[] _states; // where each aggregate's state is among those of its kind
    private int _count; // the groups whose states are there

    public AggregateTable(AggregateSink sink) : this(sink, sink.Keys.Length > 0 ? new(sink.Keys.Length) : null)
    {
    }

    private AggregateTable(AggregateSink sink, KeyGroups? groups)
    {
        _sink = sink;
        _keyInputs = [.. sink.Keys.Select(k => sink.Inputs.IndexOf(k.Register))];
        _keyTypes = [.. sink.Keys.Select(static k => k.Type)];
        _inputs = [.. sink.Aggregates.Select((a, i) => a.Input >= 0 && sink.Reads(i) ? sink.Inputs.IndexOf(a.Input) : -1)];
        _nulls = new NativeArray<long>?[sink.Inputs.Length];
        _states = [.. sink.Aggregates.Select((a, i) => _inputs[i] < 0 ? -1 : StateOf(a, _inputs[i]))];
        _groups = groups;
        if (_groups is null) Grow(1);
    }

    private int StateOf(Aggregate aggregate, int input)
    {
        AggKind kind = aggregate.Kind;
        if (aggregate.Distinct)
        {
            int counted = _distincts.FindIndex(d => d.Input == input);
            if (counted >= 0) return counted;
            _distincts.Add(new(input, aggregate.InputType));
            return _distincts.Count - 1;
        }
        if (kind.IsMean) return _doubles.Of(input, ValueTypes.Visit<Converter<double>, Loader<double>>(aggregate.InputType, default));
        if (kind.IsSum || kind.IsSumOrNull)
        {
            return aggregate.InputType switch
            {
                Decimal128Type => _wide.Of(input, aggregate.Digits),
                HalfFloatType or FloatType or DoubleType => _doubles.Of(input, ValueTypes.Visit<Converter<double>, Loader<double>>(aggregate.InputType, default)),
                BooleanType => _longs.Of(input, new BooleanLoader()),
                _ => _longs.Of(input, ValueTypes.Visit<Converter<long>, Loader<long>>(aggregate.InputType, default)),
            };
        }
        if (kind.IsCount || kind.IsLen) return -1;
        int known = _extremes.FindIndex(e => e.Input == input && e.Kind.Equals(kind));
        if (known >= 0) return known;
        _extremes.Add(ValueTypes.Visit<ExtremesOf, Extremes>(aggregate.InputType, new(kind, input)));
        return _extremes.Count - 1;
    }

    public void Begin(long number, IPartialGathering? after = null)
    {
        if (!_sink.InOrder) return;
        if (_firsts is null)
        {
            _firsts = new();
            Extend(_firsts, 0, _count, Int128.MaxValue);
        }
        _late = number < _newest;
        _newest = Math.Max(_newest, number);
        _row = after is AggregateTable before ? before._row : (Int128)number << 64;
    }

    // Where in the order of all rows the groups of these begin.
    private void Place(int* groups, int only, int length, int known)
    {
        Int128* firsts = Pointer(_firsts!);
        if (groups == null) firsts[only] = Int128.Min(firsts[only], _row);
        else if (_late) for (int i = 0; i < length; i++) firsts[groups[i]] = Int128.Min(firsts[groups[i]], _row + i);
        else
        {
            for (int i = 0, next = known; next < _count; i++)
            {
                if (groups[i] == next) firsts[next++] = _row + i;
            }
        }
        _row += length;
    }

    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        // The group of each row, or the one group of them all.
        int* groups = null;
        int only = 0, known = _count;
        if (_groups is not null)
        {
            Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(_keyInputs.Length);
            bool constant = true;
            for (int k = 0; k < keys.Length; k++)
            {
                keys[k] = columns[_keyInputs[k]];
                constant &= keys[k].Encoding == BlockEncoding.Constant || keys[k].Storage == StorageType.Null;
            }
            if (constant)
            {
                foreach (ref ColumnBlock key in keys) key.Length = 1;
                _groups.Assign(keys, _keyTypes, new(ref only), scratch);
            }
            else
            {
                groups = scratch.RentPointer<int>(length);
                _groups.Assign(keys, _keyTypes, new(groups, length), scratch);
            }
            Grow(_groups.Count);
            if (_firsts is not null) Place(groups, only, length, known);
        }
        if (groups == null) _rows.At(only) += length;
        else AggregateKernels.Count(groups, length, Pointer(_rows));
        for (int i = 0; i < _nulls.Length; i++) CountNulls(i, columns[i], groups, only, scratch);
        _wide.Add(columns, groups, only, length, scratch);
        _longs.Add(columns, groups, only, length, scratch);
        _doubles.Add(columns, groups, only, length, scratch);
        foreach (Extremes extremes in _extremes) extremes.Add(columns[extremes.Input], groups, only, length, scratch);
        foreach (Distincts distincts in _distincts) distincts.Add(columns[distincts.Input], groups, only, length, scratch);
    }

    public void Merge(IPartialGathering other)
    {
        AggregateTable from = (AggregateTable)other;
        Merge(from, 0, from._count);
        from.Clear();
    }

    // Takes in the groups of another table from `first` to before `end`.
    private void Merge(AggregateTable other, int first, int end)
    {
        if (first == end) return;
        // The group here of each group there.
        using NativeArray<int> map = new(end - first);
        Span<int> groups = map.AsSpan(0, end - first);
        if (_groups is null) groups[0] = 0;
        else
        {
            _groups.Merge(other._groups!, first, groups);
            Grow(_groups.Count);
        }
        Add(_rows, other._rows, groups, first);
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (other._nulls[i] is { } nulls) Add(NullsOf(i), nulls, groups, first);
        }
        _wide.Merge(other._wide, groups, first);
        _longs.Merge(other._longs, groups, first);
        _doubles.Merge(other._doubles, groups, first);
        for (int i = 0; i < _extremes.Count; i++) _extremes[i].Merge(other._extremes[i], groups, first);
        for (int i = 0; i < _distincts.Count; i++) _distincts[i].Merge(other._distincts[i], groups, first);
        if (other._firsts is { } firsts)
        {
            if (_firsts is null) Extend(_firsts = new(), 0, _count, Int128.MaxValue);
            for (int g = 0; g < groups.Length; g++) _firsts.At(groups[g]) = Int128.Min(_firsts.At(groups[g]), firsts.At(first + g));
            _newest = Math.Max(_newest, other._newest);
        }

        static void Add(NativeArray<long> counts, NativeArray<long> others, ReadOnlySpan<int> groups, int first)
        {
            for (int g = 0; g < groups.Length; g++) counts.At(groups[g]) += others.At(first + g);
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Many groups: small tables, each put in order of partitions once it is full, then merged a partition at a time

    public bool Partitions => _groups is not null;

    public void Partition()
    {
        using NativeArray<int> order = new(Math.Max(1, _count));
        Span<int> groups = order.AsSpan(0, _count);
        _starts = new int[KeyGroups.Partitions + 1];
        _groups!.Partition(groups, _starts);
        foreach (Distincts distincts in _distincts) distincts.Seal(groups);
        Renumber(groups);
    }

    /// <summary>The groups a table takes in at a time where that can be chosen: what stays in a thread's cache.</summary>
    private const int GroupsAtOnce = 16384;

    /// <summary>What comes after this table, full: another one, or where grouping hardly makes fewer of the rows, those as they are (<see cref="PartitionedRows"/>).</summary>
    public IPartialGathering Next()
    {
        // Groups in order are placed by their rows' numbers, which partitioned rows no longer have.
        return _sink.InOrder || Shrinks ? new AggregateTable(_sink) : new PartitionedRows(_sink);
    }

    public bool Shrinks
    {
        get
        {
            long rows = 0;
            foreach (long group in _rows.AsSpan(0, _count)) rows += group;
            return rows >= 2L * _count;
        }
    }

    public IGathering? Combine(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        if (Merged(parts, threads, stop, partitioned: false) is not { } tables) return null;
        try
        {
            return tables.Length == 0 ? new AggregateTable(_sink) : Concatenated(_sink, tables, threads);
        }
        finally
        {
            foreach (AggregateTable table in tables) table.Dispose();
        }
    }

    public IReadOnlyList<IPartialGathering>? Condense(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop) => Merged(parts, threads, stop, partitioned: true);

    // A table for each range of partitions, with what the parts have of it; those without groups are left out.
    private AggregateTable[]? Merged(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop, bool partitioned)
    {
        long held = parts.Sum(static p => (long)p.Rows);
        // Neighbouring partitions together: enough of them for every thread, none larger than need be.
        int ranges = (int)Math.Clamp(held / GroupsAtOnce, Math.Min(4 * threads, KeyGroups.Partitions), KeyGroups.Partitions);
        var merged = new AggregateTable?[ranges];
        bool done = false;
        try
        {
            WorkGroup.For(0, ranges, threads, r =>
            {
                int low = (int)((long)r * KeyGroups.Partitions / ranges), high = (int)((r + 1L) * KeyGroups.Partitions / ranges);
                AggregateTable table = merged[r] = new(_sink);
                foreach (IPartialGathering part in parts)
                {
                    if (stop.IsSet) return;
                    if (part is PartitionedRows rows) rows.AppendTo(table, low, high);
                    else if (part is AggregateTable groups) table.Merge(groups, groups._starts![low], groups._starts[high]);
                }
                if (partitioned) table.Partition();
            });
            if (stop.IsSet) return null;
            done = true;
        }
        finally
        {
            foreach (AggregateTable? table in merged)
            {
                if (!done || table!._count == 0) table?.Dispose();
            }
        }
        foreach (IPartialGathering part in parts) part.Dispose();
        return [.. merged.OfType<AggregateTable>().Where(static t => t._count > 0)];
    }

    // The groups of tables without a key in common, one behind another. No more rows are added to it.
    private static AggregateTable Concatenated(AggregateSink sink, AggregateTable[] parts, int threads)
    {
        long count = parts.Sum(static p => (long)p._count);
        Check(sink, count);
        AggregateTable all = new(sink, KeyGroups.Concatenate([.. parts.Select(static p => p._groups!)], threads));
        try
        {
            all.Reserve(parts, (int)count);
            int[] starts = new int[parts.Length];
            for (int p = 1; p < parts.Length; p++) starts[p] = starts[p - 1] + parts[p - 1]._count;
            WorkGroup.For(0, parts.Length, threads, p => all.Put(parts[p], starts[p]));
            return all;
        }
        catch
        {
            all.Dispose();
            throw;
        }
    }

    // Room for the states of the parts, none of them written.
    private void Reserve(AggregateTable[] parts, int count)
    {
        _count = count;
        _rows.Reserve(count);
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (parts.Any(p => p._nulls[i] is not null)) (_nulls[i] = new())!.Reserve(count);
        }
        _wide.Reserve(count, [.. parts.Select(static p => p._wide)]);
        _longs.Reserve(count);
        _doubles.Reserve(count);
        foreach (Extremes extremes in _extremes) extremes.Reserve(count);
        foreach (Distincts distincts in _distincts) distincts.Reserve(count);
        if (parts.Any(static p => p._firsts is not null)) (_firsts = new()).Reserve(count);
    }

    // The states of a part as those of the groups from `at` on; side by side with others.
    private void Put(AggregateTable part, int at)
    {
        int count = part._count;
        part._rows.AsSpan(0, count).CopyTo(_rows.AsSpan(at));
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (_nulls[i] is not { } nulls) continue;
            if (part._nulls[i] is { } own) own.AsSpan(0, count).CopyTo(nulls.AsSpan(at));
            else nulls.AsSpan(at, count).Clear();
        }
        _wide.Put(part._wide, count, at);
        _longs.Put(part._longs, count, at);
        _doubles.Put(part._doubles, count, at);
        for (int i = 0; i < _extremes.Count; i++) _extremes[i].Put(part._extremes[i], count, at);
        for (int i = 0; i < _distincts.Count; i++) _distincts[i].Put(part._distincts[i], count, at);
        part._firsts?.AsSpan(0, count).CopyTo(_firsts!.AsSpan(at));
    }

    // The groups in another order. No more rows are added.
    private void Renumber(ReadOnlySpan<int> order)
    {
        _groups!.Seal(order);
        _rows.Reorder(order);
        foreach (NativeArray<long>? nulls in _nulls) nulls?.Reorder(order);
        _wide.Reorder(order);
        _longs.Reorder(order);
        _doubles.Reorder(order);
        foreach (Extremes extremes in _extremes) extremes.Reorder(order);
        foreach (Distincts distincts in _distincts) distincts.Reorder(order);
        _firsts?.Reorder(order);
    }

    // No rows yet, the memory kept.
    private void Clear()
    {
        _groups?.Clear();
        _wide.Clear();
        foreach (Distincts distincts in _distincts) distincts.Clear();
        (_count, _newest) = (0, -1);
        if (_groups is null) Grow(1);
    }

    // The nulls of an input by group, counted from now on.
    private NativeArray<long> NullsOf(int input)
    {
        if (_nulls[input] is { } counts) return counts;
        _nulls[input] = counts = new();
        Extend(counts, 0, _count, 0);
        return counts;
    }

    private void CountNulls(int input, in ColumnBlock block, int* groups, int only, BlockScratch scratch)
    {
        if (block.AllValid && block.Encoding != BlockEncoding.Dictionary || !_inputs.Contains(input)) return;
        AggregateKernels.CountNulls(block, groups, Pointer(NullsOf(input)) + only, scratch);
    }

    private void Grow(int count)
    {
        if (count == _count) return;
        Check(_sink, count);
        Extend(_rows, _count, count, 0);
        foreach (NativeArray<long>? nulls in _nulls)
        {
            if (nulls is not null) Extend(nulls, _count, count, 0);
        }
        _wide.Grow(_count, count);
        _longs.Grow(_count, count);
        _doubles.Grow(_count, count);
        foreach (Extremes extremes in _extremes) extremes.Grow(_count, count);
        foreach (Distincts distincts in _distincts) distincts.Grow(_count, count);
        if (_firsts is not null) Extend(_firsts, _count, count, Int128.MaxValue);
        _count = count;
    }

    private static void Check(AggregateSink sink, long groups)
    {
        if (groups * Math.Max(1, sink.Aggregates.Length) > System.Array.MaxLength) throw new NotSupportedException($"{groups} groups of {sink.Aggregates.Length} aggregates are more than a query holds.");
    }

    private static T* Pointer<T>(NativeArray<T> array) where T : unmanaged => (T*)System.Runtime.CompilerServices.Unsafe.AsPointer(ref array.Span.GetPinnableReference()); // native memory

    private static void Extend<T>(NativeArray<T> states, int from, int to, T initial) where T : unmanaged
    {
        states.Grow(to, from);
        states.AsSpan(from, to - from).Fill(initial);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // The groups as rows

    public IRowBlocks Finish(int threads)
    {
        if (_firsts is null) return this;
        // Those of one thread, or of few rows, are in it already.
        bool ordered = true;
        for (int g = 1; ordered && g < _count; g++) ordered = _firsts.At(g - 1) < _firsts.At(g);
        if (ordered)
        {
            _firsts.Dispose();
            _firsts = null;
            return this;
        }
        // The states are put in order, not what is made of them: that is worked out for the groups someone reads.
        using NativeArray<int> order = new(Math.Max(1, _count));
        Span<int> groups = order.AsSpan(0, _count);
        for (int g = 0; g < groups.Length; g++) groups[g] = g;
        _firsts.AsSpan(0, _count).Sort(groups);
        _firsts.Dispose();
        _firsts = null;
        Renumber(groups);
        return this;
    }

    private const int Step = 2048;

    int IPartialGathering.Rows => Math.Max(_count, _distincts.Count == 0 ? 0 : _distincts.Max(static d => d.Pairs));

    int IRowBlocks.Rows => _count;

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
    {
        if (column < _sink.Keys.Length) return _groups!.Keys(column, start, length, _sink.Keys[column].Storage, scratch);
        int number = column - _sink.Keys.Length;
        Aggregate aggregate = _sink.Aggregates[number];
        AggKind kind = aggregate.Kind;
        ReadOnlySpan<long> rows = _rows.AsSpan(start, length), nulls = _inputs[number] >= 0 && _nulls[_inputs[number]] is { } counts ? counts.AsSpan(start, length) : default;
        if (kind.IsLen || kind.IsCount)
        {
            uint* result = scratch.RentPointer<uint>(length);
            ReadOnlySpan<long> distinct = aggregate.Distinct ? _distincts[_states[number]].Counts(start, length) : default;
            for (int i = 0; i < length; i++)
            {
                long values = aggregate.Distinct ? distinct[i] : rows[i] - (nulls.IsEmpty ? 0 : nulls[i]);
                result[i] = values <= uint.MaxValue ? (uint)values : throw new OverflowException($"A count of {values} rows is outside the range of UInt32: {ExactExpressions.Text(aggregate.Shown)}");
            }
            return ColumnBlock.Flat(StorageType.UInt32, result, null, length);
        }
        ColumnBlock block = kind.IsMean ? Means(_states[number], start, rows, nulls, scratch)
            : !kind.IsSum && !kind.IsSumOrNull ? _extremes[_states[number]].Read(start, length)
            : aggregate.InputType switch
            {
                Decimal128Type => _wide.Read(_states[number], start, length, aggregate.Shown, scratch),
                HalfFloatType => _doubles.Read<Half>(_states[number], start, length, scratch),
                FloatType => _doubles.Read<float>(_states[number], start, length, scratch),
                DoubleType => _doubles.Read<double>(_states[number], start, length, scratch),
                _ => StorageTypes.Of(aggregate.Type) switch // the sum wraps in its type
                {
                    StorageType.Int32 => _longs.Read<int>(_states[number], start, length, scratch),
                    StorageType.UInt32 => _longs.Read<uint>(_states[number], start, length, scratch),
                    StorageType.UInt64 => _longs.Read<ulong>(_states[number], start, length, scratch),
                    _ => _longs.Read<long>(_states[number], start, length, scratch),
                },
            };
        if (kind.IsSum) return block;
        // Null over no values.
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        for (int i = 0; i < length; i++) valid[i >> 6] |= (rows[i] > (nulls.IsEmpty ? 0 : nulls[i]) ? 1UL : 0) << (i & 63);
        if (Masks.IsFull(valid, length)) return block;
        fixed (ulong* bits = valid) block.Valid = bits; // scratch: native memory, whose address holds
        return block;
    }

    private ColumnBlock Means(int state, int start, ReadOnlySpan<long> rows, ReadOnlySpan<long> nulls, BlockScratch scratch)
    {
        ColumnBlock means = _doubles.Read<double>(state, start, rows.Length, scratch);
        double* values = (double*)means.Values;
        for (int i = 0; i < rows.Length; i++) values[i] /= rows[i] - (nulls.IsEmpty ? 0 : nulls[i]);
        return means;
    }

    public void Dispose()
    {
        _groups?.Dispose();
        _rows.Dispose();
        foreach (NativeArray<long>? nulls in _nulls) nulls?.Dispose();
        _wide.Dispose();
        _longs.Dispose();
        _doubles.Dispose();
        foreach (Extremes extremes in _extremes) extremes.Dispose();
        foreach (Distincts distincts in _distincts) distincts.Dispose();
        _firsts?.Dispose();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // States

    /// <summary>The values of a block as numbers to add, null rows as 0.</summary>
    private abstract class Loader<T> where T : unmanaged
    {
        public abstract T* Load(in ColumnBlock block, BlockScratch scratch);
    }

    private sealed class NumberLoader<TFrom, T> : Loader<T> where TFrom : unmanaged, INumber<TFrom> where T : unmanaged, INumber<T>
    {
        public override T* Load(in ColumnBlock block, BlockScratch scratch) => AggregateKernels.Values<TFrom, T>(block, T.Zero, scratch);
    }

    private sealed class BooleanLoader : Loader<long>
    {
        public override long* Load(in ColumnBlock block, BlockScratch scratch) => AggregateKernels.Booleans(block, scratch);
    }

    private readonly struct Converter<T> : INumericVisitor<Loader<T>> where T : unmanaged, INumber<T>
    {
        public Loader<T> Visit<TFrom>(bool floating) where TFrom : unmanaged, INumber<TFrom> => new NumberLoader<TFrom, T>();
    }

    /// <summary>Sums of one kind of number, those of a group side by side.</summary>
    private class Sums<T> : IDisposable where T : unmanaged, INumber<T>
    {
        private readonly List<(int Input, Loader<T> Loader)> _columns = [];
        protected NativeArray<T> States { get; } = new();

        /// <summary>The sums of a group.</summary>
        protected int Stride => _columns.Count;

        /// <summary>The number of the sum of an input, a new one when it is not summed yet.</summary>
        public int Of(int input, Loader<T> loader)
        {
            int known = _columns.FindIndex(c => c.Input == input);
            if (known >= 0) return known;
            _columns.Add((input, loader));
            return _columns.Count - 1;
        }

        public virtual void Grow(int from, int to) => Extend(States, from * Stride, to * Stride, T.Zero);

        public void Add(ReadOnlySpan<ColumnBlock> blocks, int* groups, int only, int rows, BlockScratch scratch)
        {
            if (Stride == 0) return;
            T** values = (T**)scratch.RentPointer<nint>(Stride);
            int* bounds = scratch.RentPointer<int>(Stride);
            for (int c = 0; c < Stride; c++)
            {
                ref readonly ColumnBlock block = ref blocks[_columns[c].Input];
                values[c] = _columns[c].Loader.Load(block, scratch);
                bounds[c] = block.Bound;
            }
            Add(values, bounds, groups, only, rows);
        }

        protected virtual void Add(T** values, int* bounds, int* groups, int only, int rows)
        {
            T* states = Pointer(States);
            if (groups != null) AggregateKernels.Add(values, Stride, groups, rows, states);
            else for (int c = 0; c < Stride; c++) states[(long)only * Stride + c] += AggregateKernels.Sum(values[c], rows, bounds[c]);
        }

        /// <summary>Adds the sums of <paramref name="other"/>: those of its group <c>g</c> to those of <c>groups[g]</c>.</summary>
        public void Merge(Sums<T> other, ReadOnlySpan<int> groups, int first)
        {
            if (Stride == 0) return;
            T* states = Pointer(States), others = Pointer(other.States) + (long)first * Stride;
            for (int g = 0; g < groups.Length; g++)
            {
                T* state = states + (long)groups[g] * Stride;
                for (int c = 0; c < Stride; c++) state[c] += *others++;
            }
        }

        public ColumnBlock Read<TTo>(int state, int start, int length, BlockScratch scratch) where TTo : unmanaged, INumber<TTo>
        {
            TTo* result = scratch.RentPointer<TTo>(length);
            T* states = Pointer(States) + (long)start * Stride + state;
            for (int i = 0; i < length; i++) result[i] = TTo.CreateTruncating(states[(long)i * Stride]);
            return ColumnBlock.Flat(StorageTypes.Of<TTo>(), result, null, length);
        }

        public virtual void Reorder(ReadOnlySpan<int> order) => States.Reorder(order, Stride);

        /// <summary>Room for the sums of <paramref name="count"/> groups, not written.</summary>
        public void Reserve(int count) => States.Reserve(count * Stride);

        /// <summary>The sums of the first <paramref name="count"/> groups of <paramref name="part"/> as those of the groups from <paramref name="at"/> on.</summary>
        public virtual void Put(Sums<T> part, int count, int at) => part.States.AsSpan(0, count * Stride).CopyTo(States.AsSpan(at * Stride));

        public virtual void Dispose() => States.Dispose();
    }

    /// <summary>
    /// Sums of decimals, exact whatever the order: 128 bits, and once some sum might leave them the times each did
    /// (<see cref="AggregateKernels.AddCarrying(ref Int128, ref long, Int128)"/>).
    /// </summary>
    private sealed class WideSums : Sums<Int128>
    {
        /// <summary>The digits of which 2^62 values have a sum of 128 bits.</summary>
        private const int AlwaysFit = 19;

        private readonly List<int> _digits = [];
        private readonly List<UInt128> _reach = []; // what no partial sum is beyond, by the bounds of the blocks added
        private readonly NativeArray<long> _carries = new();
        private bool _carrying;

        public int Of(int input, int digits)
        {
            int state = Of(input, new NumberLoader<Int128, Int128>());
            if (state < _digits.Count) return state;
            _digits.Add(digits);
            _reach.Add(0);
            return state;
        }

        public override void Grow(int from, int to)
        {
            base.Grow(from, to);
            if (_carrying) Extend(_carries, from * Stride, to * Stride, 0);
        }

        protected override void Add(Int128** values, int* bounds, int* groups, int only, int rows)
        {
            for (int c = 0; c < Stride && !_carrying; c++)
            {
                if (_digits[c] <= AlwaysFit) continue;
                if (bounds[c] == 0) bounds[c] = DecimalBlocks.BoundOf(new(values[c], rows));
                UInt128 most = bounds[c] + BitOperations.Log2((uint)rows) + 1 < 127 ? (UInt128)(uint)rows << bounds[c] : UInt128.MaxValue / 2;
                _reach[c] += most;
                if (_reach[c] >= (UInt128)Int128.MaxValue) StartCarrying();
            }
            if (!_carrying)
            {
                base.Add(values, bounds, groups, only, rows);
                return;
            }
            long first = (long)only * Stride;
            for (int c = 0; c < Stride; c++) AggregateKernels.AddCarrying(values[c], groups, rows, Pointer(States) + first + c, Pointer(_carries) + first + c, Stride);
        }

        public void Merge(WideSums other, ReadOnlySpan<int> groups, int first)
        {
            for (int c = 0; c < Stride && !_carrying; c++)
            {
                _reach[c] += other._reach[c]; // each below 2^127
                if (other._carrying || _reach[c] >= (UInt128)Int128.MaxValue) StartCarrying();
            }
            if (!_carrying)
            {
                base.Merge(other, groups, first);
                return;
            }
            Int128* states = Pointer(States), others = Pointer(other.States);
            for (int g = 0; g < groups.Length; g++)
            {
                for (int c = 0; c < Stride; c++)
                {
                    int from = (first + g) * Stride + c, to = groups[g] * Stride + c;
                    ref long carries = ref _carries.At(to);
                    AggregateKernels.AddCarrying(ref states[to], ref carries, others[from]);
                    if (other._carrying) carries += other._carries.At(from);
                }
            }
        }

        public void Reserve(int count, WideSums[] parts)
        {
            Reserve(count);
            _carrying = parts.Any(static p => p._carrying);
            if (_carrying) _carries.Reserve(count * Stride);
        }

        public override void Put(Sums<Int128> part, int count, int at)
        {
            base.Put(part, count, at);
            if (!_carrying) return;
            WideSums wide = (WideSums)part;
            Span<long> carries = _carries.AsSpan(at * Stride, count * Stride);
            if (wide._carrying) wide._carries.AsSpan(0, carries.Length).CopyTo(carries);
            else carries.Clear();
        }

        /// <summary>No sums yet.</summary>
        public void Clear()
        {
            _carrying = false;
            for (int c = 0; c < _reach.Count; c++) _reach[c] = 0;
        }

        private void StartCarrying()
        {
            _carrying = true;
            Extend(_carries, 0, States.Capacity, 0);
        }

        public override void Reorder(ReadOnlySpan<int> order)
        {
            base.Reorder(order);
            if (_carrying) _carries.Reorder(order, Stride);
        }

        public ColumnBlock Read(int state, int start, int length, ScalarExpr shown, BlockScratch scratch)
        {
            ColumnBlock sums = Read<Int128>(state, start, length, scratch);
            var values = (Int128*)sums.Values;
            for (int i = 0; i < length; i++)
            {
                if (!DecimalMath.Fits(values[i], DecimalMath.MaxDigits) || _carrying && _carries.At((start + i) * Stride + state) != 0)
                    throw new OverflowException($"A total has more than the {DecimalMath.MaxDigits} digits a decimal holds: {ExactExpressions.Text(shown)}");
            }
            return sums;
        }

        public override void Dispose()
        {
            base.Dispose();
            _carries.Dispose();
        }
    }

    /// <summary>The distinct values of an input in each group, counted: every pair of a group and a value is kept once.</summary>
    private sealed class Distincts(int input, IArrowType type) : IDisposable
    {
        private readonly KeyGroups _pairs = new(2);
        private readonly IArrowType[] _types = [Int32Type.Default, type];
        private readonly StorageType _storage = ValueTypes.IsBytes(type) ? StorageType.Views : StorageTypes.Of(type);
        private readonly NativeArray<long> _counts = new();
        private readonly NativeArray<int> _groupOf = new(); // of each pair
        private bool _sealed; // the pairs are in order of their groups

        public int Input => input;

        public int Pairs => _pairs.Count;

        public ReadOnlySpan<long> Counts(int start, int length) => _counts.AsSpan(start, length);

        public void Grow(int from, int to) => Extend(_counts, from, to, 0);

        public void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch)
        {
            if (block.Storage == StorageType.Null) return;
            Span<ColumnBlock> pair = scratch.Rent<ColumnBlock>(2);
            pair[0] = ColumnBlock.Flat(StorageType.Int32, groups == null ? &only : groups, null, rows);
            if (groups == null) pair[0].Encoding = BlockEncoding.Constant;
            pair[1] = block;
            int* pairs = scratch.RentPointer<int>(rows);
            int next = _pairs.Count;
            _pairs.Assign(pair, _types, new(pairs, rows), scratch);
            if (next == _pairs.Count) return;
            _groupOf.Grow(_pairs.Count, next);
            Span<ulong> valid = scratch.RentMask(rows);
            bool all = block.LoadValid(valid);
            // Pairs are numbered as they appear: a row brings a new one when its number is the next. One with a null is no value.
            for (int i = 0; next < _pairs.Count; i++)
            {
                if (pairs[i] != next) continue;
                int group = groups == null ? only : groups[i];
                _groupOf.At(next++) = group;
                if (all || (valid[i >> 6] >> (i & 63) & 1) != 0) _counts.At(group)++;
            }
        }

        /// <summary>Takes in the pairs of the groups of <paramref name="other"/> from <paramref name="first"/> on: all, or some of one that is sealed.</summary>
        public void Merge(Distincts other, ReadOnlySpan<int> groups, int first)
        {
            using BlockScratch scratch = new();
            int from = 0, end = other.Pairs;
            if (other._sealed) (from, end) = (other.FirstOf(first), other.FirstOf(first + groups.Length));
            for (int start = from; start < end; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, end - start);
                int* ours = scratch.RentPointer<int>(length);
                for (int i = 0; i < length; i++) ours[i] = groups[other._groupOf.At(start + i) - first];
                Add(other._pairs.Keys(1, start, length, _storage, scratch), ours, 0, length, scratch);
            }
        }

        // The first pair of a group or of one behind it.
        private int FirstOf(int group)
        {
            int low = 0, high = Pairs;
            while (low < high)
            {
                int middle = (int)(((uint)low + (uint)high) >> 1);
                if (_groupOf.At(middle) < group) low = middle + 1;
                else high = middle;
            }
            return low;
        }

        /// <summary>The pairs in the order their groups are about to get; the counts are left. No more are added.</summary>
        public void Seal(ReadOnlySpan<int> order)
        {
            using NativeArray<int> starts = new(order.Length + 1), renumbered = new(Math.Max(1, order.Length)), sorted = new(Math.Max(1, Pairs)), groups = new(Math.Max(1, Pairs));
            Span<int> next = starts.AsSpan(0, order.Length + 1);
            next.Clear();
            for (int g = 0; g < order.Length; g++) renumbered.At(order[g]) = g;
            for (int p = 0; p < Pairs; p++) next[renumbered.At(_groupOf.At(p)) + 1]++;
            for (int g = 0; g < order.Length; g++) next[g + 1] += next[g];
            for (int p = 0; p < Pairs; p++)
            {
                int group = renumbered.At(_groupOf.At(p)), at = next[group]++;
                (sorted.At(at), groups.At(at)) = (p, group);
            }
            int pairs = Pairs;
            _pairs.Seal(sorted.AsSpan(0, pairs));
            groups.AsSpan(0, pairs).CopyTo(_groupOf.Span);
            _sealed = true;
        }

        public void Reserve(int count) => _counts.Reserve(count);

        /// <summary>The counts of a part, without its pairs.</summary>
        public void Put(Distincts part, int count, int at) => part._counts.AsSpan(0, count).CopyTo(_counts.AsSpan(at));

        /// <summary>The counts in another order: the pairs are not asked for again.</summary>
        public void Reorder(ReadOnlySpan<int> order) => _counts.Reorder(order);

        public void Clear() => _pairs.Clear();

        public void Dispose()
        {
            _pairs.Dispose();
            _counts.Dispose();
            _groupOf.Dispose();
        }
    }

    /// <summary>The least or greatest value of an input in each group; what a group without values holds is not read.</summary>
    private abstract class Extremes(AggKind kind, int input) : IDisposable
    {
        public AggKind Kind => kind;

        public int Input => input;

        public abstract void Grow(int from, int to);

        public abstract void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch);

        /// <summary>Picks among each state of <paramref name="other"/>, of the same type, and that of its group here.</summary>
        public abstract void Merge(Extremes other, ReadOnlySpan<int> groups, int first);

        public abstract void Reserve(int count);

        public abstract void Put(Extremes part, int count, int at);

        public abstract ColumnBlock Read(int start, int length);

        public abstract void Reorder(ReadOnlySpan<int> order);

        public abstract void Dispose();
    }

    private sealed class Extremes<T, TPick>(AggKind kind, int input, bool floating) : Extremes(kind, input) where T : unmanaged, INumber<T> where TPick : struct, IExtremum
    {
        private readonly T _identity = TPick.Identity<T>(floating);
        private readonly NativeArray<T> _states = new();

        public override void Grow(int from, int to) => Extend(_states, from, to, _identity);

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch)
        {
            T* values = AggregateKernels.Values<T, T>(block, _identity, scratch);
            if (groups != null) AggregateKernels.Pick<T, TPick>(values, groups, rows, Pointer(_states));
            else _states.At(only) = TPick.Pick(_states.At(only), TPick.Pick(new ReadOnlySpan<T>(values, rows)));
        }

        public override void Reserve(int count) => _states.Reserve(count);

        public override void Put(Extremes part, int count, int at) => ((Extremes<T, TPick>)part)._states.AsSpan(0, count).CopyTo(_states.AsSpan(at));

        public override void Merge(Extremes other, ReadOnlySpan<int> groups, int first)
        {
            NativeArray<T> others = ((Extremes<T, TPick>)other)._states;
            for (int g = 0; g < groups.Length; g++) _states.At(groups[g]) = TPick.Pick(_states.At(groups[g]), others.At(first + g));
        }

        public override ColumnBlock Read(int start, int length) => ColumnBlock.Flat(StorageTypes.Of<T>(), Pointer(_states) + start, null, length);

        public override void Reorder(ReadOnlySpan<int> order) => _states.Reorder(order);

        public override void Dispose() => _states.Dispose();
    }

    private readonly struct ExtremesOf(AggKind kind, int input) : INumericVisitor<Extremes>
    {
        public Extremes Visit<T>(bool floating) where T : unmanaged, INumber<T> =>
            // Without NaN the two orders are one.
            kind.IsMin ? new Extremes<T, AggregateKernels.Least>(kind, input, floating)
            : kind.IsMax ? floating ? new Extremes<T, AggregateKernels.Greatest>(kind, input, floating) : new Extremes<T, AggregateKernels.GreatestNanLargest>(kind, input, floating)
            : kind.IsMinNanLargest ? floating ? new Extremes<T, AggregateKernels.LeastNanLargest>(kind, input, floating) : new Extremes<T, AggregateKernels.Least>(kind, input, floating)
            : new Extremes<T, AggregateKernels.GreatestNanLargest>(kind, input, floating);
    }
}

/// <summary>
/// Rows of an <see cref="AggregateSink"/> that are not grouped yet, only put in order of partitions: where grouping them would make
/// hardly fewer, a table of each thread's own is work done twice. The table a partition ends in takes them.
/// </summary>
internal sealed unsafe class PartitionedRows : IPartialGathering
{
    /// <summary>The rows it takes, for each group a table would (<see cref="EngineOptions.RowsApart"/>).</summary>
    private const int RowsPerGroup = 4;

    /// <summary>How many of these come after one another before a table looks again whether the rows have become ones to group.</summary>
    private const int MostInARow = 15;

    private readonly AggregateSink _sink;
    private readonly RowGatherer _rows;
    private readonly int[] _starts = new int[KeyGroups.Partitions + 1];
    private readonly int _before; // how many came before it
    private TakenRows? _sorted;
    private int _count;

    public PartitionedRows(AggregateSink sink, int before = 0)
    {
        (_sink, _before) = (sink, before);
        _rows = new([.. sink.Inputs.Select(r => new KeptColumn(r, TypeOf(r)))]);

        // As blocks hold it: strings as views.
        IArrowType TypeOf(int register) => (sink.Keys.Where(k => k.Register == register).Select(static k => k.Type).FirstOrDefault()
            ?? sink.Aggregates.First(a => a.Input == register).InputType) switch
        {
            StringType => StringViewType.Default,
            BinaryType => BinaryViewType.Default,
            var type => type,
        };
    }

    public int Rows => _count / RowsPerGroup;

    public bool Partitions => true;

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
            using KeyGroups hashing = new(_sink.Keys.Length);
            blocks.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
            hashing.Partition([.. _sink.Keys.Select(k => blocks.Block(_sink.Inputs.IndexOf(k.Register), 0, _count, scratch))], [.. _sink.Keys.Select(static k => k.Type)], rows, _starts, scratch);
        }
        int[] all = [.. Enumerable.Range(0, batch.ColumnCount)];
        _sorted = new(batch, rows, all, all);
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
            table.Append(columns, length, scratch);
        }
    }

    private const int Step = 2048;

    public IGathering? Combine(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        using AggregateTable none = new(_sink);
        return none.Combine(parts, threads, stop);
    }

    public IReadOnlyList<IPartialGathering>? Condense(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        using AggregateTable none = new(_sink);
        return none.Condense(parts, threads, stop);
    }

    public void Merge(IPartialGathering other) => throw new NotSupportedException();

    public IRowBlocks Finish(int threads) => throw new NotSupportedException();

    public void Dispose()
    {
        _rows.Dispose();
        _sorted?.Dispose();
    }
}
