using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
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

    public AggregateTable(AggregateSink sink)
    {
        _sink = sink;
        _keyInputs = [.. sink.Keys.Select(k => sink.Inputs.IndexOf(k.Register))];
        _keyTypes = [.. sink.Keys.Select(static k => k.Type)];
        _inputs = [.. sink.Aggregates.Select((a, i) => a.Input >= 0 && sink.Reads(i) ? sink.Inputs.IndexOf(a.Input) : -1)];
        _nulls = new NativeArray<long>?[sink.Inputs.Length];
        _states = [.. sink.Aggregates.Select((a, i) => _inputs[i] < 0 ? -1 : StateOf(a, _inputs[i]))];
        _groups = sink.Keys.Length > 0 ? new(sink.Keys.Length) : null;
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

    public void Begin(long number)
    {
        if (!_sink.InOrder) return;
        if (_firsts is null)
        {
            _firsts = new();
            Extend(_firsts, 0, _count, Int128.MaxValue);
        }
        _late = number < _newest;
        _newest = Math.Max(_newest, number);
        _row = (Int128)number << 64;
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

    public void Merge(IPartialGathering other) => Merge((AggregateTable)other);

    private void Merge(AggregateTable other)
    {
        // The group here of each group there.
        using NativeArray<int> map = new(Math.Max(1, other._count));
        Span<int> groups = map.AsSpan(0, other._count);
        if (_groups is null) groups[0] = 0;
        else
        {
            _groups.Merge(other._groups!, groups);
            Grow(_groups.Count);
        }
        Add(_rows, other._rows, groups);
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (other._nulls[i] is { } nulls) Add(NullsOf(i), nulls, groups);
        }
        _wide.Merge(other._wide, groups);
        _longs.Merge(other._longs, groups);
        _doubles.Merge(other._doubles, groups);
        for (int i = 0; i < _extremes.Count; i++) _extremes[i].Merge(other._extremes[i], groups);
        for (int i = 0; i < _distincts.Count; i++) _distincts[i].Merge(other._distincts[i], groups);
        if (other._firsts is { } firsts)
        {
            if (_firsts is null) Extend(_firsts = new(), 0, _count, Int128.MaxValue);
            for (int g = 0; g < groups.Length; g++) _firsts.At(groups[g]) = Int128.Min(_firsts.At(groups[g]), firsts.At(g));
            _newest = Math.Max(_newest, other._newest);
        }
        other.Clear();

        static void Add(NativeArray<long> counts, NativeArray<long> others, ReadOnlySpan<int> groups)
        {
            for (int g = 0; g < groups.Length; g++) counts.At(groups[g]) += others.At(g);
        }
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
        if ((long)count * Math.Max(1, _sink.Aggregates.Length) > System.Array.MaxLength) throw new NotSupportedException($"{count} groups of {_sink.Aggregates.Length} aggregates are more than a query holds.");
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
        // The states are put in order, not what is made of them: that is worked out for the groups someone reads.
        using NativeArray<int> order = new(Math.Max(1, _count));
        Span<int> groups = order.AsSpan(0, _count);
        for (int g = 0; g < groups.Length; g++) groups[g] = g;
        _firsts.AsSpan(0, _count).Sort(groups);
        _firsts.Dispose();
        _firsts = null;
        _groups!.Reorder(groups);
        _rows.Reorder(groups);
        foreach (NativeArray<long>? nulls in _nulls) nulls?.Reorder(groups);
        _wide.Reorder(groups);
        _longs.Reorder(groups);
        _doubles.Reorder(groups);
        foreach (Extremes extremes in _extremes) extremes.Reorder(groups);
        foreach (Distincts distincts in _distincts) distincts.Reorder(groups);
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
        public void Merge(Sums<T> other, ReadOnlySpan<int> groups)
        {
            T* states = Pointer(States), others = Pointer(other.States);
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

        public void Merge(WideSums other, ReadOnlySpan<int> groups)
        {
            for (int c = 0; c < Stride && !_carrying; c++)
            {
                _reach[c] += other._reach[c]; // each below 2^127
                if (other._carrying || _reach[c] >= (UInt128)Int128.MaxValue) StartCarrying();
            }
            if (!_carrying)
            {
                base.Merge(other, groups);
                return;
            }
            Int128* states = Pointer(States), others = Pointer(other.States);
            for (int g = 0; g < groups.Length; g++)
            {
                for (int c = 0; c < Stride; c++)
                {
                    int from = g * Stride + c, to = groups[g] * Stride + c;
                    ref long carries = ref _carries.At(to);
                    AggregateKernels.AddCarrying(ref states[to], ref carries, others[from]);
                    if (other._carrying) carries += other._carries.At(from);
                }
            }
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
            Span<ulong> valid = scratch.RentMask(rows);
            bool all = block.LoadValid(valid);
            // Pairs are numbered as they appear: a row brings a new one when its number is the next. One with a null is no value.
            for (int i = 0; next < _pairs.Count; i++)
            {
                if (pairs[i] != next) continue;
                next++;
                if (all || (valid[i >> 6] >> (i & 63) & 1) != 0) _counts.At(groups == null ? only : groups[i])++;
            }
        }

        public void Merge(Distincts other, ReadOnlySpan<int> groups)
        {
            using BlockScratch scratch = new();
            for (int start = 0; start < other.Pairs; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, other.Pairs - start);
                ColumnBlock theirs = other._pairs.Keys(0, start, length, StorageType.Int32, scratch);
                int* ours = scratch.RentPointer<int>(length);
                for (int i = 0; i < length; i++) ours[i] = groups[((int*)theirs.Values)[i]];
                Add(other._pairs.Keys(1, start, length, _storage, scratch), ours, 0, length, scratch);
            }
        }

        /// <summary>The counts in another order: the pairs are not asked for again.</summary>
        public void Reorder(ReadOnlySpan<int> order) => _counts.Reorder(order);

        public void Clear() => _pairs.Clear();

        public void Dispose()
        {
            _pairs.Dispose();
            _counts.Dispose();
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
        public abstract void Merge(Extremes other, ReadOnlySpan<int> groups);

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

        public override void Merge(Extremes other, ReadOnlySpan<int> groups)
        {
            NativeArray<T> others = ((Extremes<T, TPick>)other)._states;
            for (int g = 0; g < groups.Length; g++) _states.At(groups[g]) = TPick.Pick(_states.At(groups[g]), others.At(g));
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
