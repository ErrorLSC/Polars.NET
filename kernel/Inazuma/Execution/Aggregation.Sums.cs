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
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

// Sums, means and deviations of a group's values.
internal sealed unsafe partial class AggregateTable
{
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
                values[c] = groups == null && TryAdd(c, block, only) ? null : _columns[c].Loader.Load(block, scratch);
                bounds[c] = block.Bound;
            }
            Add(values, bounds, groups, only, rows);
        }

        /// <summary>Adds a block to one group's sum as it lies, where that can be; else its values are loaded.</summary>
        protected virtual bool TryAdd(int column, in ColumnBlock block, int only) => false;

        /// <summary>Adds the values loaded; of a column that was added already (<see cref="TryAdd"/>) there are none.</summary>
        protected virtual void Add(T** values, int* bounds, int* groups, int only, int rows)
        {
            T* states = Pointer(States);
            if (groups != null) AggregateKernels.Add(values, Stride, groups, rows, states);
            else
            {
                for (int c = 0; c < Stride; c++)
                {
                    if (values[c] != null) states[(long)only * Stride + c] += AggregateKernels.Sum(values[c], rows, bounds[c]);
                }
            }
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
    /// Sums of decimals of at most 18 digits held in 64 bits, those of a group side by side, exact whatever the order: in 64 bits for as long as no sum of so many values of so many
    /// digits can leave them (of 7 digits some 10^12), and before that is passed all in 128, once; these hold the 38 digits of a sum, however many rows there are.
    /// </summary>
    private sealed class NarrowSums : IDisposable
    {
        private readonly List<(int Input, int Digits)> _columns = [];
        private readonly NativeArray<long> _narrow = new();
        private readonly NativeArray<Int128> _wide = new();
        private bool _isWide;
        private UInt128 _reach; // what no sum is beyond, by the values added
        private int _groups;

        private int Stride => _columns.Count;

        /// <summary>The number of the sum of an input, a new one when it is not summed yet.</summary>
        public int Of(int input, int digits)
        {
            int known = _columns.FindIndex(c => c.Input == input);
            if (known >= 0) return known;
            _columns.Add((input, digits));
            return _columns.Count - 1;
        }

        public void Grow(int from, int to)
        {
            _groups = to;
            if (_isWide) Extend(_wide, from * Stride, to * Stride, Int128.Zero);
            else Extend(_narrow, from * Stride, to * Stride, 0L);
        }

        public void Add(ReadOnlySpan<ColumnBlock> blocks, int* groups, int only, int rows, BlockScratch scratch)
        {
            if (Stride == 0) return;
            UInt128 most = 0;
            foreach (var (_, digits) in _columns) most = UInt128.Max(most, (UInt128)PowersOfTen.Longs[digits]);
            Expect(most * (uint)rows);
            if (groups == null)
            {
                for (int c = 0; c < Stride; c++) Add(only * Stride + c, Sum(blocks[_columns[c].Input], rows, _columns[c].Digits, scratch));
                return;
            }
            long** values = (long**)scratch.RentPointer<nint>(Stride);
            for (int c = 0; c < Stride; c++) values[c] = AggregateKernels.Values<long, long>(blocks[_columns[c].Input], 0, scratch);
            if (_isWide) AggregateKernels.Add(values, Stride, groups, rows, _wide.Pointer);
            else AggregateKernels.Add(values, Stride, groups, rows, _narrow.Pointer);
        }

        private static Int128 Sum(in ColumnBlock block, int rows, int digits, BlockScratch scratch) => block is { Storage: StorageType.Int64, Encoding: BlockEncoding.Flat }
            ? AggregateKernels.Sum((long*)block.Values, block.Valid, rows, digits)
            : AggregateKernels.Sum(AggregateKernels.Values<long, long>(block, 0, scratch), null, rows, digits);

        private void Add(int state, Int128 sum)
        {
            if (_isWide) _wide.At(state) += sum;
            else _narrow.At(state) += (long)sum;
        }

        /// <summary>Adds the sums of <paramref name="other"/>: those of its group <c>first + g</c> to those of <c>groups[g]</c>.</summary>
        public void Merge(NarrowSums other, ReadOnlySpan<int> groups, int first)
        {
            if (Stride == 0) return;
            if (other._isWide) Widen();
            Expect(other._reach);
            int stride = Stride;
            if (!_isWide) Merge(_narrow.Pointer, other._narrow.Pointer + (long)first * stride, groups, stride);
            else if (other._isWide) Merge(_wide.Pointer, other._wide.Pointer + (long)first * stride, groups, stride);
            else
            {
                long* others = other._narrow.Pointer + (long)first * stride;
                for (int g = 0; g < groups.Length; g++)
                {
                    for (int c = 0; c < stride; c++) _wide.At(groups[g] * stride + c) += *others++;
                }
            }
        }

        private static void Merge<T>(T* states, T* others, ReadOnlySpan<int> groups, int stride) where T : unmanaged, INumber<T>
        {
            for (int g = 0; g < groups.Length; g++)
            {
                T* state = states + (long)groups[g] * stride;
                for (int c = 0; c < stride; c++) state[c] += *others++;
            }
        }

        public ColumnBlock Read(int state, int start, int length, BlockScratch scratch)
        {
            Int128* result = scratch.RentPointer<Int128>(length);
            long first = (long)start * Stride + state;
            if (_isWide) for (int i = 0; i < length; i++) result[i] = _wide.Pointer[first + (long)i * Stride];
            else for (int i = 0; i < length; i++) result[i] = _narrow.Pointer[first + (long)i * Stride];
            return ColumnBlock.Flat(StorageType.Int128, result, null, length);
        }

        public void Reorder(ReadOnlySpan<int> order)
        {
            if (_isWide) _wide.Reorder(order, Stride);
            else _narrow.Reorder(order, Stride);
        }

        /// <summary>Room for the sums of <paramref name="count"/> groups, not written.</summary>
        public void Reserve(int count)
        {
            if (_isWide) _wide.Reserve(count * Stride);
            else _narrow.Reserve(count * Stride);
        }

        /// <summary>Room for the sums of <paramref name="count"/> groups, those of <paramref name="parts"/>, to be put there (<see cref="Put"/>).</summary>
        public void Reserve(int count, IEnumerable<NarrowSums> parts)
        {
            foreach (NarrowSums part in parts)
            {
                _isWide |= part._isWide;
                _reach += part._reach;
            }
            _isWide |= _reach > long.MaxValue;
            _groups = count;
            Reserve(count);
        }

        /// <summary>The sums of the first <paramref name="count"/> groups of <paramref name="part"/> as those of the groups from <paramref name="at"/> on; side by side with others.</summary>
        public void Put(NarrowSums part, int count, int at)
        {
            if (!_isWide) part._narrow.AsSpan(0, count * Stride).CopyTo(_narrow.AsSpan(at * Stride));
            else if (part._isWide) part._wide.AsSpan(0, count * Stride).CopyTo(_wide.AsSpan(at * Stride));
            else for (int s = 0; s < count * Stride; s++) _wide.At(at * Stride + s) = part._narrow.At(s);
        }

        /// <summary>No sums yet; the memory is kept.</summary>
        public void Clear() => (_reach, _groups) = (0, 0);

        // Before values are added that are no more than this together.
        private void Expect(UInt128 more)
        {
            if (_isWide) return;
            _reach += more;
            if (_reach > long.MaxValue) Widen();
        }

        private void Widen()
        {
            if (_isWide) return;
            int states = _groups * Stride;
            _wide.Reserve(Math.Max(states, _narrow.Capacity));
            for (int s = 0; s < states; s++) _wide.At(s) = _narrow.At(s);
            _narrow.Dispose();
            _isWide = true;
        }

        public void Dispose()
        {
            _narrow.Dispose();
            _wide.Dispose();
        }
    }

    /// <summary>What an input's numbers are told by, those of a group side by side: one for each input, whatever is asked of it.</summary>
    private abstract class Moments<T> : IDisposable where T : unmanaged, IMoments<T>
    {
        private readonly List<int> _inputs = [];
        private readonly NativeArray<T> _states = new();

        private int Stride => _inputs.Count;

        /// <summary>The number of the state of an input, a new one when it has none yet.</summary>
        protected int Of(int input)
        {
            int known = _inputs.IndexOf(input);
            if (known >= 0) return known;
            _inputs.Add(input);
            return _inputs.Count - 1;
        }

        public void Grow(int from, int to) => Extend(_states, from * Stride, to * Stride, default);

        public void Add(ReadOnlySpan<ColumnBlock> blocks, int* groups, int only, int rows, BlockScratch scratch)
        {
            for (int c = 0; c < Stride; c++) Add(c, blocks[_inputs[c]], groups, rows, Pointer(_states) + (long)only * Stride + c, Stride, scratch);
        }

        /// <summary>Takes a block of the input of state <paramref name="number"/> in: a row into <c>states[groups[row] * stride]</c>, or without groups into the one state.</summary>
        protected abstract void Add(int number, in ColumnBlock block, int* groups, int rows, T* states, int stride, BlockScratch scratch);

        /// <summary>Takes in the states of <paramref name="other"/>: those of its group <c>first + g</c> into those of <c>groups[g]</c>.</summary>
        public void Merge(Moments<T> other, ReadOnlySpan<int> groups, int first)
        {
            if (Stride == 0) return;
            T* states = Pointer(_states), others = Pointer(other._states) + (long)first * Stride;
            for (int g = 0; g < groups.Length; g++)
            {
                T* state = states + (long)groups[g] * Stride;
                for (int c = 0; c < Stride; c++) state[c].Merge(*others++);
            }
        }

        public ColumnBlock Read(int number, int start, int length, AggKind kind, BlockScratch scratch)
        {
            double* result = scratch.RentPointer<double>(length);
            Span<ulong> valid = scratch.RentMask(length);
            valid.Clear();
            Read(Pointer(_states) + (long)start * Stride + number, Stride, length, kind, result, valid);
            ColumnBlock block = ColumnBlock.Flat(StorageType.Float64, result, null, length);
            if (Masks.IsFull(valid, length)) return block;
            fixed (ulong* bits = valid) block.Valid = bits; // scratch: native memory, whose address holds
            return block;
        }

        /// <summary>What an aggregate is of each state, <paramref name="stride"/> apart, and the bits (0 so far) of those it has a value of.</summary>
        protected abstract void Read(T* states, int stride, int length, AggKind kind, double* result, Span<ulong> valid);

        public void Reorder(ReadOnlySpan<int> order) => _states.Reorder(order, Stride);

        public void Reserve(int count) => _states.Reserve(count * Stride);

        public void Put(Moments<T> part, int count, int at) => part._states.AsSpan(0, count * Stride).CopyTo(_states.AsSpan(at * Stride));

        public void Dispose() => _states.Dispose();
    }

    /// <summary>What variances are made of.</summary>
    private sealed class Deviations : Moments<Deviation>
    {
        private readonly List<Loader<double>> _loaders = [];

        public int Of(int input, Loader<double> loader)
        {
            int number = Of(input);
            if (number == _loaders.Count) _loaders.Add(loader);
            return number;
        }

        protected override void Add(int number, in ColumnBlock block, int* groups, int rows, Deviation* states, int stride, BlockScratch scratch)
        {
            ulong* valid = scratch.RentPointer<ulong>(Masks.Words(rows));
            if (block.LoadValid(new(valid, Masks.Words(rows)))) valid = null;
            AggregateKernels.Deviate(_loaders[number].Load(block, scratch), valid, groups, rows, states, stride, scratch);
        }

        protected override void Read(Deviation* states, int stride, int length, AggKind kind, double* result, Span<ulong> valid)
        {
            (int ddof, bool root) = Aggregate.SpreadOf(kind);
            for (int i = 0; i < length; i++) valid[i >> 6] |= (states[(long)i * stride].Read(ddof, root, out result[i]) ? 1UL : 0) << (i & 63);
        }
    }

    /// <summary>What covariances, correlations and lines through pairs of numbers are made of: an input is structs of two doubles, y and x.</summary>
    private sealed class Regressions : Moments<Regression>
    {
        public new int Of(int input) => base.Of(input);

        protected override void Add(int number, in ColumnBlock block, int* groups, int rows, Regression* states, int stride, BlockScratch scratch)
        {
            if (NestedBlocks.Pairs(block, scratch, out double* y, out double* x, out ulong* valid)) AggregateKernels.Relate(y, x, valid, groups, rows, states, stride);
        }

        protected override void Read(Regression* states, int stride, int length, AggKind kind, double* result, Span<ulong> valid)
        {
            RegressionMeasure measure = Aggregate.MeasureOf(kind);
            for (int i = 0; i < length; i++) valid[i >> 6] |= (states[(long)i * stride].Read(measure, out result[i]) ? 1UL : 0) << (i & 63);
        }
    }

    /// <summary>What statistics of doubles taken one by one are made of.</summary>
    private sealed class Numbers<TState> : Moments<TState> where TState : unmanaged, INumberState<TState>
    {
        public new int Of(int input) => base.Of(input);

        protected override void Add(int number, in ColumnBlock block, int* groups, int rows, TState* states, int stride, BlockScratch scratch)
        {
            if (block.Storage == StorageType.Null) return;
            ColumnBlock flat = BlockKernels.Flatten(block, StorageType.Float64, scratch);
            AggregateKernels.Take((double*)flat.Values, flat.Valid, groups, rows, states, stride);
        }

        protected override void Read(TState* states, int stride, int length, AggKind kind, double* result, Span<ulong> valid)
        {
            NumberStatistic statistic = Aggregate.StatisticOf(kind);
            for (int i = 0; i < length; i++) valid[i >> 6] |= (states[(long)i * stride].Read(statistic, out result[i]) ? 1UL : 0) << (i & 63);
        }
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

        // (Those of few digits alone: of others it is told first how far their sums reach.)
        protected override bool TryAdd(int column, in ColumnBlock block, int only)
        {
            if (_carrying || _digits[column] > AlwaysFit || block is not { Storage: StorageType.Int128, Encoding: BlockEncoding.Flat }) return false;
            Pointer(States)[(long)only * Stride + column] += AggregateKernels.Sum((Int128*)block.Values, block.Valid, block.Length);
            return true;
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
            for (int c = 0; c < Stride; c++)
            {
                if (values[c] != null) AggregateKernels.AddCarrying(values[c], groups, rows, Pointer(States) + first + c, Pointer(_carries) + first + c, Stride);
            }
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
                    throw TooLarge(shown);
            }
            return sums;
        }

        public override void Dispose()
        {
            base.Dispose();
            _carries.Dispose();
        }
    }
}
