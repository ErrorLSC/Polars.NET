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

// Every value of a group, kept until it has all its rows: for a median, a quantile.
internal sealed unsafe partial class AggregateTable
{
    /// <summary>
    /// Every value of an input in each group, nulls left out, as often as it comes: what a median and the quantiles of the input are
    /// picked from once a group has all its rows. They are put in order then, by group and by value (NaN the largest, -0 before 0), and
    /// each pick is the value at a place among those of its group, or lies between two of them. Until then they only grow: none is
    /// written anywhere else, and where the process's data pass what it may hold meanwhile (<see cref="HeldValues"/>) the query fails.
    /// </summary>
    private abstract class Collected(int input) : IDisposable
    {
        public int Input => input;

        /// <summary>The values held.</summary>
        public abstract int Count { get; }

        /// <summary>The bytes it holds beside a number for each value, about: of the values of a group's list (a median's are numbers).</summary>
        public virtual long BytesUsed => 0;

        /// <summary>Whether the values lie group after group: those of some groups can be taken without the others.</summary>
        public abstract bool IsSealed { get; }

        /// <summary>The number of the pick an aggregate is, a new one when no other asked for the same.</summary>
        public abstract int Of(AggKind kind);

        /// <summary>Takes the values of a block's rows; their places in the order of all are <paramref name="places"/>, or, without those, from <paramref name="first"/> on.</summary>
        public abstract void Add(in ColumnBlock block, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch);

        /// <summary>Takes in the values of the groups of <paramref name="other"/> from <paramref name="first"/> on: all, or some of one that is sealed.</summary>
        public abstract void Merge(Collected other, ReadOnlySpan<int> groups, int first);

        /// <summary>The values in the order their groups are about to get. No more are added.</summary>
        public abstract void Seal(ReadOnlySpan<int> order);

        /// <summary>Makes the picks of <paramref name="count"/> groups, which have all their values. No more are added.</summary>
        public abstract void Pick(int count);

        /// <summary>Room for the picks of <paramref name="count"/> groups, to be put there: it holds no values.</summary>
        public abstract void Reserve(int count);

        /// <summary>The picks of the <paramref name="count"/> groups of a part, made here, as those of the groups from <paramref name="at"/> on.</summary>
        public abstract void Put(Collected part, int count, int at);

        /// <summary>The picks in another order; before they are made, the values were put in it (<see cref="Seal"/>).</summary>
        public abstract void Reorder(ReadOnlySpan<int> order);

        public abstract ColumnBlock Read(int pick, int start, int length, BlockScratch scratch);

        public abstract void Clear();

        /// <summary>Nothing but the picks is read from now on.</summary>
        public abstract void Settle();

        public abstract void Dispose();

        // Room for so many values more beside those held, and for their groups' numbers where there are keys.
        protected static void Room<T>(NativeArray<T> values, NativeArray<int>? groupOf, int length, int more, ScalarExpr shown) where T : unmanaged
        {
            long needed = (long)length + more;
            if (needed <= values.Capacity && (groupOf is null || needed <= groupOf.Capacity)) return;
            if (needed > System.Array.MaxLength) throw new NotSupportedException($"{needed} values at once are more than a query holds: {ExactExpressions.Text(shown)}");
            values.Grow((int)needed, length);
            groupOf?.Grow((int)needed, length);
            HeldValues.Check(shown, needed);
        }

        // The groups of values taken from another: the numbers its own have here, or, where it has no keys, that of its one group.
        protected static void Renumber(Span<int> ours, ReadOnlySpan<int> theirs, ReadOnlySpan<int> groups, int first)
        {
            if (theirs.IsEmpty) ours.Fill(groups[0]);
            else
            {
                for (int i = 0; i < ours.Length; i++) ours[i] = groups[theirs[i] - first];
            }
        }
    }

    private sealed class Collected<T>(int input, bool floating, bool keyed, ScalarExpr shown) : Collected(input) where T : unmanaged, INumber<T>
    {
        private readonly List<Quantile> _picks = [];
        private NativeArray<T> _values = new();
        private NativeArray<int> _groupOf = new(); // of each value, where there are keys: else all are of the one group
        private int _length;
        private bool _sealed; // the values lie group after group
        private bool _picked;

        /// <summary>A median or a quantile: the value a <see cref="Fraction"/> of the way through those of a group, between two of them (a Double) or the first whose share reaches it.</summary>
        private sealed class Quantile(double fraction, bool between) : IDisposable
        {
            // The fraction as it is written, by the fewest digits that give the double: what the double itself holds of 0.07, times 100, is more than 7.
            private readonly decimal _share = decimal.Parse(fraction.ToString("R", System.Globalization.CultureInfo.InvariantCulture), System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture);

            public double Fraction => fraction;

            public bool Between => between;

            public NativeArray<double> Doubles { get; } = new();

            public NativeArray<T> Values { get; } = new();

            /// <summary>Room for the picks of so many groups: 0 where a group has no value, which is not read.</summary>
            public void Reserve(int count)
            {
                if (between) Extend(Doubles, 0, Math.Max(1, count), 0);
                else Extend(Values, 0, Math.Max(1, count), T.Zero);
            }

            /// <summary>The pick of a group from its values in order, NaN first: <paramref name="nans"/> of them, which count as the largest.</summary>
            public void Set(int group, ReadOnlySpan<T> values, int nans)
            {
                if (between) Doubles.At(group) = AggregateKernels.Between(values, nans, fraction);
                else Values.At(group) = AggregateKernels.Placed(values, nans, AggregateKernels.PlaceOf(_share, values.Length));
            }

            public void Dispose()
            {
                Doubles.Dispose();
                Values.Dispose();
            }
        }

        public override int Count => _length;

        public override bool IsSealed => _sealed;

        public override int Of(AggKind kind)
        {
            var (fraction, between) = kind is AggKind.Quantile quantile ? (quantile.prob, quantile.interpolation.IsLinear) : (0.5, true);
            int known = _picks.FindIndex(p => p.Fraction == fraction && p.Between == between);
            if (known >= 0) return known;
            _picks.Add(new(fraction, between));
            return _picks.Count - 1;
        }

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch)
        {
            if (rows == 0 || block.Storage == StorageType.Null) return;
            ColumnBlock flat = BlockKernels.Flatten(block, StorageTypes.Of<T>(), scratch);
            ulong* valid = flat.Valid;
            T* values = (T*)flat.Values;
            Room(rows);
            T* target = _values.Pointer + _length;
            int* groupOf = keyed ? _groupOf.Pointer + _length : null;
            if (valid == null)
            {
                new ReadOnlySpan<T>(values, rows).CopyTo(new(target, rows));
                if (groupOf != null)
                {
                    if (groups != null) new ReadOnlySpan<int>(groups, rows).CopyTo(new(groupOf, rows));
                    else new Span<int>(groupOf, rows).Fill(only);
                }
                _length += rows;
                return;
            }
            // The rows with a value alone, by the bits of the block's validity.
            int count = 0;
            for (int w = 0, words = Masks.Words(rows); w < words; w++)
            {
                for (ulong word = w == words - 1 ? valid[w] & Masks.LastWord(rows) : valid[w]; word != 0; word &= word - 1)
                {
                    int row = (w << 6) + BitOperations.TrailingZeroCount(word);
                    target[count] = values[row];
                    if (groupOf != null) groupOf[count] = groups != null ? groups[row] : only;
                    count++;
                }
            }
            _length += count;
        }

        // Room for so many values more.
        private void Room(int more) => Room(_values, keyed ? _groupOf : null, _length, more, shown);

        public override void Merge(Collected other, ReadOnlySpan<int> groups, int first)
        {
            var from = (Collected<T>)other;
            var (start, end) = from.IsKeyed && from._sealed ? (from.FirstOf(first), from.FirstOf(first + groups.Length)) : (0, from._length);
            int count = end - start;
            if (count == 0) return;
            Room(count);
            from._values.AsSpan(start, count).CopyTo(_values.AsSpan(_length));
            if (keyed) Renumber(_groupOf.AsSpan(_length, count), from.IsKeyed ? from._groupOf.AsSpan(start, count) : default, groups, first);
            _length += count;
        }

        private bool IsKeyed => keyed;

        // The first value of a group or of one behind it, of values that lie group after group.
        private int FirstOf(int group) => CountingSort.FirstOf(_groupOf.AsSpan(0, _length), group);

        public override void Seal(ReadOnlySpan<int> order)
        {
            if (keyed) Arrange(order, order.Length);
            _sealed = true;
        }

        // The values group after group, each group's as they came: the groups in `order`, or, without one, as they are numbered.
        private void Arrange(ReadOnlySpan<int> order, int count)
        {
            if (_length == 0) return;
            using NativeArray<int> starts = new(count + 1), renumbered = new(Math.Max(1, count));
            Span<int> next = starts.AsSpan(0, count + 1), now = renumbered.AsSpan(0, count);
            next.Clear(); // counted up
            for (int g = 0; g < count; g++) now[order.IsEmpty ? g : order[g]] = g;
            ReadOnlySpan<int> groupOf = _groupOf.AsSpan(0, _length);
            foreach (int group in groupOf) next[now[group] + 1]++;
            for (int g = 0; g < count; g++) next[g + 1] += next[g];
            NativeArray<T> values = new(_length);
            NativeArray<int> groups;
            try
            {
                groups = new(_length);
            }
            catch
            {
                values.Dispose();
                throw;
            }
            for (int v = 0; v < groupOf.Length; v++)
            {
                int group = now[groupOf[v]], at = next[group]++;
                (values.At(at), groups.At(at)) = (_values.At(v), group);
            }
            _values.Dispose();
            _groupOf.Dispose();
            (_values, _groupOf) = (values, groups);
        }

        public override void Pick(int count)
        {
            if (_picked) return;
            foreach (Quantile pick in _picks) pick.Reserve(count);
            _picked = true;
            if (keyed && !_sealed && !InOrder()) Arrange([], count);
            _sealed = true;
            for (int start = 0; start < _length;)
            {
                int group = 0, end = _length;
                if (keyed)
                {
                    group = _groupOf.At(start);
                    end = start + 1;
                    while (end < _length && _groupOf.At(end) == group) end++;
                }
                Span<T> values = _values.AsSpan(start, end - start);
                int nans = AggregateKernels.Order(values, floating);
                foreach (Quantile pick in _picks) pick.Set(group, values, nans);
                start = end;
            }

            bool InOrder()
            {
                ReadOnlySpan<int> groups = _groupOf.AsSpan(0, _length);
                for (int v = 1; v < groups.Length; v++)
                {
                    if (groups[v] < groups[v - 1]) return false;
                }
                return true;
            }
        }

        public override void Reserve(int count)
        {
            foreach (Quantile pick in _picks) pick.Reserve(count);
            _picked = true;
        }

        public override void Put(Collected part, int count, int at)
        {
            var from = (Collected<T>)part;
            from.Pick(count);
            for (int p = 0; p < _picks.Count; p++)
            {
                if (_picks[p].Between) from._picks[p].Doubles.AsSpan(0, count).CopyTo(_picks[p].Doubles.AsSpan(at));
                else from._picks[p].Values.AsSpan(0, count).CopyTo(_picks[p].Values.AsSpan(at));
            }
        }

        public override void Reorder(ReadOnlySpan<int> order)
        {
            if (!_picked) return;
            foreach (Quantile pick in _picks)
            {
                if (pick.Between) pick.Doubles.Reorder(order);
                else pick.Values.Reorder(order);
            }
        }

        public override ColumnBlock Read(int pick, int start, int length, BlockScratch scratch)
        {
            if (!_picked) throw new InvalidOperationException("A median is read once its groups are settled.");
            return _picks[pick].Between ? ColumnBlock.Flat(StorageTypes.Of<double>(), _picks[pick].Doubles.Pointer + start, null, length)
                : ColumnBlock.Flat(StorageTypes.Of<T>(), _picks[pick].Values.Pointer + start, null, length);
        }

        public override void Clear() => (_length, _sealed, _picked) = (0, false, false);

        public override void Settle()
        {
            _values.Dispose();
            _groupOf.Dispose();
            _length = 0;
        }

        public override void Dispose()
        {
            Settle();
            foreach (Quantile pick in _picks) pick.Dispose();
        }
    }

    private readonly struct CollectedOf(int input, bool keyed, ScalarExpr shown) : INumericVisitor<Collected>
    {
        public Collected Visit<T>(bool floating) where T : unmanaged, INumber<T> => new Collected<T>(input, floating, keyed, shown);
    }
}
