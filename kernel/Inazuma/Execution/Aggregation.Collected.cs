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
    /// picked from once a group has all its rows: the value at a place among those of its group, were they in order (NaN the largest, -0 before 0), or
    /// what lies between two of them. The few of a small group are put in order; of many the place alone is looked for (<see cref="PlaceSelect"/>). Until then they only
    /// grow: none is written anywhere else, and where the process's data pass what it may hold meanwhile (<see cref="HeldValues"/>) the query fails.
    /// Tables are merged without moving many values of a group: they stay where the first table put them, which several share from then on (<see cref="ValueStore{T}"/>).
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

        /// <summary>Makes the picks of <paramref name="count"/> groups, by up to <paramref name="threads"/> threads, which have all their values. No more are added.</summary>
        public abstract void Pick(int count, int threads);

        /// <summary>Room for the picks of <paramref name="count"/> groups, those of <paramref name="parts"/> parts, to be put there: it holds no values.</summary>
        public abstract void Reserve(int count, int parts);

        /// <summary>The picks of the <paramref name="count"/> groups of a part, the <paramref name="number"/>-th, made here, as those of the groups from <paramref name="at"/> on.</summary>
        public abstract void Put(Collected part, int number, int count, int at, int threads);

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

    /// <summary>Values that the table that took them holds, and those that took it in: let go of by the last.</summary>
    private sealed class ValueStore<T> where T : unmanaged
    {
        private int _holders = 1;

        public NativeArray<T> Values { get; } = new();

        /// <summary>Whether another table reads them too.</summary>
        public bool IsShared => Volatile.Read(ref _holders) > 1;

        public ValueStore<T> Hold()
        {
            Interlocked.Increment(ref _holders);
            return this;
        }

        public void Release()
        {
            if (Interlocked.Decrement(ref _holders) == 0) Values.Dispose();
        }
    }

    private sealed class Collected<T>(int input, bool floating, bool keyed, ScalarExpr shown) : Collected(input) where T : unmanaged, INumber<T>
    {
        /// <summary>From so many values of a group on they stay where they are when tables are merged.</summary>
        private const int Long = 256;

        /// <summary>From so many values on, where there are no keys, the next ones go to new memory: none is moved for them.</summary>
        private const int Chunk = 1 << 17;

        /// <summary>From so many values on several threads pick.</summary>
        private const int Shared = 1 << 16;

        private readonly List<Quantile> _picks = [];
        private readonly NativeArray<int> _groupOf = new(); // of each value of the store, where there are keys: else all are of the one group; let go of once they are sealed
        private readonly NativeArray<int> _starts = new(); // of values that lie group after group: where those of each group start, and at last where they end
        private readonly List<Piece> _pieces = []; // values of one group each, in stores that other tables have or had; by group once sealed
        private ValueStore<T> _store = new(); // its own
        private int _length; // the values in the store
        private long _apart; // those in the pieces
        private bool _sealed; // the values lie group after group
        private bool _picked;

        /// <summary>Some values of a group.</summary>
        private readonly record struct Piece(ValueStore<T> Store, int Start, int Length, int Group);

        /// <summary>A median or a quantile of each group.</summary>
        private sealed class Quantile(QuantileRule rule) : IDisposable
        {
            public QuantileRule Rule => rule;

            public bool Between => rule.Between;

            public NativeArray<double> Doubles { get; } = new();

            public NativeArray<T> Values { get; } = new();

            /// <summary>Room for the picks of so many groups: 0 where a group has no value, which is not read.</summary>
            public void Reserve(int count)
            {
                if (Between) Extend(Doubles, 0, Math.Max(1, count), 0);
                else Extend(Values, 0, Math.Max(1, count), T.Zero);
            }

            /// <summary>The pick of a group from its values in order, NaN first: <paramref name="nans"/> of them, which count as the largest.</summary>
            public void Set(int group, ReadOnlySpan<T> values, int nans)
            {
                if (Between) Doubles.At(group) = rule.Double(values, nans);
                else Values.At(group) = rule.One(values, nans);
            }

            /// <summary>The pick of a group from its many values, which stay as they are.</summary>
            public void Set(int group, ReadOnlySpan<ValueRun<T>> runs, int count, int threads)
            {
                var (place, part) = rule.At(count);
                if (rule.Apart)
                {
                    Doubles.At(group) = MedianDistance(runs, count, place, part, threads);
                    return;
                }
                var (at, next) = PlaceSelect.Find(runs, place, part > 0, threads);
                if (Between) Doubles.At(group) = AggregateKernels.Between(at, next, part);
                else Values.At(group) = at;
            }

            private static double MedianDistance(ReadOnlySpan<ValueRun<T>> runs, int count, int place, double part, int threads)
            {
                var (low, high) = PlaceSelect.Find(runs, place, part > 0, threads);
                double median = AggregateKernels.Between(low, high, part);
                using NativeArray<double> distances = new(count);
                double* to = distances.Pointer;
                foreach (ValueRun<T> run in runs)
                {
                    for (int i = 0; i < run.Length; i++) *to++ = Math.Abs(double.CreateSaturating(run.Values[i]) - median);
                }
                var (at, next) = PlaceSelect.Find([new ValueRun<double>(distances.Pointer, count)], place, part > 0, threads);
                return AggregateKernels.Between(at, next, part);
            }

            public void Dispose()
            {
                Doubles.Dispose();
                Values.Dispose();
            }
        }

        public override int Count => (int)(_length + _apart);

        public override bool IsSealed => _sealed;

        public override int Of(AggKind kind)
        {
            QuantileRule rule = Aggregate.QuantileOf(kind);
            int known = _picks.FindIndex(p => p.Rule.Fraction == rule.Fraction && p.Between == rule.Between && p.Rule.Apart == rule.Apart);
            if (known >= 0) return known;
            _picks.Add(new(rule));
            return _picks.Count - 1;
        }

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch)
        {
            if (rows == 0 || block.Storage == StorageType.Null) return;
            ColumnBlock flat = BlockKernels.Flatten(block, StorageTypes.Of<T>(), scratch);
            ulong* valid = flat.Valid;
            T* values = (T*)flat.Values;
            Room(rows);
            T* target = _store.Values.Pointer + _length;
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

        // Room for so many values more in the store.
        private void Room(int more)
        {
            Held(more);
            if (!keyed && _length > 0 && (_store.IsShared || _length + more > _store.Values.Capacity && _length >= Chunk / 2)) SetApart();
            Room(_store.Values, keyed ? _groupOf : null, _length, !keyed && _length + more > Chunk / 2 ? Math.Max(more, Chunk - _length) : more, shown);
        }

        // Whether so many more can be held.
        private void Held(long more)
        {
            if (_length + _apart + more is var needed && needed > System.Array.MaxLength) throw new NotSupportedException($"{needed} values at once are more than a query holds: {ExactExpressions.Text(shown)}");
        }

        // Without keys: the values of the store become a piece, and another store is begun.
        private void SetApart()
        {
            _pieces.Add(new(_store, 0, _length, 0));
            _apart += _length;
            (_store, _length) = (new(), 0);
        }

        public override void Merge(Collected other, ReadOnlySpan<int> groups, int first)
        {
            var from = (Collected<T>)other;
            if (from.IsKeyed && from._sealed) MergeSealed(from, groups, first);
            else if (!from.IsKeyed && from._length >= Long) from.SetApart();
            if (from._length > 0 && !(from.IsKeyed && from._sealed))
            {
                Room(from._length);
                from._store.Values.AsSpan(0, from._length).CopyTo(_store.Values.AsSpan(_length));
                if (keyed) Renumber(_groupOf.AsSpan(_length, from._length), from.IsKeyed ? from._groupOf.AsSpan(0, from._length) : default, groups, first);
                _length += from._length;
            }
            if (from._pieces.Count == 0) return;
            for (int p = from._sealed ? from.PieceOf(first) : 0; p < from._pieces.Count; p++)
            {
                Piece piece = from._pieces[p];
                if (piece.Group >= first + groups.Length)
                {
                    if (from._sealed) break;
                    continue;
                }
                Take(piece.Store, piece.Start, piece.Length, groups[piece.Group - first]);
            }
        }

        // The values of the store of a table that has them group after group: many of a group stay there, few are copied.
        private void MergeSealed(Collected<T> from, ReadOnlySpan<int> groups, int first)
        {
            if (from._length == 0) return;
            ReadOnlySpan<int> starts = from._starts.AsSpan(first, groups.Length + 1);
            for (int g = 0; g < groups.Length;)
            {
                int start = starts[g], length = starts[g + 1] - start;
                if (length >= Long)
                {
                    Take(from._store, start, length, groups[g++]);
                    continue;
                }
                // Groups of few values one behind another at once.
                int end = g + 1;
                while (end < groups.Length && starts[end + 1] - starts[end] < Long) end++;
                int count = starts[end] - start;
                if (count > 0)
                {
                    Room(count);
                    from._store.Values.AsSpan(start, count).CopyTo(_store.Values.AsSpan(_length));
                    if (keyed)
                    {
                        int* target = _groupOf.Pointer + _length;
                        for (int few = g; few < end; few++) new Span<int>(target + starts[few] - start, starts[few + 1] - starts[few]).Fill(groups[few]);
                    }
                    _length += count;
                }
                g = end;
            }
        }

        private void Take(ValueStore<T> store, int start, int length, int group)
        {
            Held(length);
            _pieces.Add(new(store.Hold(), start, length, group));
            _apart += length;
        }

        private bool IsKeyed => keyed;

        // The first piece of a group or of one behind it, of pieces by group.
        private int PieceOf(int group)
        {
            int low = 0, high = _pieces.Count;
            while (low < high)
            {
                int middle = (low + high) >>> 1;
                if (_pieces[middle].Group < group) low = middle + 1;
                else high = middle;
            }
            return low;
        }

        public override void Seal(ReadOnlySpan<int> order)
        {
            if (keyed) Arrange(order, order.Length);
            _sealed = true;
        }

        // The values group after group, each group's as they came: the groups in `order`, or, without one, as they are numbered.
        private void Arrange(ReadOnlySpan<int> order, int count)
        {
            using NativeArray<int> renumbered = new(Math.Max(1, count));
            Span<int> now = renumbered.AsSpan(0, count);
            for (int g = 0; g < count; g++) now[order.IsEmpty ? g : order[g]] = g;
            if (!order.IsEmpty)
            {
                for (int p = 0; p < _pieces.Count; p++) _pieces[p] = _pieces[p] with { Group = now[_pieces[p].Group] };
            }
            _pieces.Sort(static (a, b) => a.Group.CompareTo(b.Group));
            if (_length > 0)
            {
                _starts.Reserve(count + 1);
                Span<int> next = _starts.AsSpan(0, count + 1);
                next.Clear(); // counted up
                ReadOnlySpan<int> groupOf = _groupOf.AsSpan(0, _length);
                foreach (int group in groupOf) next[now[group] + 1]++;
                for (int g = 0; g < count; g++) next[g + 1] += next[g];
                ValueStore<T> arranged = new();
                try
                {
                    arranged.Values.Reserve(_length);
                }
                catch
                {
                    arranged.Release();
                    throw;
                }
                T* from = _store.Values.Pointer, to = arranged.Values.Pointer;
                for (int v = 0; v < groupOf.Length; v++) to[next[now[groupOf[v]]]++] = from[v];
                // Each start went on to the next one's: back by one.
                next[..count].CopyTo(next[1..]);
                next[0] = 0;
                _store.Release();
                _store = arranged;
            }
            _groupOf.Dispose();
        }

        public override void Pick(int count, int threads)
        {
            if (_picked) return;
            foreach (Quantile pick in _picks) pick.Reserve(count);
            _picked = true;
            if (keyed && !_sealed) Arrange([], count);
            _sealed = true;
            if (Count == 0) return;
            int shares = Count < Shared ? 1 : Math.Min(count, 4 * threads);
            WorkGroup.For(0, shares, threads, s => PickGroups((int)((long)s * count / shares), (int)((s + 1L) * count / shares), threads));
        }

        private void PickGroups(int first, int end, int threads)
        {
            List<ValueRun<T>> runs = [];
            for (int group = first, p = PieceOf(first); group < end; group++)
            {
                var (start, own) = _length == 0 ? (0, 0) : keyed ? (_starts.At(group), _starts.At(group + 1) - _starts.At(group)) : (0, _length);
                long many = own;
                runs.Clear();
                for (; p < _pieces.Count && _pieces[p].Group == group; p++)
                {
                    runs.Add(new(_pieces[p].Store.Values.Pointer + _pieces[p].Start, _pieces[p].Length));
                    many += _pieces[p].Length;
                }
                if (many == 0) continue;
                // Those no other table reads: few of a group are never shared.
                if (runs.Count == 0 && own < Long)
                {
                    Span<T> values = _store.Values.AsSpan(start, own);
                    int nans = AggregateKernels.Order(values, floating);
                    foreach (Quantile pick in _picks) pick.Set(group, values, nans);
                    continue;
                }
                if (own > 0) runs.Add(new(_store.Values.Pointer + start, own));
                foreach (Quantile pick in _picks) pick.Set(group, System.Runtime.InteropServices.CollectionsMarshal.AsSpan(runs), (int)many, threads);
            }
        }

        public override void Reserve(int count, int parts)
        {
            foreach (Quantile pick in _picks) pick.Reserve(count);
            _picked = true;
        }

        public override void Put(Collected part, int number, int count, int at, int threads)
        {
            var from = (Collected<T>)part;
            from.Pick(count, threads);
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

        public override void Clear()
        {
            Release();
            // Its memory is kept for the next values, unless another table reads it.
            if (_store.IsShared)
            {
                _store.Release();
                _store = new();
            }
            (_length, _sealed, _picked) = (0, false, false);
        }

        public override void Settle()
        {
            Release();
            _store.Release();
            _store = new();
            _groupOf.Dispose();
            _starts.Dispose();
            _length = 0;
        }

        private void Release()
        {
            foreach (Piece piece in _pieces) piece.Store.Release();
            _pieces.Clear();
            _apart = 0;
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
