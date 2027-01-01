using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

// How often each value of a group comes: the one that comes most often, and what else is made of the counts.
internal sealed unsafe partial class AggregateTable
{
    /// <summary>
    /// How often each value of an input comes in each group, nulls left out: every pair of a group and a value is kept once, with its count. The most frequent
    /// value is picked once a group has all its rows (<see cref="AggKind.Mode"/>), of several as frequent the least or the greatest.
    /// So is what else is made of the counts (<see cref="ValueCounts"/>).
    /// </summary>
    private sealed class Modes(int input, IArrowType type, bool keyed) : Collected(input)
    {
        private readonly KeyGroups _pairs = new(keyed ? 2 : 1); // the group, where there are keys, and the value
        private readonly IArrowType[] _types = keyed ? [Int32Type.Default, type] : [type];
        private readonly StorageType _storage = StorageTypes.InBlocks(type);
        private readonly List<(bool Greatest, CountRule? Rule, ValueSlots Values)> _picks = []; // a mode, or by a rule
        private readonly NativeArray<long> _counts = new(); // of each pair
        private readonly NativeArray<int> _groupOf = new(); // of each pair, where there are keys
        private readonly NativeArray<Int128> _firsts = new(); // the place of the first row of each pair, where a pick goes by it
        private bool _places;
        private int _known, _firstsKnown; // the pairs that have a count, and a first place
        private bool _sealed; // the pairs are in order of their groups
        private bool _picked;

        public override int Count => _pairs.Count;

        public override long BytesUsed => _pairs.TextBytes;

        public override bool IsSealed => _sealed;

        public override int Of(AggKind kind)
        {
            bool greatest = kind is AggKind.Mode { greatest: true };
            CountRule? rule = kind.IsMode ? null : Aggregate.RuleOf(kind);
            int known = _picks.FindIndex(p => p.Greatest == greatest && p.Rule == rule);
            if (known >= 0) return known;
            _picks.Add((greatest, rule, rule?.Statistic switch
            {
                null => ValueSlots.Create(type),
                CountStatistic.Entropy => ValueSlots.Create(StorageType.Float64),
                CountStatistic.Histogram => new ListSlots(new StructType([new Field("key", type, false), new Field("value", UInt64Type.Default, false)])),
                _ => new ListSlots(type),
            }));
            _places |= rule?.Statistic == CountStatistic.MostFrequent;
            return _picks.Count - 1;
        }

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch)
        {
            if (rows == 0 || block.Storage == StorageType.Null) return;
            ColumnBlock values = BlockKernels.Flatten(block, block.Storage, scratch);
            if (_places && places == null)
            {
                places = scratch.RentPointer<Int128>(rows);
                for (int i = 0; i < rows; i++) places[i] = first + i;
            }
            if (values.Valid != null)
            {
                Span<ulong> valid = scratch.RentMask(rows);
                new ReadOnlySpan<ulong>(values.Valid, valid.Length).CopyTo(valid);
                valid[^1] &= Masks.LastWord(rows);
                int count = Masks.Count(valid);
                if (count == 0) return;
                if (count < rows)
                {
                    if (groups != null) groups = (int*)BlockKernels.Compact(ColumnBlock.Flat(StorageType.Int32, groups, null, rows), valid, count, scratch).Values;
                    values = BlockKernels.Compact(values, valid, count, scratch);
                    if (_places) places = (Int128*)BlockKernels.Compact(ColumnBlock.Flat(StorageType.Int128, places, null, rows), valid, count, scratch).Values;
                    rows = count;
                }
            }
            Tally(values, groups, only, null, places, rows, scratch);
        }

        // Counts values that are none of them null: each once, or as often as `times` says. `places`: of their rows, where those are asked for.
        private void Tally(in ColumnBlock values, int* groups, int only, long* times, Int128* places, int rows, BlockScratch scratch)
        {
            Span<ColumnBlock> pair = scratch.Rent<ColumnBlock>(_types.Length);
            if (keyed)
            {
                pair[0] = ColumnBlock.Flat(StorageType.Int32, groups == null ? &only : groups, null, rows);
                if (groups == null) pair[0].Encoding = BlockEncoding.Constant;
            }
            pair[^1] = values;
            int* pairs = scratch.RentPointer<int>(rows);
            _pairs.Assign(pair, _types, new(pairs, rows), scratch);
            Extend(_counts, _known, _pairs.Count, 0);
            if (keyed) _groupOf.Grow(_pairs.Count, _known);
            // Pairs are numbered as they appear: a row brings a new one when its number is the next.
            for (int i = 0; keyed && _known < _pairs.Count; i++)
            {
                if (pairs[i] == _known) _groupOf.At(_known++) = groups == null ? only : groups[i];
            }
            if (_places)
            {
                int had = _firstsKnown;
                _firsts.Grow(_pairs.Count, had);
                _firsts.AsSpan(had, _pairs.Count - had).Fill(Int128.MaxValue);
                _firstsKnown = _pairs.Count;
                Int128* firsts = _firsts.Pointer;
                for (int i = 0; i < rows; i++) firsts[pairs[i]] = Int128.Min(firsts[pairs[i]], places[i]);
            }
            _known = _pairs.Count;
            long* counts = _counts.Pointer;
            if (times == null) for (int i = 0; i < rows; i++) counts[pairs[i]]++;
            else for (int i = 0; i < rows; i++) counts[pairs[i]] += times[i];
        }

        public override void Merge(Collected other, ReadOnlySpan<int> groups, int first)
        {
            var from = (Modes)other;
            using BlockScratch scratch = new();
            var (at, end) = from.IsKeyed && from._sealed ? (from.FirstOf(first), from.FirstOf(first + groups.Length)) : (0, from.Count);
            for (int length; at < end; at += length)
            {
                scratch.Reset();
                length = Math.Min(Step, end - at);
                int* ours = null;
                if (from.IsKeyed)
                {
                    ours = scratch.RentPointer<int>(length);
                    Renumber(new(ours, length), from._groupOf.AsSpan(at, length), groups, first);
                }
                Tally(from._pairs.Keys(from._types.Length - 1, at, length, _storage, scratch), ours, groups[0], from._counts.Pointer + at, _places ? from._firsts.Pointer + at : null, length, scratch);
            }
        }

        private bool IsKeyed => keyed;

        // The first pair of a group or of one behind it, of pairs in order of their groups.
        private int FirstOf(int group) => CountingSort.FirstOf(_groupOf.AsSpan(0, Count), group);

        public override void Seal(ReadOnlySpan<int> order)
        {
            _sealed = true;
            if (!keyed || Count == 0) return;
            int pairs = Count;
            using NativeArray<int> starts = new(order.Length + 1), renumbered = new(Math.Max(1, order.Length)), sorted = new(pairs), groups = new(pairs);
            Span<int> next = starts.AsSpan(0, order.Length + 1);
            next.Clear(); // counted up
            for (int g = 0; g < order.Length; g++) renumbered.At(order[g]) = g;
            for (int p = 0; p < pairs; p++) next[renumbered.At(_groupOf.At(p)) + 1]++;
            for (int g = 0; g < order.Length; g++) next[g + 1] += next[g];
            for (int p = 0; p < pairs; p++)
            {
                int group = renumbered.At(_groupOf.At(p)), at = next[group]++;
                (sorted.At(at), groups.At(at)) = (p, group);
            }
            _pairs.Seal(sorted.AsSpan(0, pairs));
            _counts.Reorder(sorted.AsSpan(0, pairs));
            if (_places) _firsts.Reorder(sorted.AsSpan(0, pairs));
            groups.AsSpan(0, pairs).CopyTo(_groupOf.Span);
        }

        public override void Pick(int count, int threads)
        {
            if (_picked) return;
            _picked = true;
            foreach (var (_, _, values) in _picks) values.Grow(0, count);
            if (count == 0 || Count == 0) return;
            using BlockScratch scratch = new(), held = new();
            ColumnBlock all = _pairs.Keys(_types.Length - 1, 0, Count, _storage, held);
            using NativeArray<int> room = new(3 * count);
            int* best = room.Pointer, rows = best + count, slots = rows + count;
            foreach (var (greatest, rule, values) in _picks)
            {
                if (rule is { } asked)
                {
                    PickCounted(asked, values, all, count, scratch);
                    continue;
                }
                new Span<int>(best, count).Fill(-1);
                for (int p = 0; p < Count; p++)
                {
                    ref int most = ref best[keyed ? _groupOf.At(p) : 0];
                    if (most < 0 || _counts.At(p) > _counts.At(most) || _counts.At(p) == _counts.At(most) && ListBlocks.Compare(all, p, all, most) is var order && (greatest ? order > 0 : order < 0)) most = p;
                }
                for (int start = 0; start < count; start += Step)
                {
                    scratch.Reset();
                    int taken = 0;
                    for (int g = start; g < Math.Min(count, start + Step); g++)
                    {
                        if (best[g] >= 0) (rows[taken], slots[taken++]) = (best[g], g);
                    }
                    if (taken == 0) continue;
                    ColumnBlock picked = BlockKernels.Take(all, rows, taken, nullRows: false, scratch);
                    for (int i = 0; i < taken; i++) rows[i] = i;
                    values.Set(picked, rows, slots, taken, scratch);
                }
            }
        }

        // What a rule makes of the counts of each group's values.
        private void PickCounted(CountRule rule, ValueSlots values, in ColumnBlock all, int count, BlockScratch scratch)
        {
            using NativeArray<int> starts = new(count + 1), rows = new(Count);
            using NativeArray<long> counts = new(Count);
            Span<int> next = starts.AsSpan(0, count + 1);
            next.Clear(); // counted up
            for (int p = 0; p < Count; p++) next[(keyed ? _groupOf.At(p) : 0) + 1]++;
            for (int g = 0; g < count; g++) next[g + 1] += next[g];
            for (int p = 0; p < Count; p++) rows.At(next[keyed ? _groupOf.At(p) : 0]++) = p;
            // Each start went on to the next one's: back by one.
            next[..count].CopyTo(next[1..]);
            next[0] = 0;
            if (rule.Statistic == CountStatistic.MostFrequent)
            {
                ByPlace order = new(_firsts.Pointer);
                for (int g = 0; g < count; g++) rows.AsSpan(next[g], next[g + 1] - next[g]).Sort(order);
            }
            for (int at = 0; at < Count; at++) counts.At(at) = _counts.At(rows.At(at));
            for (int start = 0; start < count; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, count - start);
                ColumnBlock made = ValueCounts.Read(rule, all, rows.Pointer, counts.Pointer, starts.Pointer + start, length, scratch);
                int* from = scratch.RentPointer<int>(length), slots = scratch.RentPointer<int>(length);
                for (int i = 0; i < length; i++) (from[i], slots[i]) = (i, start + i);
                values.Set(made, from, slots, length, scratch);
            }
        }

        private readonly struct ByPlace(Int128* firsts) : IComparer<int>
        {
            public int Compare(int x, int y) => firsts[x].CompareTo(firsts[y]);
        }

        public override void Reserve(int count, int parts)
        {
            foreach (var (_, _, values) in _picks) values.Reserve(count, parts);
            _picked = true;
        }

        public override void Put(Collected part, int number, int count, int at, int threads)
        {
            var from = (Modes)part;
            from.Pick(count, threads);
            for (int p = 0; p < _picks.Count; p++) _picks[p].Values.Put(from._picks[p].Values, number, count, at);
        }

        public override void Reorder(ReadOnlySpan<int> order)
        {
            if (!_picked) return;
            foreach (var (_, _, values) in _picks) values.Reorder(order);
        }

        public override ColumnBlock Read(int pick, int start, int length, BlockScratch scratch) =>
            _picked ? _picks[pick].Values.Read(start, length, scratch) : throw new InvalidOperationException("A mode is read once its groups are settled.");

        public override void Clear()
        {
            _pairs.Clear();
            (_known, _firstsKnown, _sealed, _picked) = (0, 0, false, false);
            foreach (var (_, _, values) in _picks) values.Clear();
        }

        public override void Settle()
        {
            _pairs.Dispose();
            _counts.Dispose();
            _groupOf.Dispose();
            _firsts.Dispose();
        }

        public override void Dispose()
        {
            Settle();
            foreach (var (_, _, values) in _picks) values.Dispose();
        }
    }
}
