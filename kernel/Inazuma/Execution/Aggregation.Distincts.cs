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

// The distinct values of a group, counted.
internal sealed unsafe partial class AggregateTable
{
    /// <summary>
    /// The distinct values of an input in each group, null as one of them, counted: every pair of a group and a value is kept once.
    /// With <paramref name="keep"/> (the column of a condition; -1: none) the values of the rows it is true for alone.
    /// </summary>
    private sealed class Distincts(int input, int keep, IArrowType type) : IDisposable
    {
        /// <summary>The column of the condition whose rows alone are counted; -1: every row.</summary>
        public int Keep => keep;

        /// <summary>Takes the values of a block's rows, of those the condition is true for where there is one (<paramref name="true"/>: those rows; null: every row).</summary>
        public void Add(in ColumnBlock block, ulong* @true, int* groups, int only, int rows, BlockScratch scratch)
        {
            if (@true == null || rows == 0)
            {
                Add(block, groups, only, rows, scratch);
                return;
            }
            ReadOnlySpan<ulong> kept = new(@true, Masks.Words(rows));
            int count = Masks.Count(kept);
            if (count == rows) Add(block, groups, only, rows, scratch);
            if (count == 0 || count == rows) return;
            int* groupOf = groups == null ? null : (int*)BlockKernels.Compact(ColumnBlock.Flat(StorageType.Int32, groups, null, rows), kept, count, scratch).Values;
            Add(BlockKernels.Compact(block, kept, count, scratch), groupOf, only, count, scratch);
        }

        /// <summary>The share of the others' values it takes, by number (<see cref="ShareOut"/>); null: all.</summary>
        public int? Share { get; set; }

        private int[]? _shares; // where each share of the pairs starts, and behind them the last one's end; null: they are not shared out
        private readonly KeyGroups _pairs = new(2);
        private readonly IArrowType[] _types = [Int32Type.Default, type];
        private readonly StorageType _storage = StorageTypes.InBlocks(type);
        private readonly NativeArray<long> _counts = new();
        private readonly NativeArray<int> _groupOf = new(); // of each pair
        private bool _sealed; // the pairs are in order of their groups

        public int Input => input;

        public int Pairs => _pairs.Count;

        public bool IsSealed => _sealed;

        public long BytesUsed => _pairs.TextBytes;

        public ReadOnlySpan<long> Counts(int start, int length) => _counts.AsSpan(start, length);

        public void Grow(int from, int to) => Extend(_counts, from, to, 0);

        public void Add(in ColumnBlock block, int* groups, int only, int rows, BlockScratch scratch)
        {
            Span<ColumnBlock> pair = scratch.Rent<ColumnBlock>(2);
            pair[0] = ColumnBlock.Flat(StorageType.Int32, groups == null ? &only : groups, null, rows);
            if (groups == null) pair[0].Encoding = BlockEncoding.Constant;
            pair[1] = block;
            int* pairs = scratch.RentPointer<int>(rows);
            int next = _pairs.Count;
            _pairs.Assign(pair, _types, new(pairs, rows), scratch);
            if (next == _pairs.Count) return;
            _groupOf.Grow(_pairs.Count, next);
            // Pairs are numbered as they appear: a row brings a new one when its number is the next.
            for (int i = 0; next < _pairs.Count; i++)
            {
                if (pairs[i] != next) continue;
                int group = groups == null ? only : groups[i];
                _groupOf.At(next++) = group;
                _counts.At(group)++;
            }
        }

        /// <summary>Takes in the pairs of the groups of <paramref name="other"/> from <paramref name="first"/> on: all, or some of one that is sealed.</summary>
        public void Merge(Distincts other, ReadOnlySpan<int> groups, int first)
        {
            using BlockScratch scratch = new();
            int from = 0, end = other.Pairs;
            if (Share is { } share) (from, end) = (other._shares![share], other._shares[share + 1]);
            else if (other._sealed) (from, end) = (other.FirstOf(first), other.FirstOf(first + groups.Length));
            for (int start = from; start < end; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, end - start);
                int* ours = scratch.RentPointer<int>(length);
                for (int i = 0; i < length; i++) ours[i] = groups[other._groupOf.At(start + i) - first];
                Add(other._pairs.Keys(1, start, length, _storage, scratch), ours, 0, length, scratch);
            }
        }

        /// <summary>
        /// Puts the pairs of the groups from <paramref name="first"/> to before <paramref name="last"/> in the order of <paramref name="shares"/> shares of the values, told by their hashes: any group's equal
        /// values are in the same one, of every table. (Where it is sealed, it is so still.) No more are added.
        /// </summary>
        public void ShareOut(int first, int last, int shares)
        {
            int from = _sealed ? FirstOf(first) : 0, end = _sealed ? FirstOf(last) : Pairs, pairs = Pairs;
            _shares = new int[shares + 1];
            using NativeArray<ushort> shareOf = new(Math.Max(1, end - from));
            using KeyGroups hashing = new(1);
            using BlockScratch scratch = new();
            Span<int> starts = stackalloc int[KeyGroups.Partitions + 1]; // 4 KB, once for a table: written whole for each block
            for (int start = from; start < end; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, end - start);
                Span<int> order = scratch.Rent<int>(length);
                hashing.Partition([_pairs.Keys(1, start, length, _storage, scratch)], [type], order, starts, scratch);
                for (int p = 0; p < KeyGroups.Partitions; p++)
                {
                    ushort share = (ushort)(p * shares / KeyGroups.Partitions);
                    foreach (int pair in order[starts[p]..starts[p + 1]]) shareOf.At(start - from + pair) = share;
                    _shares[share + 1] += starts[p + 1] - starts[p];
                }
            }
            _shares[0] = from;
            for (int s = 0; s < shares; s++) _shares[s + 1] += _shares[s];
            using NativeArray<int> sorted = new(Math.Max(1, pairs));
            for (int p = 0; p < pairs; p++) sorted.At(p) = p;
            int[] next = [.. _shares];
            for (int p = from; p < end; p++) sorted.At(next[shareOf.At(p - from)]++) = p;
            _pairs.Seal(sorted.AsSpan(0, pairs));
            _groupOf.Reorder(sorted.AsSpan(0, pairs));
        }

        /// <summary>How many pairs the groups from <paramref name="first"/> to before <paramref name="end"/> have; before it is sealed: all have.</summary>
        public int PairsOf(int first, int end) => _sealed ? FirstOf(end) - FirstOf(first) : Pairs;

        /// <summary>Counts the values <paramref name="other"/> has, none of which is here, of the groups <paramref name="groups"/> says: without the pairs, no more are taken then.</summary>
        public void AddCounts(Distincts other, ReadOnlySpan<int> groups)
        {
            for (int g = 0; g < groups.Length; g++) _counts.At(groups[g]) += other._counts.At(g);
        }

        // The first pair of a group or of one behind it.
        private int FirstOf(int group) => CountingSort.FirstOf(_groupOf.AsSpan(0, Pairs), group);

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

        /// <summary>Puts the pairs back in the order of their groups after <see cref="ShareOut"/>, where they were in it.</summary>
        public void Regroup()
        {
            if (!_sealed) return;
            int groups = 0;
            foreach (int group in _groupOf.AsSpan(0, Pairs)) groups = Math.Max(groups, group + 1);
            using NativeArray<int> same = new(Math.Max(1, groups));
            for (int g = 0; g < groups; g++) same.At(g) = g;
            Seal(same.AsSpan(0, groups));
        }

        public void Reserve(int count) => _counts.Reserve(count);

        /// <summary>The counts of a part, without its pairs.</summary>
        public void Put(Distincts part, int count, int at) => part._counts.AsSpan(0, count).CopyTo(_counts.AsSpan(at));

        /// <summary>The counts in another order: the pairs are not asked for again.</summary>
        public void Reorder(ReadOnlySpan<int> order) => _counts.Reorder(order);

        public void Clear()
        {
            _pairs.Clear();
            _sealed = false;
        }

        /// <summary>Nothing but the counts is read from now on.</summary>
        public void Settle()
        {
            _pairs.Dispose();
            _groupOf.Dispose();
        }

        public void Dispose()
        {
            _pairs.Dispose();
            _counts.Dispose();
            _groupOf.Dispose();
        }
    }
}
