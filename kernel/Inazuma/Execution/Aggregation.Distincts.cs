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

        /// <summary>Takes the values of a block's rows, of those <paramref name="condition"/> is true for where there is one.</summary>
        public void Add(in ColumnBlock block, ColumnBlock? condition, int* groups, int only, int rows, BlockScratch scratch)
        {
            if (condition is not { } holds || rows == 0)
            {
                Add(block, groups, only, rows, scratch);
                return;
            }
            Span<ulong> kept = scratch.RentMask(rows);
            int count = True(holds, kept, scratch);
            if (count == rows) Add(block, groups, only, rows, scratch);
            if (count == 0 || count == rows) return;
            int* taken = scratch.RentPointer<int>(count), groupOf = groups == null ? null : scratch.RentPointer<int>(count); // every one is written
            int at = 0;
            for (int w = 0; w < kept.Length; w++)
            {
                for (ulong word = kept[w]; word != 0; word &= word - 1)
                {
                    int row = (w << 6) + BitOperations.TrailingZeroCount(word);
                    if (groupOf != null) groupOf[at] = groups[row];
                    taken[at++] = row;
                }
            }
            Add(BlockKernels.Take(block, taken, count, nullRows: false, scratch), groupOf, only, count, scratch);
        }

        private readonly KeyGroups _pairs = new(2);
        private readonly IArrowType[] _types = [Int32Type.Default, type];
        private readonly StorageType _storage = ValueTypes.IsBytes(type) ? StorageType.Views : StorageTypes.Of(type);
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
