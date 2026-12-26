using System.Numerics;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Which row each group goes by, its first one or its <paramref name="last"/> one, told by the places of the rows in an order
/// of all of them: blocks may come in any order, and what others saw is merged. A place is any number from 0 on.
/// </summary>
/// <param name="last">Whether it is the last one.</param>
/// <param name="skips">Whether some rows do not count (whoever gives them says which): a group may then have rows and no place.</param>
internal sealed unsafe class RowPlaces(bool last, bool skips) : IDisposable
{
    private readonly NativeArray<Int128> _places = new();
    private int _count;

    /// <summary>The place of a group without a row: one that any row's is before (or behind, of a last one).</summary>
    public Int128 None => last ? -1 : Int128.MaxValue;

    /// <summary>The places of the groups, for one that chooses the rows by more than their places and writes those it takes.</summary>
    public Int128* Pointer => _places.Pointer;

    public Int128 this[int group] => _places.At(group);

    /// <summary>Makes the groups from <paramref name="from"/> to before <paramref name="to"/>, without a row.</summary>
    public void Grow(int from, int to)
    {
        _places.Grow(to, from);
        _places.AsSpan(from, to - from).Fill(None);
        _count = to;
    }

    /// <summary>
    /// Looks at a block of rows, the first at place <paramref name="start"/>, and writes those that a group goes by from now on, each
    /// group's one: the rows (ascending) and their groups. How many they are.
    /// </summary>
    /// <param name="groups">The group of each row; null: all are of <paramref name="only"/>.</param>
    /// <param name="only">That group.</param>
    /// <param name="length">The rows.</param>
    /// <param name="valid">The rows that count; null: all.</param>
    /// <param name="start">The place of the first.</param>
    /// <param name="known">The groups there were before this block: it has a row of each made since.</param>
    /// <param name="late">Whether some rows seen before may be behind these.</param>
    /// <param name="rows">Room for <paramref name="length"/> rows.</param>
    /// <param name="slots">And as many groups.</param>
    public int Take(int* groups, int only, int length, ulong* valid, Int128 start, int known, bool late, int* rows, int* slots)
    {
        Int128* places = _places.Pointer;
        if (groups == null)
        {
            int row = valid == null ? last ? length - 1 : 0 : last ? LastSet(valid, length) : Masks.NextSet(new(valid, Masks.Words(length)), 0, length);
            if (row < 0 || row >= length || (last ? start + row <= places[only] : start + row >= places[only])) return 0;
            places[only] = start + row;
            (rows[0], slots[0]) = (row, only);
            return 1;
        }
        if (!last && !skips && !late) return New(places, groups, start, known, rows, slots);
        if (!last || valid != null || late) return Take(groups, length, valid, new OneByOne(start), rows, slots);
        for (int i = 0; i < length; i++) places[groups[i]] = start + i;
        return Left(places, groups, length, new OneByOne(start), rows, slots);
    }

    /// <summary>
    /// As <see cref="Take(int*, int, int, ulong*, Int128, int, bool, int*, int*)"/>, of rows at <paramref name="at"/>, in any order. A first row
    /// may turn out not to be it further on in the block: its group is written again then.
    /// </summary>
    public int Take(int* groups, int length, ulong* valid, Int128* at, int* rows, int* slots) => Take(groups, length, valid, new Listed(at), rows, slots);

    /// <summary>The places of the rows of a block.</summary>
    private interface IPlaceOf
    {
        Int128 this[int row] { get; }
    }

    private readonly struct OneByOne(Int128 start) : IPlaceOf
    {
        public Int128 this[int row] => start + row;
    }

    private readonly struct Listed(Int128* at) : IPlaceOf
    {
        public Int128 this[int row] => at[row];
    }

    private int Take<TPlaces>(int* groups, int length, ulong* valid, TPlaces at, int* rows, int* slots) where TPlaces : struct, IPlaceOf
    {
        Int128* places = _places.Pointer;
        int taken = 0;
        for (int i = 0; i < length; i++)
        {
            if (valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0) continue;
            Int128 place = at[i];
            ref Int128 now = ref places[groups[i]];
            if (last ? place <= now : place >= now) continue;
            now = place;
            if (last) continue;
            (rows[taken], slots[taken]) = (i, groups[i]);
            taken++;
        }
        return last ? Left(places, groups, length, at, rows, slots) : taken;
    }

    // Groups are numbered as they appear: a new one's first row is the one whose number is the next.
    private int New(Int128* places, int* groups, Int128 start, int known, int* rows, int* slots)
    {
        for (int i = 0, next = known; next < _count; i++)
        {
            if (groups[i] != next) continue;
            places[next] = start + i;
            (rows[next - known], slots[next - known]) = (i, next);
            next++;
        }
        return _count - known;
    }

    // The rows whose place is their group's, once all of the block are looked at.
    private static int Left<TPlaces>(Int128* places, int* groups, int length, TPlaces at, int* rows, int* slots) where TPlaces : struct, IPlaceOf
    {
        int taken = 0;
        for (int i = 0; i < length; i++)
        {
            (rows[taken], slots[taken]) = (i, groups[i]);
            taken += places[groups[i]] == at[i] ? 1 : 0;
        }
        return taken;
    }

    private static int LastSet(ulong* valid, int length)
    {
        for (int w = Masks.Words(length) - 1; w >= 0; w--)
        {
            if (valid[w] != 0) return (w << 6) + 63 - BitOperations.LeadingZeroCount(valid[w]);
        }
        return -1;
    }

    /// <summary>
    /// Takes in what <paramref name="other"/> saw of its groups from <paramref name="first"/> on, which are <paramref name="groups"/> here: writes
    /// those whose row is now that one's, by their numbers there (<paramref name="from"/>) and here. How many they are.
    /// </summary>
    public int Merge(RowPlaces other, ReadOnlySpan<int> groups, int first, int* from, int* slots)
    {
        Int128* places = _places.Pointer, others = other._places.Pointer + first;
        int taken = 0;
        for (int g = 0; g < groups.Length; g++)
        {
            ref Int128 place = ref places[groups[g]];
            if (last ? others[g] <= place : others[g] >= place) continue;
            place = others[g];
            (from[taken], slots[taken]) = (first + g, groups[g]);
            taken++;
        }
        return taken;
    }

    /// <summary>Whether the first <paramref name="count"/> groups are in the order of their rows.</summary>
    public bool InOrder(int count)
    {
        for (int g = 1; g < count; g++)
        {
            if (_places.At(g - 1) >= _places.At(g)) return false;
        }
        return true;
    }

    /// <summary>The numbers of as many groups as <paramref name="order"/> has places, in the order of their rows, by up to <paramref name="threads"/> threads. The places are lost.</summary>
    public void Sort(Span<int> order, int threads)
    {
        // Both halves of a place take few bits of their 64, but for places no one has: together they are one number.
        UInt128* places = (UInt128*)_places.Pointer;
        ulong upper = 0, lower = 0;
        for (int g = 0; g < order.Length; g++) (upper, lower) = (upper | (ulong)(places[g] >> 64), lower | (ulong)places[g]);
        int low = 64 - BitOperations.LeadingZeroCount(lower), bits = low + 64 - BitOperations.LeadingZeroCount(upper);
        if (bits <= 64)
        {
            using NativeArray<ulong> numbers = new(Math.Max(1, order.Length));
            for (int g = 0; g < order.Length; g++) numbers.At(g) = (low == 64 ? 0 : (ulong)(places[g] >> 64) << low) | (ulong)places[g];
            RowSort.Order(numbers.AsSpan(0, order.Length), bits, order, threads);
            return;
        }
        for (int g = 0; g < order.Length; g++) order[g] = g;
        _places.AsSpan(0, order.Length).Sort(order);
    }

    /// <summary>Room for <paramref name="count"/> groups, to be put there (<see cref="Put"/>).</summary>
    public void Reserve(int count) => _places.Reserve(count);

    /// <summary>The first <paramref name="count"/> groups of <paramref name="part"/> as those from <paramref name="at"/> on; side by side with others.</summary>
    public void Put(RowPlaces part, int count, int at) => part._places.AsSpan(0, count).CopyTo(_places.AsSpan(at));

    public void Reorder(ReadOnlySpan<int> order) => _places.Reorder(order);

    public void Dispose() => _places.Dispose();
}
