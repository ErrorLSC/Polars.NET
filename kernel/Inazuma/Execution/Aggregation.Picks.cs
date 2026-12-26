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

// The row a group goes by: its first or its last one, by the places of the rows or in the order of keys.
internal sealed unsafe partial class AggregateTable
{
    // The aggregates that go by the first or the last row, or by that of those with a value of an input: all by the same rows.
    private Picked PickedBy(bool last, int nonNull, int keep, ListKey[] by)
    {
        if (_picked.Find(p => p.Last == last && p.NonNull == nonNull && p.Keep == keep && p.By.Length == by.Length && !p.By.Where((k, i) => k.Register != by[i].Register || k.Order != by[i].Order).Any()) is { } known) return known;
        Picked picked = new(last, nonNull, keep, by);
        // The keys of the row a group goes by are kept as its values are, and written with them.
        for (int k = 0; k < by.Length; k++)
        {
            picked.Keys[k] = ValueSlots.Create(ValueTypes.IsBytes(by[k].Type) ? StorageType.Views : StorageTypes.Of(by[k].Type));
            picked.Values.Add((by[k].Register, _values.Count));
            _values.Add(picked.Keys[k]);
        }
        _picked.Add(picked);
        return picked;
    }

    // The rows of a block that groups go by from now on, and their values.
    // `kept`: the rows its condition is true for, which alone count then, not to be written; null: every row.
    private void Pick(Picked picked, ReadOnlySpan<ColumnBlock> columns, ulong* kept, int* groups, int only, int length, int known, Int128* places, BlockScratch scratch)
    {
        ulong* valid = kept;
        if (picked.NonNull >= 0)
        {
            int words = Masks.Words(length);
            ulong* loaded = scratch.RentPointer<ulong>(words);
            if (!columns[picked.NonNull].LoadValid(new(loaded, words)))
            {
                if (kept != null) Masks.And(new(loaded, words), new ReadOnlySpan<ulong>(kept, words));
                valid = loaded;
            }
        }
        int* rows = scratch.RentPointer<int>(length), slots = scratch.RentPointer<int>(length);
        if (places != null && groups == null && picked.By.Length == 0)
        {
            groups = scratch.RentPointer<int>(length);
            new Span<int>(groups, length).Fill(only);
        }
        int taken = picked.By.Length > 0 ? Choose(picked, columns, groups, only, length, valid, places, rows, slots, scratch)
            : places != null ? picked.Places.Take(groups, length, valid, places, rows, slots) : picked.Places.Take(groups, only, length, valid, _row, known, _late, rows, slots);
        foreach (var (input, values) in picked.Values) _values[values].Set(columns[input], rows, slots, taken, scratch);
    }

    /// <summary>
    /// The rows of a block that groups go by from now on where the rows are in the order of keys: of each group the best row of the
    /// block first (rows against rows), then that one against the row the group went by so far, whose keys are kept. Writes the
    /// rows and their groups, each group once; how many.
    /// </summary>
    private int Choose(Picked picked, ReadOnlySpan<ColumnBlock> columns, int* groups, int only, int length, ulong* valid, Int128* places, int* rows, int* slots, BlockScratch scratch)
    {
        ListKey[] by = picked.By;
        ColumnBlock* keys = scratch.RentPointer<ColumnBlock>(by.Length), held = scratch.RentPointer<ColumnBlock>(by.Length);
        for (int k = 0; k < by.Length; k++)
        {
            ColumnBlock block = columns[by[k].Register];
            keys[k] = block.Storage == StorageType.Null ? block : BlockKernels.Flatten(block, block.Storage, scratch);
        }
        int* candidates = picked.Candidates.Pointer;
        Int128* chosen = picked.Places.Pointer;
        Int128 none = picked.Places.None;
        bool last = picked.Last;
        int touched = 0;
        for (int i = 0; i < length; i++)
        {
            if (valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0) continue;
            int group = groups == null ? only : groups[i], candidate = candidates[group];
            if (candidate < 0)
            {
                candidates[group] = i;
                slots[touched++] = group;
            }
            else if (IsBefore(Order(by, keys, i, keys, candidate), places != null ? places[i] : _row + i, places != null ? places[candidate] : _row + candidate, last)) candidates[group] = i;
        }
        // The keys kept of the groups that have a row here: no other group's are looked at.
        for (int k = 0; k < by.Length; k++) held[k] = picked.Keys[k].Raw(slots, touched, _count, scratch);
        int taken = 0;
        for (int t = 0; t < touched; t++)
        {
            int group = slots[t], row = candidates[group];
            candidates[group] = -1;
            Int128 place = places != null ? places[row] : _row + row;
            if (chosen[group] != none && !IsBefore(Order(by, keys, row, held, group, picked.Keys), place, chosen[group], last)) continue;
            chosen[group] = place;
            (rows[taken], slots[taken]) = (row, group);
            taken++;
        }
        return taken;
    }

    /// <summary>The same of the groups of another table from <paramref name="first"/> on, which are <paramref name="groups"/> here (several may be one here): those whose row is now that one's, by their numbers there and here.</summary>
    private int Choose(Picked picked, Picked theirs, ReadOnlySpan<int> groups, int first, int* from, int* slots)
    {
        ListKey[] by = picked.By;
        using BlockScratch scratch = new();
        // Of the other table the groups merged alone are read: group `first + g` there is row `g` of its keys.
        ColumnBlock* keys = scratch.RentPointer<ColumnBlock>(by.Length), held = scratch.RentPointer<ColumnBlock>(by.Length);
        for (int k = 0; k < by.Length; k++) keys[k] = theirs.Keys[k].Read(first, groups.Length, scratch);
        int* candidates = picked.Candidates.Pointer;
        Int128* chosen = picked.Places.Pointer, others = theirs.Places.Pointer + first;
        Int128 none = picked.Places.None;
        bool last = picked.Last;
        int touched = 0;
        for (int g = 0; g < groups.Length; g++)
        {
            if (others[g] == none) continue;
            int group = groups[g], candidate = candidates[group];
            if (candidate < 0)
            {
                candidates[group] = g;
                slots[touched++] = group;
            }
            else if (IsBefore(Order(by, keys, g, keys, candidate), others[g], others[candidate], last)) candidates[group] = g;
        }
        for (int k = 0; k < by.Length; k++) held[k] = picked.Keys[k].Raw(slots, touched, _count, scratch);
        int taken = 0;
        for (int t = 0; t < touched; t++)
        {
            int group = slots[t], theirGroup = candidates[group];
            candidates[group] = -1;
            if (chosen[group] != none && !IsBefore(Order(by, keys, theirGroup, held, group, picked.Keys), others[theirGroup], chosen[group], last)) continue;
            chosen[group] = others[theirGroup];
            (from[taken], slots[taken]) = (first + theirGroup, group);
            taken++;
        }
        return taken;
    }

    // Whether a row is the one to go by rather than another: before it in the order of the keys (behind it, for the last one), and of
    // rows equal in all keys the one at the earlier place (the later one).
    private static bool IsBefore(int order, Int128 place, Int128 other, bool last) => last ? order > 0 || order == 0 && place > other : order < 0 || order == 0 && place < other;

    /// <summary>
    /// Row <paramref name="i"/> of key columns against row <paramref name="j"/> of others (flat blocks; with <paramref name="kept"/>
    /// the values alone of slots, which say themselves whether they hold one), as a sort puts rows
    /// (<see cref="RowSort"/>): key after key, a null where the key says (first or last, whatever its direction), values by the rule of
    /// values (a NaN the greatest, -0.0 as 0.0, texts by their bytes), the other way around for a key that descends.
    /// </summary>
    private static int Order(ListKey[] by, ColumnBlock* some, int i, ColumnBlock* others, int j, ValueSlots[]? kept = null)
    {
        for (int k = 0; k < by.Length; k++)
        {
            bool has = Has(some[k], i), hasOther = kept is null ? Has(others[k], j) : kept[k].Has(j);
            if (!has || !hasOther)
            {
                if (has == hasOther) continue;
                return has == by[k].Order.NullsFirst ? 1 : -1;
            }
            int order = ListBlocks.Compare(some[k], i, others[k], j);
            if (order != 0) return by[k].Order.Descending ? -order : order;
        }
        return 0;

        static bool Has(in ColumnBlock block, int at) => block.Storage != StorageType.Null && (block.Valid == null || (block.Valid[at >> 6] >> (at & 63) & 1) != 0);
    }

    /// <summary>
    /// The aggregates that take a value of each group's first row, or of its <paramref name="last"/> one: of all its rows, or of those with
    /// a value of the input <paramref name="nonNull"/> (-1: all), of those a condition is true for (<paramref name="keep"/>: its column; -1: all);
    /// the first or the last in the order of the rows, or in that of keys (<paramref name="by"/>).
    /// </summary>
    private sealed class Picked(bool last, int nonNull, int keep, ListKey[] by)
    {
        /// <summary>
        /// The keys the rows are in order by (over the sink's inputs); none: in the order of the rows. With keys the row a group goes by
        /// is the first (the last) in the order of the keys as a sort puts rows, of rows equal in all keys the first (the last) by
        /// its place: the keys of that row are kept (<see cref="Keys"/>), no other row's.
        /// </summary>
        public ListKey[] By => by;

        /// <summary>The keys of each group's row: among the table's values, which they are disposed with.</summary>
        public ValueSlots[] Keys { get; } = new ValueSlots[by.Length];

        /// <summary>For each group the row of a block it may go by, while that block is looked at (-1: none); with keys alone.</summary>
        public NativeArray<int> Candidates { get; } = new();

        public void Grow(int from, int to)
        {
            Places.Grow(from, to);
            if (by.Length == 0) return;
            Candidates.Grow(to, from);
            Candidates.AsSpan(from, to - from).Fill(-1);
        }

        public void Dispose()
        {
            Places.Dispose();
            Candidates.Dispose();
        }

        public bool Last => last;

        public int NonNull => nonNull;

        /// <summary>The column of a condition whose rows alone count; -1: every row.</summary>
        public int Keep => keep;

        public RowPlaces Places { get; } = new(last, skips: nonNull >= 0 || keep >= 0);

        /// <summary>What is taken of the row: the input, and where its values are kept.</summary>
        public List<(int Input, int Values)> Values { get; } = [];
    }
}
