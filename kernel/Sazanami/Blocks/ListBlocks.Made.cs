namespace Kaminari.Sazanami.Blocks;

// Lists made of the items of lists: some of them (a slice, the first or the last), all in another order (reversed,
// sorted), each once (distinct), or those two lists share, have together, or the first has alone. The items stay where
// they lie until they are taken, once, by their numbers. A null list gives a null list.
internal static unsafe partial class ListBlocks
{
    /// <summary>Whether items of <paramref name="items"/> are ordered and told apart here (<see cref="Compare"/>): every kind but nulls, which are one value.</summary>
    public static bool HasOrder(StorageType items) => items != StorageType.Null;

    /// <summary>
    /// Value <paramref name="i"/> of <paramref name="a"/> against value <paramref name="j"/> of <paramref name="b"/> (flat
    /// blocks of one storage, or of nulls), by the rule of values inside a value: a null the smallest, numbers by their
    /// value with every NaN one value and the largest and -0.0 as 0.0, strings and binaries by their bytes, false before true;
    /// lists item by item, one that ends before those it begins, structs field by field, maps as the lists of their entries (kernel/Samidare/IR/SEMANTICS.md).
    /// </summary>
    public static int Compare(in ColumnBlock a, int i, in ColumnBlock b, int j)
    {
        bool valid = IsValid(a, i), other = IsValid(b, j);
        if (!valid || !other) return valid == other ? 0 : valid ? 1 : -1;
        switch (a.Storage)
        {
            case StorageType.Bit:
                return (int)(((ulong*)a.Values)[i >> 6] >> (i & 63) & 1) - (int)(((ulong*)b.Values)[j >> 6] >> (j & 63) & 1);
            case StorageType.Int8: return ((sbyte*)a.Values)[i].CompareTo(((sbyte*)b.Values)[j]);
            case StorageType.UInt8: return ((byte*)a.Values)[i].CompareTo(((byte*)b.Values)[j]);
            case StorageType.Int16: return ((short*)a.Values)[i].CompareTo(((short*)b.Values)[j]);
            case StorageType.UInt16: return ((ushort*)a.Values)[i].CompareTo(((ushort*)b.Values)[j]);
            case StorageType.Int32: return ((int*)a.Values)[i].CompareTo(((int*)b.Values)[j]);
            case StorageType.UInt32: return ((uint*)a.Values)[i].CompareTo(((uint*)b.Values)[j]);
            case StorageType.Int64: return ((long*)a.Values)[i].CompareTo(((long*)b.Values)[j]);
            case StorageType.UInt64: return ((ulong*)a.Values)[i].CompareTo(((ulong*)b.Values)[j]);
            case StorageType.Int128: return ((Int128*)a.Values)[i].CompareTo(((Int128*)b.Values)[j]);
            case StorageType.Float16: return Floating((double)((Half*)a.Values)[i], (double)((Half*)b.Values)[j]);
            case StorageType.Float32: return Floating(((float*)a.Values)[i], ((float*)b.Values)[j]);
            case StorageType.Float64: return Floating(((double*)a.Values)[i], ((double*)b.Values)[j]);
            case StorageType.Views or StorageType.Offsets or StorageType.FixedBytes:
                return a.Bytes(i).SequenceCompareTo(b.Bytes(j));
            case StorageType.List:
            {
                int* x = (int*)a.Values, y = (int*)b.Values;
                int count = x[i + 1] - x[i], others = y[j + 1] - y[j], from = x[i] - x[0], start = y[j] - y[0];
                for (int k = 0; k < Math.Min(count, others); k++)
                {
                    int order = Compare(*a.Entries, from + k, *b.Entries, start + k);
                    if (order != 0) return order;
                }
                return count.CompareTo(others);
            }
            case StorageType.Struct:
                for (int f = 0; f < a.Width; f++)
                {
                    int order = Compare(a.Entries[f], i, b.Entries[f], j);
                    if (order != 0) return order;
                }
                return 0;
            default:
                throw new InvalidOperationException($"{a.Storage} items are not ordered.");
        }

        static int Floating(double x, double y) => double.IsNaN(x) ? (double.IsNaN(y) ? 0 : 1) : double.IsNaN(y) ? -1 : x < y ? -1 : x > y ? 1 : 0;
    }

    // Items of one block by their numbers: in the order of the rule (or the other way around), equal ones in that of their numbers.
    private readonly struct ByValue(ColumnBlock items, bool descending) : IComparer<int>
    {
        public int Compare(int x, int y)
        {
            int order = ListBlocks.Compare(items, x, items, y);
            return order != 0 ? (descending ? -order : order) : x.CompareTo(y);
        }
    }

    // The lists whose row i has the items numbered taken[offsets[i]] to taken[offsets[i + 1]] of the items of `lists`, of which `count` are taken in all (`nullRows`: -1 is a null item).
    private static ColumnBlock Made(in ColumnBlock lists, int* offsets, int* taken, int count, ulong* valid, BlockScratch scratch, bool nullRows = false)
    {
        ColumnBlock* items = scratch.RentPointer<ColumnBlock>(1);
        *items = BlockKernels.Take(lists.Items, taken, count, nullRows, scratch);
        return new ColumnBlock { Storage = StorageType.List, Values = offsets, Valid = valid, Length = lists.Length, Entries = items };
    }

    private static long At(in ColumnBlock numbers, int row) =>
        numbers.Storage == StorageType.Int64 ? ((long*)numbers.Values)[numbers.Encoding == BlockEncoding.Constant ? 0 : row] : ((int*)numbers.Values)[numbers.Encoding == BlockEncoding.Constant ? 0 : row];

    private static ColumnBlock Whole(in ColumnBlock numbers, BlockScratch scratch)
    {
        ColumnBlock plain = numbers.Encoding == BlockEncoding.Dictionary ? BlockKernels.Flatten(numbers, numbers.Storage, scratch) : numbers;
        if (plain.Storage is not (StorageType.Int32 or StorageType.Int64 or StorageType.Null)) throw new ArgumentException($"A count of {plain.Storage} values.");
        return plain;
    }

    /// <summary>
    /// Of each list the items from <paramref name="offset"/> on (counted from 0; null block: from the first), at most
    /// <paramref name="count"/> of them (null block: all), or with <paramref name="last"/> its last <paramref name="count"/>
    /// items: blocks of the rows of Int32 or Int64 values. A number below 0 is 0; past the list there is no item. A
    /// null number gives a null list.
    /// </summary>
    public static ColumnBlock Slice(in ColumnBlock lists, ColumnBlock* offset, ColumnBlock* count, bool last, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        ColumnBlock from = offset == null ? default : Whole(*offset, scratch), most = count == null ? default : Whole(*count, scratch);
        if (offset != null && from.Storage == StorageType.Null || count != null && most.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        int* offsets = (int*)lists.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0], all = length == 0 ? 0 : offsets[length] - first;
        int* taken = scratch.RentPointer<int>(Math.Max(1, all));
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!IsValid(lists, i) || offset != null && !IsValid(from, from.Encoding == BlockEncoding.Constant ? 0 : i) || count != null && !IsValid(most, most.Encoding == BlockEncoding.Constant ? 0 : i)) continue;
            valid[i >> 6] |= 1UL << (i & 63);
            if (!Has(wanted, i)) continue;
            int start = offsets[i] - first, items = offsets[i + 1] - offsets[i];
            long skip = offset == null ? 0 : Math.Clamp(At(from, i), 0, items), keep = count == null ? items - skip : Math.Clamp(At(most, i), 0, items - skip);
            if (last) skip = items - keep;
            for (int k = 0; k < keep; k++) taken[total++] = start + (int)skip + k;
        }
        made[length] = total;
        fixed (ulong* bits = valid) return Made(lists, made, taken, total, bits, scratch); // scratch: native memory, whose address holds
    }

    /// <summary>The lists with one without items in place of each null one, on every row: none is null then. (Of a block of nulls: lists without items, of no items at all.)</summary>
    public static ColumnBlock OrEmpty(in ColumnBlock lists, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null)
        {
            int* none = scratch.RentPointer<int>(length + 1);
            new Span<int>(none, length + 1).Clear();
            ColumnBlock* no = scratch.RentPointer<ColumnBlock>(1);
            *no = ColumnBlock.Nulls(0);
            return new ColumnBlock { Storage = StorageType.List, Values = none, Length = length, Entries = no };
        }
        if (lists.Valid == null) return lists;
        // (A null list may have items where it lies: they are left out.)
        int* offsets = (int*)lists.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0], all = length == 0 ? 0 : offsets[length] - first;
        int* taken = scratch.RentPointer<int>(Math.Max(1, all));
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!IsValid(lists, i)) continue;
            for (int k = offsets[i] - first; k < offsets[i + 1] - first; k++) taken[total++] = k;
        }
        made[length] = total;
        return Made(lists, made, taken, total, null, scratch);
    }

    /// <summary>
    /// The items of each list's lists one behind another: a null list among them has none, and a null row is null. The items stay where they
    /// lie, unless a null list has some under it.
    /// </summary>
    public static ColumnBlock Flattened(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        ColumnBlock inner = lists.Items;
        int* outer = (int*)lists.Values, made = scratch.RentPointer<int>(length + 1);
        ColumnBlock* items = scratch.RentPointer<ColumnBlock>(1);
        if (inner.Storage == StorageType.Null || inner.Length == 0)
        {
            new Span<int>(made, length + 1).Clear();
            *items = inner.Storage == StorageType.Null ? ColumnBlock.Nulls(0) : inner.Items;
            return Of(lists);
        }
        if (inner.Storage != StorageType.List) throw new ArgumentException($"Items of {inner.Storage} flattened as lists.");
        int* offsets = (int*)inner.Values;
        int first = outer[0], under = offsets[0];
        if (!HidesItems(inner))
        {
            for (int i = 0; i <= length; i++) made[i] = offsets[outer[i] - first] - under;
            *items = inner.Items;
            return Of(lists);
        }
        int* taken = scratch.RentPointer<int>(offsets[inner.Length] - under);
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            for (int l = outer[i] - first; l < outer[i + 1] - first; l++)
            {
                if (!IsValid(inner, l)) continue;
                for (int k = offsets[l] - under; k < offsets[l + 1] - under; k++) taken[total++] = k;
            }
        }
        made[length] = total;
        *items = BlockKernels.Take(inner.Items, taken, total, nullRows: false, scratch);
        return Of(lists);

        ColumnBlock Of(in ColumnBlock lists) => new() { Storage = StorageType.List, Values = made, Valid = lists.Valid, Length = length, Entries = items };

        static bool HidesItems(in ColumnBlock lists)
        {
            if (lists.Valid == null) return false;
            int* offsets = (int*)lists.Values;
            for (int l = 0; l < lists.Length; l++)
            {
                if (!IsValid(lists, l) && offsets[l + 1] > offsets[l]) return true;
            }
            return false;
        }
    }

    /// <summary>The items of each list from the last to the first.</summary>
    public static ColumnBlock Reverse(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        int* offsets = (int*)lists.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0], all = length == 0 ? 0 : offsets[length] - first;
        int* taken = scratch.RentPointer<int>(Math.Max(1, all));
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            for (int k = offsets[i + 1] - first - 1; k >= offsets[i] - first; k--) taken[total++] = k;
        }
        made[length] = total;
        return Made(lists, made, taken, total, lists.Valid, scratch);
    }

    /// <summary>
    /// The items of each list in the order of the rule of values (<see cref="Compare"/>), or with
    /// <paramref name="descending"/> the other way around; equal items in the order they had. With
    /// <paramref name="distinct"/> instead each item once, in the order of its first place in the list.
    /// </summary>
    public static ColumnBlock Sort(in ColumnBlock lists, bool descending, bool distinct, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        ColumnBlock items = lists.Items;
        int* offsets = (int*)lists.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0];
        int* taken = scratch.RentPointer<int>(Math.Max(1, items.Length));
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            int start = offsets[i] - first, count = offsets[i + 1] - offsets[i];
            var numbers = new Span<int>(taken + total, count);
            for (int k = 0; k < count; k++) numbers[k] = start + k;
            if (items.Storage != StorageType.Null) numbers.Sort(new ByValue(items, descending && !distinct));
            total += distinct ? First(items, numbers) : count;
        }
        made[length] = total;
        return Made(lists, made, taken, total, lists.Valid, scratch);
    }

    /// <summary>
    /// The items of each list that <paramref name="numbers"/> names, a list of 64-bit integers for each row, counted from 1: in the order of the numbers, a null
    /// item for a number the list has no item of, or a null one. Null where either list is null.
    /// </summary>
    public static ColumnBlock Select(in ColumnBlock lists, in ColumnBlock numbers, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        if (numbers.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock places = BlockKernels.Flatten(numbers.Items, StorageType.Int64, scratch);
        int* offsets = (int*)lists.Values, named = (int*)numbers.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0], firstNumber = length == 0 ? 0 : named[0], total = 0;
        int* taken = scratch.RentPointer<int>(Math.Max(1, places.Length));
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!IsValid(lists, i) || !IsValid(numbers, i)) continue;
            valid[i >> 6] |= 1UL << (i & 63);
            if (!Has(wanted, i)) continue;
            int start = offsets[i] - first, items = offsets[i + 1] - offsets[i];
            for (int k = named[i] - firstNumber; k < named[i + 1] - firstNumber; k++)
                taken[total++] = IsValid(places, k) && ((long*)places.Values)[k] is var number && number >= 1 && number <= items ? start + (int)number - 1 : -1;
        }
        made[length] = total;
        fixed (ulong* bits = valid) return Made(lists, made, taken, total, bits, scratch, nullRows: true); // scratch: native memory, whose address holds
    }

    /// <summary>
    /// The items of each list whose key no item before has, in their order: <paramref name="keys"/> holds a list as long for each row, a key for each item
    /// (equal by <see cref="Compare"/>: a null and a null too). Null where the list is null.
    /// </summary>
    public static ColumnBlock UniqueBy(in ColumnBlock lists, in ColumnBlock keys, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        int* offsets = (int*)lists.Values, keyed = (int*)keys.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0], firstKey = length == 0 || keys.Storage == StorageType.Null ? 0 : keyed[0];
        int* taken = scratch.RentPointer<int>(Math.Max(1, lists.Items.Length));
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            int start = offsets[i] - first;
            var numbers = new Span<int>(taken + total, offsets[i + 1] - offsets[i]);
            int startKey = InOrderOfKeys(keys, i, firstKey, numbers), kept = First(keys.Items, numbers);
            for (int k = 0; k < kept; k++) numbers[k] += start - startKey;
            total += kept;
        }
        made[length] = total;
        return Made(lists, made, taken, total, lists.Valid, scratch);
    }

    /// <summary>
    /// The items of each list by their keys (<paramref name="keys"/>, as <see cref="UniqueBy"/> has them): for each row a list of lists, one for each key in the
    /// order of its first item, the items of equal keys in the order they had. Null where the list is null.
    /// </summary>
    public static ColumnBlock GroupBy(in ColumnBlock lists, in ColumnBlock keys, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null) return lists;
        int* offsets = (int*)lists.Values, keyed = (int*)keys.Values, made = scratch.RentPointer<int>(length + 1);
        int first = length == 0 ? 0 : offsets[0], firstKey = length == 0 || keys.Storage == StorageType.Null ? 0 : keyed[0], room = Math.Max(1, lists.Items.Length);
        // (Each is written before it is read.) An item's place: the number of the first item of its key before its own.
        int* taken = scratch.RentPointer<int>(room), groups = scratch.RentPointer<int>(room + 1);
        long* places = scratch.RentPointer<long>(room);
        int total = 0, count = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = count;
            if (!Has(wanted, i) || !IsValid(lists, i)) continue;
            int start = offsets[i] - first;
            var numbers = new Span<int>(taken + total, offsets[i + 1] - offsets[i]);
            var placed = new Span<long>(places, numbers.Length);
            int startKey = InOrderOfKeys(keys, i, firstKey, numbers);
            for (int k = 0, leads = 0; k < numbers.Length; k++)
            {
                if (k > 0 && keys.Items.Storage != StorageType.Null && Compare(keys.Items, numbers[leads], keys.Items, numbers[k]) != 0) leads = k;
                placed[k] = (long)numbers[leads] << 32 | (uint)numbers[k];
            }
            placed.Sort();
            for (int k = 0; k < placed.Length; k++)
            {
                if (k == 0 || placed[k] >> 32 != placed[k - 1] >> 32) groups[count++] = total;
                taken[total++] = (int)placed[k] - startKey + start;
            }
        }
        made[length] = count;
        groups[count] = total;
        ColumnBlock* items = scratch.RentPointer<ColumnBlock>(2);
        items[0] = BlockKernels.Take(lists.Items, taken, total, nullRows: false, scratch);
        items[1] = new() { Storage = StorageType.List, Values = groups, Length = count, Entries = items };
        return new() { Storage = StorageType.List, Values = made, Valid = lists.Valid, Length = length, Entries = items + 1 };
    }

    // Writes the numbers of the keys of row `row`, one for each of `numbers`, in the order of the rule, equal keys by number. The number of the first.
    private static int InOrderOfKeys(in ColumnBlock keys, int row, int firstKey, Span<int> numbers)
    {
        int* keyed = (int*)keys.Values;
        if (keys.Storage == StorageType.Null || !IsValid(keys, row) || keyed[row + 1] - keyed[row] != numbers.Length) throw new ArgumentException($"A list of {numbers.Length} items with another number of keys.");
        int start = keyed[row] - firstKey;
        for (int k = 0; k < numbers.Length; k++) numbers[k] = start + k;
        if (keys.Items.Storage != StorageType.Null) numbers.Sort(new ByValue(keys.Items, false));
        return start;
    }

    // Of numbers in the order of their items (equal ones by number), the first of each run of equal items, in the order of the numbers: how many.
    private static int First(in ColumnBlock items, Span<int> numbers)
    {
        int kept = 0;
        for (int k = 0; k < numbers.Length; k++)
        {
            if (k == 0 || Compare(items, numbers[k - 1], items, numbers[k]) != 0) numbers[kept++] = numbers[k];
        }
        numbers[..kept].Sort();
        return kept;
    }

    /// <summary>
    /// Of the items numbered <paramref name="numbers"/> (of one flat block, in an order of their own) each value once (equal by
    /// <see cref="Compare"/>: a null and a null too): of equal ones the first in that order stays, and those that stay keep
    /// that order, at the front of <paramref name="numbers"/>. How many they are. <paramref name="room"/> holds as many numbers.
    /// </summary>
    public static int Once(in ColumnBlock items, Span<int> numbers, Span<int> room)
    {
        int count = numbers.Length;
        if (count <= 1) return count;
        if (items.Storage == StorageType.Null) return 1; // one value, the null
        Span<int> places = room[..count];
        for (int k = 0; k < count; k++) places[k] = k;
        int kept = 0;
        fixed (int* numbered = numbers)
        {
            places.Sort(new ByNumbered(items, numbered));
            for (int k = 0; k < count; k++)
            {
                if (k == 0 || Compare(items, numbered[places[k - 1]], items, numbered[places[k]]) != 0) places[kept++] = places[k];
            }
        }
        places = places[..kept];
        places.Sort();
        // (A place is never before the one it goes to.)
        for (int k = 0; k < kept; k++) numbers[k] = numbers[places[k]];
        return kept;
    }

    // Places in a run of numbered items: in the order of the items' rule, equal ones in that of their places.
    private readonly struct ByNumbered(ColumnBlock items, int* numbers) : IComparer<int>
    {
        public int Compare(int x, int y)
        {
            int order = ListBlocks.Compare(items, numbers[x], items, numbers[y]);
            return order != 0 ? order : x.CompareTo(y);
        }
    }

    /// <summary>How two lists are put together: <see cref="Together"/>.</summary>
    public enum SetKind
    {
        /// <summary>The items of the first that the second holds too.</summary>
        Both,

        /// <summary>The items of the first, then those of the second that the first does not hold.</summary>
        Either,

        /// <summary>The items of the first that the second does not hold.</summary>
        FirstAlone,
    }

    /// <summary>
    /// For each row a list of the items of <paramref name="a"/> and of <paramref name="b"/> (lists of items of one
    /// storage), each once (equal by <see cref="Compare"/>: a null and a null too), in the order of their first place,
    /// those of the first list before those of the second. Null where either list is null.
    /// </summary>
    public static ColumnBlock Together(in ColumnBlock a, in ColumnBlock b, SetKind kind, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = a.Length;
        if (a.Storage == StorageType.Null || b.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        Span<ColumnBlock> items = scratch.Rent<ColumnBlock>(2);
        items[0] = a.Items;
        items[1] = b.Items;
        int* x = (int*)a.Values, y = (int*)b.Values, made = scratch.RentPointer<int>(length + 1);
        int firstA = length == 0 ? 0 : x[0], firstB = length == 0 ? 0 : y[0], most = items[0].Length + items[1].Length;
        int* block = scratch.RentPointer<int>(Math.Max(1, most)), place = scratch.RentPointer<int>(Math.Max(1, most));
        int* ofA = scratch.RentPointer<int>(Math.Max(1, items[0].Length)), ofB = scratch.RentPointer<int>(Math.Max(1, items[1].Length));
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!IsValid(a, i) || !IsValid(b, i)) continue;
            valid[i >> 6] |= 1UL << (i & 63);
            if (!Has(wanted, i)) continue;
            // Each list's items once, in the order of their first place; the second list's also in the order of the rule, to be looked for.
            var left = new Span<int>(ofA, x[i + 1] - x[i]);
            var right = new Span<int>(ofB, y[i + 1] - y[i]);
            for (int k = 0; k < left.Length; k++) left[k] = x[i] - firstA + k;
            for (int k = 0; k < right.Length; k++) right[k] = y[i] - firstB + k;
            if (items[0].Storage != StorageType.Null) left.Sort(new ByValue(items[0], false));
            left = left[..First(items[0], left)];
            if (items[1].Storage != StorageType.Null) right.Sort(new ByValue(items[1], false));
            foreach (int item in left)
            {
                if (kind == SetKind.Either || Holds(items[1], right, items[0], item) == (kind == SetKind.Both)) (block[total], place[total++]) = (0, item);
            }
            if (kind != SetKind.Either) continue;
            // Those of the second that the first has not, each once in the order of their first place: `left` in the order of the rule again to be looked for.
            if (items[0].Storage != StorageType.Null) left.Sort(new ByValue(items[0], false));
            Span<int> distinct = right[..First(items[1], right)];
            foreach (int item in distinct)
            {
                if (!Holds(items[0], left, items[1], item)) (block[total], place[total++]) = (1, item);
            }
        }
        made[length] = total;
        ColumnBlock* together = scratch.RentPointer<ColumnBlock>(1);
        *together = NestedBlocks.Gather(items, block, place, total, scratch);
        fixed (ulong* bits = valid) return new ColumnBlock { Storage = StorageType.List, Values = made, Valid = bits, Length = length, Entries = together }; // scratch: native memory, whose address holds
    }

    /// <summary>
    /// For each row a list of the items of <paramref name="a"/> and behind them those of <paramref name="b"/> (lists of
    /// items of one storage), every one. Null where either list is null.
    /// </summary>
    public static ColumnBlock Concat(in ColumnBlock a, in ColumnBlock b, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = a.Length;
        if (a.Storage == StorageType.Null || b.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        Span<ColumnBlock> items = scratch.Rent<ColumnBlock>(2);
        items[0] = a.Items;
        items[1] = b.Items;
        int* x = (int*)a.Values, y = (int*)b.Values, made = scratch.RentPointer<int>(length + 1);
        int firstA = length == 0 ? 0 : x[0], firstB = length == 0 ? 0 : y[0], most = items[0].Length + items[1].Length;
        // (Every number is written before it is read: `total` of them.)
        int* block = scratch.RentPointer<int>(Math.Max(1, most)), place = scratch.RentPointer<int>(Math.Max(1, most));
        Span<ulong> valid = scratch.RentMask(length);
        valid.Clear();
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            made[i] = total;
            if (!IsValid(a, i) || !IsValid(b, i)) continue;
            valid[i >> 6] |= 1UL << (i & 63);
            if (!Has(wanted, i)) continue;
            for (int k = x[i] - firstA; k < x[i + 1] - firstA; k++) (block[total], place[total++]) = (0, k);
            for (int k = y[i] - firstB; k < y[i + 1] - firstB; k++) (block[total], place[total++]) = (1, k);
        }
        made[length] = total;
        ColumnBlock* together = scratch.RentPointer<ColumnBlock>(1);
        *together = NestedBlocks.Gather(items, block, place, total, scratch);
        fixed (ulong* bits = valid) return new ColumnBlock { Storage = StorageType.List, Values = made, Valid = bits, Length = length, Entries = together }; // scratch: native memory, whose address holds
    }

    // Whether one of `sorted` (numbers of items of `among`, in the order of the rule) is an item equal to item `item` of `of`.
    private static bool Holds(in ColumnBlock among, ReadOnlySpan<int> sorted, in ColumnBlock of, int item)
    {
        int low = 0, high = sorted.Length - 1;
        while (low <= high)
        {
            int middle = (low + high) >>> 1, order = Compare(among, sorted[middle], of, item);
            if (order == 0) return true;
            if (order < 0) low = middle + 1;
            else high = middle - 1;
        }
        return false;
    }
}
