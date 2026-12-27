using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Kernels that look into lists, maps and structs: a list's length and an item of it, a map's keys, values and the value
/// of a key, a map made of keys and values, two values compared where they lie. Each takes the rows <c>wanted</c> (bits;
/// empty: every row) and does no work for another: such a row holds any value in a result of numbers, strings or
/// booleans, and no item (or a null) in a result of lists. Results lie in the scratch given or in the memory of the
/// blocks they came from.
/// </summary>
internal static unsafe class NestedBlocks
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool Has(ReadOnlySpan<ulong> rows, int row) => rows.IsEmpty || (rows[row >> 6] >> (row & 63) & 1) != 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool IsValid(in ColumnBlock block, int at) => block.Storage != StorageType.Null && (block.Valid == null || (block.Valid[at >> 6] >> (at & 63) & 1) != 0);

    /// <summary>The items of each list (the entries of each map) counted: UInt32, null for a null list.</summary>
    public static ColumnBlock Lengths(in ColumnBlock lists, BlockScratch scratch)
    {
        if (lists.Storage == StorageType.Null) return ColumnBlock.Nulls(lists.Length);
        int* offsets = (int*)lists.Values;
        uint* lengths = scratch.RentPointer<uint>(lists.Length);
        for (int i = 0; i < lists.Length; i++) lengths[i] = (uint)(offsets[i + 1] - offsets[i]);
        return ColumnBlock.Flat(StorageType.UInt32, lengths, lists.Valid, lists.Length);
    }

    /// <summary>The keys (<paramref name="field"/> 0) or the values (1) of maps as lists: the maps' own offsets and memory.</summary>
    public static ColumnBlock MapPart(in ColumnBlock maps, int field, BlockScratch scratch)
    {
        if (maps.Storage == StorageType.Null) return maps;
        ColumnBlock part = maps;
        part.Entries = scratch.RentPointer<ColumnBlock>(1);
        *part.Entries = maps.Entries->Storage == StorageType.Struct ? maps.Entries->Entries[field] : ColumnBlock.Nulls(0);
        return part;
    }

    /// <summary>
    /// The item of each list at an index counted from 0 (<paramref name="index"/>: Int32 or Int64 values); null for a
    /// null list, a null index and an index outside the list.
    /// </summary>
    public static ColumnBlock Item(in ColumnBlock lists, in ColumnBlock index, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = lists.Length;
        if (lists.Storage == StorageType.Null || index.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ColumnBlock at = index.Encoding == BlockEncoding.Dictionary ? BlockKernels.Flatten(index, index.Storage, scratch) : index;
        bool wide = at.Storage == StorageType.Int64;
        if (!wide && at.Storage != StorageType.Int32) throw new ArgumentException($"An index of {at.Storage} values.");
        int* offsets = (int*)lists.Values, items = scratch.RentPointer<int>(length);
        int first = length == 0 ? 0 : offsets[0], step = at.Encoding == BlockEncoding.Constant ? 0 : 1;
        for (int i = 0; i < length; i++)
        {
            items[i] = -1;
            if (!Has(wanted, i) || !IsValid(lists, i) || !IsValid(at, i * step)) continue;
            long k = wide ? ((long*)at.Values)[i * step] : ((int*)at.Values)[i * step];
            if ((ulong)k < (ulong)(offsets[i + 1] - offsets[i])) items[i] = offsets[i] - first + (int)k;
        }
        return BlockKernels.Take(lists.Items, items, length, nullRows: true, scratch);
    }

    /// <summary>
    /// For each map the place, among the items of <paramref name="maps"/>, of its first entry whose key is
    /// <paramref name="key"/>'s value of the row (as <see cref="Same"/> says; a null key is never found, neither as the
    /// one looked for nor as an entry's); -1 where there is none, and for a null map.
    /// </summary>
    public static int* Find(in ColumnBlock maps, in ColumnBlock key, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = maps.Length;
        int* found = scratch.RentPointer<int>(length);
        new Span<int>(found, length).Fill(-1);
        if (maps.Storage == StorageType.Null || key.Storage == StorageType.Null || maps.Entries->Storage != StorageType.Struct) return found;
        ColumnBlock looked = key.Encoding == BlockEncoding.Dictionary ? BlockKernels.Flatten(key, key.Storage, scratch) : key;
        ref readonly ColumnBlock keys = ref maps.Entries->Entries[0];
        int first = length == 0 ? 0 : ((int*)maps.Values)[0], step = looked.Encoding == BlockEncoding.Constant ? 0 : 1;
        bool plain = keys.Valid == null && keys.Storage == looked.Storage;
        if (wanted.IsEmpty)
        {
            for (int i = 0; i < length; i++) found[i] = Entry(maps, keys, looked, i, i * step, first, plain);
        }
        else
        {
            for (int w = 0; w < Masks.Words(length); w++)
            {
                for (ulong rows = wanted[w]; rows != 0; rows &= rows - 1)
                {
                    int i = (w << 6) + BitOperations.TrailingZeroCount(rows);
                    found[i] = Entry(maps, keys, looked, i, i * step, first, plain);
                }
            }
        }
        return found;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static int Entry(in ColumnBlock maps, in ColumnBlock keys, in ColumnBlock looked, int i, int key, int first, bool plain)
        {
            if (!IsValid(maps, i) || !IsValid(looked, key)) return -1;
            int* offsets = (int*)maps.Values;
            int from = offsets[i] - first, count = offsets[i + 1] - offsets[i];
            int at = plain ? keys.Storage switch
            {
                StorageType.Int8 or StorageType.UInt8 => IndexOf<byte>(keys, from, count, looked, key),
                StorageType.Int16 or StorageType.UInt16 => IndexOf<ushort>(keys, from, count, looked, key),
                StorageType.Int32 or StorageType.UInt32 => IndexOf<uint>(keys, from, count, looked, key),
                StorageType.Int64 or StorageType.UInt64 => IndexOf<ulong>(keys, from, count, looked, key),
                StorageType.Views => SearchViews(keys, from, count, looked, key),
                _ => Search(keys, from, count, looked, key),
            } : Search(keys, from, count, looked, key);
            return at < 0 ? -1 : from + at;
        }

        static int IndexOf<T>(in ColumnBlock keys, int from, int count, in ColumnBlock looked, int at) where T : unmanaged, IEquatable<T> =>
            new ReadOnlySpan<T>((T*)keys.Values + from, count).IndexOf(((T*)looked.Values)[at]);

        // Strings as views: one that lies in its view (12 bytes at most) is its length and its bytes there, compared at once
        // (the bytes past its end are not looked at); a longer one by its length and first bytes, then by all of them.
        static int SearchViews(in ColumnBlock keys, int from, int count, in ColumnBlock looked, int at)
        {
            ulong* key = (ulong*)looked.Values + 2L * at, views = (ulong*)keys.Values + 2L * from;
            int length = (int)key[0];
            if (length > BytesTests.MaxInline)
            {
                ReadOnlySpan<byte> bytes = looked.Bytes(at);
                for (int k = 0; k < count; k++)
                {
                    if (views[2 * k] == key[0] && keys.Bytes(from + k).SequenceEqual(bytes)) return k;
                }
                return -1;
            }
            // The length and the first four bytes; the eight after them.
            ulong low = length >= 4 ? ulong.MaxValue : ulong.MaxValue >> (8 * (4 - length)), high = length <= 4 ? 0 : ulong.MaxValue >> (8 * (12 - length));
            ulong first = key[0] & low, second = key[1] & high;
            for (int k = 0; k < count; k++)
            {
                if ((views[2 * k] & low ^ first | views[2 * k + 1] & high ^ second) == 0) return k;
            }
            return -1;
        }

        static int Search(in ColumnBlock keys, int from, int count, in ColumnBlock looked, int at)
        {
            for (int k = 0; k < count; k++)
            {
                if (IsValid(keys, from + k) && Same(keys, from + k, looked, at)) return k;
            }
            return -1;
        }
    }

    /// <summary>The value each map has for a key (<see cref="Find"/>); null where it has none, and for a null map.</summary>
    public static ColumnBlock MapValue(in ColumnBlock maps, in ColumnBlock key, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int* found = Find(maps, key, wanted, scratch);
        if (maps.Storage == StorageType.Null || maps.Entries->Storage != StorageType.Struct) return ColumnBlock.Nulls(maps.Length);
        return BlockKernels.Take(maps.Items.Field(1), found, maps.Length, nullRows: true, scratch);
    }

    /// <summary>Whether each map has a key (<see cref="Find"/>): booleans, null for a null map.</summary>
    public static ColumnBlock MapHas(in ColumnBlock maps, in ColumnBlock key, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = maps.Length;
        if (maps.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        int* found = Find(maps, key, wanted, scratch);
        Span<ulong> has = scratch.RentMask(length);
        has.Clear();
        for (int i = 0; i < length; i++) has[i >> 6] |= (found[i] >= 0 ? 1UL : 0) << (i & 63);
        fixed (ulong* bits = has) return ColumnBlock.Flat(StorageType.Bit, bits, maps.Valid, length); // scratch: native memory, whose address holds
    }

    /// <summary>
    /// Whether value <paramref name="i"/> of <paramref name="a"/> and value <paramref name="j"/> of <paramref name="b"/>
    /// (blocks of one type, flat or constant) are the same value, as grouping keys are: a null and a null, every NaN and
    /// another, -0.0 and 0.0, strings by their bytes; lists item by item, structs field by field, maps entry by entry in
    /// the entries' order.
    /// </summary>
    public static bool Same(in ColumnBlock a, int i, in ColumnBlock b, int j)
    {
        bool valid = IsValid(a, i);
        if (!valid || !IsValid(b, j)) return valid == IsValid(b, j);
        switch (a.Storage)
        {
            case StorageType.List:
            {
                int* x = (int*)a.Values, y = (int*)b.Values;
                int count = x[i + 1] - x[i], from = x[i] - x[0], other = y[j] - y[0];
                if (count != y[j + 1] - y[j]) return false;
                ref readonly ColumnBlock items = ref *a.Entries, others = ref *b.Entries;
                // Whole numbers without nulls: the bytes of the two runs.
                if (items.Storage == others.Storage && items.Storage is >= StorageType.Int8 and <= StorageType.Int128 && items.Valid == null && others.Valid == null)
                {
                    int size = StorageTypes.Size(items.Storage);
                    return new ReadOnlySpan<byte>((byte*)items.Values + (long)from * size, count * size).SequenceEqual(new ReadOnlySpan<byte>((byte*)others.Values + (long)other * size, count * size));
                }
                for (int k = 0; k < count; k++)
                {
                    if (!Same(items, from + k, others, other + k)) return false;
                }
                return true;
            }
            case StorageType.Struct:
                for (int f = 0; f < a.Width; f++)
                {
                    if (!Same(a.Entries[f], i, b.Entries[f], j)) return false;
                }
                return true;
            case StorageType.Bit:
                return ((((ulong*)a.Values)[i >> 6] >> (i & 63) ^ ((ulong*)b.Values)[j >> 6] >> (j & 63)) & 1) == 0;
            case StorageType.Views or StorageType.Offsets or StorageType.FixedBytes:
                return a.Bytes(i).SequenceEqual(b.Bytes(j));
            case StorageType.Float16:
                return ((Half*)a.Values)[i].Equals(((Half*)b.Values)[j]);
            case StorageType.Float32:
                return ((float*)a.Values)[i].Equals(((float*)b.Values)[j]);
            case StorageType.Float64:
                return ((double*)a.Values)[i].Equals(((double*)b.Values)[j]);
            case StorageType.Int8 or StorageType.UInt8:
                return ((byte*)a.Values)[i] == ((byte*)b.Values)[j];
            case StorageType.Int16 or StorageType.UInt16:
                return ((ushort*)a.Values)[i] == ((ushort*)b.Values)[j];
            case StorageType.Int32 or StorageType.UInt32:
                return ((uint*)a.Values)[i] == ((uint*)b.Values)[j];
            case StorageType.Int64 or StorageType.UInt64:
                return ((ulong*)a.Values)[i] == ((ulong*)b.Values)[j];
            case StorageType.Int128:
                return ((Int128*)a.Values)[i] == ((Int128*)b.Values)[j];
            default:
                throw new InvalidOperationException($"{a.Storage} values are not compared.");
        }
    }

    /// <summary>
    /// Whether the values of two blocks of lists, maps or structs of one type are the same in each row (<see cref="Same"/>),
    /// or with <paramref name="differ"/> whether they are not: booleans, null where either value is null as a whole.
    /// </summary>
    public static ColumnBlock Equal(in ColumnBlock a, in ColumnBlock b, bool differ, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        int length = a.Length;
        if (a.Storage == StorageType.Null || b.Storage == StorageType.Null) return ColumnBlock.Nulls(length);
        ulong* valid = BlockKernels.ValidInBoth(a, b, scratch);
        Span<ulong> equal = scratch.RentMask(length);
        equal.Clear();
        for (int i = 0; i < length; i++)
        {
            if (!Has(wanted, i) || valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0) continue;
            equal[i >> 6] |= (Same(a, i, b, i) != differ ? 1UL : 0) << (i & 63);
        }
        fixed (ulong* bits = equal) return ColumnBlock.Flat(StorageType.Bit, bits, valid, length); // scratch: native memory, whose address holds
    }

    /// <summary>The rows whose value is null as a whole, or with <paramref name="not"/> those whose value is not: booleans, never null.</summary>
    public static ColumnBlock IsNull(in ColumnBlock block, bool not, BlockScratch scratch)
    {
        Span<ulong> rows = scratch.RentMask(block.Length);
        if (block.Storage == StorageType.Null) Masks.Fill(rows, block.Length, false);
        else if (block.Valid == null) Masks.Fill(rows, block.Length, true);
        else block.ValidWords.CopyTo(rows);
        if (!not) Masks.Not(rows, block.Length);
        fixed (ulong* bits = rows) return ColumnBlock.Flat(StorageType.Bit, bits, null, block.Length); // scratch: native memory, whose address holds
    }

    /// <summary>
    /// A struct for each row from <paramref name="fields"/>, a block of the rows for each field, of any encoding, stored as
    /// <paramref name="storages"/> say: never null, whatever its fields are. Flat fields are the struct's as they lie.
    /// </summary>
    public static ColumnBlock StructOf(ReadOnlySpan<ColumnBlock> fields, ReadOnlySpan<StorageType> storages, int length, BlockScratch scratch)
    {
        ColumnBlock* held = scratch.RentPointer<ColumnBlock>(fields.Length);
        for (int f = 0; f < fields.Length; f++) held[f] = BlockKernels.Flatten(fields[f], storages[f], scratch);
        return new ColumnBlock { Storage = StorageType.Struct, Width = fields.Length, Length = length, Entries = held };
    }

    /// <summary>Field <paramref name="field"/> of structs: its values as they lie, null where the struct is null too.</summary>
    public static ColumnBlock FieldOf(in ColumnBlock structs, int field, BlockScratch scratch)
    {
        if (structs.Storage == StorageType.Null) return ColumnBlock.Nulls(structs.Length);
        ColumnBlock values = structs.Field(field);
        if (structs.Valid == null || values.Storage == StorageType.Null) return values;
        if (values.Valid == null)
        {
            values.Valid = structs.Valid;
            return values;
        }
        Span<ulong> both = scratch.RentMask(values.Length);
        values.ValidWords.CopyTo(both);
        Masks.And(both, structs.ValidWords);
        fixed (ulong* bits = both) values.Valid = bits; // scratch: native memory, whose address holds
        return values;
    }

    /// <summary>The two doubles of structs that have no other field, and the rows with both (<paramref name="valid"/>; null: all); false where no row has.</summary>
    public static bool Pairs(in ColumnBlock structs, BlockScratch scratch, out double* first, out double* second, out ulong* valid)
    {
        first = second = null;
        valid = null;
        if (structs.Storage == StorageType.Null) return false;
        ColumnBlock one = structs.Field(0), other = structs.Field(1);
        if (one.Storage == StorageType.Null || other.Storage == StorageType.Null) return false;
        first = (double*)one.Values;
        second = (double*)other.Values;
        if (structs.Valid == null && one.Valid == null && other.Valid == null) return true;
        int words = Masks.Words(structs.Length);
        valid = scratch.RentPointer<ulong>(words);
        new Span<ulong>(valid, words).Fill(ulong.MaxValue);
        if (structs.Valid != null) Masks.And(new(valid, words), structs.ValidWords);
        if (one.Valid != null) Masks.And(new(valid, words), one.ValidWords);
        if (other.Valid != null) Masks.And(new(valid, words), other.ValidWords);
        return true;
    }

    /// <summary>Lists, maps or structs on <paramref name="rows"/> alone: the values as they lie, null on every other row.</summary>
    public static ColumnBlock Only(in ColumnBlock block, ReadOnlySpan<ulong> rows, BlockScratch scratch)
    {
        if (block.Storage == StorageType.Null) return block;
        Span<ulong> valid = scratch.RentMask(block.Length);
        rows.CopyTo(valid);
        if (block.Valid != null) Masks.And(valid, block.ValidWords);
        ColumnBlock only = block;
        fixed (ulong* bits = valid) only.Valid = bits; // scratch: native memory, whose address holds
        return only;
    }

    /// <summary>
    /// A map for each row from <paramref name="parts"/>: a key, its value, the next key, its value, ... (blocks of the
    /// rows, the keys of one storage and the values of one, strings as views; of lists and structs too). A key that
    /// comes again in a row keeps its first place and takes the last value (<paramref name="distinct"/>: no row has
    /// one twice, which is then not looked for). A row with a null key has no map: its bit is set in
    /// <paramref name="nullKeys"/> (null: there is no such row) and its map has no entry.
    /// </summary>
    public static ColumnBlock MapOf(ReadOnlySpan<ColumnBlock> parts, int length, bool distinct, ReadOnlySpan<ulong> wanted, BlockScratch scratch, out ulong* nullKeys)
    {
        int entries = parts.Length / 2;
        Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(entries), values = scratch.Rent<ColumnBlock>(entries);
        for (int e = 0; e < entries; e++)
        {
            keys[e] = Plain(parts[2 * e], scratch);
            values[e] = Plain(parts[2 * e + 1], scratch);
        }
        Span<ulong> failed = scratch.RentMask(length);
        failed.Clear();
        bool fails = false;
        int* offsets = scratch.RentPointer<int>(length + 1), keyOf = scratch.RentPointer<int>(entries * length), valueOf = scratch.RentPointer<int>(entries * length), rowOf = scratch.RentPointer<int>(entries * length);
        int count = 0;
        offsets[0] = 0;
        for (int i = 0; i < length; i++)
        {
            offsets[i + 1] = count;
            if (!Has(wanted, i)) continue;
            bool nulls = false;
            for (int e = 0; e < entries; e++) nulls |= !IsValid(keys[e], At(keys[e], i));
            if (nulls)
            {
                failed[i >> 6] |= 1UL << (i & 63);
                fails = true;
                continue;
            }
            int start = count;
            for (int e = 0; e < entries; e++)
            {
                int known = start;
                if (!distinct)
                {
                    while (known < count && !Same(keys[keyOf[known]], At(keys[keyOf[known]], i), keys[e], At(keys[e], i))) known++;
                }
                else known = count;
                if (known < count)
                {
                    valueOf[known] = e;
                    continue;
                }
                (keyOf[count], valueOf[count], rowOf[count]) = (e, e, i);
                count++;
            }
            offsets[i + 1] = count;
        }
        fixed (ulong* bits = failed) nullKeys = fails ? bits : null; // scratch: native memory, whose address holds
        ColumnBlock* fields = scratch.RentPointer<ColumnBlock>(2), items = scratch.RentPointer<ColumnBlock>(1);
        fields[0] = Gather(keys, keyOf, rowOf, count, scratch);
        fields[1] = Gather(values, valueOf, rowOf, count, scratch);
        *items = new ColumnBlock { Storage = StorageType.Struct, Width = 2, Length = count, Entries = fields };
        return new ColumnBlock { Storage = StorageType.List, Values = offsets, Length = length, Entries = items };

        static ColumnBlock Plain(in ColumnBlock block, BlockScratch scratch) =>
            block.Encoding == BlockEncoding.Dictionary ? BlockKernels.Flatten(block, block.Storage, scratch) : block;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int At(in ColumnBlock block, int row) => block.Encoding == BlockEncoding.Constant ? 0 : row;

    /// <summary>
    /// <paramref name="count"/> values, each from one of <paramref name="blocks"/> (flat or constant, of one storage or of
    /// nulls; lists and structs of such in turn): value k is that of row <paramref name="rows"/>[k] of block <paramref name="from"/>[k]. A null is
    /// written as zeros, a null list as one without items.
    /// </summary>
    internal static ColumnBlock Gather(ReadOnlySpan<ColumnBlock> blocks, int* from, int* rows, int count, BlockScratch scratch)
    {
        StorageType storage = StorageType.Null;
        int width = 0, buffers = 0;
        foreach (ref readonly ColumnBlock block in blocks)
        {
            if (block.Storage == StorageType.Null) continue;
            if (storage != StorageType.Null && block.Storage != storage) throw new ArgumentException($"Blocks of {storage} and of {block.Storage} values in one column.");
            (storage, width) = (block.Storage, block.Width);
            buffers += block.BufferCount;
        }
        if (storage == StorageType.Null) return ColumnBlock.Nulls(count);
        if (StorageTypes.IsNested(storage)) return GatherNested(blocks, storage, width, from, rows, count, scratch);
        int size = storage switch
        {
            StorageType.Bit => 0,
            StorageType.FixedBytes => width,
            _ when StorageTypes.Size(storage) is > 0 and var known => known,
            _ => throw new ArgumentException($"{storage} values are not gathered."),
        };
        ColumnBlock result = new() { Storage = storage, Width = width, Length = count };
        // The data buffers of every block, one block's after another's: a view names its buffer by its number among them.
        int* bases = scratch.RentPointer<int>(blocks.Length);
        if (storage == StorageType.Views)
        {
            result.Buffers = scratch.RentPointer<BytesBuffer>(buffers);
            for (int b = 0; b < blocks.Length; b++)
            {
                bases[b] = result.BufferCount;
                if (blocks[b].Storage == StorageType.Null) continue;
                blocks[b].DataBuffers.CopyTo(new Span<BytesBuffer>(result.Buffers + result.BufferCount, blocks[b].BufferCount));
                result.BufferCount += blocks[b].BufferCount;
            }
        }
        Span<ulong> valid = scratch.RentMask(count);
        valid.Clear();
        int set = 0;
        if (size == 0)
        {
            Span<ulong> bits = scratch.RentMask(count);
            bits.Clear();
            for (int k = 0; k < count; k++)
            {
                ref readonly ColumnBlock block = ref blocks[from[k]];
                int at = At(block, rows[k]);
                if (!IsValid(block, at)) continue;
                valid[k >> 6] |= 1UL << (k & 63);
                set++;
                bits[k >> 6] |= (((ulong*)block.Values)[at >> 6] >> (at & 63) & 1) << (k & 63);
            }
            fixed (ulong* words = bits) result.Values = words; // scratch: native memory, whose address holds
        }
        else
        {
            byte* target = scratch.RentPointer<byte>(checked(count * size));
            for (int k = 0; k < count; k++, target += size)
            {
                ref readonly ColumnBlock block = ref blocks[from[k]];
                int at = At(block, rows[k]);
                if (!IsValid(block, at))
                {
                    new Span<byte>(target, size).Clear();
                    continue;
                }
                valid[k >> 6] |= 1UL << (k & 63);
                set++;
                Unsafe.CopyBlockUnaligned(target, (byte*)block.Values + (long)at * size, (uint)size);
                // A string that lies in a data buffer: the number of its buffer among all.
                if (storage == StorageType.Views && *(int*)target > BytesTests.MaxInline) ((int*)target)[2] += bases[from[k]];
            }
            result.Values = target - (long)count * size;
        }
        fixed (ulong* words = valid) result.Valid = set == count ? null : words; // scratch: native memory, whose address holds
        return result;
    }

    // The same of lists or structs: the items the values have, one value's behind another's, gathered in turn, or each field.
    private static ColumnBlock GatherNested(ReadOnlySpan<ColumnBlock> blocks, StorageType storage, int width, int* from, int* rows, int count, BlockScratch scratch)
    {
        ColumnBlock result = new() { Storage = storage, Width = width, Length = count };
        Span<ulong> valid = scratch.RentMask(count);
        valid.Clear(); // set by OR
        int set = 0;
        for (int k = 0; k < count; k++)
        {
            if (!IsValid(blocks[from[k]], rows[k])) continue;
            valid[k >> 6] |= 1UL << (k & 63);
            set++;
        }
        fixed (ulong* words = valid) result.Valid = set == count ? null : words; // scratch: native memory, whose address holds
        Span<ColumnBlock> parts = scratch.Rent<ColumnBlock>(blocks.Length);
        if (storage == StorageType.Struct)
        {
            result.Entries = scratch.RentPointer<ColumnBlock>(width);
            for (int f = 0; f < width; f++)
            {
                for (int b = 0; b < parts.Length; b++) parts[b] = blocks[b].Storage == StorageType.Null ? ColumnBlock.Nulls(blocks[b].Length) : blocks[b].Field(f);
                result.Entries[f] = Gather(parts, from, rows, count, scratch);
            }
            return result;
        }
        int* offsets = scratch.RentPointer<int>(count + 1);
        long total = 0;
        for (int k = 0; k < count; k++)
        {
            offsets[k] = (int)total;
            if (Items(blocks[from[k]], rows[k]) is var (_, items)) total += items;
        }
        if (total > int.MaxValue) throw new NotSupportedException($"Lists of {total} items in one block of {count} rows: more than a column of lists holds.");
        offsets[count] = (int)total;
        int* block = scratch.RentPointer<int>((int)Math.Max(1, total)), place = scratch.RentPointer<int>((int)Math.Max(1, total));
        for (int k = 0, at = 0; k < count; k++)
        {
            if (Items(blocks[from[k]], rows[k]) is not var (first, items)) continue;
            for (int i = 0; i < items; i++) (block[at], place[at++]) = (from[k], first + i);
        }
        for (int b = 0; b < parts.Length; b++) parts[b] = blocks[b].Storage == StorageType.Null ? ColumnBlock.Nulls(0) : blocks[b].Items;
        result.Values = offsets;
        result.Entries = scratch.RentPointer<ColumnBlock>(1);
        *result.Entries = Gather(parts, block, place, (int)total, scratch);
        return result;

        // Where the items of a list begin among those of its block, and how many it has; null for a null list, whatever lies under it.
        static (int First, int Items)? Items(in ColumnBlock lists, int row) =>
            IsValid(lists, row) && (int*)lists.Values is var offsets ? (offsets[row] - offsets[0], offsets[row + 1] - offsets[row]) : null;
    }

    /// <summary>For each row the list, map or struct (or null) of <paramref name="taken"/> where <paramref name="take"/> has its bit, else that of <paramref name="other"/>, a block of as many rows and of one type.</summary>
    internal static ColumnBlock Choose(ReadOnlySpan<ulong> take, in ColumnBlock taken, in ColumnBlock other, BlockScratch scratch)
    {
        int length = taken.Length;
        int* from = scratch.RentPointer<int>(length), rows = scratch.RentPointer<int>(length);
        for (int i = 0; i < length; i++) (from[i], rows[i]) = ((int)(take[i >> 6] >> (i & 63) & 1), i);
        Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(2);
        (blocks[0], blocks[1]) = (other, taken);
        return Gather(blocks, from, rows, length, scratch);
    }
}
