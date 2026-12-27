using System.Numerics;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

internal static unsafe partial class BlockKernels
{
    /// <summary>
    /// The <paramref name="count"/> rows of <paramref name="block"/> that <paramref name="rows"/> names, in any order, with
    /// repeats; with <paramref name="nullRows"/>, -1 names a null row. The encoding stays: of a dictionary only the indices
    /// are taken. The rows are not checked.
    /// </summary>
    public static ColumnBlock Take(in ColumnBlock block, int* rows, int count, bool nullRows, BlockScratch scratch)
    {
        ColumnBlock result = block;
        result.Length = count;
        if (block.Storage == StorageType.Null || count == 0) return result;
        if (block.Encoding == BlockEncoding.Constant)
        {
            // A null row has no constant value beside the others.
            if (!nullRows || block.Valid != null && (block.Valid[0] & 1) == 0) return result;
            return Take(Flatten(OneRow(block), block.Storage, scratch), Zeros(rows, count, scratch), count, nullRows, scratch);
        }
        if (block.Length == 0) return Flatten(ColumnBlock.Nulls(count), block.Storage, scratch); // each row is null (of lists or structs: a block of nulls)
        int* safe = rows;
        if (block.Valid != null || nullRows)
        {
            ulong* valid = scratch.RentPointer<ulong>(Masks.Words(count));
            int set = block.Valid == null ? Bits(null, rows, count, valid) : nullRows ? BitsOrNull(block.Valid, rows, count, valid) : Bits(block.Valid, rows, count, valid);
            result.Valid = set == count ? null : valid;
            if (nullRows && result.Valid != null)
            {
                safe = scratch.RentPointer<int>(count);
                for (int i = 0; i < count; i++) safe[i] = Math.Max(rows[i], 0);
            }
        }
        if (StorageTypes.IsNested(block.Storage) && block.Encoding != BlockEncoding.Dictionary) return TakeNested(block, rows, count, nullRows, result, scratch);
        if (block.Storage == StorageType.Bit && block.Encoding == BlockEncoding.Flat)
        {
            ulong* bits = scratch.RentPointer<ulong>(Masks.Words(count));
            Bits((ulong*)block.Values, safe, count, bits);
            result.Values = bits;
            return result;
        }
        result.Values = block.Encoding == BlockEncoding.Dictionary ? Values<uint>(block.Values, safe, count, scratch)
            : StorageTypes.Size(block.Storage) switch
            {
                1 => Values<byte>(block.Values, safe, count, scratch),
                2 => Values<ushort>(block.Values, safe, count, scratch),
                4 => Values<uint>(block.Values, safe, count, scratch),
                8 => Values<ulong>(block.Values, safe, count, scratch),
                16 => Values<Int128>(block.Values, safe, count, scratch),
                _ => throw Unsupported(block.Storage),
            };
        return result;

        static ColumnBlock OneRow(ColumnBlock block)
        {
            block.Length = 1;
            return block;
        }

        // The one row, or none.
        static int* Zeros(int* rows, int count, BlockScratch scratch)
        {
            int* zeros = scratch.RentPointer<int>(count);
            for (int i = 0; i < count; i++) zeros[i] = Math.Min(rows[i], 0);
            return zeros;
        }
    }

    /// <summary>
    /// As <see cref="Take"/>, of a block of lists without a copy of their items: a dictionary whose entries are the lists of <paramref name="block"/>, for the
    /// kernels that read lists through their rows' numbers (<see cref="ListBlocks.Measure{T}(in ColumnBlock, in ColumnBlock, VectorMeasure, ReadOnlySpan{ulong}, BlockScratch, out ulong*)"/>)
    /// alone. The memory of <paramref name="block"/> must outlive it.
    /// </summary>
    public static ColumnBlock Refer(in ColumnBlock block, int* rows, int count, bool nullRows, BlockScratch scratch)
    {
        if (block.Storage != StorageType.List || block.Encoding == BlockEncoding.Dictionary || block.Length == 0 || count == 0) return Take(block, rows, count, nullRows, scratch);
        int* places = scratch.RentPointer<int>(count);
        ulong* valid = nullRows ? scratch.RentPointer<ulong>(Masks.Words(count)) : null;
        if (nullRows && Bits(null, rows, count, valid) == count) valid = null;
        for (int i = 0; i < count; i++) places[i] = Math.Max(rows[i], 0);
        ColumnBlock* lists = scratch.RentPointer<ColumnBlock>(1);
        *lists = block;
        ColumnBlock result = ColumnBlock.Flat(StorageType.List, places, valid, count);
        result.Encoding = BlockEncoding.Dictionary;
        result.Entries = lists;
        return result;
    }

    /// <summary>
    /// Row numbers that go up by one every <paramref name="each"/> places: <paramref name="first"/> for the places left of it from
    /// <paramref name="phase"/> on (each - phase of them), then first + 1 for each places, and so on, <paramref name="count"/> in
    /// all into <paramref name="rows"/>. What <see cref="Take"/> takes for rows that are each given so many times one after another.
    /// </summary>
    public static void Repeated(int first, int each, int phase, int* rows, int count)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(each, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)phase, (uint)each, nameof(phase));
        for (int i = 0; i < count; first++, phase = 0)
        {
            int n = Math.Min(each - phase, count - i);
            new Span<int>(rows + i, n).Fill(first);
            i += n;
        }
    }

    /// <summary>
    /// Row numbers that go round <paramref name="each"/> rows: from <paramref name="first"/> + <paramref name="phase"/> up to
    /// first + each - 1, then from first again, <paramref name="count"/> in all into <paramref name="rows"/>. What <see cref="Take"/>
    /// takes for a run of rows given again and again.
    /// </summary>
    public static void Cycled(int first, int each, int phase, int* rows, int count)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(each, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual((uint)phase, (uint)each, nameof(phase));
        for (int i = 0; i < count; phase = 0)
        {
            int n = Math.Min(each - phase, count - i), row = first + phase;
            for (int j = 0; j < n; j++) rows[i + j] = row + j;
            i += n;
        }
    }

    private static T* Values<T>(void* values, int* rows, int count, BlockScratch scratch) where T : unmanaged
    {
        T* from = (T*)values, target = scratch.RentPointer<T>(count);
        for (int i = 0; i < count; i++) target[i] = from[rows[i]];
        return target;
    }

    // The bits of the rows (null: whether a row is one at all), 64 at a time; how many are set.
    private static int Bits(ulong* bits, int* rows, int count, ulong* target)
    {
        int set = 0;
        for (int start = 0; start < count; start += 64)
        {
            ulong word = 0;
            int length = Math.Min(64, count - start);
            if (bits == null) for (int i = 0; i < length; i++) word |= (ulong)(~rows[start + i] >>> 31) << i;
            else for (int i = 0; i < length; i++) word |= (bits[rows[start + i] >> 6] >> (rows[start + i] & 63) & 1) << i;
            target[start >> 6] = word;
            set += BitOperations.PopCount(word);
        }
        return set;
    }

    private static int BitsOrNull(ulong* bits, int* rows, int count, ulong* target)
    {
        int set = 0;
        for (int start = 0; start < count; start += 64)
        {
            ulong word = 0;
            for (int i = 0, length = Math.Min(64, count - start); i < length; i++)
            {
                int row = rows[start + i];
                if (row >= 0) word |= (bits[row >> 6] >> (row & 63) & 1) << i;
            }
            target[start >> 6] = word;
            set += BitOperations.PopCount(word);
        }
        return set;
    }
}
