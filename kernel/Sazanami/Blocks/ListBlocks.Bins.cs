using System.Numerics;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

internal static unsafe partial class ListBlocks
{
    /// <summary>
    /// The upper ends of bins of one width between two numbers of <typeparamref name="T"/> (Int64 or Float64), <paramref name="bins"/> (Int64) of them, in order, as lists
    /// (<see cref="EquiWidthBins"/>); null where an operand is, and where there are no bins.
    /// </summary>
    /// <exception cref="NotSupportedException">The lists have more items than a block holds.</exception>
    public static ColumnBlock Bins<T>(in ColumnBlock least, in ColumnBlock greatest, in ColumnBlock bins, bool isNice, BlockScratch scratch) where T : unmanaged, INumber<T>
    {
        StorageType storage = StorageTypes.Of<T>();
        ColumnBlock low = BlockKernels.Flatten(least, storage, scratch), high = BlockKernels.Flatten(greatest, storage, scratch), many = BlockKernels.Flatten(bins, StorageType.Int64, scratch);
        high.Valid = BlockKernels.ValidInBoth(high, many, scratch);
        ulong* asked = BlockKernels.ValidInBoth(low, high, scratch);
        int length = low.Length, words = Masks.Words(length);
        ulong* found = scratch.RentPointer<ulong>(words);
        new Span<ulong>(found, words).Clear(); // set by OR
        int* offsets = scratch.RentPointer<int>(length + 1);
        long total = offsets[0] = 0;
        for (int row = 0; row < length; row++)
        {
            int count = MapKernel.IsSet(asked, row) ? Of(row, []) : -1;
            if (count >= 0) found[row >> 6] |= 1UL << (row & 63);
            total += Math.Max(0, count);
            if (total > System.Array.MaxLength) throw new NotSupportedException($"The bins of the rows of a block are more than {System.Array.MaxLength} together.");
            offsets[row + 1] = (int)total;
        }
        T* ends = scratch.RentPointer<T>((int)Math.Max(1, total)); // every one is written
        for (int row = 0; row < length; row++)
        {
            Span<T> own = new(ends + offsets[row], offsets[row + 1] - offsets[row]);
            if (own.IsEmpty) continue;
            Of(row, own);
            own.Reverse();
        }
        ColumnBlock* items = scratch.RentPointer<ColumnBlock>(1);
        *items = ColumnBlock.Flat(storage, ends, null, (int)total);
        return new ColumnBlock { Storage = StorageType.List, Values = offsets, Valid = found, Length = length, Entries = items };

        int Of(int row, Span<T> to) => typeof(T) == typeof(long)
            ? EquiWidthBins.Of(((long*)low.Values)[row], ((long*)high.Values)[row], ((long*)many.Values)[row], isNice, System.Runtime.InteropServices.MemoryMarshal.Cast<T, long>(to))
            : EquiWidthBins.Of(((double*)low.Values)[row], ((double*)high.Values)[row], ((long*)many.Values)[row], isNice, System.Runtime.InteropServices.MemoryMarshal.Cast<T, double>(to));
    }
}
