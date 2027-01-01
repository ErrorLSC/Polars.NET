using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

/// <summary>Divisors, factorials and combinations of Int64 numbers by blocks (<see cref="WholeNumbers"/>); null where an operand is, and where there is none or the type has no room for it.</summary>
internal static unsafe class WholeNumberBlocks
{
    /// <summary>The greatest common divisors of two numbers, as an Int64.</summary>
    public static ColumnBlock GreatestDivisors(in ColumnBlock first, in ColumnBlock second, BlockScratch scratch) => Each<long, GreatestDivisor>(first, second, scratch);

    /// <summary>The least common multiples of two numbers, as an Int64.</summary>
    public static ColumnBlock LeastMultiples(in ColumnBlock first, in ColumnBlock second, BlockScratch scratch) => Each<long, LeastMultiple>(first, second, scratch);

    /// <summary>In how many ways the second number of things is chosen of the first, as a decimal of 38 digits.</summary>
    public static ColumnBlock Combinations(in ColumnBlock all, in ColumnBlock chosen, BlockScratch scratch) => Each<Int128, Combination>(all, chosen, scratch);

    /// <summary>The factorial of each number, as a decimal of 38 digits.</summary>
    public static ColumnBlock Factorials(in ColumnBlock numbers, BlockScratch scratch) => Each<Int128, Factorial>(numbers, numbers, scratch);

    private static ColumnBlock Each<T, TOp>(in ColumnBlock first, in ColumnBlock second, BlockScratch scratch) where T : unmanaged where TOp : struct, IOfTwo<T>
    {
        ColumnBlock a = BlockKernels.Flatten(first, StorageType.Int64, scratch), b = BlockKernels.Flatten(second, StorageType.Int64, scratch);
        int length = a.Length, words = Masks.Words(length);
        T* target = scratch.RentPointer<T>(length); // every value is written
        ulong* valid = BlockKernels.ValidInBoth(a, b, scratch), found = scratch.RentPointer<ulong>(words);
        new Span<ulong>(found, words).Clear(); // set by OR
        long* x = (long*)a.Values, y = (long*)b.Values;
        for (int row = 0; row < length; row++)
        {
            target[row] = default;
            if (MapKernel.IsSet(valid, row) && TOp.TryOf(x[row], y[row], out target[row])) found[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, found, length);
    }

    private interface IOfTwo<T>
    {
        static abstract bool TryOf(long a, long b, out T value);
    }

    private readonly struct GreatestDivisor : IOfTwo<long> { public static bool TryOf(long a, long b, out long value) => WholeNumbers.TryGreatestDivisor(a, b, out value); }
    private readonly struct LeastMultiple : IOfTwo<long> { public static bool TryOf(long a, long b, out long value) => WholeNumbers.TryLeastMultiple(a, b, out value); }
    private readonly struct Combination : IOfTwo<Int128> { public static bool TryOf(long a, long b, out Int128 value) => WholeNumbers.TryCombinations(a, b, out value); }
    private readonly struct Factorial : IOfTwo<Int128> { public static bool TryOf(long a, long b, out Int128 value) => WholeNumbers.TryFactorial(a, out value); }
}
