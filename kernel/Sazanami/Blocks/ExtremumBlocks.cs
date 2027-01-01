using System.Numerics;
using System.Numerics.Tensors;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>The greater of two values of a row, or the lesser, by blocks.</summary>
internal static unsafe class ExtremumBlocks
{
    /// <summary>As .NET's <see cref="Math"/> has it: NaN where one is, 0.0 above -0.0; null where one is.</summary>
    public static ColumnBlock OfBoth<T>(in ColumnBlock first, in ColumnBlock second, bool greatest, BlockScratch scratch) where T : unmanaged, INumber<T>
    {
        ColumnBlock a = BlockKernels.Flatten(first, StorageTypes.Of<T>(), scratch), b = BlockKernels.Flatten(second, StorageTypes.Of<T>(), scratch);
        T* target = scratch.RentPointer<T>(a.Length); // every value is written
        Span<T> results = new(target, a.Length);
        if (greatest) TensorPrimitives.Max(a.As<T>(), b.As<T>(), results);
        else TensorPrimitives.Min(a.As<T>(), b.As<T>(), results);
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, BlockKernels.ValidInBoth(a, b, scratch), a.Length);
    }

    /// <summary>The one farther from zero, or nearer to it, as .NET's <see cref="Math"/> has it: NaN where one is, of two as far the greater, or the lesser, 0.0 above -0.0; null where one is.</summary>
    public static ColumnBlock OfMagnitudes<T>(in ColumnBlock first, in ColumnBlock second, bool greatest, BlockScratch scratch) where T : unmanaged, INumber<T>
    {
        ColumnBlock a = BlockKernels.Flatten(first, StorageTypes.Of<T>(), scratch), b = BlockKernels.Flatten(second, StorageTypes.Of<T>(), scratch);
        T* target = scratch.RentPointer<T>(a.Length); // every value is written
        Span<T> results = new(target, a.Length);
        if (greatest) TensorPrimitives.MaxMagnitude(a.As<T>(), b.As<T>(), results);
        else TensorPrimitives.MinMagnitude(a.As<T>(), b.As<T>(), results);
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, BlockKernels.ValidInBoth(a, b, scratch), a.Length);
    }

    /// <summary>
    /// Values no less than one bound and no greater than another, as .NET's <see cref="Math"/> has it: a value neither below nor above is left as it is (a NaN, a zero of either sign,
    /// any beside a bound that is NaN); null where one of the three is, and where the bounds are the wrong way around (.NET raises).
    /// </summary>
    public static ColumnBlock Clamped<T>(in ColumnBlock block, in ColumnBlock least, in ColumnBlock greatest, BlockScratch scratch) where T : unmanaged, INumber<T>
    {
        StorageType storage = StorageTypes.Of<T>();
        ColumnBlock a = BlockKernels.Flatten(block, storage, scratch), low = BlockKernels.Flatten(least, storage, scratch), high = BlockKernels.Flatten(greatest, storage, scratch);
        int length = a.Length;
        T* target = scratch.RentPointer<T>(length); // every value is written
        ReadOnlySpan<T> values = a.As<T>(), lows = low.As<T>(), highs = high.As<T>();
        bool crossed = false;
        for (int i = 0; i < values.Length; i++)
        {
            T value = values[i], from = lows[i], to = highs[i];
            target[i] = value < from ? from : value > to ? to : value;
            crossed |= from > to;
        }
        low.Valid = BlockKernels.ValidInBoth(low, high, scratch);
        ColumnBlock result = ColumnBlock.Flat(storage, target, BlockKernels.ValidInBoth(a, low, scratch), length);
        if (!crossed) return result;
        int words = Masks.Words(length);
        ulong* without = scratch.RentPointer<ulong>(words);
        new Span<ulong>(without, words).Clear();
        for (int i = 0; i < length; i++) without[i >> 6] |= (lows[i] > highs[i] ? 1UL : 0) << (i & 63);
        return DecimalBlocks.Without(result, without, scratch);
    }

    /// <summary>As SQL has it: of those that are not null, null where none is; NaN above every number, and of equal ones the first.</summary>
    public static ColumnBlock OfThose<T>(in ColumnBlock first, in ColumnBlock second, bool greatest, BlockScratch scratch) where T : unmanaged, INumber<T>
    {
        ColumnBlock a = BlockKernels.Flatten(first, StorageTypes.Of<T>(), scratch), b = BlockKernels.Flatten(second, StorageTypes.Of<T>(), scratch);
        int length = a.Length;
        T* target = scratch.RentPointer<T>(length); // every value is written
        ReadOnlySpan<T> x = a.As<T>(), y = b.As<T>();
        if (greatest)
            for (int i = 0; i < x.Length; i++) target[i] = x[i] >= y[i] || T.IsNaN(x[i]) ? x[i] : y[i];
        else
            for (int i = 0; i < x.Length; i++) target[i] = x[i] <= y[i] || T.IsNaN(y[i]) ? x[i] : y[i];
        // Where one is null, the other.
        ulong* validA = a.Valid, validB = b.Valid;
        if (validA != null) Other(validA, y);
        if (validB != null) Other(validB, x);
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, InEither(), length);

        void Other(ulong* valid, ReadOnlySpan<T> other)
        {
            for (int w = 0; w < Masks.Words(length); w++)
                for (ulong nulls = ~valid[w]; nulls != 0; nulls &= nulls - 1)
                {
                    int row = (w << 6) + BitOperations.TrailingZeroCount(nulls);
                    if (row >= length) break;
                    target[row] = other[row];
                }
        }

        ulong* InEither()
        {
            if (validA == null || validB == null) return null;
            int words = Masks.Words(length);
            ulong* either = scratch.RentPointer<ulong>(words); // every word is written
            for (int w = 0; w < words; w++) either[w] = validA[w] | validB[w];
            return either;
        }
    }
}
