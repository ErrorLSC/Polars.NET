using System.Numerics;
using System.Numerics.Tensors;

namespace Kaminari.Sazanami.Blocks;

/// <summary>Which bits of an integer are counted.</summary>
internal enum BitCount : byte
{
    /// <summary>Those that are set.</summary>
    Ones,

    /// <summary>Those above the highest that is set (all of them for 0).</summary>
    LeadingZeros,

    /// <summary>Those below the lowest that is set (all of them for 0).</summary>
    TrailingZeros,
}

/// <summary>The bits of integers by blocks: moved, and counted; null where an operand is.</summary>
internal static unsafe class BitBlocks
{
    /// <summary>
    /// Integers stored as <paramref name="storage"/> with their bits moved by <paramref name="counts"/> (Int32), to the <paramref name="left"/> or to the
    /// right (a negative one keeps its sign), as .NET's <c>&lt;&lt;</c> and <c>&gt;&gt;</c> of the type: the count modulo its width.
    /// </summary>
    public static ColumnBlock Shifted(in ColumnBlock block, in ColumnBlock counts, StorageType storage, bool left, BlockScratch scratch) => storage switch
    {
        StorageType.Int8 => Shifted<sbyte>(block, counts, left, scratch),
        StorageType.UInt8 => Shifted<byte>(block, counts, left, scratch),
        StorageType.Int16 => Shifted<short>(block, counts, left, scratch),
        StorageType.UInt16 => Shifted<ushort>(block, counts, left, scratch),
        StorageType.Int32 => Shifted<int>(block, counts, left, scratch),
        StorageType.UInt32 => Shifted<uint>(block, counts, left, scratch),
        StorageType.Int64 => Shifted<long>(block, counts, left, scratch),
        StorageType.UInt64 => Shifted<ulong>(block, counts, left, scratch),
        _ => throw new ArgumentOutOfRangeException(nameof(storage)),
    };

    /// <summary>How many bits of integers stored as <paramref name="storage"/> are the <paramref name="counted"/> ones, a UInt32.</summary>
    public static ColumnBlock Counted(in ColumnBlock block, StorageType storage, BitCount counted, BlockScratch scratch) => storage switch
    {
        StorageType.Int8 => Counted<sbyte>(block, counted, scratch),
        StorageType.UInt8 => Counted<byte>(block, counted, scratch),
        StorageType.Int16 => Counted<short>(block, counted, scratch),
        StorageType.UInt16 => Counted<ushort>(block, counted, scratch),
        StorageType.Int32 => Counted<int>(block, counted, scratch),
        StorageType.UInt32 => Counted<uint>(block, counted, scratch),
        StorageType.Int64 => Counted<long>(block, counted, scratch),
        StorageType.UInt64 => Counted<ulong>(block, counted, scratch),
        _ => throw new ArgumentOutOfRangeException(nameof(storage)),
    };

    private static ColumnBlock Shifted<T>(in ColumnBlock block, in ColumnBlock counts, bool left, BlockScratch scratch) where T : unmanaged, IBinaryInteger<T>
    {
        if (block.Length != counts.Length) throw new ArgumentException($"Blocks of {block.Length} and {counts.Length} rows.");
        int length = block.Length, mask = sizeof(T) * 8 - 1;
        ColumnBlock values = BlockKernels.Flatten(block, StorageTypes.Of<T>(), scratch);
        T* target = scratch.RentPointer<T>(length); // every value is written
        Span<T> results = new(target, length);
        if (counts is { Encoding: BlockEncoding.Constant, Storage: StorageType.Int32, Valid: null })
        {
            int by = *(int*)counts.Values & mask;
            if (left) TensorPrimitives.ShiftLeft(values.As<T>(), by, results);
            else TensorPrimitives.ShiftRightArithmetic(values.As<T>(), by, results);
            return ColumnBlock.Flat(StorageTypes.Of<T>(), target, values.Valid, length);
        }
        ColumnBlock many = BlockKernels.Flatten(counts, StorageType.Int32, scratch);
        ReadOnlySpan<T> x = values.As<T>();
        ReadOnlySpan<int> n = many.As<int>();
        if (left) for (int i = 0; i < results.Length; i++) results[i] = x[i] << (n[i] & mask);
        else for (int i = 0; i < results.Length; i++) results[i] = x[i] >> (n[i] & mask);
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, BlockKernels.ValidInBoth(values, many, scratch), length);
    }

    private static ColumnBlock Counted<T>(in ColumnBlock block, BitCount counted, BlockScratch scratch) where T : unmanaged, IBinaryInteger<T>
    {
        ColumnBlock values = BlockKernels.Flatten(block, StorageTypes.Of<T>(), scratch);
        uint* target = scratch.RentPointer<uint>(values.Length); // every value is written
        ReadOnlySpan<T> x = values.As<T>();
        switch (counted)
        {
            case BitCount.Ones:
                for (int i = 0; i < x.Length; i++) target[i] = uint.CreateTruncating(T.PopCount(x[i]));
                break;
            case BitCount.LeadingZeros:
                for (int i = 0; i < x.Length; i++) target[i] = uint.CreateTruncating(T.LeadingZeroCount(x[i]));
                break;
            default:
                for (int i = 0; i < x.Length; i++) target[i] = uint.CreateTruncating(T.TrailingZeroCount(x[i]));
                break;
        }
        return ColumnBlock.Flat(StorageType.UInt32, target, values.Valid, values.Length);
    }
}
