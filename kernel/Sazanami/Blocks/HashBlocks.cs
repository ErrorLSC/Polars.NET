using System.IO.Hashing;
using System.Numerics;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// The number a row's values are hashed to, of 64 bits: for picking some of the rows, or sharing them out. It is a function users keep results of: the
/// same from run to run and from machine to machine, so it is not to be changed (the engine's own tables hash as they like). Equal integers
/// of different widths are hashed alike, and so are equal floating numbers; a null has a hash too.
/// </summary>
internal static unsafe class HashBlocks
{
    private const ulong Golden = 0x9E37_79B9_7F4A_7C15UL;

    /// <summary>The hash of a null.</summary>
    private const ulong Null = 0x6E75_6C6C_6E75_6C6CUL;

    /// <summary>Whether values stored so are hashed.</summary>
    public static bool Takes(StorageType storage) => storage is StorageType.Null or StorageType.Bit or StorageType.Int8 or StorageType.UInt8 or StorageType.Int16 or StorageType.UInt16 or StorageType.Int32
        or StorageType.UInt32 or StorageType.Int64 or StorageType.UInt64 or StorageType.Int128 or StorageType.Float32 or StorageType.Float64 or StorageType.Views;

    /// <summary>The hash of each row's values in all <paramref name="columns"/>, whose order counts; <paramref name="memos"/>: what each of them keeps between blocks.</summary>
    /// <param name="columns">The values.</param>
    /// <param name="storages">How each column is stored (<see cref="Takes"/>).</param>
    /// <param name="rows">How many rows there are.</param>
    /// <param name="memos">One for each column.</param>
    /// <param name="scratch">Memory for the result.</param>
    public static ColumnBlock Of(ReadOnlySpan<ColumnBlock> columns, ReadOnlySpan<StorageType> storages, int rows, ReadOnlySpan<MapMemo> memos, BlockScratch scratch)
    {
        ulong* hashes = scratch.RentPointer<ulong>(rows); // the first column writes every row
        for (int c = 0; c < columns.Length; c++)
        {
            ColumnBlock own = columns[c].Storage == StorageType.Null ? ColumnBlock.Nulls(rows) : BlockKernels.Flatten(Hashed(columns[c], storages[c], memos[c], scratch), StorageType.UInt64, scratch);
            ulong* values = (ulong*)own.Values;
            for (int row = 0; row < rows; row++)
            {
                ulong hash = own.Storage != StorageType.Null && MapKernel.IsSet(own.Valid, row) ? values[row] : Null;
                hashes[row] = c == 0 ? hash : Mixed(BitOperations.RotateLeft(hashes[row], 29) * Golden ^ hash);
            }
        }
        return ColumnBlock.Flat(StorageType.UInt64, hashes, null, rows);
    }

    private static ColumnBlock Hashed(in ColumnBlock block, StorageType storage, MapMemo memo, BlockScratch scratch) => storage switch
    {
        StorageType.Bit => MapKernel.Run(block, storage, new EachBit(), scratch, out _, memo),
        StorageType.Int8 => Integers<sbyte>(block, memo, scratch),
        StorageType.UInt8 => Integers<byte>(block, memo, scratch),
        StorageType.Int16 => Integers<short>(block, memo, scratch),
        StorageType.UInt16 => Integers<ushort>(block, memo, scratch),
        StorageType.Int32 => Integers<int>(block, memo, scratch),
        StorageType.UInt32 => Integers<uint>(block, memo, scratch),
        StorageType.Int64 => Integers<long>(block, memo, scratch),
        StorageType.UInt64 => Integers<ulong>(block, memo, scratch),
        StorageType.Int128 => Integers<Int128>(block, memo, scratch),
        StorageType.Float32 => MapKernel.Run(block, storage, new EachFloating<float>(), scratch, out _, memo),
        StorageType.Float64 => MapKernel.Run(block, storage, new EachFloating<double>(), scratch, out _, memo),
        StorageType.Views => MapKernel.Run(block, storage, new EachText(), scratch, out _, memo),
        _ => throw new NotSupportedException($"There is no hash of {storage} values."),
    };

    private static ColumnBlock Integers<T>(in ColumnBlock block, MapMemo memo, BlockScratch scratch) where T : unmanaged, IBinaryInteger<T> =>
        MapKernel.Run(block, StorageTypes.Of<T>(), new EachInteger<T>(), scratch, out _, memo);

    // (What stands in a null's row is hashed too where it is a number: it is not read.)
    private readonly struct EachInteger<T> : IBlockMap where T : unmanaged, IBinaryInteger<T>
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            T* values = (T*)flat.Values;
            int length = flat.Length;
            ulong* hashes = scratch.RentPointer<ulong>(length); // every row is written
            for (int row = 0; row < length; row++)
            {
                ulong hash = Mixed(ulong.CreateTruncating(values[row]));
                if (sizeof(T) == sizeof(Int128))
                {
                    // One that a BIGINT holds is hashed as that.
                    Int128 wide = Int128.CreateTruncating(values[row]);
                    if (wide != (long)wide) hash = Mixed(hash ^ (ulong)(wide >> 64));
                }
                hashes[row] = hash;
            }
            return ColumnBlock.Flat(StorageType.UInt64, hashes, flat.Valid, length);
        }
    }

    private readonly struct EachFloating<T> : IBlockMap where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            T* values = (T*)flat.Values;
            int length = flat.Length;
            ulong* hashes = scratch.RentPointer<ulong>(length); // every row is written
            for (int row = 0; row < length; row++)
            {
                // As doubles, -0.0 as 0.0 and every NaN as one.
                double value = double.CreateTruncating(values[row]);
                hashes[row] = Mixed(BitConverter.DoubleToUInt64Bits(double.IsNaN(value) ? double.NaN : value + 0.0));
            }
            return ColumnBlock.Flat(StorageType.UInt64, hashes, flat.Valid, length);
        }
    }

    private readonly struct EachBit : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ulong* bits = (ulong*)flat.Values;
            int length = flat.Length;
            ulong* hashes = scratch.RentPointer<ulong>(length); // every row is written
            ulong no = Mixed(0), yes = Mixed(1);
            for (int row = 0; row < length; row++) hashes[row] = MapKernel.IsSet(bits, row) ? yes : no;
            return ColumnBlock.Flat(StorageType.UInt64, hashes, flat.Valid, length);
        }
    }

    private readonly struct EachText : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock given, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock flat = given;
            int length = flat.Length;
            ulong* hashes = scratch.RentPointer<ulong>(length); // every row is written
            for (int row = 0; row < length; row++) hashes[row] = MapKernel.IsSet(rows, row) ? XxHash3.HashToUInt64(flat.Bytes(row)) : 0;
            return ColumnBlock.Flat(StorageType.UInt64, hashes, flat.Valid, length);
        }
    }

    // The bits of a number well mixed (the finalizer of MurmurHash3), 0 not to 0.
    private static ulong Mixed(ulong value)
    {
        value += Golden;
        value = (value ^ value >> 33) * 0xFF51_AFD7_ED55_8CCDUL;
        value = (value ^ value >> 33) * 0xC4CE_B9FE_1A85_EC53UL;
        return value ^ value >> 33;
    }
}
