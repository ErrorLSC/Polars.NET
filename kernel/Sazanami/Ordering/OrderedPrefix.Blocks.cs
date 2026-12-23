using System.Numerics;
using System.Numerics.Tensors;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Sazanami.Ordering;

// The images of a block's values, in the order of a sort key; and back.
public static partial class OrderedPrefix
{
    /// <summary>
    /// Writes a number for each row of <paramref name="block"/>, which is flat: one below another's is a row that comes before it in
    /// <paramref name="order"/>, nulls too. Rows with one number may still differ.
    /// </summary>
    internal static unsafe void Write(in ColumnBlock block, SortKey order, Span<ulong> images)
    {
        switch (block.Storage)
        {
            case StorageType.Null: break;
            case StorageType.Int8: Signed(block.As<sbyte>(), images); break;
            case StorageType.Int16: Signed(block.As<short>(), images); break;
            case StorageType.Int32: Signed(block.As<int>(), images); break;
            case StorageType.Int64: Signed(block.As<long>(), images); break;
            case StorageType.UInt8: Unsigned(block.As<byte>(), images); break;
            case StorageType.UInt16: Unsigned(block.As<ushort>(), images); break;
            case StorageType.UInt32: Unsigned(block.As<uint>(), images); break;
            case StorageType.UInt64: block.As<ulong>().CopyTo(images); break;
            case StorageType.Float16: Floating(block.As<Half>(), images); break;
            case StorageType.Float32: Floating(block.As<float>(), images); break;
            case StorageType.Float64: Floating(block.As<double>(), images); break;
            case StorageType.Int128:
            {
                ReadOnlySpan<Int128> values = block.As<Int128>();
                for (int i = 0; i < images.Length; i++) images[i] = (ulong)long.CreateSaturating(values[i]) ^ SignBit;
                break;
            }
            case StorageType.Bit:
                for (int i = 0; i < images.Length; i++) images[i] = block.Bits[i >> 6] >> (i & 63) & 1;
                break;
            default:
                for (int i = 0; i < images.Length; i++) images[i] = IsNull(block, i) ? 0 : OfBytes(block.Bytes(i));
                break;
        }
        if (order.Descending) TensorPrimitives.OnesComplement(images, images);
        if (block.AllValid) return;
        ulong ofNull = order.NullsFirst ? 0 : ulong.MaxValue;
        for (int i = 0; i < images.Length; i++)
        {
            if (IsNull(block, i)) images[i] = ofNull;
        }

        static bool IsNull(in ColumnBlock block, int row) => block.Storage == StorageType.Null || block.Valid != null && (block.Valid[row >> 6] >> (row & 63) & 1) == 0;

        static void Floating<T>(ReadOnlySpan<T> values, Span<ulong> images) where T : unmanaged, INumber<T>
        {
            for (int i = 0; i < images.Length; i++) images[i] = Double(double.CreateChecked(values[i]), equalZeros: true);
        }
    }

    /// <summary>Whether <see cref="Value"/> tells the values of such blocks.</summary>
    internal static bool HasValue(StorageType storage) => storage is >= StorageType.Int8 and <= StorageType.Float64;

    /// <summary>
    /// The value that a number of <see cref="Write(in ColumnBlock, SortKey, Span{ulong})"/> stands for; of one that stands for nulls the value nearest to
    /// it. A decimal beyond 64 bits is the last one within them.
    /// </summary>
    internal static StoredScalar Value(ulong image, StorageType storage, bool descending)
    {
        if (descending) image = ~image;
        long signed = (long)(image ^ SignBit);
        return storage switch
        {
            StorageType.Int8 => StoredScalar.Integer(Math.Clamp(signed, sbyte.MinValue, sbyte.MaxValue)),
            StorageType.Int16 => StoredScalar.Integer(Math.Clamp(signed, short.MinValue, short.MaxValue)),
            StorageType.Int32 => StoredScalar.Integer(Math.Clamp(signed, int.MinValue, int.MaxValue)),
            StorageType.Int64 or StorageType.Int128 => StoredScalar.Integer(signed),
            StorageType.UInt8 => StoredScalar.Integer(Math.Min(image, byte.MaxValue)),
            StorageType.UInt16 => StoredScalar.Integer(Math.Min(image, ushort.MaxValue)),
            StorageType.UInt32 => StoredScalar.Integer(Math.Min(image, uint.MaxValue)),
            StorageType.UInt64 => StoredScalar.Integer(image),
            StorageType.Float16 or StorageType.Float32 or StorageType.Float64 => StoredScalar.Float(Floating(image, signed)),
            _ => throw new ArgumentException($"The images of {storage} values do not tell them.", nameof(storage)),
        };

        static double Floating(ulong image, long signed)
        {
            // The lowest numbers of all are no value's.
            if (image < LeastDouble) return double.NegativeInfinity;
            return BitConverter.Int64BitsToDouble(signed < 0 ? ~(long)image : signed);
        }
    }

    // That of negative infinity.
    private const ulong LeastDouble = 0x000F_FFFF_FFFF_FFFFUL;
}
