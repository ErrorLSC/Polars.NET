using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>The least and the greatest value of a column of whole numbers or dates, for statistics.</summary>
internal static class ArrowBounds
{
    /// <summary>Whether the bounds of a column of <paramref name="type"/> can be read: integers and Date32 (its days).</summary>
    public static bool Reads(IArrowType type) =>
        type.TypeId is ArrowTypeId.Int8 or ArrowTypeId.Int16 or ArrowTypeId.Int32 or ArrowTypeId.Int64
            or ArrowTypeId.UInt8 or ArrowTypeId.UInt16 or ArrowTypeId.UInt32 or ArrowTypeId.UInt64 or ArrowTypeId.Date32;

    /// <summary>The bounds of the values of <paramref name="array"/> that are not null; null when there are none.</summary>
    /// <exception cref="ArgumentException">Its type is not one that <see cref="Reads"/> names.</exception>
    public static (Int128 Min, Int128 Max)? Of(ArrayData array) => array.DataType.TypeId switch
    {
        ArrowTypeId.Int8 => Of<sbyte>(array),
        ArrowTypeId.Int16 => Of<short>(array),
        ArrowTypeId.Int32 or ArrowTypeId.Date32 => Of<int>(array),
        ArrowTypeId.Int64 => Of<long>(array),
        ArrowTypeId.UInt8 => Of<byte>(array),
        ArrowTypeId.UInt16 => Of<ushort>(array),
        ArrowTypeId.UInt32 => Of<uint>(array),
        ArrowTypeId.UInt64 => Of<ulong>(array),
        _ => throw new ArgumentException($"A column of {array.DataType.Name} has no bounds of whole numbers.", nameof(array)),
    };

    private static (Int128 Min, Int128 Max)? Of<T>(ArrayData array) where T : unmanaged, IBinaryInteger<T>
    {
        ReadOnlySpan<T> values = MemoryMarshal.Cast<byte, T>(array.Buffers[1].Span).Slice(array.Offset, array.Length);
        if (values.IsEmpty) return null;
        ReadOnlySpan<byte> validity = array.Buffers[0].Span;
        T min, max;
        if (validity.IsEmpty || array.NullCount == 0)
        {
            MinMax.Integers(values, out min, out max);
            return (Int128.CreateChecked(min), Int128.CreateChecked(max));
        }
        bool found = false;
        min = max = T.Zero;
        for (int start = 0; start < values.Length; start += 64)
        {
            ReadOnlySpan<T> rows = values.Slice(start, Math.Min(64, values.Length - start));
            ulong all = ulong.MaxValue >> (64 - rows.Length), valid = Bits.Word(validity, (long)array.Offset + start) & all;
            if (valid == all)
            {
                MinMax.Integers(rows, out T low, out T high);
                Widen(low);
                Widen(high);
                continue;
            }
            for (; valid != 0; valid &= valid - 1) Widen(rows[BitOperations.TrailingZeroCount(valid)]);
        }
        return found ? (Int128.CreateChecked(min), Int128.CreateChecked(max)) : null;

        void Widen(T value)
        {
            if (!found) (min, max, found) = (value, value, true);
            else if (value < min) min = value;
            else if (value > max) max = value;
        }
    }
}
