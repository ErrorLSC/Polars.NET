using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>The bytes of a value of a string or binary array, whatever its layout (offsets, large offsets, views, fixed size).</summary>
internal static unsafe class ArrowBytes
{
    /// <summary>
    /// The bytes of the string or binary view at <paramref name="view"/> (16 bytes, pinned): inline when 12 or fewer,
    /// else in the data buffer it names, <paramref name="buffers"/> holding the addresses of the pinned data buffers.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ReadOnlySpan<byte> OfView(byte* view, ReadOnlySpan<nint> buffers)
    {
        int length = *(int*)view;
        return length <= 12
            ? new ReadOnlySpan<byte>(view + 4, length)
            : new ReadOnlySpan<byte>((byte*)buffers[*(int*)(view + 8)] + *(int*)(view + 12), length);
    }

    /// <summary>The unscaled value of decimal <paramref name="row"/> (its slot's, whatever a null holds), its offset taken.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static Int128 Unscaled(Decimal128Array decimals, int row) =>
        BinaryPrimitives.ReadInt128LittleEndian(decimals.ValueBuffer.Span.Slice((decimals.Offset + row) * 16, 16));

    /// <summary>The bytes of value <paramref name="i"/> (empty for a null).</summary>
    /// <exception cref="NotSupportedException">The array is not a string or binary array.</exception>
    public static ReadOnlySpan<byte> Of(IArrowArray values, int i) => values switch
    {
        BinaryArray b => b.GetBytes(i),
        LargeBinaryArray b => b.GetBytes(i),
        BinaryViewArray b => b.GetBytes(i),
        Apache.Arrow.Arrays.FixedSizeBinaryArray f => f.IsNull(i) ? [] : f.GetBytes(i),
        _ => throw new NotSupportedException($"{values.Data.DataType.Name} holds no strings or binaries."),
    };
}
