using Apache.Arrow;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>The bytes of a value of a string or binary array, whatever its layout (offsets, large offsets, views, fixed size).</summary>
internal static class ArrowBytes
{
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
