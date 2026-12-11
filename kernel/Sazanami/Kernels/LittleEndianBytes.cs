using System.Buffers.Binary;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// A number's little-endian bytes as a new array: the single-value form statistics keep their bounds in (Parquet's
/// PLAIN min/max, Iceberg's single-value serialization, ORC bounds read as those). One method per width, named by it,
/// so a value is never widened to the wrong one by overload resolution.
/// </summary>
internal static class LittleEndianBytes
{
    /// <summary>The 4 little-endian bytes of <paramref name="value"/>.</summary>
    public static byte[] Int32(int value)
    {
        byte[] bytes = GC.AllocateUninitializedArray<byte>(sizeof(int));
        BinaryPrimitives.WriteInt32LittleEndian(bytes, value);
        return bytes;
    }

    /// <summary>The 8 little-endian bytes of <paramref name="value"/>.</summary>
    public static byte[] Int64(long value)
    {
        byte[] bytes = GC.AllocateUninitializedArray<byte>(sizeof(long));
        BinaryPrimitives.WriteInt64LittleEndian(bytes, value);
        return bytes;
    }

    /// <summary>The 4 little-endian bytes of <paramref name="value"/> (IEEE 754 single).</summary>
    public static byte[] Single(float value)
    {
        byte[] bytes = GC.AllocateUninitializedArray<byte>(sizeof(float));
        BinaryPrimitives.WriteSingleLittleEndian(bytes, value);
        return bytes;
    }

    /// <summary>The 8 little-endian bytes of <paramref name="value"/> (IEEE 754 double).</summary>
    public static byte[] Double(double value)
    {
        byte[] bytes = GC.AllocateUninitializedArray<byte>(sizeof(double));
        BinaryPrimitives.WriteDoubleLittleEndian(bytes, value);
        return bytes;
    }
}
