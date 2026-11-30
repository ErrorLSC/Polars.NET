using System.Buffers;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests;

/// <summary>Deletion vectors and row bitmaps as managed arrays, for assertions.</summary>
internal static class DeletionVectorRows
{
    /// <summary>The rows in ascending order.</summary>
    public static long[] ToArray(this RoaringBitmap64 rows)
    {
        var array = new long[rows.Cardinality];
        rows.CopyTo(array);
        return array;
    }

    /// <summary>The deleted rows in ascending order.</summary>
    public static long[] DeletedRows(this DeletionVector vector) => vector.Rows.ToArray();

    /// <summary>The vector as the protocol serializes it.</summary>
    public static byte[] Serialized(this DeletionVector vector)
    {
        var output = new ArrayBufferWriter<byte>();
        vector.Serialize(output);
        Assert.Equal(vector.SerializedSize, output.WrittenCount);
        return output.WrittenSpan.ToArray();
    }

    /// <summary>The deleted rows of the vector a descriptor points at (read, then let go: its bitmap is native memory).</summary>
    public static long[] Read(IFileSystem fileSystem, DeletionVectorDescriptor descriptor)
    {
        using DeletionVector vector = DeletionVector.Read(fileSystem, descriptor);
        return vector.DeletedRows();
    }

    /// <summary>The serialized vector of <paramref name="rows"/> (made, then let go).</summary>
    public static byte[] SerializedOf(ReadOnlySpan<long> rows)
    {
        using DeletionVector vector = DeletionVector.FromRows(rows);
        return vector.Serialized();
    }

    /// <summary>The rows of a serialized vector.</summary>
    public static long[] Decode(ReadOnlySpan<byte> data)
    {
        using RoaringBitmap64 rows = DeletionVector.Decode(data);
        return rows.ToArray();
    }
}
