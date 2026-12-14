using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// The order of Guids. A Guid column holds .NET's 16 bytes (<see cref="Guid.TryWriteBytes(Span{byte})"/>), whose first
/// three fields are little-endian, so comparing the bytes does not order the Guids; in RFC 4122 order (those fields
/// big-endian) it does, as <see cref="Guid.CompareTo(Guid)"/>.
/// </summary>
public static class GuidOrder
{
    private const int Size = 16;

    /// <summary>
    /// The 16 bytes of each Guid with the three fields reversed: of Guids their order keys, of such keys the Guids. Null
    /// for null.
    /// </summary>
    public static IArrowArray Keys(IArrowArray guids)
    {
        var values = guids as BinaryViewArray
            ?? throw new NotSupportedException($"A column of Guids holds binary views, not {guids.Data.DataType.Name}.");
        using NativeBinaryViewBuilder builder = new(BinaryViewType.Default);
        builder.Reserve(values.Length, (long)values.Length * Size);
        Span<byte> key = stackalloc byte[Size];
        for (int i = 0; i < values.Length; i++)
        {
            if (values.IsNull(i))
            {
                builder.AppendNull();
                continue;
            }
            ReadOnlySpan<byte> value = values.GetBytes(i);
            if (value.Length != Size) throw new InvalidDataException($"Row {i} holds {value.Length} bytes, where a Guid has {Size}.");
            Swap(value, key);
            builder.Append(key);
        }
        return builder.ExportArray();
    }

    /// <summary>Writes the 16 bytes of <paramref name="source"/> to <paramref name="target"/> with the three fields reversed.</summary>
    internal static void Swap(ReadOnlySpan<byte> source, Span<byte> target)
    {
        source[8..Size].CopyTo(target[8..]);
        BinaryPrimitives.WriteUInt32LittleEndian(target, BinaryPrimitives.ReadUInt32BigEndian(source));
        BinaryPrimitives.WriteUInt16LittleEndian(target[4..], BinaryPrimitives.ReadUInt16BigEndian(source[4..]));
        BinaryPrimitives.WriteUInt16LittleEndian(target[6..], BinaryPrimitives.ReadUInt16BigEndian(source[6..]));
    }
}
