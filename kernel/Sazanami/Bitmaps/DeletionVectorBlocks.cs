using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Bitmaps;

/// <summary>
/// The serialized deletion vector that Delta's deletion vectors and Iceberg's <c>deletion-vector-v1</c> blobs share. A
/// payload is the magic <c>D1 D3 39 64</c> (Delta's 1681511377, little-endian), then the rows as a portable 64-bit
/// roaring bitmap (<see cref="RoaringBitmap64"/>). A block frames a payload with its length before it and its CRC-32
/// after it, both 4 bytes, big-endian. Delta keeps a small vector's payload alone, inline in its log; files hold blocks.
/// </summary>
internal static class DeletionVectorBlocks
{
    /// <summary>The magic a payload starts with.</summary>
    public static ReadOnlySpan<byte> Magic => [0xD1, 0xD3, 0x39, 0x64];

    /// <summary>The bytes a block adds to its payload: the length before it and the CRC-32 after it.</summary>
    public const int FrameBytes = 8;

    /// <summary>The bytes of the payload of <paramref name="rows"/>.</summary>
    public static int PayloadSize(RoaringBitmap64 rows) => checked(Magic.Length + (int)rows.SerializedSize);

    /// <summary>Writes the payload of <paramref name="rows"/>: the magic, then the bitmap.</summary>
    public static void WritePayload(IBufferWriter<byte> output, RoaringBitmap64 rows)
    {
        output.Write(Magic);
        rows.Serialize(output);
    }

    /// <summary>Appends the block of <paramref name="rows"/> (length, payload, CRC-32); returns the payload's size.</summary>
    public static int WriteBlock(NativeBufferWriter output, RoaringBitmap64 rows)
    {
        int size = PayloadSize(rows);
        BinaryPrimitives.WriteInt32BigEndian(output.GetSpan(4), size);
        output.Advance(4);
        int start = output.WrittenCount;
        WritePayload(output, rows);
        BinaryPrimitives.WriteUInt32BigEndian(output.GetSpan(4), Crc32.HashToUInt32(output.WrittenSpan[start..]));
        output.Advance(4);
        return size;
    }

    /// <summary>
    /// Reads a block that is all of <paramref name="block"/>, checked in the order Iceberg's Java library checks one:
    /// its length field, the magic, the CRC-32, then the bitmap; null when it is damaged (<paramref name="damage"/>
    /// says how; <paramref name="detail"/> what is wrong with a bitmap).
    /// </summary>
    public static RoaringBitmap64? TryReadBlock(ReadOnlySpan<byte> block, out DeletionVectorDamage damage, out string? detail)
    {
        detail = null;
        if (block.Length < FrameBytes + Magic.Length || BinaryPrimitives.ReadInt32BigEndian(block) != block.Length - FrameBytes)
        {
            damage = DeletionVectorDamage.Length;
            return null;
        }
        ReadOnlySpan<byte> payload = block[4..^4];
        if (!payload.StartsWith(Magic))
        {
            damage = DeletionVectorDamage.Magic;
            return null;
        }
        if (Crc32.HashToUInt32(payload) != BinaryPrimitives.ReadUInt32BigEndian(block[^4..]))
        {
            damage = DeletionVectorDamage.Checksum;
            return null;
        }
        return TryReadPayload(payload, out damage, out detail);
    }

    /// <summary>Reads a payload that is all of <paramref name="payload"/>: the magic, then the bitmap (see <see cref="TryReadBlock"/>).</summary>
    public static RoaringBitmap64? TryReadPayload(ReadOnlySpan<byte> payload, out DeletionVectorDamage damage, out string? detail)
    {
        detail = null;
        damage = DeletionVectorDamage.Magic;
        if (!payload.StartsWith(Magic)) return null;
        try
        {
            RoaringBitmap64 rows = RoaringBitmap64.Deserialize(payload[Magic.Length..]);
            damage = DeletionVectorDamage.None;
            return rows;
        }
        catch (InvalidDataException e)
        {
            damage = DeletionVectorDamage.Bitmap;
            detail = e.Message;
            return null;
        }
    }
}

/// <summary>What is wrong with a deletion vector read (<see cref="DeletionVectorBlocks"/>).</summary>
internal enum DeletionVectorDamage
{
    /// <summary>Nothing: the rows are read.</summary>
    None,

    /// <summary>The block's length field is not the length of its payload.</summary>
    Length,

    /// <summary>The payload does not start with the magic.</summary>
    Magic,

    /// <summary>The block's CRC-32 is not its payload's.</summary>
    Checksum,

    /// <summary>The bytes after the magic are not a portable 64-bit roaring bitmap.</summary>
    Bitmap,
}
