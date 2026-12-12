using System.Buffers.Binary;
using System.IO.Hashing;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Buffers;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="DeletionVectorBlocks"/>: Spark's deletion vector blocks read and written back byte for byte, and damage
/// named in the order Iceberg's Java library checks it (length, magic, CRC-32, bitmap).
/// </summary>
public class DeletionVectorBlocksTests
{
    [Theory]
    [InlineData("table-with-dv-small", new long[] { 0, 9 })]
    [InlineData("with-short-dv", new long[] { 0, 1, 2 })]
    public void SparkBlocks_ReadAndWriteBackByteForByte(string table, long[] expected)
    {
        string file = Assert.Single(Directory.GetFiles(Path.Combine(AppContext.BaseDirectory, "TestData", table), "*.bin"));
        byte[] bytes = File.ReadAllBytes(file);
        int size = BinaryPrimitives.ReadInt32BigEndian(bytes.AsSpan(1)); // after the file's format version
        byte[] block = bytes[1..(1 + size + DeletionVectorBlocks.FrameBytes)];

        using RoaringBitmap64 rows = DeletionVectorBlocks.TryReadBlock(block, out DeletionVectorDamage damage, out string? detail)!;
        Assert.Equal(DeletionVectorDamage.None, damage);
        Assert.Null(detail);
        Assert.Equal(expected, Rows(rows));

        using var written = new NativeBufferWriter();
        Assert.Equal(size, DeletionVectorBlocks.WriteBlock(written, rows));
        Assert.Equal(block, written.WrittenSpan.ToArray());
        Assert.Equal(size, DeletionVectorBlocks.PayloadSize(rows));

        using var payload = new NativeBufferWriter();
        DeletionVectorBlocks.WritePayload(payload, rows);
        Assert.Equal(block[4..^4], payload.WrittenSpan.ToArray());
        Assert.Equal((byte[])[0xD1, 0xD3, 0x39, 0x64], payload.WrittenSpan[..4].ToArray());
        using RoaringBitmap64 again = DeletionVectorBlocks.TryReadPayload(payload.WrittenSpan, out damage, out _)!;
        Assert.Equal(DeletionVectorDamage.None, damage);
        Assert.Equal(expected, Rows(again));
    }

    [Fact]
    public void Damage_IsNamedInJavasOrder()
    {
        using RoaringBitmap64 rows = RoaringBitmap64.FromRows([3, 70_000, 1L << 33]);
        using var written = new NativeBufferWriter();
        DeletionVectorBlocks.WriteBlock(written, rows);
        byte[] block = written.WrittenSpan.ToArray();

        Assert.Equal(DeletionVectorDamage.Length, Read([.. block, 0]));
        Assert.Equal(DeletionVectorDamage.Length, Read(block[..^1]));
        Assert.Equal(DeletionVectorDamage.Length, Read(block[..11]));
        Assert.Equal(DeletionVectorDamage.Length, Read([]));
        Assert.Equal(DeletionVectorDamage.Length, Flipped(block, 3));
        // The magic before the CRC-32 (which covers the magic too).
        Assert.Equal(DeletionVectorDamage.Magic, Flipped(block, 4));
        Assert.Equal(DeletionVectorDamage.Checksum, Flipped(block, 12));
        Assert.Equal(DeletionVectorDamage.Checksum, Flipped(block, block.Length - 1));

        // A bitmap cut short under a CRC-32 that matches it: the bitmap, with what is wrong with it.
        byte[] cut = [.. block[..^5], 0, 0, 0, 0];
        BinaryPrimitives.WriteInt32BigEndian(cut, cut.Length - DeletionVectorBlocks.FrameBytes);
        BinaryPrimitives.WriteUInt32BigEndian(cut.AsSpan(cut.Length - 4), Crc32.HashToUInt32(cut.AsSpan(4, cut.Length - 8)));
        Assert.Null(DeletionVectorBlocks.TryReadBlock(cut, out DeletionVectorDamage damage, out string? detail));
        Assert.Equal(DeletionVectorDamage.Bitmap, damage);
        Assert.False(string.IsNullOrEmpty(detail));

        // A payload alone: the magic, then the bitmap.
        Assert.Null(DeletionVectorBlocks.TryReadPayload(block.AsSpan(4, 3), out damage, out _));
        Assert.Equal(DeletionVectorDamage.Magic, damage);
        Assert.Null(DeletionVectorBlocks.TryReadPayload(block.AsSpan(4, block.Length - 9), out damage, out detail));
        Assert.Equal(DeletionVectorDamage.Bitmap, damage);
        Assert.False(string.IsNullOrEmpty(detail));

        static DeletionVectorDamage Read(byte[] bytes)
        {
            using RoaringBitmap64? rows = DeletionVectorBlocks.TryReadBlock(bytes, out DeletionVectorDamage damage, out _);
            Assert.Equal(damage == DeletionVectorDamage.None, rows is not null);
            return damage;
        }

        static DeletionVectorDamage Flipped(byte[] block, int at)
        {
            byte[] bad = [.. block];
            bad[at] ^= 0x01;
            return Read(bad);
        }
    }

    private static long[] Rows(RoaringBitmap64 bitmap)
    {
        var rows = new long[bitmap.Cardinality];
        bitmap.CopyTo(rows);
        return rows;
    }
}
