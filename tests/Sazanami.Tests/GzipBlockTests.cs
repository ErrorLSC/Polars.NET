using System.IO.Compression;
using Kaminari.Sazanami.Compression;

namespace Sazanami.Tests;

/// <summary><see cref="GzipBlock"/> against the BCL's <see cref="GZipStream"/>: round trips, members, sizes, damage.</summary>
public class GzipBlockTests
{
    private static byte[] Data(int length, int seed)
    {
        var random = new Random(seed);
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) data[i] = (byte)(random.Next(4) == 0 ? random.Next(256) : i % 7);
        return data;
    }

    private static byte[] Member(ReadOnlySpan<byte> data)
    {
        using var output = new MemoryStream();
        using (var gzip = new GZipStream(output, CompressionLevel.Optimal, leaveOpen: true)) gzip.Write(data);
        return output.ToArray();
    }

    [Theory]
    [InlineData(0, -1)]
    [InlineData(1, 1)]
    [InlineData(1000, 0)]
    [InlineData(70_000, 6)]
    [InlineData(300_000, 9)]
    public void Compress_ThenDecompress_GivesTheData(int length, int level)
    {
        byte[] data = Data(length, length);
        byte[] compressed = new byte[GzipBlock.MaxCompressedLength(length)];
        int n = GzipBlock.Compress(data, compressed, level);
        byte[] back = new byte[length];
        Assert.Equal(length, GzipBlock.Decompress(compressed.AsSpan(0, n), back));
        Assert.Equal(data, back);
        using var gzip = new GZipStream(new MemoryStream(compressed, 0, n), CompressionMode.Decompress);
        using var read = new MemoryStream();
        gzip.CopyTo(read);
        Assert.Equal(data, read.ToArray()); // a gzip member others read
    }

    [Fact]
    public void Decompress_ReadsEveryMember_OfConcatenatedData()
    {
        byte[] a = Data(5000, 1), b = Data(3000, 2);
        byte[] both = [.. Member(a), .. Member(b)];
        byte[] back = new byte[a.Length + b.Length];
        Assert.Equal(back.Length, GzipBlock.Decompress(both, back));
        Assert.Equal([.. a, .. b], back);
    }

    [Fact]
    public void Decompress_TellsShortData_AndRefusesLongData()
    {
        byte[] member = Member(Data(1000, 3));
        Assert.Equal(1000, GzipBlock.Decompress(member, new byte[1200]));
        Assert.Throws<InvalidDataException>(() => GzipBlock.Decompress(member, new byte[999]));
        Assert.Equal(0, GzipBlock.Decompress([], new byte[4]));
    }

    [Fact]
    public void Decompress_RefusesDamage()
    {
        byte[] member = Member(Data(1000, 4));
        member[member.Length / 2] ^= 0xFF;
        member[^8] ^= 0xFF; // the CRC
        Assert.Throws<InvalidDataException>(() => GzipBlock.Decompress(member, new byte[1000]));
    }

    [Fact]
    public void DecompressPrefix_GivesAtLeastTheBytesAsked_AsTheyStart()
    {
        byte[] data = Data(200_000, 5);
        byte[] member = Member(data);
        byte[] start = new byte[data.Length];
        int n = GzipBlock.DecompressPrefix(member, start, 1000);
        Assert.InRange(n, 1000, data.Length);
        Assert.Equal(data.AsSpan(0, n).ToArray(), start.AsSpan(0, n).ToArray());
        Assert.Equal(0, GzipBlock.DecompressPrefix([], start, 10));
    }

    [Theory]
    [InlineData(-1, CompressionLevel.Optimal)]
    [InlineData(0, CompressionLevel.NoCompression)]
    [InlineData(1, CompressionLevel.Fastest)]
    [InlineData(3, CompressionLevel.Fastest)]
    [InlineData(4, CompressionLevel.Optimal)]
    [InlineData(6, CompressionLevel.Optimal)]
    [InlineData(7, CompressionLevel.SmallestSize)]
    [InlineData(9, CompressionLevel.SmallestSize)]
    public void Level_MapsZlibLevels_OntoTheRuntimes(int level, CompressionLevel expected) => Assert.Equal(expected, GzipBlock.Level(level));

    [Theory]
    [InlineData(1)]
    [InlineData(-1)]
    [InlineData(9)]
    public void NineBitLiterals_FitTheBound(int level)
    {
        // Bytes 144–255 take 9 bits as fixed-Huffman literals: a deflater that writes them so rather than stored blocks
        // grows the data by an eighth, which the bound grants.
        foreach (int length in (int[])[1, 100, 4096, 65_536, 1 << 20])
        {
            var random = new Random(length);
            byte[] data = new byte[length];
            random.NextBytes(data);
            for (int i = 0; i < length; i++) data[i] |= 0x90;
            Assert.True(GzipBlock.MaxCompressedLength(length) >= length + length / 8 + 18, "an eighth more, block headers and a gzip frame");
            byte[] compressed = new byte[GzipBlock.MaxCompressedLength(length)];
            int n = GzipBlock.Compress(data, compressed, level);
            byte[] back = new byte[length];
            Assert.Equal(length, GzipBlock.Decompress(compressed.AsSpan(0, n), back));
            Assert.Equal(data, back);
        }
    }
}
