using System.IO.Compression;
using Kaminari.Sazanami.Compression;

namespace Sazanami.Tests;

/// <summary><see cref="DeflateBlock"/> against the BCL's <see cref="DeflateStream"/>: round trips, levels, the size bound.</summary>
public class DeflateBlockTests
{
    private static byte[] Data(int length, int seed, bool random = false)
    {
        var r = new Random(seed);
        byte[] data = new byte[length];
        if (random) r.NextBytes(data);
        else for (int i = 0; i < length; i++) data[i] = (byte)(r.Next(4) == 0 ? r.Next(256) : i % 7);
        return data;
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
        byte[] compressed = new byte[DeflateBlock.MaxCompressedLength(length)];
        int n = DeflateBlock.Compress(data, compressed, level);
        byte[] back = new byte[length];
        Assert.Equal(length, DeflateBlock.Decompress(compressed.AsSpan(0, n), back));
        Assert.Equal(data, back);
        using var inflater = new DeflateStream(new MemoryStream(compressed, 0, n), CompressionMode.Decompress);
        using var read = new MemoryStream();
        inflater.CopyTo(read);
        Assert.Equal(data, read.ToArray()); // raw DEFLATE others read
    }

    [Theory]
    [InlineData(1)]
    [InlineData(-1)]
    public void Incompressible_Data_FitsTheBound(int level)
    {
        foreach (int length in (int[])[1024, 65_536, 262_144, 1 << 20])
        {
            byte[] data = Data(length, length, random: true);
            byte[] compressed = new byte[DeflateBlock.MaxCompressedLength(length)];
            int n = DeflateBlock.Compress(data, compressed, level);
            Assert.InRange(n, length, compressed.Length); // stored blocks: a little more than the data
            byte[] back = new byte[length];
            Assert.Equal(length, DeflateBlock.Decompress(compressed.AsSpan(0, n), back));
            Assert.Equal(data, back);
        }
    }

    [Fact]
    public void Levels_ChangeTheBytes_AsTheRuntimeMapsThem()
    {
        byte[] data = Data(200_000, 5);
        int Size(int level)
        {
            byte[] compressed = new byte[DeflateBlock.MaxCompressedLength(data.Length)];
            return DeflateBlock.Compress(data, compressed, level);
        }
        Assert.True(Size(0) > data.Length); // stored
        Assert.True(Size(1) > Size(-1), $"fastest {Size(1)} bytes, default {Size(-1)}");
        Assert.Equal(Size(-1), Size(6));
    }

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
            Assert.True(DeflateBlock.MaxCompressedLength(length) >= length + length / 8 + 18, "an eighth more, block headers and a gzip frame");
            byte[] compressed = new byte[DeflateBlock.MaxCompressedLength(length)];
            int n = DeflateBlock.Compress(data, compressed, level);
            byte[] back = new byte[length];
            Assert.Equal(length, DeflateBlock.Decompress(compressed.AsSpan(0, n), back));
            Assert.Equal(data, back);
        }
    }
}
