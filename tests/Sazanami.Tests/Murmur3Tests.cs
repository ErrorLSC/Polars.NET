using Kaminari.Sazanami.Hashing;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="Murmur3"/> (x86, 32-bit) against the values the Iceberg spec gives (Appendix B, seed 0): a long's 8
/// little-endian bytes, UTF-8 text, raw bytes; every tail length (0 to 3 bytes after the blocks) and the seed.
/// </summary>
public class Murmur3Tests
{
    [Fact]
    public void HashesAreTheSpecsValues()
    {
        Assert.Equal(2017239379, Murmur3.Hash32(34L));
        Assert.Equal(1210000089, Murmur3.Hash32("iceberg"u8));             // 7 bytes: one block and a 3-byte tail
        Assert.Equal(-188683207, Murmur3.Hash32([0x00, 0x01, 0x02, 0x03])); // one block, no tail
        Assert.Equal(1488055340, Murmur3.Hash32([0xF7, 0x9C, 0x3E, 0x09, 0x67, 0x7C, 0x4B, 0xBD, 0xA4, 0x79, 0x3F, 0x34, 0x9C, 0xB7, 0x85, 0xE7]));
    }

    [Fact]
    public void EveryTailLengthAndTheSeedChangeTheHash()
    {
        byte[] data = "abcdefgh"u8.ToArray();
        int[] hashes = [.. Enumerable.Range(0, data.Length + 1).Select(n => Murmur3.Hash32(data.AsSpan(0, n)))];
        Assert.Equal(hashes.Length, hashes.Distinct().Count());
        Assert.Equal(0, Murmur3.Hash32([])); // no data, seed 0: the finalizer of 0
        Assert.NotEqual(Murmur3.Hash32("iceberg"u8), Murmur3.Hash32("iceberg"u8, seed: 1));
        Assert.Equal(Murmur3.Hash32(BitConverter.GetBytes(34L)), Murmur3.Hash32(34L));
    }
}
