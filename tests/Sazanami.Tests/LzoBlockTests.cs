using Kaminari.Sazanami.Compression;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="LzoBlock"/> against liblzo2: blocks its fast (<c>lzo1x_1</c>) and best (<c>lzo1x_999</c>) compressors
/// made of random bytes, zeros, short periods, small integers, text and matches 16–48 KiB back
/// (<c>TestData/lzo/gen_lzo_vectors.py</c>) decompress to their inputs; damaged and cut blocks, and too small an
/// output, are refused.
/// </summary>
public class LzoBlockTests
{
    private static string Dir => Path.Combine(AppContext.BaseDirectory, "TestData", "lzo");

    public static TheoryData<string> Blocks() => [.. Directory.GetFiles(Dir, "*.lzo").Select(Path.GetFileName).OfType<string>().Order()];

    [Theory]
    [MemberData(nameof(Blocks))]
    public void Decompresses_liblzo2_blocks(string name)
    {
        byte[] block = File.ReadAllBytes(Path.Combine(Dir, name));
        byte[] expected = File.ReadAllBytes(Path.Combine(Dir, name[..2] + ".raw"));
        byte[] output = new byte[expected.Length + 10];
        int written = LzoBlock.Decompress(block, output);
        Assert.Equal(expected.Length, written);
        Assert.True(expected.AsSpan().SequenceEqual(output.AsSpan(0, written)));
        // Exactly the room it needs is enough; a byte less is refused.
        Assert.Equal(expected.Length, LzoBlock.Decompress(block, new byte[expected.Length]));
        if (expected.Length > 0) Assert.Throws<InvalidDataException>(() => LzoBlock.Decompress(block, new byte[expected.Length - 1]));
    }

    [Fact]
    public void Refuses_cut_and_damaged_blocks()
    {
        foreach (string name in Directory.GetFiles(Dir, "*.lzo").Order())
        {
            byte[] block = File.ReadAllBytes(name);
            byte[] output = new byte[1 << 20];
            // Cut anywhere: the end marker is missing.
            foreach (int cut in (int[])[0, 1, 2, block.Length / 2, block.Length - 1])
            {
                if (cut < block.Length) Assert.Throws<InvalidDataException>(() => LzoBlock.Decompress(block.AsSpan(0, cut), output));
            }
            // Bytes after the end marker.
            Assert.Throws<InvalidDataException>(() => LzoBlock.Decompress([.. block, 0], output));
        }
        // Random bytes: refused or decoded within the output, never past it.
        var random = new Random(3);
        for (int n = 0; n < 2000; n++)
        {
            byte[] junk = new byte[random.Next(3, 200)];
            random.NextBytes(junk);
            try
            {
                LzoBlock.Decompress(junk, new byte[random.Next(0, 300)]);
            }
            catch (InvalidDataException)
            {
            }
        }
        // A match reaching before the start of the output.
        Assert.Throws<InvalidDataException>(() => LzoBlock.Decompress([0x12, 0x41, 0x80, 0x10, 0x11, 0x00, 0x00], new byte[100]));
    }
}
