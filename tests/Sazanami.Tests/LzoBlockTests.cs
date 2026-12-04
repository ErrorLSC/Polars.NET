using Kaminari.Sazanami.Compression;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="LzoBlock"/> against liblzo2: blocks its fast (<c>lzo1x_1</c>) and best (<c>lzo1x_999</c>) compressors
/// made of random bytes, zeros, short periods, small integers, text and matches 16–48 KiB back
/// (<c>TestData/lzo/gen_lzo_vectors.py</c>) decompress to their inputs, also several end to end (as aircompressor, ORC
/// Java's decoder, reads them); damaged and cut blocks, and too small an output, are refused.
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
    public void Decompresses_blocks_end_to_end()
    {
        byte[] first = File.ReadAllBytes(Path.Combine(Dir, "03.1.lzo")), second = File.ReadAllBytes(Path.Combine(Dir, "02.999.lzo"));
        byte[] expected = [.. File.ReadAllBytes(Path.Combine(Dir, "03.raw")), .. File.ReadAllBytes(Path.Combine(Dir, "02.raw"))];
        byte[] output = new byte[expected.Length];
        Assert.Equal(expected.Length, LzoBlock.Decompress([.. first, .. second], output));
        Assert.Equal(expected, output);
        // The empty block (liblzo2's for no input) is its end marker alone.
        Assert.Equal(0, LzoBlock.Decompress([0x11, 0x00, 0x00], []));
    }

    /// <summary>
    /// A command below 16 right after exactly 4 literals (a literal run of 4 after a match with none) is a 3-byte match
    /// 2 KiB further back, not the 2-byte match it is after 1–3 literals: a layout the test vectors do not hold.
    /// </summary>
    [Fact]
    public void A_short_command_after_exactly_four_literals_matches_three_bytes_two_kib_back()
    {
        byte[] literals = [.. Enumerable.Range(0, 2100).Select(i => (byte)(i % 251))];
        byte[] block =
        [
            // A literal run of 2100: 0x00, eight zero bytes (8 × 255), then 42 (15 + 2040 + 42 + 3).
            0x00, 0, 0, 0, 0, 0, 0, 0, 0, 42, .. literals,
            // 0b010_000_00 0x00: 3 bytes 1 back, no literals after it.
            0x40, 0x00,
            // A literal run of 4 (0x01 + 3).
            0x01, (byte)'W', (byte)'X', (byte)'Y', (byte)'Z',
            // After 4 literals: 3 bytes 2049 back (offset 0 | 0x800, plus one).
            0x00, 0x00,
            0x11, 0x00, 0x00,
        ];
        List<byte> expected = [.. literals, literals[^1], literals[^1], literals[^1], (byte)'W', (byte)'X', (byte)'Y', (byte)'Z'];
        int from = expected.Count - 2049;
        expected.AddRange(expected.GetRange(from, 3));
        byte[] output = new byte[expected.Count];
        Assert.Equal(expected.Count, LzoBlock.Decompress(block, output));
        Assert.Equal(expected, output);
    }

    [Fact]
    public void Refuses_cut_and_damaged_blocks()
    {
        foreach (string name in Directory.GetFiles(Dir, "*.lzo").Order())
        {
            byte[] block = File.ReadAllBytes(name);
            byte[] output = new byte[1 << 20];
            // Cut anywhere: the end marker is missing (nothing at all decompresses to nothing).
            Assert.Equal(0, LzoBlock.Decompress([], output));
            foreach (int cut in (int[])[1, 2, block.Length / 2, block.Length - 1])
            {
                if (cut < block.Length) Assert.Throws<InvalidDataException>(() => LzoBlock.Decompress(block.AsSpan(0, cut), output));
            }
            // Bytes after the end marker that are no block.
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
