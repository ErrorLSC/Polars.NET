using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Compression;
using ZstdSharp;

namespace Sazanami.Tests;

/// <summary>
/// Zstandard into a growing buffer: frames that declare their size and frames that do not (streaming writers, as Java
/// Avro's), one after another, come back whole; damaged, cut or oversized data is refused.
/// </summary>
public class ZstdBlockTests
{
    private static byte[] Data(int length, int seed)
    {
        var random = new Random(seed);
        return [.. Enumerable.Range(0, length).Select(i => (byte)(i % 13 == 0 ? random.Next() : i / 97))];
    }

    /// <summary>A frame that declares no content size (a streaming compressor's).</summary>
    private static byte[] Streamed(byte[] data)
    {
        using var memory = new MemoryStream();
        using (var stream = new CompressionStream(memory, 3)) stream.Write(data);
        return memory.ToArray();
    }

    private static byte[] OneShot(byte[] data)
    {
        byte[] frame = new byte[ZstdBlock.MaxCompressedLength(data.Length)];
        return frame[..ZstdBlock.Compress(data, frame)];
    }

    [Theory]
    [InlineData(0)]
    [InlineData(100)]
    [InlineData(1_000_000)]
    public void Frames_WithAndWithoutTheirSize_ComeBackWhole(int length)
    {
        byte[] a = Data(length, 1), b = Data(length / 2 + 1, 2);
        Assert.Equal(-1, ZstdBlock.DeclaredLength(Streamed(a)));
        foreach (byte[][] frames in (byte[][][])[[Streamed(a)], [OneShot(a)], [Streamed(a), Streamed(b)], [Streamed(a), OneShot(b)]])
        {
            byte[] expected = [.. frames.Length == 1 ? a : [.. a, .. b]];
            using var output = new NativeByteBuffer(16);
            int n = ZstdBlock.Decompress([.. frames.SelectMany(f => f)], output);
            Assert.Equal(expected, output.Span[..n].ToArray());
            n = ZstdBlock.Decompress(OneShot(b), output); // the thread's context is ready for one-shot frames again
            Assert.Equal(b, output.Span[..n].ToArray());
        }
    }

    /// <summary>
    /// A prefix ending inside the first block, at its end or in a later one, of frames with and without their size and
    /// of two frames, is the whole's start, without decoding the blocks after it; the thread's context is ready for
    /// one-shot frames after it.
    /// </summary>
    [Fact]
    public void Prefix_IsTheWholesStart_AndLeavesTheContextReady()
    {
        byte[] a = Data(400_000, 4), b = Data(50_000, 5);
        foreach (var (source, whole) in ((byte[], byte[])[])[(OneShot(a), a), (Streamed(a), a), ([.. OneShot(b), .. OneShot(a)], [.. b, .. a]), ([.. Streamed(b), .. Streamed(a)], [.. b, .. a])])
        {
            foreach (int minimum in (int[])[0, 1, 4, 1000, 131_071, 131_072, 131_073, 300_000, whole.Length - 1, whole.Length])
            {
                byte[] output = new byte[whole.Length];
                int written = ZstdBlock.DecompressPrefix(source, output, minimum);
                Assert.InRange(written, minimum, whole.Length);
                Assert.True(output.AsSpan(0, written).SequenceEqual(whole.AsSpan(0, written)), $"{minimum}");
                if (minimum < 100_000) Assert.True(written <= 131_072 + minimum, $"{minimum}: {written} bytes decoded"); // not the whole frame
                byte[] again = new byte[a.Length];
                Assert.Equal(a.Length, ZstdBlock.Decompress(OneShot(a), again));
                Assert.Equal(a, again);
            }
        }
        // Data that ends before the bytes asked for gives what it holds; a damaged frame, or one cut, is refused.
        Assert.Equal(b.Length, ZstdBlock.DecompressPrefix(OneShot(b), new byte[b.Length + 10], b.Length + 5));
        byte[] damaged = OneShot(a);
        damaged[0] ^= 0xFF; // no frame (damaged literals may decode to other bytes: Zstandard carries no checksum here)
        Assert.Throws<InvalidDataException>(() => ZstdBlock.DecompressPrefix(damaged, new byte[a.Length], 1000));
        Assert.Throws<InvalidDataException>(() => ZstdBlock.DecompressPrefix(OneShot(a)[..100], new byte[a.Length], 100_000));
        Assert.Throws<ArgumentOutOfRangeException>(() => ZstdBlock.DecompressPrefix(OneShot(b), new byte[10], 11));

        // A frame declaring a window of 128 MiB (no content size) and holding 4 bytes: refused for a destination of a
        // megabyte (its stream would allocate the window), read for one of the window's size; frames of a streaming
        // compressor (a window of 2 MiB) are read into less (above).
        byte[] wide = [0x28, 0xB5, 0x2F, 0xFD, 0x00, (27 - 10) << 3, (4 << 3) | 1, 0x00, 0x00, 1, 2, 3, 4];
        Assert.Throws<InvalidDataException>(() => ZstdBlock.DecompressPrefix(wide, new byte[1 << 20], 4));
        Assert.Equal(4, ZstdBlock.DecompressPrefix(wide, new byte[1 << 27], 4));
    }

    [Fact]
    public void DamagedCutOrOversizedData_IsRefused()
    {
        byte[] data = Data(200_000, 3);
        byte[] streamed = Streamed(data), oneShot = OneShot(data);
        using var output = new NativeByteBuffer();
        Assert.Throws<InvalidDataException>(() => ZstdBlock.Decompress(streamed[..(streamed.Length / 2)], output));
        byte[] damaged = [.. streamed];
        for (int i = 20; i < damaged.Length - 8; i += 7) damaged[i] ^= 0x5A;
        Assert.Throws<InvalidDataException>(() => ZstdBlock.Decompress(damaged, output));
        Assert.Throws<InvalidDataException>(() => ZstdBlock.Decompress(streamed, output, maxLength: 100_000));
        Assert.Throws<InvalidDataException>(() => ZstdBlock.Decompress(oneShot, output, maxLength: 100_000));
        int n = ZstdBlock.Decompress(streamed, output, maxLength: data.Length);
        Assert.Equal(data, output.Span[..n].ToArray());
    }
}
