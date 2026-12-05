using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Compression;
using Kaminari.Seseragi.Files.Orc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Integer streams read a block at a time (<see cref="IntegerRuns"/>, as the columns read them) give what reading them
/// at once gives, whatever the blocks: runs of every kind cut anywhere (a version 2 run's rest handed out from the run
/// buffer, a version 1 run followed value by value), and damaged streams refused as at once. Compressed streams read
/// through a window (<see cref="OrcStreamWindow"/>), a chunk decompressed as the reading reaches it, give the stream's
/// bytes and values whatever the chunks (stored or compressed, runs and reads straddling them).
/// </summary>
public class OrcRleTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Streams_read_in_blocks_as_at_once(bool v2)
    {
        var random = new Random(v2 ? 20261205 : 1205);
        for (int round = 0; round < 400; round++)
        {
            bool signed = random.Next(2) == 0;
            var (stream, values) = v2 ? Version2(random, signed) : Version1(random, signed);
            long[] whole = new long[values.Length];
            new IntegerRuns(stream, v2, signed, new long[IntegerRuns.MaxRun]).Read(whole);
            Assert.Equal(values, whole);
            Assert.Equal(whole, InBlocks(random, stream, v2, signed, values.Length));
        }
    }

    [Fact]
    public void Damaged_streams_fail_in_blocks_as_at_once()
    {
        var random = new Random(51205);
        int failed = 0;
        for (int round = 0; round < 3000; round++)
        {
            byte[] stream = new byte[random.Next(0, 2048)];
            random.NextBytes(stream);
            bool v2 = random.Next(2) == 0, signed = random.Next(2) == 0;
            int count = random.Next(0, 3000);
            long[]? whole = new long[count];
            try
            {
                new IntegerRuns(stream, v2, signed, new long[IntegerRuns.MaxRun]).Read(whole);
            }
            catch (InvalidDataException)
            {
                whole = null;
                failed++;
            }
            long[]? blocks;
            try
            {
                blocks = InBlocks(random, stream, v2, signed, count);
            }
            catch (InvalidDataException)
            {
                blocks = null;
            }
            Assert.Equal(whole, blocks);
        }
        // Random bytes end before thousands of values mostly, not always.
        Assert.InRange(failed, 1, 2999);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Compressed_streams_read_through_a_window_as_decompressed_whole(bool v2)
    {
        var random = new Random(v2 ? 7205 : 7105);
        for (int round = 0; round < 150; round++)
        {
            bool signed = random.Next(2) == 0;
            var (stream, values) = v2 ? Version2(random, signed) : Version1(random, signed);
            using OrcStripe stripe = Chunked(random, stream, out int blockSize, out int compressed);
            var window = new OrcStreamWindow();
            try
            {
                window.Begin(stripe, 0, OrcStreamKind.Data);
                // Each compressed chunk counted as a block.
                Assert.InRange(window.LengthAtMost(), stream.Length, stream.Length + (long)compressed * blockSize);
                var runs = new IntegerRuns(window, v2, signed, new long[IntegerRuns.MaxRun]);
                long[] read = new long[values.Length];
                for (int at = 0; at < read.Length;)
                {
                    int n = Math.Min(read.Length - at, random.Next(1, 700));
                    runs.Read(read.AsSpan(at, n));
                    at += n;
                }
                Assert.Equal(values, read);

                // Its bytes taken in pieces of any size, past the chunks, are the stream's; then the bytes left are known.
                window.Begin(stripe, 0, OrcStreamKind.Data);
                List<byte> taken = [];
                while (taken.Count < stream.Length)
                {
                    int n = Math.Min(stream.Length - taken.Count, random.Next(0, 3 * blockSize));
                    if (random.Next(3) == 0)
                    {
                        // Looking ahead moves nothing on: the bytes at the position, as many as asked (or left).
                        int need = random.Next(0, 3 * blockSize);
                        byte[] ahead = window.Ahead(need).ToArray();
                        Assert.InRange(ahead.Length, Math.Min(need, stream.Length - taken.Count), stream.Length - taken.Count);
                        Assert.Equal(stream.AsSpan(taken.Count, ahead.Length).ToArray(), ahead);
                    }
                    taken.AddRange(window.Take(n));
                }
                Assert.Equal(stream, taken);
                Assert.Equal(0, window.Left);
                Assert.Throws<InvalidDataException>(() => window.Take(1));
            }
            finally
            {
                window.Dispose();
            }
        }
    }

    [Fact]
    public void A_compressed_stream_holds_at_most_a_block_a_compressed_chunk()
    {
        byte[] zeros = new byte[3000];
        using OrcStripe stripe = Chunked(new Random(3), zeros, out int blockSize, out int compressed, compressAll: true);
        using var window = new OrcStreamWindow();
        window.Begin(stripe, 0, OrcStreamKind.Data);
        Assert.True(compressed > 0);
        Assert.InRange(window.LengthAtMost(), zeros.Length, zeros.Length + (long)compressed * blockSize);
        Assert.Equal(zeros, window.Take(zeros.Length).ToArray());
    }

    /// <summary>
    /// A stripe of one LONG column whose DATA stream is <paramref name="stream"/> cut into chunks of 1 to
    /// <paramref name="blockSize"/> bytes, each stored as it is or compressed (Zstandard) at random, or wherever that
    /// makes it smaller with <paramref name="compressAll"/> (counted in <paramref name="compressedChunks"/>).
    /// </summary>
    private static OrcStripe Chunked(Random random, byte[] stream, out int blockSize, out int compressedChunks, bool compressAll = false)
    {
        blockSize = random.Next(1, 400);
        compressedChunks = 0;
        List<byte> stored = [];
        for (int at = 0; at < stream.Length;)
        {
            int n = Math.Min(stream.Length - at, random.Next(1, blockSize + 1));
            ReadOnlySpan<byte> chunk = stream.AsSpan(at, n);
            byte[] compressed = new byte[ZstdBlock.MaxCompressedLength(n)];
            int length = compressAll || random.Next(2) == 0 ? ZstdBlock.Compress(chunk, compressed) : int.MaxValue;
            bool original = length >= n;
            if (!original) compressedChunks++;
            int header = (original ? n : length) << 1 | (original ? 1 : 0);
            stored.AddRange([(byte)header, (byte)(header >> 8), (byte)(header >> 16)]);
            stored.AddRange(original ? chunk : compressed.AsSpan(0, length));
            at += n;
        }
        var bytes = new NativeByteBuffer(Math.Max(stored.Count, 1));
        stored.CopyTo(bytes.Span);
        OrcType[] types = [new(OrcTypeKind.Long, [], [], null, null, null, [])];
        var footer = new OrcStripeFooter([new(OrcStreamKind.Data, 0, (ulong)stored.Count)], [new(OrcEncodingKind.DirectV2, 0)], null);
        return new OrcStripe(0, new OrcStripeInfo(0, 0, (ulong)stored.Count, 0, 1), footer, bytes, 0, types, OrcCompression.Zstd, blockSize);
    }

    /// <summary>The first <paramref name="count"/> values of a stream, read in blocks of random sizes (some empty).</summary>
    private static long[] InBlocks(Random random, byte[] stream, bool v2, bool signed, int count)
    {
        long[] values = new long[count];
        var runs = new IntegerRuns(stream, v2, signed, new long[IntegerRuns.MaxRun]);
        for (int at = 0; at < count;)
        {
            int n = Math.Min(count - at, random.Next(4) == 0 ? random.Next(0, 3) : random.Next(1, 700));
            runs.Read(values.AsSpan(at, n));
            at += n;
        }
        return values;
    }

    /// <summary>A version 1 stream of random runs (a base and a delta, or varint literals) and the values it holds.</summary>
    private static (byte[] Stream, long[] Values) Version1(Random random, bool signed)
    {
        List<byte> stream = [];
        List<long> values = [];
        int target = random.Next(0, 5000);
        while (values.Count < target)
        {
            if (random.Next(2) == 0)
            {
                int length = random.Next(3, 131);
                long delta = random.Next(-128, 128), value = Value(random, signed, 40);
                stream.Add((byte)(length - 3));
                stream.Add((byte)(sbyte)delta);
                Varint(stream, Encoded(value, signed));
                for (int i = 0; i < length; i++, value += delta) values.Add(value);
            }
            else
            {
                int length = random.Next(1, 129);
                stream.Add((byte)(sbyte)-length);
                for (int i = 0; i < length; i++)
                {
                    long value = Value(random, signed, random.Next(1, 64));
                    Varint(stream, Encoded(value, signed));
                    values.Add(value);
                }
            }
        }
        return ([.. stream], [.. values]);
    }

    /// <summary>A version 2 stream of random short repeats, direct runs and delta runs, and the values it holds.</summary>
    private static (byte[] Stream, long[] Values) Version2(Random random, bool signed)
    {
        ReadOnlySpan<byte> widths = OrcRle.Widths;
        List<byte> stream = [];
        List<long> values = [];
        int target = random.Next(0, 5000);
        while (values.Count < target)
        {
            switch (random.Next(4))
            {
                case 0:
                {
                    // Short repeat: 3–10 copies of a 1–8-byte big-endian value.
                    int width = random.Next(1, 9), length = random.Next(3, 11);
                    ulong raw = Raw(random, width * 8);
                    stream.Add((byte)((width - 1) << 3 | (length - 3)));
                    for (int b = width - 1; b >= 0; b--) stream.Add((byte)(raw >> (b * 8)));
                    for (int i = 0; i < length; i++) values.Add(Decoded(raw, signed));
                    break;
                }
                case 1:
                {
                    // Direct: values bit-packed at a width.
                    int code = random.Next(widths.Length), width = widths[code], length = random.Next(1, 513);
                    ulong[] raws = [.. Enumerable.Range(0, length).Select(_ => Raw(random, width))];
                    stream.Add((byte)(0x40 | code << 1 | (length - 1) >> 8));
                    stream.Add((byte)(length - 1));
                    Pack(stream, raws, width);
                    values.AddRange(raws.Select(r => Decoded(r, signed)));
                    break;
                }
                case 2:
                {
                    // Delta of a fixed step.
                    int length = random.Next(1, 513);
                    long value = Value(random, signed: false, 40), delta = random.Next(-1000, 1000);
                    stream.Add((byte)(0xC0 | (length - 1) >> 8));
                    stream.Add((byte)(length - 1));
                    Varint(stream, Encoded(value, signed));
                    Varint(stream, Encoded(delta, signed: true));
                    for (int i = 0; i < length; i++, value += delta) values.Add(value);
                    break;
                }
                default:
                {
                    // Delta of packed magnitudes, all of the first delta's sign.
                    int code = random.Next(1, 16), width = widths[code], length = random.Next(3, 513);
                    long value = Value(random, signed: false, 40), first = random.Next(-1000, 1000);
                    ulong[] magnitudes = [.. Enumerable.Range(0, length - 2).Select(_ => Raw(random, width))];
                    stream.Add((byte)(0xC0 | code << 1 | (length - 1) >> 8));
                    stream.Add((byte)(length - 1));
                    Varint(stream, Encoded(value, signed));
                    Varint(stream, Encoded(first, signed: true));
                    Pack(stream, magnitudes, width);
                    values.Add(value);
                    values.Add(value += first);
                    foreach (ulong magnitude in magnitudes) values.Add(value = first < 0 ? value - (long)magnitude : value + (long)magnitude);
                    break;
                }
            }
        }
        return ([.. stream], [.. values]);
    }

    private static long Value(Random random, bool signed, int bits)
    {
        long magnitude = (long)Raw(random, Math.Min(bits, 62));
        return signed && random.Next(2) == 0 ? -magnitude : magnitude;
    }

    private static ulong Raw(Random random, int bits) => bits >= 64 ? (ulong)random.NextInt64() << 1 ^ (ulong)random.Next(2) : (ulong)random.NextInt64() & ((1UL << bits) - 1);

    private static ulong Encoded(long value, bool signed) => signed ? (ulong)(value << 1 ^ value >> 63) : (ulong)value;

    private static long Decoded(ulong raw, bool signed) => signed ? (long)(raw >> 1) ^ -(long)(raw & 1) : (long)raw;

    private static void Varint(List<byte> stream, ulong value)
    {
        for (; value >= 0x80; value >>= 7) stream.Add((byte)(value | 0x80));
        stream.Add((byte)value);
    }

    /// <summary>Values bit-packed at a width, most significant bit first.</summary>
    private static void Pack(List<byte> stream, ulong[] values, int width)
    {
        int bits = 0, filled = 0;
        foreach (ulong value in values)
        {
            for (int b = width - 1; b >= 0; b--)
            {
                bits = bits << 1 | (int)((value >> b) & 1);
                if (++filled == 8)
                {
                    stream.Add((byte)bits);
                    (bits, filled) = (0, 0);
                }
            }
        }
        if (filled > 0) stream.Add((byte)(bits << (8 - filled)));
    }
}
