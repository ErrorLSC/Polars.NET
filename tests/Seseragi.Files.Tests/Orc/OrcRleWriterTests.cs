using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Orc;
using Xunit.Abstractions;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The run-length encoders read back by the reader's decoders: integers of every shape (repeats short and long, fixed
/// and varying deltas, monotonic runs, outliers that patch a base, values too far apart to subtract, the ends of the
/// long range; run lengths around 3, 10, 512), signed and unsigned, widths aligned or not, every run kind seen; bytes
/// and booleans. And ORC Java's own integer streams (the Iceberg ORC corpus, ORC Java 2.2.1), decoded and encoded
/// again: the same values, byte for byte as Java wrote them.
/// </summary>
public class OrcRleWriterTests(ITestOutputHelper output)
{
    private static readonly int[] Lengths = [1, 2, 3, 4, 9, 10, 11, 12, 13, 100, 511, 512, 513, 1000, 1025, 5000];

    private static long[] Values(Random random, int family, int n, bool signed)
    {
        long[] values = new long[n];
        long low = signed ? long.MinValue : 0;
        for (int i = 0; i < n; i++)
        {
            values[i] = family switch
            {
                0 => 7,                                                         // one repeated value
                1 => i / 5,                                                     // short repeats
                2 => i / 40 * 3,                                                // long repeats
                3 => 100 + 3L * i,                                              // a fixed delta
                4 => i == 0 ? 50 : values[i - 1] + random.Next(0, 20),          // increasing
                5 => i == 0 ? 1L << 40 : values[i - 1] - random.Next(1, 1000),  // decreasing
                6 => random.Next(0, 100),                                       // small
                7 => signed ? random.NextInt64(long.MinValue, long.MaxValue) : random.NextInt64(0, long.MaxValue), // wide
                8 => random.Next(20) == 0 ? random.NextInt64(1L << 40, 1L << 50) : random.Next(0, 64), // outliers: patched bases
                9 => i % 2 == 0 ? (signed ? long.MinValue : 0) : long.MaxValue, // too far apart to subtract
                10 => i % 3 == 0 ? low : long.MaxValue - i % 3,                 // the ends
                11 => random.Next(3) == 0 ? -random.Next(1, 1 << 20) * (signed ? 1 : -1) : random.Next(0, 1 << 20), // mixed signs
                12 => random.Next(30) == 0 ? (1L << 62) + random.Next(1000) : random.Next(0, 1 << 10), // 62-bit outliers (patch width 56)
                13 => i % 300 == 299 ? 1L << 45 : random.Next(0, 16),           // outliers far apart (gaps past 255)
                14 => i == n - 1 ? 1L << 45 : random.Next(0, 16),               // the last value an outlier (gap 511)
                _ => random.Next(2) == 0 ? 0 : 1,                               // bits
            };
        }
        return values;
    }

    private const int Families = 16;

    private static byte[] Encode(ReadOnlySpan<long> values, bool signed, bool aligned)
    {
        using var stream = new OrcOutStream(new OrcCompressor(OrcCompression.None, 262144));
        using var writer = new IntegerRleV2Writer(stream, signed, aligned);
        foreach (long v in values) writer.Write(v);
        writer.Flush();
        return stream.Bytes.ToArray();
    }

    [Fact]
    public void Integers_of_every_shape_decode_back()
    {
        var random = new Random(20261206);
        int[] kinds = new int[4];
        foreach (bool signed in (bool[])[true, false])
        {
            foreach (bool aligned in (bool[])[true, false])
            {
                for (int family = 0; family < Families; family++)
                {
                    foreach (int n in Lengths)
                    {
                        long[] values = Values(random, family, n, signed);
                        if (!signed && values.Any(static v => v < 0)) continue;
                        byte[] encoded = Encode(values, signed, aligned);
                        long[] read = new long[n];
                        OrcRle.IntegersV2(encoded, read, signed);
                        Assert.True(values.AsSpan().SequenceEqual(read), $"family {family}, {n} values, signed {signed}, aligned {aligned}");
                        List<long> walked = Walk(encoded, signed, kinds);
                        Assert.Equal(values, walked);
                    }
                }
            }
        }
        // Every run kind came out: short repeat, direct, patched base, delta.
        Assert.All(kinds, static k => Assert.True(k > 0));
        output.WriteLine($"runs: short repeat {kinds[0]}, direct {kinds[1]}, patched base {kinds[2]}, delta {kinds[3]}");
    }

    [Fact]
    public void Writes_the_runs_ORC_Java_writes_for_known_sequences()
    {
        // (by hand from ORC's specification of RLE v2 and RunLengthIntegerWriterV2)
        Assert.Equal("0A2710", Convert.ToHexString(Encode([10000, 10000, 10000, 10000, 10000], signed: false, aligned: false)));
        Assert.Equal("5E03 5C A1 AB 1E DE AD BE EF".Replace(" ", ""), Convert.ToHexString(Encode([23713, 43806, 57005, 48879], signed: false, aligned: false)));
        // The specification's delta example packs its deltas in 4 bits: widths aligned, ORC Java's default.
        Assert.Equal("C609020222424246", Convert.ToHexString(Encode([2, 3, 5, 7, 11, 13, 17, 19, 23, 29], signed: false, aligned: true)));
        Assert.Equal("C40902024A28A6", Convert.ToHexString(Encode([2, 3, 5, 7, 11, 13, 17, 19, 23, 29], signed: false, aligned: false)));
        // A fixed delta (1 to 10): base 1 (unsigned varint), delta 1 (zigzag), no packed deltas.
        Assert.Equal("C0090102", Convert.ToHexString(Encode([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], signed: false, aligned: false)));
    }

    [Fact]
    public void Bytes_and_booleans_decode_back()
    {
        var random = new Random(6);
        foreach (int n in (int[])[0, 1, 2, 3, 4, 127, 128, 129, 130, 131, 260, 1000])
        {
            for (int family = 0; family < 4; family++)
            {
                byte[] values = [.. Enumerable.Range(0, n).Select(i => family switch
                {
                    0 => (byte)7,
                    1 => (byte)(i / 4),
                    2 => (byte)random.Next(256),
                    _ => (byte)(random.Next(4) == 0 ? random.Next(256) : 9),
                })];
                using var stream = new OrcOutStream(new OrcCompressor(OrcCompression.None, 262144));
                var bytes = new ByteRleWriter(stream);
                foreach (byte b in values) bytes.Write(b);
                bytes.Flush();
                byte[] read = new byte[n];
                OrcRle.Bytes(stream.Bytes, read);
                Assert.Equal(values, read);

                bool[] bits = [.. values.Select(static b => (b & 1) != 0)];
                using var bitStream = new OrcOutStream(new OrcCompressor(OrcCompression.None, 262144));
                var booleans = new BooleanRleWriter(bitStream);
                foreach (bool b in bits) booleans.Write(b);
                booleans.Flush();
                byte[] got = new byte[n];
                OrcRle.Booleans(bitStream.Bytes, got, new byte[(n + 7) / 8]);
                Assert.Equal(bits, got.Select(static b => b != 0));
            }
        }
        // ORC's specification: 100 zeros are 61 00; 0x44 0x45 are FE 44 45.
        Assert.Equal("6100", Convert.ToHexString(ByteRuns(new byte[100])));
        Assert.Equal("FE4445", Convert.ToHexString(ByteRuns([0x44, 0x45])));

        static byte[] ByteRuns(byte[] values)
        {
            using var stream = new OrcOutStream(new OrcCompressor(OrcCompression.None, 262144));
            var writer = new ByteRleWriter(stream);
            foreach (byte b in values) writer.Write(b);
            writer.Flush();
            return stream.Bytes.ToArray();
        }
    }

    /// <summary>The Iceberg ORC corpus (ORC Java 2.2.1), in the sources.</summary>
    internal static IEnumerable<string> JavaFiles()
    {
        string? root = AppContext.BaseDirectory;
        while (root is not null && !File.Exists(Path.Combine(root, "Polars.NET.slnx"))) root = Path.GetDirectoryName(root);
        string iceberg = Path.Combine(root!, "tests", "Seseragi.Lakehouse.Tests", "TestData", "iceberg", "orc", "warehouse");
        return Directory.EnumerateFiles(iceberg, "*.orc", SearchOption.AllDirectories).Order(StringComparer.Ordinal);
    }

    [Fact]
    public async Task ORC_Javas_integer_streams_encode_again_as_Java_wrote_them()
    {
        int streams = 0, same = 0, values = 0;
        List<string> differences = [];
        using var scratch = new NativeByteBuffer(0);
        foreach (string path in JavaFiles())
        {
            using OrcFile file = OrcFile.Open(path);
            OrcType[] types = file.Footer.Types;
            for (int s = 0; s < file.StripeCount; s++)
            {
                using OrcStripe stripe = await file.ReadStripeAsync(s, static _ => true, false, default);
                for (int c = 0; c < types.Length; c++)
                {
                    OrcEncodingKind encoding = stripe.Encoding(c);
                    if (encoding is not (OrcEncodingKind.DirectV2 or OrcEncodingKind.DictionaryV2)) continue;
                    foreach (var (kind, signed) in IntegerStreams(types[c].Kind, encoding))
                    {
                        if (!stripe.Has(c, kind)) continue;
                        byte[] java = stripe.Stream(c, kind, scratch).ToArray();
                        if (java.Length == 0) continue;
                        List<long> decoded = Walk(java, signed, new int[4]);
                        byte[] ours = Encode([.. decoded], signed, aligned: true);
                        long[] back = new long[decoded.Count];
                        OrcRle.IntegersV2(ours, back, signed);
                        Assert.Equal(decoded, back);
                        streams++;
                        values += decoded.Count;
                        if (ours.AsSpan().SequenceEqual(java)) same++;
                        else if (differences.Count < 10)
                            differences.Add($"{Path.GetFileName(path)} stripe {s} column {c} {types[c].Kind} {kind}: Java {Convert.ToHexString(java.AsSpan(0, Math.Min(40, java.Length)))} ours {Convert.ToHexString(ours.AsSpan(0, Math.Min(40, ours.Length)))}");
                    }
                }
            }
        }
        output.WriteLine($"{same} of {streams} integer streams ({values} values) encoded byte for byte as ORC Java wrote them");
        foreach (string d in differences) output.WriteLine(d);
        Assert.True(streams > 1000, $"only {streams} streams");
        // Every one of them: the writer chooses runs as ORC Java's does.
        Assert.Equal(streams, same);
    }

    /// <summary>The integer streams (run-length version 2) of a column of a kind and encoding, and whether each is signed.</summary>
    private static IEnumerable<(OrcStreamKind Kind, bool Signed)> IntegerStreams(OrcTypeKind type, OrcEncodingKind encoding) => type switch
    {
        OrcTypeKind.Short or OrcTypeKind.Int or OrcTypeKind.Long or OrcTypeKind.Date => [(OrcStreamKind.Data, true)],
        OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant => [(OrcStreamKind.Data, true), (OrcStreamKind.Secondary, false)],
        OrcTypeKind.Decimal => [(OrcStreamKind.Secondary, true)],
        OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char when encoding == OrcEncodingKind.DictionaryV2 => [(OrcStreamKind.Data, false), (OrcStreamKind.Length, false)],
        OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char or OrcTypeKind.Binary or OrcTypeKind.List or OrcTypeKind.Map => [(OrcStreamKind.Length, false)],
        _ => [],
    };

    /// <summary>A whole version 2 stream's values, run by run (the runs' kinds counted).</summary>
    private static List<long> Walk(ReadOnlySpan<byte> stream, bool signed, int[] kinds)
    {
        List<long> values = [];
        long[] run = new long[512];
        int pos = 0;
        while (pos < stream.Length)
        {
            int header = stream[pos];
            kinds[header >> 6]++;
            if (header >> 6 == 0)
            {
                int width = ((header >> 3) & 7) + 1, length = (header & 7) + 3;
                ulong raw = 0;
                for (int i = 1; i <= width; i++) raw = raw << 8 | stream[pos + i];
                long value = signed ? Kaminari.Sazanami.Encodings.Varint.ZigZag(raw) : (long)raw;
                for (int i = 0; i < length; i++) values.Add(value);
                pos += 1 + width;
                continue;
            }
            int count = ((header & 1) << 8 | stream[pos + 1]) + 1;
            Span<long> target = run.AsSpan(0, count);
            pos = (header >> 6) switch
            {
                1 => OrcRle.Direct(stream, pos + 2, OrcRle.Widths[(header >> 1) & 31], target, signed),
                2 => OrcRle.PatchedBase(stream, pos, OrcRle.Widths[(header >> 1) & 31], target),
                _ => OrcRle.Delta(stream, pos + 2, (header >> 1) & 31, target, signed),
            };
            values.AddRange(target.ToArray());
        }
        return values;
    }

    [Fact]
    public void Closest_fixed_bits_are_the_narrowest_width_code_that_holds_them()
    {
        // The reader's patches and the writer's runs share one table: the first width code at or above the bits (0 as 1);
        // past 64 (only a damaged patch's widths add up so) the bits themselves.
        for (int bits = 0; bits <= 72; bits++)
        {
            int expected = bits;
            foreach (byte width in OrcRle.Widths)
            {
                if (width >= Math.Max(bits, 1))
                {
                    expected = width;
                    break;
                }
            }
            Assert.Equal(expected, OrcRle.ClosestFixedBits(bits));
        }
    }
}
