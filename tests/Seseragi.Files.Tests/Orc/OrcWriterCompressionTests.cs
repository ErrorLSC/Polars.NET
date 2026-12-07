using System.IO.Compression;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Compression;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.OrcWriterTests;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// How hard the ORC writer compresses each part of a file: every chunk of every stream, stripe footer, metadata and
/// footer, decompressed and compressed again at the level its kind calls for, gives the bytes stored. zlib with the
/// speed strategy: everything at the fastest level; with the compression strategy the data, dictionary and Bloom filter
/// streams and the metadata messages at the default level, the streams of lengths, nulls, row indexes and secondary
/// values at the fastest (ORC Java's split). Zstandard: one level everywhere. The data make the two zlib levels give
/// different bytes for every kind, so a part compressed at the other level is caught.
/// </summary>
public class OrcWriterCompressionTests
{
    private static readonly OrcWriteOptions Options = new()
    {
        CompressionBlockSize = 4096, RowIndexStride = 1000, StripeBytes = 96 * 1024, BloomFilterColumns = "*", BloomFilterFpp = 0.3,
    };

    private static readonly OrcStreamKind[] FastestKinds = [OrcStreamKind.Length, OrcStreamKind.Present, OrcStreamKind.RowIndex, OrcStreamKind.Secondary];

    // The parts of a file as stored, each with its stream kind (null: stripe footers, the metadata, the footer).
    private static List<(OrcStreamKind? Kind, byte[] Stored)> Parts(byte[] bytes)
    {
        using OrcFile file = OrcFile.Open(bytes);
        List<(OrcStreamKind?, byte[])> parts = [];
        for (int s = 0; s < file.Footer.Stripes.Length; s++)
        {
            OrcStripeInfo info = file.Footer.Stripes[s];
            using OrcStripe stripe = file.ReadStripeAsync(s, static _ => true, false, default).AsTask().GetAwaiter().GetResult();
            long at = (long)info.Offset;
            foreach (OrcStreamInfo stream in stripe.Footer.Streams)
            {
                if (stream.Length > 0) parts.Add((stream.Kind, bytes.AsSpan((int)at, (int)stream.Length).ToArray()));
                at += (long)stream.Length;
            }
            parts.Add((null, bytes.AsSpan((int)(info.Offset + info.IndexLength + info.DataLength), (int)info.FooterLength).ToArray()));
        }
        int postScript = bytes[^1];
        int footerEnd = bytes.Length - 1 - postScript, footerStart = footerEnd - (int)file.PostScript.FooterLength;
        parts.Add((null, bytes[footerStart..footerEnd]));
        if (file.PostScript.MetadataLength > 0) parts.Add((null, bytes[(footerStart - (int)file.PostScript.MetadataLength)..footerStart]));
        return parts;
    }

    // The compressed chunks of a part (those stored as they are left out: no level gives them).
    private static IEnumerable<byte[]> CompressedChunks(byte[] stored)
    {
        for (int at = 0; at < stored.Length;)
        {
            int header = stored[at] | stored[at + 1] << 8 | stored[at + 2] << 16, length = header >> 1;
            if ((header & 1) == 0) yield return stored.AsSpan(at + 3, length).ToArray();
            at += 3 + length;
        }
    }

    private static byte[] Inflate(byte[] chunk)
    {
        using var input = new DeflateStream(new MemoryStream(chunk), CompressionMode.Decompress);
        using var output = new MemoryStream();
        input.CopyTo(output);
        return output.ToArray();
    }

    private static byte[] Deflate(byte[] block, CompressionLevel level)
    {
        using var output = new MemoryStream();
        using (var deflater = new DeflateStream(output, level, leaveOpen: true)) deflater.Write(block);
        return output.ToArray();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Zlib_streams_are_compressed_at_their_kinds_levels(bool compression)
    {
        // The strategy as a flag: the enum is internal, a test's parameters public.
        OrcCompressionStrategy strategy = compression ? OrcCompressionStrategy.Compression : OrcCompressionStrategy.Speed;
        RecordBatch batch = Everything(25_000, 13);
        var (bytes, result) = Write($"compression_{strategy.ToString().ToLowerInvariant()}_zlib",
            Options with { Compression = OrcCompression.Zlib, CompressionStrategy = strategy }, batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        Assert.True(result.Stripes.Length > 2, $"{result.Stripes.Length} stripes");

        // Per kind ("metadata": footers and metadata): chunks checked, and those the other level would have given other bytes.
        Dictionary<string, (int Chunks, int Telling)> seen = [];
        foreach (var (kind, stored) in Parts(bytes))
        {
            bool fastest = strategy == OrcCompressionStrategy.Speed || kind is { } k && FastestKinds.Contains(k);
            foreach (byte[] chunk in CompressedChunks(stored))
            {
                byte[] block = Inflate(chunk);
                byte[] atFastest = Deflate(block, CompressionLevel.Fastest), atDefault = Deflate(block, CompressionLevel.Optimal);
                Assert.True(chunk.AsSpan().SequenceEqual(fastest ? atFastest : atDefault),
                    $"a {kind?.ToString() ?? "metadata"} chunk of {block.Length} bytes is not compressed at zlib's {(fastest ? "fastest" : "default")} level");
                string name = kind?.ToString() ?? "metadata";
                var (chunks, telling) = seen.GetValueOrDefault(name);
                seen[name] = (chunks + 1, telling + (atFastest.AsSpan().SequenceEqual(atDefault) ? 0 : 1));
            }
        }
        foreach (string name in (string[])["metadata", .. ((OrcStreamKind[])[OrcStreamKind.Data, OrcStreamKind.DictionaryData, OrcStreamKind.BloomFilterUtf8, .. FastestKinds]).Select(static k => k.ToString())])
            Assert.True(seen.TryGetValue(name, out var s) && s.Telling > 0, $"no {name} chunk tells the levels apart ({s.Chunks} chunks)");
    }

    [Fact]
    public void Decimal_scales_are_compressed_at_the_fastest_level()
    {
        // A decimal column's SECONDARY stream holds every value's scale: in runs of 512 equal values, the two zlib
        // levels give the same bytes over a few runs (the stripes above), other bytes over hundreds (300000 values here).
        RecordBatch batch = Batch(("d", Fixed(new Decimal128Type(18, 4), [.. Enumerable.Range(0, 300_000).Select(static i => (Int128?)(i * 7919L))]), true));
        var (bytes, _) = Write("compression_decimal_scales", new OrcWriteOptions { CompressionStrategy = OrcCompressionStrategy.Compression }, batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        byte[][] chunks = [.. CompressedChunks(Assert.Single(Parts(bytes), static p => p.Kind == OrcStreamKind.Secondary).Stored)];
        Assert.NotEmpty(chunks);
        foreach (byte[] chunk in chunks)
        {
            byte[] block = Inflate(chunk);
            Assert.Equal(Deflate(block, CompressionLevel.Fastest), chunk);
            Assert.NotEqual(Deflate(block, CompressionLevel.Optimal), chunk);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(19)]
    public void Zstandard_compresses_everything_at_its_level(int level)
    {
        RecordBatch batch = Everything(25_000, 13);
        // The strategy is zlib's: Zstandard takes no part of it.
        var (bytes, _) = Write($"compression_zstd_{level}",
            Options with { Compression = OrcCompression.Zstd, ZstdLevel = level, CompressionStrategy = OrcCompressionStrategy.Compression }, batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        int checkedChunks = 0;
        Span<byte> again = new byte[ZstdBlock.MaxCompressedLength(Options.CompressionBlockSize)];
        foreach (var (kind, stored) in Parts(bytes))
            foreach (byte[] chunk in CompressedChunks(stored))
            {
                byte[] block = new byte[Options.CompressionBlockSize];
                int length = ZstdBlock.Decompress(chunk, block);
                int written = ZstdBlock.Compress(block.AsSpan(0, length), again, level);
                Assert.True(chunk.AsSpan().SequenceEqual(again[..written]), $"a {kind?.ToString() ?? "metadata"} chunk is not compressed at Zstandard level {level}");
                checkedChunks++;
            }
        Assert.True(checkedChunks > 100, $"{checkedChunks} chunks");
    }

    [Fact]
    public void Zstandard_levels_outside_1_to_22_are_refused()
    {
        Assert.Throws<ArgumentOutOfRangeException>(static () => new OrcWriteOptions { ZstdLevel = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(static () => new OrcWriteOptions { ZstdLevel = 23 });
    }
}
