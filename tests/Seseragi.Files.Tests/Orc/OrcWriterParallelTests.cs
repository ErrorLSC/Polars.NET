using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.OrcWriterTests;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// An ORC file whose top-level columns are written side by side (<see cref="OrcWriteOptions.MaxDegreeOfParallelism"/>)
/// is byte for byte the file written on one thread: stripes cut at the same rows, row index positions and statistics,
/// Bloom filters, dictionaries, PRESENT streams begun late — whenever the chunks are compressed (by helpers as they
/// come, at once, or only when the writer needs them); and a value refused is the one one thread meets first.
/// </summary>
public class OrcWriterParallelTests
{
    private static readonly int[] Threads = [2, 4, 16];

    // Chunks compressed by helpers as they come, at once as they are cut, and only when the writer needs them (the
    // stripe's size near its end, a stream finishing): positions and stripe cuts whatever the compressions' timing.
    private static readonly OrcChunkTiming[] Timings = [OrcChunkTiming.Pooled, OrcChunkTiming.AtOnce, OrcChunkTiming.AtDrain];

    // The file's bytes written on one thread and on each of Threads at each of Timings, all equal; returns the one thread's.
    private static byte[] SameBytes(string name, OrcWriteOptions options, params RecordBatch[] batches)
    {
        byte[] serial = Write(name, options with { MaxDegreeOfParallelism = 1 }, batches).Bytes;
        foreach (int threads in Threads)
            foreach (OrcChunkTiming timing in Timings)
            {
                using var stream = new MemoryStream();
                using (var writer = OrcWriter.Create(stream, batches[0].Schema, options with { MaxDegreeOfParallelism = threads, ChunkTiming = timing, LeaveOpen = true }))
                {
                    foreach (RecordBatch batch in batches) writer.Write(batch);
                    writer.Complete();
                    // (the work went side by side: segments of columns, chunks compressed apart)
                    Assert.True(writer.SegmentsSideBySide > 0, $"{threads} threads: no segment written side by side");
                    Assert.Equal(options.Compression != OrcCompression.None, writer.ChunksApart > 0);
                }
                byte[] parallel = stream.ToArray();
                Assert.True(serial.AsSpan().SequenceEqual(parallel),
                    $"{threads} threads ({timing}) wrote {parallel.Length} bytes, other than the {serial.Length} one thread wrote (first difference at {serial.AsSpan().CommonPrefixLength(parallel)})");
            }
        return serial;
    }

    // A batch cut into slices of uneven sizes (some below the rows a segment needs to go side by side).
    private static RecordBatch[] Sliced(RecordBatch batch, params int[] cuts)
    {
        List<RecordBatch> slices = [];
        int at = 0;
        foreach (int cut in (int[])[.. cuts, batch.Length])
        {
            slices.Add(batch.Slice(at, cut - at));
            at = cut;
        }
        return [.. slices];
    }

    // (the compression strategy as a flag: the enum is internal, a test's parameters public)
    public static TheoryData<OrcCompression, bool> Codecs() => new()
    {
        { OrcCompression.None, false },
        { OrcCompression.Zlib, false },
        { OrcCompression.Zlib, true },
        { OrcCompression.Snappy, false },
        { OrcCompression.Zstd, false },
        { OrcCompression.Lz4, false },
    };

    [Theory]
    [MemberData(nameof(Codecs))]
    public void Every_type_in_row_groups_with_bloom_filters_is_written_as_on_one_thread(OrcCompression codec, bool compression)
    {
        OrcCompressionStrategy strategy = compression ? OrcCompressionStrategy.Compression : OrcCompressionStrategy.Speed;
        // Small chunks and stripes (stripes ending within groups, positions inside chunks), every column's filters,
        // dictionary strings judged per stripe, batches of a row and of thousands.
        RecordBatch batch = Everything(25_000, 13);
        byte[] bytes = SameBytes($"parallel_everything_{codec}_{strategy}".ToLowerInvariant(), new OrcWriteOptions
        {
            Compression = codec, CompressionStrategy = strategy, CompressionBlockSize = 1024, RowIndexStride = 1000,
            StripeBytes = 96 * 1024, BloomFilterColumns = "*", BloomFilterFpp = 0.3,
        }, Sliced(batch, 7000, 7001, 7003, 19_999));
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        using OrcFile file = OrcFile.Open(bytes);
        Assert.True(file.Footer.Stripes.Length > 2, $"{file.Footer.Stripes.Length} stripes");
    }

    [Theory]
    [InlineData(OrcCompression.None)]
    [InlineData(OrcCompression.Zstd)]
    public void Files_without_a_row_index_are_written_as_on_one_thread(OrcCompression codec)
    {
        RecordBatch batch = Everything(30_000, 5);
        byte[] bytes = SameBytes($"parallel_noindex_{codec}".ToLowerInvariant(),
            new OrcWriteOptions { Compression = codec, CompressionBlockSize = 2048, RowIndexStride = 0, StripeBytes = 64 * 1024 }, Sliced(batch, 1, 12_345));
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
    }

    [Theory]
    [InlineData(OrcCompression.Zlib)]
    [InlineData(OrcCompression.Zstd)]
    public void Stripes_measured_a_few_rows_at_a_time_are_cut_where_one_thread_cuts_them(OrcCompression codec)
    {
        // Batches of 40 rows (after one of 2000, its columns side by side): the stripe's size checked after each, a few
        // KiB apart, while up to dozens of chunks wait to be compressed (their bytes counted as they would be stored at
        // most, then exactly near the size).
        RecordBatch batch = Everything(20_000, 17);
        byte[] bytes = SameBytes($"parallel_fine_cuts_{codec}".ToLowerInvariant(),
            new OrcWriteOptions { Compression = codec, CompressionBlockSize = 1024, StripeBytes = 48 * 1024 },
            Sliced(batch, [.. Enumerable.Range(0, 450).Select(static i => 2000 + i * 40)]));
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        using OrcFile file = OrcFile.Open(bytes);
        Assert.True(file.Footer.Stripes.Length > 10, $"{file.Footer.Stripes.Length} stripes");
    }

    [Fact]
    public void PRESENT_streams_begun_late_in_their_stripes_are_written_as_on_one_thread()
    {
        // Each column's first null late in a stripe of many groups (its PRESENT positions replayed for the groups
        // before), at a different row per column; a column without nulls; strings repeating (a dictionary) and not.
        const int rows = 300_000;
        long?[] Late(int first) => [.. Enumerable.Range(0, rows).Select(i => i == first || i > first && i % 97 == 0 ? null : (long?)(i % 1000))];
        string?[] text = [.. Enumerable.Range(0, rows).Select(static i => i == 250_123 ? null : $"k{i % 300}")];
        string?[] unique = [.. Enumerable.Range(0, rows).Select(static i => i == 170_001 ? null : $"value-{i * 7919L}")];
        RecordBatch batch = Batch(("a", Fixed(Int64Type.Default, Late(90_000)), true), ("b", Fixed(Int64Type.Default, Late(280_000)), true),
            ("c", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(static i => (long?)i)]), false),
            ("s", Strings(text), true), ("u", Strings(unique), true));
        byte[] bytes = SameBytes("parallel_late_nulls", new OrcWriteOptions { CompressionBlockSize = 1024, StripeBytes = 1 << 20 }, batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
    }

    [Theory]
    [InlineData(100, 20_000, "ts")]
    [InlineData(20_000, 100, "tstz")]
    [InlineData(5000, 5000, "ts")]
    public void A_value_refused_is_the_one_a_thread_meets_first(int lateTs, int lateTstz, string refused)
    {
        // A timestamp ORC readers read a second late, in two columns: the first refused in row order, then column order.
        const int rows = 30_000;
        long?[] Times(int late) => [.. Enumerable.Range(0, rows).Select(i => (long?)(i == late ? -500_000 : i * 1000L))];
        RecordBatch batch = Batch(("id", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(static i => (long?)i)]), false),
            ("ts", Fixed(new TimestampType(TimeUnit.Microsecond, (string?)null), Times(lateTs)), true),
            ("tstz", Fixed(new TimestampType(TimeUnit.Microsecond, "UTC"), Times(lateTstz)), true));
        foreach (int threads in (int[])[1, .. Threads])
        {
            var e = Assert.Throws<OrcValueException>(() => Write("refused", new OrcWriteOptions { MaxDegreeOfParallelism = threads }, batch));
            Assert.Contains($"'{refused}'", e.Message);
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void A_writer_given_up_with_chunks_being_compressed_lets_them_go(bool pooled, bool abort)
    {
        // (the timing as a flag: the enum is internal, a test's parameters public)
        OrcChunkTiming timing = pooled ? OrcChunkTiming.Pooled : OrcChunkTiming.AtDrain;
        // Chunks waiting or being compressed when the file is given up: dropped or waited for before their memory goes
        // (the test framework fails the run on native memory not let go).
        RecordBatch batch = Everything(25_000, 3);
        using var stream = new MemoryStream();
        var writer = OrcWriter.Create(stream, batch.Schema,
            new OrcWriteOptions { CompressionBlockSize = 1024, MaxDegreeOfParallelism = 4, ChunkTiming = timing, LeaveOpen = true });
        writer.Write(batch);
        if (abort) writer.Abort();
        else writer.Dispose();
        Assert.Throws<ObjectDisposedException>(() => writer.Write(batch));
    }

    [Fact]
    public void The_stripe_being_gathered_is_measured_as_on_one_thread()
    {
        // Measured (as a sink measures a file) with chunks not compressed yet: they are, and the size is one thread's.
        RecordBatch batch = Everything(25_000, 21);
        var options = new OrcWriteOptions { CompressionBlockSize = 1024, StripeBytes = 1L << 30 };
        using var serial = OrcWriter.Create(new MemoryStream(), batch.Schema, options);
        using var parallel = OrcWriter.Create(new MemoryStream(), batch.Schema, options with { MaxDegreeOfParallelism = 4, ChunkTiming = OrcChunkTiming.AtDrain });
        foreach (RecordBatch slice in Sliced(batch, 5000, 5001, 17_000))
        {
            serial.Write(slice);
            parallel.Write(slice);
            Assert.Equal(serial.PendingBytes, parallel.PendingBytes);
        }
        Assert.True(serial.PendingBytes > 100_000, $"{serial.PendingBytes} bytes");
    }

    [Fact]
    public void Chunks_waiting_to_be_compressed_are_few_and_counted_in_the_memory_held()
    {
        // Chunks never compressed by helpers: past a few per thread (8 for 2 threads) the stream cutting one
        // compresses the oldest; below that (256 for 64 threads) none is, and the stream counts them all held (each
        // its bytes and room for the chunk: about 2 KiB).
        byte[] noise = new byte[200 * 1024];
        new Random(5).NextBytes(noise);
        using var compressor = new OrcCompressor(OrcCompression.Zlib, 1024);
        var capped = new OrcChunkPipeline(2, OrcChunkTiming.AtDrain);
        using (var stream = new OrcOutStream(compressor.Twin(capped), OrcStreamKind.Data))
        {
            stream.Write(noise);
            Assert.Equal(199, capped.Submitted);
            Assert.InRange(capped.Waiting, 1, 8);
            stream.Finish();
            Assert.Equal(200 * (1024 + OrcCompressor.HeaderBytes), stream.Length); // (noise: every chunk stored as it is)
        }
        var wide = new OrcChunkPipeline(64, OrcChunkTiming.AtDrain);
        using (var stream = new OrcOutStream(compressor.Twin(wide), OrcStreamKind.Data))
        {
            stream.Write(noise);
            Assert.Equal(199, wide.Waiting);
            Assert.True(stream.HeldBytes > 199 * 2048, $"{stream.HeldBytes} bytes held");
            Assert.Equal(199 * (1024 + OrcCompressor.HeaderBytes) + 1024, stream.Length); // (a bound: waiting as stored at most)
        }
    }

    [Theory]
    [InlineData(false, 4)]
    [InlineData(true, 1)]
    public void A_sink_file_written_alone_has_its_columns_written_side_by_side(bool sideBySide, int threads)
    {
        // A file alone takes the sink's threads (measured as the sink measures it, near its target); files written side
        // by side (partitions) one each: the bytes the same.
        RecordBatch batch = Everything(20_000, 9);
        byte[] Written(bool sideBySide, int threads)
        {
            var format = new OrcFileFormat(new OrcWriteOptions { CompressionBlockSize = 1024, StripeBytes = 32 * 1024 });
            format.Prepare(batch.Schema, sideBySide, threads: 4, measured: true);
            Assert.Equal(threads, format.Prepared!.MaxDegreeOfParallelism);
            using var stream = new MemoryStream();
            DatasetFileWriter writer = format.Open(stream);
            for (int start = 0; start < batch.Length; start += 3000)
            {
                writer.Write(batch, start, Math.Min(3000, batch.Length - start));
                writer.Bytes(1); // (measured: exact)
            }
            writer.Complete();
            return stream.ToArray();
        }
        byte[] bytes = Written(sideBySide, threads);
        Assert.Equal(OrcWriterTests.Write("sink_serial", new OrcWriteOptions { CompressionBlockSize = 1024, StripeBytes = 32 * 1024 },
            Sliced(batch, 3000, 6000, 9000, 12_000, 15_000, 18_000)).Bytes, bytes);
    }

    [Fact]
    public void Threads_below_1_are_refused()
    {
        Assert.Throws<ArgumentOutOfRangeException>(static () => new OrcWriteOptions { MaxDegreeOfParallelism = 0 });
    }
}
