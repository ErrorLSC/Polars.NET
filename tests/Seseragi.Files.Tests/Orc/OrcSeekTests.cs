using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Orc;
using Xunit.Abstractions;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Row groups decoded from their positions (runs of the groups left, only their bytes read) give the rows that
/// decoding the stripe front to back and keeping those groups gives: over every file of the corpora (ORC Java, C++ and
/// pyarrow writers, every type and codec) and every type, codec, block size, stride and null pattern of this writer,
/// for single groups, the first and last, every other, all but one and random choices.
/// </summary>
public sealed class OrcSeekTests(ITestOutputHelper output)
{
    /// <summary>The choices of groups: by the stripe and its number of groups, those kept.</summary>
    private static IEnumerable<(string Name, Func<int, int, bool[]> Keep)> Choices()
    {
        for (int k = 0; k < 9; k++)
        {
            int g = k;
            yield return ($"group {g}", (_, n) => [.. Enumerable.Range(0, n).Select(i => i == g % n)]);
        }
        yield return ("last group", static (_, n) => [.. Enumerable.Range(0, n).Select(i => i == n - 1)]);
        yield return ("first and last", static (_, n) => [.. Enumerable.Range(0, n).Select(i => i == 0 || i == n - 1)]);
        yield return ("every other", static (_, n) => [.. Enumerable.Range(0, n).Select(i => i % 2 == 1)]);
        yield return ("all but the first", static (_, n) => [.. Enumerable.Range(0, n).Select(i => i != 0)]);
        yield return ("all but the last", static (_, n) => [.. Enumerable.Range(0, n).Select(i => i != n - 1)]);
        yield return ("all but the middle", static (_, n) => [.. Enumerable.Range(0, n).Select(i => i != n / 2)]);
        for (int seed = 1; seed <= 3; seed++)
        {
            int s = seed;
            yield return ($"random {s}", (stripe, n) =>
            {
                var random = new Random(s * 7919 + stripe);
                return [.. Enumerable.Range(0, n).Select(_ => random.Next(3) == 0)];
            });
        }
    }

    /// <summary>The rows a read delivers, rendered, and how many stripes it read from positions.</summary>
    private static (List<string> Rows, int Seeked, int NotSeekable, long Reused) Read(OrcFile file, Func<int, int, bool[]> keep, bool seek, OrcReadOptions? options = null, bool async = false)
    {
        using OrcReader reader = file.OpenReader((options ?? new OrcReadOptions()) with { RowIndexColumn = "_n", KeepGroups = keep, SeekRowGroups = seek });
        List<RecordBatch> batches = async ? [.. reader.ReadBatchesAsync().ToBlockingEnumerable()] : [.. reader.ReadBatches()];
        try
        {
            // Every writer here fills its chunks: bytes read falling short would be a planning error, not read again.
            Assert.Equal(0, reader.StripesReadAgain);
            return (ArrowRender.Rows(batches), reader.StripesSeeked, reader.StripesNotSeekable, reader.ChunksReused);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>Whether a file has a stripe of several row groups (else nothing is read from positions).</summary>
    private static bool Seekable(OrcFile file) =>
        file.RowIndexStride > 0 && Enumerable.Range(0, file.StripeCount).Any(s => file.StripeRows(s) > file.RowIndexStride);

    /// <summary>Compares the reads of every choice of groups of <paramref name="file"/>; the failures, and the stripes read from positions.</summary>
    private static (List<string> Failures, int Seeked, int NotSeekable, long Reused) Compare(string name, OrcFile file, OrcReadOptions? options = null)
    {
        List<string> failures = [];
        int seeked = 0, notSeekable = 0;
        long reused = 0;
        foreach (var (choice, keep) in Choices())
        {
            var (expected, _, _, _) = Read(file, keep, seek: false, options);
            var (actual, s, n, r) = Read(file, keep, seek: true, options, async: choice == "every other");
            seeked += s;
            notSeekable += n;
            reused += r;
            if (expected.Count != actual.Count) failures.Add($"{name}, {choice}: {actual.Count} rows, {expected.Count} front to back");
            else if (expected.Zip(actual).Select((p, i) => (p, i)).FirstOrDefault(x => x.p.First != x.p.Second) is { p.First: not null } diff)
                failures.Add($"{name}, {choice}: row {diff.i} is {diff.p.Second}, front to back {diff.p.First}");
        }
        return (failures, seeked, notSeekable, reused);
    }

    [Fact]
    public void Every_corpus_file_reads_its_row_groups_from_their_positions_as_front_to_back()
    {
        List<string> failures = [], refused = [];
        int files = 0, seeked = 0, notSeekable = 0;
        foreach (string path in OrcStripePruningTests.Files())
        {
            string name = Path.GetFileName(path);
            OrcFile file;
            try
            {
                file = OrcFile.Open(path);
                if (!Seekable(file))
                {
                    file.Dispose();
                    continue;
                }
                using OrcReader reader = file.OpenReader();
                foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            }
            catch (OrcFormatException)
            {
                refused.Add(name);
                continue;
            }
            using (file)
            {
                var (f, s, n, _) = Compare(name, file);
                failures.AddRange(f);
                seeked += s;
                notSeekable += n;
                files++;
            }
        }
        output.WriteLine($"{files} files, {seeked} stripes read from positions, {notSeekable} not (positions doubtful); refused: {string.Join(", ", refused)}");
        Assert.True(failures.Count == 0, string.Join('\n', failures.Take(30)));
        Assert.True(files >= 5 && seeked > 50, $"{files} files, {seeked} stripes read from positions");
    }

    /// <summary>Every type this writer writes, with nulls sparse, in runs, late, everywhere and nowhere; lists, maps, structs; direct and dictionary strings.</summary>
    internal static RecordBatch EveryType(int rows)
    {
        var random = new Random(17);
        bool Sparse(int i) => i % 7 != 3;
        bool Runs(int i) => i / 900 % 3 != 1;
        long[] wide = [.. Enumerable.Range(0, rows).Select(i => i % 11 == 0 ? random.NextInt64() : random.Next(-1000, 1000) * (long)(i % 5 + 1))];
        int[] offsets = new int[rows + 1];
        for (int i = 0; i < rows; i++) offsets[i + 1] = offsets[i] + (i % 4 == 0 ? 0 : i % 6);
        int items = offsets[rows];
        int[] mapOffsets = new int[rows + 1];
        for (int i = 0; i < rows; i++) mapOffsets[i + 1] = mapOffsets[i] + i % 3;
        int entries = mapOffsets[rows];
        var mapType = new MapType(new Field("key", StringType.Default, false), new Field("value", Int64Type.Default, true));
        var pairType = new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);
        var bin = new BinaryArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            if (!Sparse(i)) bin.AppendNull();
            else bin.Append([.. Enumerable.Range(0, i % 9).Select(k => (byte)(i + k))]);
        }
        return Batch(
            ("b", Bools(rows, Sparse), true),
            ("y", Fixed(Int8Type.Default, [.. Enumerable.Range(0, rows).Select(i => Runs(i) ? (sbyte?)(i % 4 == 0 ? 5 : i % 200 - 100) : null)]), true),
            ("h", Fixed(Int16Type.Default, [.. Enumerable.Range(0, rows).Select(i => (short?)(i * 37 % 30000))]), false),
            ("i", Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(i => Sparse(i) ? (int?)(i / 3) : null)]), true),
            ("l", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(i => (long?)wide[i])]), false),
            ("late", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(i => i == rows - 5 ? null : (long?)i)]), true),
            ("none", Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(static _ => (int?)null)]), true),
            ("dt", Fixed(Date32Type.Default, [.. Enumerable.Range(0, rows).Select(i => Runs(i) ? (int?)(18000 + i % 400) : null)]), true),
            ("f", Fixed(FloatType.Default, [.. Enumerable.Range(0, rows).Select(i => Sparse(i) ? (float?)(i * 0.25f) : null)]), true),
            ("d", Fixed(DoubleType.Default, [.. Enumerable.Range(0, rows).Select(i => (double?)(i % 13 == 0 ? double.NaN : i * 1.5))]), false),
            ("s", Strings([.. Enumerable.Range(0, rows).Select(i => Runs(i) ? "s" + (i * 7919L) : null)]), true),
            ("sd", Strings([.. Enumerable.Range(0, rows).Select(i => Sparse(i) ? "word-number-" + i % 37 : null)]), true),
            ("bin", bin.Build(), true),
            ("ts", Fixed(new TimestampType(TimeUnit.Nanosecond, (string?)null), [.. Enumerable.Range(0, rows).Select(i => Sparse(i) ? (long?)(1_600_000_000_000_000_000L + i * 1_000_123L) : null)]), true),
            ("tz", Fixed(new TimestampType(TimeUnit.Microsecond, "UTC"), [.. Enumerable.Range(0, rows).Select(i => (long?)(-86_400_000_000L + i * 1_000_001L))]), false),
            ("dec", Fixed(new Decimal128Type(20, 3), [.. Enumerable.Range(0, rows).Select(i => Runs(i) ? (Int128?)((Int128)(wide[i] % 10_000_000_000_000_000L) * (i % 3 == 0 ? 1000 : 1)) : null)]), true),
            ("lst", List(new ListType(new Field("item", Int32Type.Default, true)), offsets,
                Fixed(Int32Type.Default, [.. Enumerable.Range(0, items).Select(k => k % 5 == 0 ? null : (int?)k)]),
                [.. Enumerable.Range(0, rows).Select(i => i % 10 != 9)]), true),
            ("m", List(mapType, mapOffsets,
                Struct(mapType.KeyValueType, [Strings([.. Enumerable.Range(0, entries).Select(k => "k" + k % 4)]),
                    Fixed(Int64Type.Default, [.. Enumerable.Range(0, entries).Select(k => k % 3 == 0 ? null : (long?)k)])], [.. Enumerable.Repeat(true, entries)]),
                [.. Enumerable.Range(0, rows).Select(i => Runs(i))]), true),
            ("st", Struct(pairType, [Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(i => i % 3 == 0 ? null : (int?)i)]),
                Strings([.. Enumerable.Range(0, rows).Select(i => "p" + i % 50)])], [.. Enumerable.Range(0, rows).Select(i => i % 8 != 0)]), true));
    }

    private static IArrowArray Bools(int rows, Func<int, bool> valid)
    {
        var builder = new BooleanArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            if (!valid(i)) builder.AppendNull();
            else builder.Append(i % 3 == 0 || i % 17 == 1);
        }
        return builder.Build();
    }

    private static IArrowArray Bools(int rows, Func<int, bool> value, bool[] valid)
    {
        var builder = new BooleanArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            if (!valid[i]) builder.AppendNull();
            else builder.Append(value(i));
        }
        return builder.Build();
    }

    public static TheoryData<OrcCompression, int, int> Layouts()
    {
        TheoryData<OrcCompression, int, int> data = [];
        foreach (OrcCompression codec in OrcWriterTests.Codecs)
        {
            data.Add(codec, 256 * 1024, 1000);
            data.Add(codec, 1024, 333);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Layouts))]
    public void Every_type_reads_its_row_groups_from_their_positions_as_front_to_back(OrcCompression codec, int block, int stride)
    {
        using RecordBatch data = EveryType(7300);
        var options = new OrcWriteOptions { Compression = codec, CompressionBlockSize = block, RowIndexStride = stride, StripeBytes = 96 * 1024 };
        byte[] bytes = OrcWriterTests.Write($"seek_{codec}_{block}_{stride}", options, data).Bytes;
        using OrcFile file = OrcFile.Open(bytes);
        var (failures, seeked, notSeekable, reused) = Compare($"{codec} {block} {stride}", file);
        // As views too: a dictionary's entries made once a stripe, for all its runs.
        var views = new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["s"] = StringViewType.Default, ["sd"] = StringViewType.Default, ["bin"] = BinaryViewType.Default } };
        var (viewFailures, _, _, _) = Compare($"{codec} {block} {stride} (views)", file, views);
        failures.AddRange(viewFailures);
        Assert.True(failures.Count == 0, string.Join('\n', failures.Take(30)));
        Assert.Equal(0, notSeekable);
        Assert.True(seeked >= file.StripeCount, $"{seeked} stripes read from positions of {file.StripeCount}");
        // Runs of groups starting in a chunk decompressed for the run before take it from there (compressed streams).
        if (codec != OrcCompression.None) Assert.True(reused > 0, "no run started in a chunk decompressed before");
    }

    /// <summary>
    /// ORC Java writers before 1.x leave the first entry of a row index without positions (ORC Java's reader takes zeros
    /// for it): such a file is read from its positions, as its other entries are sound.
    /// </summary>
    [Fact]
    public void A_first_entry_without_positions_starts_its_group_at_the_streams_starts()
    {
        string path = Path.Combine(AppContext.BaseDirectory, "TestData", "orc", "apache", "TestStringDictionary.testRowIndex.orc");
        var entries = OrcWriterRowIndexTests.RowIndex(File.ReadAllBytes(path), 0, 1);
        Assert.Equal(8, entries.Count);
        Assert.Empty(entries[0].Positions);
        Assert.All(entries.Skip(1), static e => Assert.Equal(5, e.Positions.Length)); // ZLIB: DATA bytes (2), LENGTH runs (3)
        using OrcFile file = OrcFile.Open(path);
        var (failures, seeked, notSeekable, _) = Compare("testRowIndex", file);
        Assert.True(failures.Count == 0, string.Join('\n', failures));
        Assert.Equal(0, notSeekable);
        Assert.True(seeked > 10, $"{seeked} stripes read from positions");
    }

    /// <summary>
    /// A stripe whose positions are doubtful (here the last group's start in a stream set back before the group's
    /// before it, or past the stream's end) is decoded front to back: the same rows, none lost, nothing refused. (An
    /// uncompressed file: a compressed row index cannot be patched in place.)
    /// </summary>
    [Theory]
    [InlineData("back")]
    [InlineData("past end")]
    public async Task A_stripe_whose_positions_are_doubtful_is_decoded_front_to_back(string doubt)
    {
        long?[] values = [.. Enumerable.Range(0, 5000).Select(static i => (long?)(i * 7919L % 100_003))];
        using RecordBatch data = Batch(("i", Fixed(Int64Type.Default, values), false));
        byte[] bytes = OrcWriterTests.Write("seek_doubtful", new OrcWriteOptions { Compression = OrcCompression.None, RowIndexStride = 1000 }, data).Bytes;
        long[] group4 = OrcWriterRowIndexTests.RowIndex(bytes, 0, 1)[4].Positions;
        Assert.Equal(2, group4.Length); // DATA: the run's byte, the values into it
        // Group 4's entry positions (field 1, packed) with its DATA start rewritten, in as many bytes: as 0, or as the
        // most they hold (past the stream's end).
        const int which = 0;
        Assert.True(group4[which] > 0);
        byte[][] varints = [.. group4.Select(static v => Varint((ulong)v))];
        byte[] packed = [0x0A, (byte)varints.Sum(static v => v.Length), .. varints.SelectMany(static v => v)];
        int at = bytes.AsSpan().IndexOf(packed);
        Assert.True(at > 0 && bytes.AsSpan(at + 1).IndexOf(packed) < 0, "group 4's positions found once");
        int from = at + 2 + varints.Take(which).Sum(static v => v.Length), n = varints[which].Length;
        bool pastEnd = doubt == "past end";
        for (int k = 0; k < n; k++) bytes[from + k] = (byte)(k < n - 1 ? (pastEnd ? 0xFF : 0x80) : pastEnd ? 0x7F : 0);
        long patched = OrcWriterRowIndexTests.RowIndex(bytes, 0, 1)[4].Positions[which];
        using (OrcFile check = OrcFile.Open(bytes))
        using (OrcStripe stripe = await check.ReadStripeAsync(0, static _ => true, false, default))
        {
            long length = stripe.Length(1, OrcStreamKind.Data);
            Assert.True(pastEnd ? patched > length : patched < group4[which], $"group 4's position {which} is {patched} ({length} bytes)");
        }

        using OrcFile file = OrcFile.Open(bytes);
        static bool[] Keep(int stripe, int n) => [.. Enumerable.Range(0, n).Select(static g => g is 1 or 4)];
        var (rows, seeked, notSeekable, _) = Read(file, Keep, seek: true);
        Assert.Equal((0, 1), (seeked, notSeekable));
        Assert.Equal(Read(file, Keep, seek: false).Rows, rows);
        Assert.Equal([.. Enumerable.Range(1000, 1000).Concat(Enumerable.Range(4000, 1000)).Select(i => $"{i} | {values[i]}")], rows);

        static byte[] Varint(ulong value)
        {
            List<byte> bytes = [];
            for (; value >= 0x80; value >>= 7) bytes.Add((byte)(value | 0x80));
            bytes.Add((byte)value);
            return [.. bytes];
        }
    }

    /// <summary>
    /// Runs of groups whose streams take many small chunks, not reaching the stripe's end: their byte runs and booleans
    /// (incompressible, nullable) are decompressed through the next group's start and the chunks after it a run of
    /// values starting in that chunk may go on into.
    /// </summary>
    [Theory]
    [InlineData(OrcCompression.Zstd)]
    [InlineData(OrcCompression.Zlib)]
    public void A_run_of_many_chunks_reads_through_the_next_groups_start(OrcCompression codec)
    {
        const int rows = 50_000;
        var random = new Random(5);
        sbyte?[] bytes = [.. Enumerable.Range(0, rows).Select(i => i % 23 == 5 ? null : (sbyte?)random.Next(-128, 128))];
        bool[] valid = [.. Enumerable.Range(0, rows).Select(_ => random.Next(9) != 0)];
        bool[] truth = [.. Enumerable.Range(0, rows).Select(_ => random.Next(2) == 0)];
        using RecordBatch data = Batch(("y", Fixed(Int8Type.Default, bytes), true), ("b", Bools(rows, i => truth[i], valid), true));
        byte[] file = OrcWriterTests.Write($"seek_chunks_{codec}", new OrcWriteOptions { Compression = codec, CompressionBlockSize = 1024, RowIndexStride = 1000 }, data).Bytes;
        using OrcFile orc = OrcFile.Open(file);
        Assert.Equal(1, orc.StripeCount);
        foreach (Func<int, int, bool[]> keep in (Func<int, int, bool[]>[])[
            static (_, n) => [.. Enumerable.Range(0, n).Select(static g => g != 15)],
            static (_, n) => [.. Enumerable.Range(0, n).Select(static g => g is >= 2 and <= 6 or >= 12 and <= 18)],
            // Many runs ending: a run of values at a group's start running on into the next chunk, now and then.
            static (_, n) => [.. Enumerable.Range(0, n).Select(static g => g % 2 == 1)]])
        {
            var (expected, _, _, _) = Read(orc, keep, seek: false);
            var (actual, seeked, _, _) = Read(orc, keep, seek: true);
            Assert.Equal(1, seeked);
            Assert.Equal(expected, actual);
        }
    }

    /// <summary>A dictionary whose lengths take more than a run of values read past a group: read whole, as its bytes are.</summary>
    [Fact]
    public async Task A_large_dictionary_is_read_whole()
    {
        const int rows = 20_000;
        var random = new Random(11);
        string[] entries = [.. Enumerable.Range(0, 3000).Select(e => "d" + e + new string('x', random.Next(1, 4000)))];
        using RecordBatch data = Batch(("s", Strings([.. Enumerable.Range(0, rows).Select(i => entries[i / 2 % entries.Length])]), false));
        byte[] file = OrcWriterTests.Write("seek_dictionary", new OrcWriteOptions { Compression = OrcCompression.None, RowIndexStride = 1000 }, data).Bytes;
        using OrcFile orc = OrcFile.Open(file);
        using (OrcStripe stripe = await orc.ReadStripeAsync(0, static _ => true, false, default))
        {
            Assert.Equal(OrcEncodingKind.DictionaryV2, stripe.Encoding(1));
            Assert.True(stripe.Length(1, OrcStreamKind.Length) > OrcSeekIndex.RunBytes, $"{stripe.Length(1, OrcStreamKind.Length)} bytes of lengths");
        }
        static bool[] Keep(int stripe, int n) => [.. Enumerable.Range(0, n).Select(static g => g is 5 or 15)];
        var (expected, _, _, _) = Read(orc, Keep, seek: false);
        var (actual, seeked, _, _) = Read(orc, Keep, seek: true);
        Assert.Equal(1, seeked);
        Assert.Equal(expected, actual);
    }

    /// <summary>
    /// Where the bytes read for a run of groups end, by the next group's position and the chunks the later groups
    /// start in: at the next group's start (bytes as they lie), a run of values past it (runs), not compressed; else
    /// the chunks holding those bytes whole, to the k-th distinct chunk start after the next group's, or k chunks of a
    /// block and its header when fewer are known; never past the stream's end.
    /// </summary>
    [Fact]
    public void The_bytes_read_for_a_run_end_where_its_values_may()
    {
        const int run = OrcSeekIndex.RunBytes;
        static long End(OrcSeekMode mode, bool compressed, int block, long length, long chunk, int offset, params long[] later) =>
            OrcSeekIndex.End(mode, compressed, fullChunks: true, block, length, new OrcSeekPosition(chunk, offset, 0, 0), later, 2);
        static long Short(OrcSeekMode mode, bool compressed, int block, long length, long chunk, int offset, params long[] later) =>
            OrcSeekIndex.End(mode, compressed, fullChunks: false, block, length, new OrcSeekPosition(chunk, offset, 0, 0), later, 2);
        // Not compressed: the next group's byte, or a run of values past it; the stream's end at most.
        Assert.Equal(500, End(OrcSeekMode.Bytes, false, 1000, 100_000, 500, 0, 9000, 0));
        Assert.Equal(500 + run, End(OrcSeekMode.Runs, false, 1000, 100_000, 500, 0, 9000, 0));
        Assert.Equal(500 + run, End(OrcSeekMode.Bits, false, 1000, 100_000, 500, 0));
        Assert.Equal(3000, End(OrcSeekMode.Runs, false, 1000, 3000, 500, 0));
        // Bytes as they lie, compressed: none past a chunk's start; else that chunk, to the next distinct start.
        Assert.Equal(700, End(OrcSeekMode.Bytes, true, 1000, 100_000, 700, 0, 700, 5, 900, 0));
        Assert.Equal(900, End(OrcSeekMode.Bytes, true, 1000, 100_000, 700, 1, 700, 5, 700, 9, 900, 0, 1200, 0));
        Assert.Equal(700 + 1003, End(OrcSeekMode.Bytes, true, 1000, 100_000, 700, 1, 700, 5));
        Assert.Equal(1000, End(OrcSeekMode.Bytes, true, 1000, 1000, 700, 1));
        // Runs, compressed: k chunks from the next group's (k = ceil((offset + RunBytes) / block)), the k-th distinct
        // start after it (a group's other values, the offsets here, are not starts).
        long[] starts = [100, 99999, 100, 7, 180, 99999, 260, 3, 330, 0, 420, 1, 420, 2, 500, 0, 610, 0];
        int k0 = (run + 999) / 1000, k900 = (900 + run + 999) / 1000;
        Assert.Equal(5, k0);
        Assert.Equal(6, k900);
        Assert.Equal(420, End(OrcSeekMode.Runs, true, 1000, 100_000, 50, 0, starts));
        Assert.Equal(500, End(OrcSeekMode.Runs, true, 1000, 100_000, 50, 900, starts));
        Assert.Equal(500, End(OrcSeekMode.Bits, true, 1000, 100_000, 50, 900, starts));
        Assert.Equal(50 + 6 * 1003, End(OrcSeekMode.Runs, true, 1000, 100_000, 50, 900, [.. starts.Take(10)]));
        Assert.Equal(400, End(OrcSeekMode.Runs, true, 1000, 400, 50, 0, starts));
        // Large blocks: one chunk, the next start (the stream's end when none follows).
        Assert.Equal(180, End(OrcSeekMode.Runs, true, 262_144, 10_000_000, 100, 262_144 - run, 100, 9, 180, 0));
        Assert.Equal(100 + 262_147, End(OrcSeekMode.Runs, true, 262_144, 400_000, 100, 4000));
        Assert.Equal(200_000, End(OrcSeekMode.Runs, true, 262_144, 200_000, 100, 4000));
        // A writer that may leave chunks short: ORC Java's planning when compressed, whatever the later starts.
        Assert.Equal(50 + OrcSeekIndex.SlackChunks(1000) * 1003, Short(OrcSeekMode.Runs, true, 1000, 100_000, 50, 0, starts));
        Assert.Equal(50 + OrcSeekIndex.SlackChunks(1000) * 1003, Short(OrcSeekMode.Bytes, true, 1000, 100_000, 50, 0, starts));
        Assert.Equal(100 + 2 * 262_147, Short(OrcSeekMode.Bits, true, 262_144, 10_000_000, 100, 9, 100, 9, 180, 0));
        Assert.Equal(4000, Short(OrcSeekMode.Runs, true, 1000, 4000, 50, 0));
        Assert.Equal(500, Short(OrcSeekMode.Bytes, false, 1000, 100_000, 500, 0));
        Assert.Equal(500 + run, Short(OrcSeekMode.Runs, false, 1000, 100_000, 500, 0));
    }

    /// <summary>
    /// The writers taken to fill every chunk of a stream but its last: this library's, ORC Java's and ORC C++'s that
    /// tell their version; not older ORC Java or C++ writers, nor Presto's, Trino's or others.
    /// </summary>
    [Theory]
    [InlineData(404u, null, true)]
    [InlineData(null, "2.2.1", true)]
    [InlineData(0u, "1.9.0", true)]
    [InlineData(0u, null, false)]
    [InlineData(null, null, false)]
    [InlineData(1u, "2.2.2", true)]
    [InlineData(1u, null, false)]
    [InlineData(2u, "0.287", false)]
    [InlineData(4u, "475", false)]
    [InlineData(5u, "24.08", false)]
    public void Writers_that_fill_their_chunks(uint? writer, string? version, bool fills) =>
        Assert.Equal(fills, OrcSeekIndex.FillsChunks(writer, version));

    /// <summary>
    /// A writer taken to fill its chunks that cuts them short of a block before a stream's end (this library's, made to
    /// write chunks of 100 bytes of 256 KiB blocks, as Trino's leaves them short): a run of values starting in a chunk
    /// taken to hold it goes on into the next, the bytes read for runs of groups fall short of their values, and those
    /// stripes are read again whole and decoded front to back, delivering the same rows; a dataset alike. The same file
    /// by a writer not taken to fill its chunks (Trino's) is read as ORC Java plans it, every chunk read decompressed
    /// for a run (a run of bytes spans three), and none falls short.
    /// </summary>
    [Theory]
    [InlineData(OrcCompression.Zstd)]
    [InlineData(OrcCompression.Zlib)]
    public void Stripes_whose_bytes_read_fall_short_are_read_again_whole(OrcCompression codec)
    {
        using RecordBatch data = EveryType(10_000);
        byte[] bytes = OrcWriterTests.Write($"seek_short_chunks_{codec}", new OrcWriteOptions { Compression = codec, ChunkBytes = 100, RowIndexStride = 1000 },
            data).Bytes;
        using OrcFile file = OrcFile.Open(bytes);
        int again = 0;
        Func<int, int, bool[]>? fallsShort = null;
        foreach (var (choice, keep) in Choices())
        {
            var (expected, _, _, _) = Read(file, keep, seek: false);
            using OrcReader reader = file.OpenReader(new OrcReadOptions { RowIndexColumn = "_n", KeepGroups = keep });
            List<RecordBatch> batches = [.. reader.ReadBatches()];
            try
            {
                Assert.True(expected.SequenceEqual(ArrowRender.Rows(batches)), choice);
            }
            finally
            {
                foreach (RecordBatch batch in batches) batch.Dispose();
            }
            again += reader.StripesReadAgain;
            if (reader.StripesReadAgain > 0) fallsShort ??= keep;
        }
        output.WriteLine($"{again} stripes read again");
        Assert.True(again > 0, "no stripe read again: the short chunks were never reached");

        using (OrcFile trino = OrcFile.Open(OrcRowGroupTests.WithWriter(bytes, 4, "475")))
        {
            int trinoSeeked = 0;
            foreach (var (choice, keep) in Choices())
            {
                var (expected, _, _, _) = Read(trino, keep, seek: false);
                var (actual, seeked, _, _) = Read(trino, keep, seek: true); // (none read again: Read checks it)
                Assert.True(expected.SequenceEqual(actual), choice);
                trinoSeeked += seeked;
            }
            Assert.True(trinoSeeked > 10, $"{trinoSeeked} stripes read from positions");
        }

        string folder = Path.Combine(Path.GetTempPath(), $"orc-short-chunks-{Guid.NewGuid():N}");
        Directory.CreateDirectory(folder);
        try
        {
            string path = Path.Combine(folder, "short.orc");
            System.IO.File.WriteAllBytes(path, bytes);
            using OrcDataset dataset = OrcDataset.Open([path]);
            List<string> Rows(bool seek, out int readAgain)
            {
                using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { KeepGroups = fallsShort, SeekRowGroups = seek });
                List<RecordBatch> batches = [.. reader.ReadBatches()];
                try
                {
                    readAgain = reader.StripesReadAgain;
                    return ArrowRender.Rows(batches);
                }
                finally
                {
                    foreach (RecordBatch batch in batches) batch.Dispose();
                }
            }
            List<string> front = Rows(seek: false, out _), seeked = Rows(seek: true, out int datasetAgain);
            Assert.Equal(front, seeked);
            Assert.Equal(1, datasetAgain);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public void Only_the_bytes_of_the_groups_left_are_read()
    {
        // Chunks of 16 KiB: the bytes read past a group's end (a run of values, in whole chunks) stay few.
        using RecordBatch data = EveryType(73_000);
        byte[] bytes = OrcWriterTests.Write("seek_bytes", new OrcWriteOptions { Compression = OrcCompression.Zstd, CompressionBlockSize = 16 * 1024, RowIndexStride = 1000 },
            data).Bytes;
        long Bytes(Func<int, int, bool[]> keep, bool seek)
        {
            var source = new OrcRowGroupTests.Counting(bytes);
            using OrcFile file = OrcFile.Open(source);
            long tail = source.Read;
            using OrcReader reader = file.OpenReader(new OrcReadOptions { KeepGroups = keep, SeekRowGroups = seek, FetchGap = 0 });
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
            return source.Read - tail;
        }
        long whole = Bytes(static (_, n) => [.. Enumerable.Repeat(true, n)], seek: true);
        long one = Bytes(static (_, n) => [.. Enumerable.Range(0, n).Select(static i => i == 3)], seek: true);
        long oneFrontToBack = Bytes(static (_, n) => [.. Enumerable.Range(0, n).Select(static i => i == 3)], seek: false);
        output.WriteLine($"all groups {whole} bytes, one group {one} (front to back {oneFrontToBack})");
        Assert.True(one * 3 < whole, $"{one} bytes for one group of 73, {whole} for all");
        Assert.True(oneFrontToBack >= whole, $"{oneFrontToBack} front to back, {whole} for all");
    }

    [Fact]
    public void Pieces_more_than_128_KiB_apart_are_read_apart()
    {
        // Groups of 1000 strings of 100 bytes (100 KB each), every 4th kept: the 300 KB between them is not bridged by
        // default (128 KiB), is at 1 MiB; a local source and a remote one alike.
        var random = new Random(5);
        string[] values = [.. Enumerable.Range(0, 20_000).Select(_ => string.Concat(Enumerable.Range(0, 100).Select(_ => (char)('a' + random.Next(26)))))];
        using RecordBatch data = Batch(("s", Strings(values), false));
        byte[] bytes = OrcWriterTests.Write("seek_gap", new OrcWriteOptions { Compression = OrcCompression.None, RowIndexStride = 1000 }, data).Bytes;
        long Requests(IRandomAccess source, Func<long> calls, long? gap)
        {
            using OrcFile file = OrcFile.Open(source);
            long open = calls();
            var options = new OrcReadOptions { KeepGroups = static (_, n) => [.. Enumerable.Range(0, n).Select(static g => g % 4 == 0)] };
            using OrcReader reader = file.OpenReader(gap is { } given ? options with { FetchGap = given } : options);
            long rows = 0;
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                rows += batch.Length;
                batch.Dispose();
            }
            Assert.Equal(5000, rows);
            return calls() - open;
        }
        long Remote(long? gap)
        {
            var source = new OrcRowGroupTests.Counting(bytes);
            return Requests(source, () => source.Calls, gap);
        }
        long Local(long? gap)
        {
            var source = new CoalescedReadsTests.LocalCounting(bytes);
            return Requests(source, () => source.Calls, gap);
        }
        long remote = Remote(null), wide = Remote(1 << 20);
        output.WriteLine($"requests: {remote} by default, {wide} at 1 MiB");
        Assert.True(remote > wide, $"{remote} requests by default, {wide} at 1 MiB");
        Assert.Equal(Remote(128 << 10), remote);
        Assert.Equal(remote, Local(null));
    }
}
