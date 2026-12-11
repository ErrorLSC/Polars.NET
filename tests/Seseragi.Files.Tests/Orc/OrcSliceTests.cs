using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Orc;
using Xunit.Abstractions;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Stripes of many rows a dataset reads on several threads decode in slices of whole row groups side by side, each
/// slice from its first group's positions, a batch each: the same rows as decoding them whole, for every type, codec,
/// block size and stride, read plain or as views, with rows selected, filtered, left out by key, converted and cut; the
/// stripe's dictionary laid out once and its bytes one buffer the slices' batches share; slices whose bytes fall short
/// read again whole, stripes whose positions are doubtful decoded whole.
/// </summary>
public sealed class OrcSliceTests(ITestOutputHelper output)
{
    private sealed record Read(List<string> Rows, int Batches, int Largest, (int Stripes, long Slices) Sliced, int NotSliced, int Again);

    private static Read ReadAll(OrcDataset dataset, OrcReadOptions options, bool async = false)
    {
        using OrcDatasetReader reader = dataset.OpenReader(options);
        List<RecordBatch> batches = async ? [.. reader.ReadBatchesAsync().ToBlockingEnumerable()] : [.. reader.ReadBatches()];
        try
        {
            return new(ArrowRender.Rows(batches), batches.Count, batches.Count == 0 ? 0 : batches.Max(static b => b.Length), reader.Sliced,
                reader.StripesNotSliced, reader.StripesReadAgain);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>The read in slices of <paramref name="sliceRows"/>, its rows checked against the stripes read whole.</summary>
    private static Read Same(OrcDataset dataset, OrcReadOptions options, long sliceRows, bool async = false)
    {
        Read whole = ReadAll(dataset, options with { SliceRows = 0 });
        Read sliced = ReadAll(dataset, options with { SliceRows = sliceRows }, async);
        Assert.Equal((0, 0L), whole.Sliced);
        Assert.Equal(whole.Rows.Count, sliced.Rows.Count);
        Assert.Equal(whole.Rows, sliced.Rows);
        return sliced;
    }

    /// <summary>A dataset of <paramref name="files"/> in memory (a local store).</summary>
    private static OrcDataset Open(OrcDatasetOptions? options, params (OrcDatasetFile File, byte[] Bytes)[] files)
    {
        var store = new MemoryFileStore();
        foreach (var (file, bytes) in files) store.Add(file.Path, bytes);
        return OrcDataset.Open([.. files.Select(static f => f.File)], (options ?? new OrcDatasetOptions()) with { Store = store });
    }

    private static OrcDataset Open(byte[] bytes, OrcDatasetOptions? options = null) => Open(options, (new OrcDatasetFile("d/a.orc"), bytes));

    /// <summary>The schema of a file with its strings and binaries as views (as Iceberg reads them).</summary>
    private static Schema Views(byte[] bytes)
    {
        using OrcFile file = OrcFile.Open(bytes);
        return new([.. file.Schema.FieldsList.Select(static f => new Field(f.Name, f.DataType switch
        {
            StringType => StringViewType.Default,
            BinaryType => BinaryViewType.Default,
            var t => t,
        }, true))], null);
    }

    [Theory]
    [MemberData(nameof(OrcSeekTests.Layouts), MemberType = typeof(OrcSeekTests))]
    public void Every_type_decodes_in_slices_as_whole(OrcCompression codec, int block, int stride)
    {
        using RecordBatch data = OrcSeekTests.EveryType(7300);
        byte[] bytes = OrcWriterTests.Write($"slices_{codec}_{block}_{stride}", new OrcWriteOptions { Compression = codec, CompressionBlockSize = block, RowIndexStride = stride },
            data).Bytes;
        int groups = (7300 + stride - 1) / stride, per = 3, slices = (groups + per - 1) / per;
        var options = new OrcReadOptions { RowIndexColumn = "_row", MaxDegreeOfParallelism = 4 };
        foreach (OrcDatasetOptions? given in (OrcDatasetOptions?[])[null, new OrcDatasetOptions { Schema = Views(bytes), FileRowIndexColumn = "_pos" }])
        {
            using OrcDataset dataset = Open(bytes, given);
            Read sliced = Same(dataset, options, per * stride);
            Assert.Equal((1, (long)slices), sliced.Sliced);
            Assert.Equal(slices, sliced.Batches);
            Assert.True(sliced.Largest <= per * stride, $"a batch of {sliced.Largest} rows");
            Assert.Equal((0, 0), (sliced.NotSliced, sliced.Again));
        }
        // On one thread, or with slices of a stripe's rows or more, a stripe decodes whole.
        using OrcDataset plain = Open(bytes);
        Assert.Equal((0, 0L), ReadAll(plain, options with { MaxDegreeOfParallelism = 1, SliceRows = per * stride }).Sliced);
        Assert.Equal((0, 0L), ReadAll(plain, options with { SliceRows = (groups + 1) / 2 * stride + stride }).Sliced);
        Assert.Equal((1, 2L), ReadAll(plain, options with { SliceRows = (groups + 1) / 2 * stride }).Sliced);
    }

    /// <summary>Ids in order, a number from 0 to 999 at random, a word of a dictionary, a double: 60 groups of 1000 rows, zstd.</summary>
    private static byte[] Table(int rows = 60_000, int stride = 1000, long stripeBytes = 64L << 20)
    {
        var random = new Random(3);
        using RecordBatch data = Batch(
            ("id", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(static i => (long?)i)]), false),
            ("k", Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(_ => (int?)random.Next(1000))]), false),
            ("s", Strings([.. Enumerable.Range(0, rows).Select(i => i % 11 == 4 ? null : "word-of-the-dictionary-" + random.Next(500))]), true),
            ("x", Fixed(DoubleType.Default, [.. Enumerable.Range(0, rows).Select(i => (double?)(i * 0.5))]), false));
        return OrcWriterTests.Write($"slices_table_{rows}_{stride}_{stripeBytes}", new OrcWriteOptions { Compression = OrcCompression.Zstd, RowIndexStride = stride, StripeBytes = stripeBytes }, data).Bytes;
    }

    private static ScalarExpr AtLeast(string column, long value) =>
        ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(LiteralValue.NewInt64(value)));

    private static ScalarExpr Below(string column, long value) =>
        ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn(column), ScalarExpr.NewLiteral(LiteralValue.NewInt64(value)));

    /// <summary>Leaves out the rows whose id is one of a few.</summary>
    private sealed class Ids(params long[] excluded) : RowExclusion([["id"]])
    {
        public override void Exclude(IReadOnlyList<IArrowArray> keys, int length, Span<ulong> keep)
        {
            var ids = (Int64Array)keys[0];
            for (int row = 0; row < length; row++)
            {
                if (ids.GetValue(row) is long id && excluded.Contains(id)) keep[row >> 6] &= ~(1UL << (row & 63));
            }
        }
    }

    [Fact]
    public void Each_slice_delivers_the_rows_selected_filtered_and_kept()
    {
        byte[] bytes = Table();
        var options = new OrcReadOptions { RowIndexColumn = "_row", MaxDegreeOfParallelism = 4 };
        const int slice = 5000; // 5 groups: 12 slices
        using OrcDataset dataset = Open(bytes, new OrcDatasetOptions { FileRowIndexColumn = "_pos" });

        // Rows filtered that rule no group out: every slice filtered as decoded (asynchronously too).
        ScalarExpr k = AtLeast("k", 700);
        Assert.Equal((1, 12L), Same(dataset, options with { Filter = k, FilterRows = true }, slice).Sliced);
        Assert.Equal((1, 12L), Same(dataset, options with { Filter = k, FilterRows = true }, slice, async: true).Sliced);
        // Groups ruled out: decoded as runs of the groups left, the runs in slices (12 to 39: 6 slices); not seeking them,
        // in slices of the groups from the first left to the last, each slice keeping its rows of the groups left; too
        // few of them for two slices (0 to 5), whole.
        ScalarExpr ids = ScalarExpr.NewBinary(BinaryOp.And, AtLeast("id", 12_345), Below("id", 40_000));
        Assert.Equal((1, 6L), Same(dataset, options with { Filter = ids, FilterRows = true }, slice).Sliced);
        Assert.Equal((1, 6L), Same(dataset, options with { Filter = ids, FilterRows = true }, slice, async: true).Sliced);
        Assert.Equal((1, 6L), Same(dataset, options with { Filter = ids, FilterRows = true, SeekRowGroups = false }, slice).Sliced);
        Assert.Equal((1, 6L), Same(dataset, options with { Filter = ids, FilterRows = false, SeekRowGroups = false }, slice).Sliced);
        Assert.Equal((0, 0L), Same(dataset, options with { Filter = Below("id", 6000), FilterRows = true, SeekRowGroups = false }, slice).Sliced);
        // Rows chosen by the file row index, others filtered: the groups holding none of them (0 to 40) left out, the
        // stripe read as a run of the groups chosen (41 to 59), in slices (4); with no group ruled out by the row index
        // too; not seeking them, in slices of the groups chosen too.
        ScalarExpr late = ScalarExpr.NewBinary(BinaryOp.And, k, AtLeast("_pos", 41_000));
        Read lateRead = Same(dataset, options with { Filter = late, FilterRows = true }, slice);
        Assert.Equal((1, 4L), lateRead.Sliced);
        Assert.True(lateRead.Largest <= slice, $"a batch of {lateRead.Largest} rows");
        Read kept4 = Same(dataset, options with { Filter = AtLeast("_pos", 41_000), FilterRows = true, KeepGroups = static (_, n) => [.. Enumerable.Repeat(true, n)] }, slice);
        Assert.Equal((1, 4L), kept4.Sliced);
        Assert.Equal(19_000, kept4.Rows.Count);
        Assert.Equal((1, 4L), Same(dataset, options with { Filter = late, FilterRows = true, SeekRowGroups = false }, slice).Sliced);
        // Groups chosen apart (0 to 2, 41 to 59): runs, sliced run by run (1 + 4 slices); not seeking them, the slices
        // from the first group chosen to the last (12); chosen from the first group on: the slices up to the last one.
        ScalarExpr positions = ScalarExpr.NewBinary(BinaryOp.Or, Below("_pos", 2500), AtLeast("_pos", 41_000));
        Assert.Equal((1, 5L), Same(dataset, options with { Filter = positions, FilterRows = true }, slice).Sliced);
        Assert.Equal((1, 12L), Same(dataset, options with { Filter = positions, FilterRows = true, SeekRowGroups = false }, slice).Sliced);
        Assert.Equal((1, 6L), Same(dataset, options with { Filter = Below("_pos", 30_000), FilterRows = true }, slice).Sliced);
        // Too few rows chosen for two slices: whole.
        Assert.Equal((0, 0L), Same(dataset, options with { Filter = Below("_pos", 9000), FilterRows = true }, slice).Sliced);
        // Cut across the files' rows.
        Read cut = Same(dataset, options with { MaxRows = 23_456 }, slice);
        Assert.Equal(23_456, cut.Rows.Count);

        // A file's rows selected, others left out by key, converted (k widened, s as views): after the slices decode.
        OrcDatasetFile file = new("d/a.orc", Rows: RowRanges.Of([(5, 3000), (20_000, 17_000), (59_990, 10)])) { Exclude = new Ids(6, 20_001, 36_999, 59_999) };
        var wide = new Schema([new Field("id", Int64Type.Default, false), new Field("k", Int64Type.Default, true), new Field("s", StringViewType.Default, true),
            new Field("x", DoubleType.Default, true)], null);
        using OrcDataset selected = Open(new OrcDatasetOptions { Schema = wide }, (file, bytes));
        // The groups holding them (0 to 3, 20 to 36, 59) as runs in slices: 1 + 4 + 1.
        Read kept = Same(selected, options, slice);
        Assert.Equal((1, 6L), kept.Sliced);
        Assert.Equal(3000 + 17_000 + 10 - 4, kept.Rows.Count);
        Assert.Equal((1, 6L), Same(selected, options with { Filter = k, FilterRows = true }, slice).Sliced);
        Assert.Equal((1, 12L), Same(selected, options with { SeekRowGroups = false }, slice).Sliced);
    }

    [Fact]
    public void Each_slice_cuts_its_own_rows_selected_in_every_stripe_and_the_groups_ruled_out_between()
    {
        var options = new OrcReadOptions { RowIndexColumn = "_row", MaxDegreeOfParallelism = 4 };
        const int slice = 5000;
        // A file of several stripes, rows selected in all of them (a deletion vector's): each slice's rows taken from the
        // file's numbers (its stripe's first row on).
        byte[] stripes = Table(120_000, stripeBytes: 128 << 10);
        using (OrcFile file = OrcFile.Open(stripes))
            Assert.True(Enumerable.Range(0, file.StripeCount).Count(i => file.StripeRows(i) >= 4000) >= 3,
                $"stripes of {string.Join(", ", Enumerable.Range(0, file.StripeCount).Select(file.StripeRows))} rows");
        RowRanges deleted = RowRanges.FromIndices([.. Enumerable.Range(0, 120_000).Where(static r => r % 7 == 2).Select(static r => (long)r)]).Complement(120_000);
        using OrcDataset selected = Open(null, (new OrcDatasetFile("d/s.orc", Rows: deleted), stripes));
        Read read = Same(selected, options, 2000); // two groups a slice
        Assert.True(read.Sliced.Stripes >= 3, $"{read.Sliced} sliced");
        Assert.Equal(deleted.RowCount, read.Rows.Count);
        // Groups ruled out apart (12 to 19, 40 to 44 left), rows not filtered, not seeking them: the slices from the first
        // group left to the last, each cutting the groups ruled out between.
        using OrcDataset one = Open(Table());
        ScalarExpr apart = ScalarExpr.NewBinary(BinaryOp.Or, ScalarExpr.NewBinary(BinaryOp.And, AtLeast("id", 12_345), Below("id", 20_000)),
            ScalarExpr.NewBinary(BinaryOp.And, AtLeast("id", 40_000), Below("id", 45_000)));
        Read cut = Same(one, options with { Filter = apart, FilterRows = false, SeekRowGroups = false }, slice);
        Assert.Equal((1, 7L), cut.Sliced);
        Assert.Equal(8000 + 5000, cut.Rows.Count);
    }

    /// <summary>The address of the first data buffer of a column of views.</summary>
    private static ref readonly byte Data(RecordBatch batch, string column) =>
        ref MemoryMarshal.GetReference(((StringViewArray)batch.Column(column)).Data.Buffers[2].Span);

    [Theory]
    [InlineData(OrcCompression.Zstd)]
    [InlineData(OrcCompression.None)]
    public async Task A_dictionary_is_laid_out_once_its_bytes_shared_by_the_slices_batches(OrcCompression codec)
    {
        const int rows = 40_000;
        var random = new Random(9);
        string[] entries = [.. Enumerable.Range(0, 3000).Select(e => $"entry-{e}-" + new string((char)('a' + e % 26), random.Next(1, 40)))];
        using RecordBatch data = Batch(("s", Strings([.. Enumerable.Range(0, rows).Select(i => i % 9 == 2 ? null : entries[(i / 3 * 7) % entries.Length])]), true),
            ("short", Strings([.. Enumerable.Range(0, rows).Select(static i => "v" + i % 40)]), false));
        byte[] bytes = OrcWriterTests.Write($"slices_dictionary_{codec}", new OrcWriteOptions { Compression = codec, RowIndexStride = 1000 }, data).Bytes;
        using (OrcFile file = OrcFile.Open(bytes))
        using (OrcStripe stripe = await file.ReadStripeAsync(0, static _ => true, false, default))
        {
            Assert.Equal(OrcEncodingKind.DictionaryV2, stripe.Encoding(1));
            Assert.Equal(OrcEncodingKind.DictionaryV2, stripe.Encoding(2));
        }
        var options = new OrcReadOptions { MaxDegreeOfParallelism = 4 };
        using OrcDataset plain = Open(bytes);
        Assert.Equal((1, 10L), Same(plain, options, 4000).Sliced);
        using OrcDataset views = Open(bytes, new OrcDatasetOptions { Schema = Views(bytes) });
        Assert.Equal((1, 10L), Same(views, options, 4000).Sliced);

        // As views, every slice's batch points into one buffer, the dictionary's bytes; it outlives the batches let go.
        List<string> expected = ReadAll(views, options with { SliceRows = 0 }).Rows;
        using OrcDatasetReader reader = views.OpenReader(options with { SliceRows = 4000 });
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        try
        {
            Assert.Equal(10, batches.Count);
            Assert.All(batches, b => Assert.True(Unsafe.AreSame(ref Unsafe.AsRef(in Data(b, "s")), ref Unsafe.AsRef(in Data(batches[0], "s"))), "a batch with a buffer of its own"));
            Assert.All(batches, static b => Assert.Equal(3, ((StringViewArray)b.Column("s")).Data.Buffers.Length)); // validity, views, the dictionary's bytes
            Assert.All(batches, static b => Assert.Equal(2, ((StringViewArray)b.Column("short")).Data.Buffers.Length)); // all inline: no data buffer
            for (int i = 0; i < batches.Count - 1; i++) batches[i].Dispose();
            List<string> last = ArrowRender.Rows(batches[^1]);
            Assert.Equal(expected[^last.Count..], last);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }

        // Read as runs of groups into one batch (a file's reader): the dictionary's bytes one buffer of it, once.
        using OrcFile one = OrcFile.Open(bytes);
        using OrcReader runs = one.OpenReader(new OrcReadOptions
        {
            Types = new Dictionary<string, IArrowType> { ["s"] = StringViewType.Default },
            KeepGroups = static (_, n) => [.. Enumerable.Range(0, n).Select(static g => g % 3 != 1)],
        });
        foreach (RecordBatch batch in runs.ReadBatches())
        {
            using (batch) Assert.Equal(3, ((StringViewArray)batch.Column("s")).Data.Buffers.Length);
        }
        Assert.Equal(1, runs.StripesSeeked);
    }

    /// <summary>
    /// A stripe's dictionary is loaded once, by the first decode to ask, for all of them; a load that fails fails each
    /// that asks, without loading again; the dictionaries go with the stripe, the shared bytes' maker reference let go.
    /// </summary>
    [Fact]
    public async Task A_stripe_loads_each_dictionary_once()
    {
        using RecordBatch data = Batch(("s", Strings([.. Enumerable.Range(0, 3000).Select(static i => "an entry of a dictionary " + i % 50)]), false));
        byte[] bytes = OrcWriterTests.Write("slices_dictionary_once", new OrcWriteOptions { Compression = OrcCompression.Zstd }, data).Bytes;
        using OrcFile file = OrcFile.Open(bytes);
        OrcStripe stripe = await file.ReadStripeAsync(0, static _ => true, false, default);
        int loads = 0, failures = 0;
        OrcDictionary Load(int column)
        {
            loads++;
            if (column == 2) throw new OrcFormatException($"failure {++failures}");
            var dictionary = new OrcDictionary(stripe, column, 50);
            dictionary.LaidStarts.Clear(); // (every entry empty)
            dictionary.LaidLengths.Clear();
            dictionary.Viewed(shared: true);
            return dictionary;
        }
        OrcDictionary first = stripe.Dictionary(1, 1, Load);
        Assert.Same(first, stripe.Dictionary(1, 1, Load));
        Assert.Equal(1, loads);
        Assert.Equal("failure 1", Assert.Throws<OrcFormatException>(() => stripe.Dictionary(2, 2, Load)).Message);
        Assert.Equal("failure 1", Assert.Throws<OrcFormatException>(() => stripe.Dictionary(2, 2, Load)).Message);
        Assert.Equal(2, loads);
        Kaminari.Sazanami.Arrow.Interop.SharedBlock block = first.Block!;
        Assert.False(block.IsFreed);
        stripe.Dispose();
        Assert.True(block.IsFreed);
    }

    /// <summary>
    /// A writer taken to fill its chunks that cuts them short (this library's, made to write chunks of 100 bytes): a
    /// slice's run of values starting in the chunk the next slice starts in goes on past the chunks decompressed for it,
    /// and the stripe is read again whole, delivering the same rows. The same file by a writer not taken to fill its
    /// chunks (Trino's): its slices decompressed through ORC Java's slack, none falls short.
    /// </summary>
    [Theory]
    [InlineData(OrcCompression.Zstd)]
    [InlineData(OrcCompression.Zlib)]
    public void Slices_whose_bytes_fall_short_are_read_again_whole(OrcCompression codec)
    {
        using RecordBatch data = OrcSeekTests.EveryType(10_000);
        byte[] bytes = OrcWriterTests.Write($"slices_short_chunks_{codec}", new OrcWriteOptions { Compression = codec, ChunkBytes = 100, RowIndexStride = 1000 }, data).Bytes;
        var options = new OrcReadOptions { RowIndexColumn = "_row", MaxDegreeOfParallelism = 4 };
        using (OrcDataset ours = Open(bytes))
        {
            Read read = Same(ours, options, 1000);
            output.WriteLine($"ours: sliced {read.Sliced}, read again {read.Again}");
            Assert.Equal(1, read.Again);
            Assert.Equal((0, 0L), read.Sliced);
        }
        using OrcDataset trino = Open(OrcRowGroupTests.WithWriter(bytes, 4, "475"));
        Read slack = Same(trino, options, 1000);
        Assert.Equal((1, 10L), slack.Sliced);
        Assert.Equal((0, 0), (slack.Again, slack.NotSliced));
    }

    /// <summary>A stripe whose positions are doubtful (a group's start set back before the group's before it) decodes whole.</summary>
    [Fact]
    public void A_stripe_whose_positions_are_doubtful_decodes_whole()
    {
        long?[] values = [.. Enumerable.Range(0, 5000).Select(static i => (long?)(i * 7919L % 100_003))];
        using RecordBatch data = Batch(("i", Fixed(Int64Type.Default, values), false));
        byte[] bytes = OrcWriterTests.Write("slices_doubtful", new OrcWriteOptions { Compression = OrcCompression.None, RowIndexStride = 1000 }, data).Bytes;
        var options = new OrcReadOptions { MaxDegreeOfParallelism = 4 };
        using (OrcDataset sound = Open(bytes)) Assert.Equal((1, 5L), Same(sound, options, 1000).Sliced);
        // Group 4's entry (packed): its DATA start rewritten as 0, in as many bytes.
        long[] group4 = OrcWriterRowIndexTests.RowIndex(bytes, 0, 1)[4].Positions;
        byte[][] varints = [.. group4.Select(static v => Varint((ulong)v))];
        byte[] packed = [0x0A, (byte)varints.Sum(static v => v.Length), .. varints.SelectMany(static v => v)];
        int at = bytes.AsSpan().IndexOf(packed);
        Assert.True(at > 0 && bytes.AsSpan(at + 1).IndexOf(packed) < 0, "group 4's positions found once");
        for (int k = 0; k < varints[0].Length; k++) bytes[at + 2 + k] = (byte)(k < varints[0].Length - 1 ? 0x80 : 0);
        Assert.Equal(0, OrcWriterRowIndexTests.RowIndex(bytes, 0, 1)[4].Positions[0]);
        using OrcDataset doubtful = Open(bytes);
        Read read = Same(doubtful, options, 1000);
        Assert.Equal((0, 0L), read.Sliced);
        Assert.Equal((1, 0), (read.NotSliced, read.Again));
        Assert.Equal(5000, read.Rows.Count);

        static byte[] Varint(ulong value)
        {
            List<byte> bytes = [];
            for (; value >= 0x80; value >>= 7) bytes.Add((byte)(value | 0x80));
            bytes.Add((byte)value);
            return [.. bytes];
        }
    }

    /// <summary>A store that is not local, counting the requests read from its files and their bytes.</summary>
    private sealed class Counting(MemoryFileStore inner) : IFileStore
    {
        private long _calls, _bytes;

        public (long Calls, long Bytes) Read => (Interlocked.Read(ref _calls), Interlocked.Read(ref _bytes));

        public bool CanList => true;

        public IAsyncEnumerable<StoredFile> ListAsync(string prefix, bool recursive, CancellationToken cancellationToken = default) =>
            inner.ListAsync(prefix, recursive, cancellationToken);

        public ValueTask<StoredFile?> StatAsync(string path, CancellationToken cancellationToken = default) => inner.StatAsync(path, cancellationToken);

        public async ValueTask<IRandomAccess> OpenAsync(StoredFile file, CancellationToken cancellationToken = default) =>
            new Source(await inner.OpenAsync(file, cancellationToken), this);

        public async ValueTask<IRandomAccess?> OpenAsync(string path, CancellationToken cancellationToken = default) =>
            await inner.OpenAsync(path, cancellationToken) is { } source ? new Source(source, this) : null;

        private sealed class Source(IRandomAccess source, Counting owner) : IRandomAccess, IDisposable
        {
            public long Length => source.Length;

            public int ReadAt(long offset, Span<byte> destination)
            {
                Interlocked.Increment(ref owner._calls);
                Interlocked.Add(ref owner._bytes, destination.Length);
                return source.ReadAt(offset, destination);
            }

            public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref owner._calls);
                Interlocked.Add(ref owner._bytes, destination.Length);
                return source.ReadAtAsync(offset, destination, cancellationToken);
            }

            public void Dispose() => (source as IDisposable)?.Dispose();
        }
    }

    /// <summary>
    /// A stripe read in slices from a store that is not local reads its row indexes in the requests of its streams: all
    /// columns in as many requests as read whole; a few columns far apart in one more, of fewer bytes (the streams
    /// between them not read).
    /// </summary>
    [Fact]
    public async Task The_row_indexes_come_in_the_requests_of_the_streams()
    {
        var random = new Random(4);
        const int rows = 100_000;
        using RecordBatch data = Batch([.. Enumerable.Range(0, 6).Select(c => ($"c{c}",
            Fixed(DoubleType.Default, [.. Enumerable.Range(0, rows).Select(_ => (double?)random.NextDouble())]), false))]);
        byte[] bytes = OrcWriterTests.Write("slices_requests", new OrcWriteOptions { Compression = OrcCompression.None, RowIndexStride = 1000 }, data).Bytes;
        async Task<((long Calls, long Bytes) Read, (int, long) Sliced)> Requests(IReadOnlyList<string>? columns, long sliceRows)
        {
            var memory = new MemoryFileStore();
            memory.Add("d/a.orc", bytes);
            var store = new Counting(memory);
            using OrcDataset dataset = await OrcDataset.OpenAsync("d/", new OrcDatasetOptions { Store = store });
            using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Columns = columns, MaxDegreeOfParallelism = 4, SliceRows = sliceRows });
            var opened = store.Read;
            long read = 0;
            await foreach (RecordBatch batch in reader.ReadBatchesAsync())
            {
                read += batch.Length;
                batch.Dispose();
            }
            Assert.Equal(rows, read);
            return ((store.Read.Calls - opened.Calls, store.Read.Bytes - opened.Bytes), reader.Sliced);
        }
        var (whole, notSliced) = await Requests(null, 0);
        var (sliced, slices) = await Requests(null, 10_000);
        Assert.Equal((0, 0L), notSliced);
        Assert.Equal((1, 10L), slices);
        output.WriteLine($"all columns: whole {whole}, sliced {sliced}");
        Assert.Equal(whole.Calls, sliced.Calls);
        var (fewWhole, _) = await Requests(["c0", "c5"], 0);
        var (fewSliced, fewSlices) = await Requests(["c0", "c5"], 10_000);
        Assert.Equal((1, 10L), fewSlices);
        output.WriteLine($"c0 and c5: whole {fewWhole}, sliced {fewSliced}");
        Assert.Equal(fewWhole.Calls + 1, fewSliced.Calls);
        Assert.True(fewSliced.Bytes * 2 < fewWhole.Bytes, $"{fewSliced.Bytes} bytes sliced, {fewWhole.Bytes} whole");
    }
}
