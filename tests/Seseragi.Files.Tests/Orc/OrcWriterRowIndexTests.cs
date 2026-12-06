using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.OrcWriterTests;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The row index the ORC writer writes: per stripe and column a ROW_INDEX stream ahead of the data, an entry per row
/// group with the streams' positions where the group starts and the group's statistics, the stripe's statistics their
/// merge. Expected positions and statistics are ORC Java 2.2.1's for the same rows (stride 1000, no compression:
/// IndexFacts.java and DictFacts.java of the step-3 probes); positions under compression and in every type are checked
/// by ORC Java seeking to each group (IndexCheck.java over the files these tests leave with SESERAGI_ORC_WRITE_OUT).
/// </summary>
public class OrcWriterRowIndexTests
{
    private static readonly OrcWriteOptions Stride1000 = new() { Compression = OrcCompression.None, RowIndexStride = 1000 };

    /// <summary>The entries of a column's row index in a stripe: positions and statistics.</summary>
    internal static List<(long[] Positions, OrcColumnStatistics Statistics)> RowIndex(byte[] bytes, int stripe, int column)
    {
        using OrcFile file = OrcFile.Open(bytes);
        using OrcStripe read = file.ReadStripeAsync(stripe, static _ => true, false, default).AsTask().GetAwaiter().GetResult();
        long at = (long)file.Footer.Stripes[stripe].Offset;
        ReadOnlySpan<byte> raw = default;
        foreach (OrcStreamInfo stream in read.Footer.Streams)
        {
            if (stream.Kind == OrcStreamKind.RowIndex && stream.Column == column) raw = bytes.AsSpan((int)at, (int)stream.Length);
            at += (long)stream.Length;
        }
        using var scratch = new NativeByteBuffer(0, pooled: true);
        ReadOnlySpan<byte> index = OrcCodec.Decompress(file.PostScript.Compression, file.CompressionBlockSize, raw, scratch, "row index");
        List<(long[], OrcColumnStatistics)> entries = [];
        var reader = new ProtobufReader(index);
        while (reader.TryNext(out int field, out ProtobufWireType type))
        {
            Assert.Equal(1, field);
            var entry = new ProtobufReader(reader.ReadBytes());
            List<long> positions = [];
            OrcColumnStatistics statistics = new();
            while (entry.TryNext(out int f, out ProtobufWireType t))
            {
                if (f == 1)
                {
                    var packed = new ProtobufReader(entry.ReadBytes());
                    while (!packed.End) positions.Add((long)packed.ReadVarint());
                }
                else if (f == 2) statistics = OrcProto.ColumnStatistics(entry.ReadBytes());
                else entry.Skip(t);
            }
            entries.Add(([.. positions], statistics));
        }
        return entries;
    }

    private static (string Min, string Max) Bounds(OrcColumnStatistics statistics) =>
        (System.Text.Encoding.UTF8.GetString(statistics.StringMin!), System.Text.Encoding.UTF8.GetString(statistics.StringMax!));

    private static long[][] Positions(byte[] bytes, int column, int stripe = 0) => [.. RowIndex(bytes, stripe, column).Select(static e => e.Positions)];

    [Fact]
    public void Positions_and_group_statistics_are_ORC_Javas()
    {
        const int rows = 4500;
        bool?[] booleans = [.. Enumerable.Range(0, rows).Select(static i => i % 7 == 0 ? null : (bool?)(i % 3 == 0))];
        var b = new BooleanArray.Builder();
        foreach (bool? v in booleans)
        {
            if (v is bool value) b.Append(value);
            else b.AppendNull();
        }
        RecordBatch batch = Batch(
            ("b", b.Build(), true),
            ("i", Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(static i => (int?)i)]), true),
            ("ovf", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(static i => (long?)(i switch { 0 => long.MaxValue, 1000 => 1, 1001 => -1, _ => 0 }))]), true),
            ("su", Strings([.. Enumerable.Range(0, rows).Select(static i => "u" + i * 7919L)]), true),
            ("none", Fixed(Int32Type.Default, new int?[rows]), true));
        var (bytes, result) = Write("rowindex_java", Stride1000, batch);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        Assert.Single(result.Stripes);
        Assert.True(result.Stripes[0].IndexLength > 0);
        using (OrcFile file = OrcFile.Open(bytes)) Assert.Equal(1000, file.RowIndexStride);

        // Booleans: PRESENT (offset, byte runs gathered, bits), then DATA's the same.
        Assert.Equal([[0, 0, 0, 0, 0, 0], [0, 125, 0, 0, 107, 1], [129, 122, 0, 129, 86, 2], [258, 119, 0, 258, 65, 3], [387, 116, 0, 387, 44, 4]], Positions(bytes, 1));
        Assert.Equal([286ul, 285, 286, 286, 142], RowIndex(bytes, 0, 1).Select(static e => e.Statistics.Buckets![0]));
        // Integers without nulls: no PRESENT; DATA's offset and the run's values gathered.
        Assert.Equal([[0, 0], [4, 488], [14, 464], [24, 440], [34, 416]], Positions(bytes, 2));
        Assert.Equal([[0, 0], [14, 487], [25, 486], [33, 462], [41, 438]], Positions(bytes, 3));
        // Direct strings: DATA's offset, then LENGTH's; each group's own bounds.
        Assert.Equal([[0, 0, 0], [7855, 15, 361], [16592, 27, 225], [25592, 35, 201], [34592, 43, 177]], Positions(bytes, 4));
        var su = RowIndex(bytes, 0, 4)[1].Statistics;
        Assert.Equal(("u10001697", "u9993778"), Bounds(su));
        // All null: PRESENT runs of zero bytes (2 bytes per 130), DATA empty.
        Assert.Equal([[0, 0, 0, 0, 0], [0, 125, 0, 0, 0], [2, 120, 0, 0, 0], [4, 115, 0, 0, 0], [6, 110, 0, 0, 0]], Positions(bytes, 5));
        // The root: no positions, the group's rows.
        Assert.Equal([1000ul, 1000, 1000, 1000, 500], RowIndex(bytes, 0, 0).Select(static e => e.Statistics.Values!.Value));
    }

    [Fact]
    public async Task Stripe_statistics_are_the_groups_merged()
    {
        // As ORC Java merges them: a sum that overflows only across groups is kept (MAX in group 0, then +1 and -1 in
        // group 1); a double sum is the groups' sums added.
        const int rows = 4500;
        RecordBatch batch = Batch(
            ("ovf", Fixed(Int64Type.Default, [.. Enumerable.Range(0, rows).Select(static i => (long?)(i switch { 0 => long.MaxValue, 1000 => 1, 1001 => -1, _ => 0 }))]), true),
            ("d", Fixed(DoubleType.Default, [.. Enumerable.Range(0, rows).Select(static i => (double?)(0.1 * i))]), true));
        var (bytes, result) = Write("rowindex_merge", Stride1000, batch);
        Assert.Equal([long.MaxValue, 0, 0, 0, 0], RowIndex(bytes, 0, 1).Select(static e => e.Statistics.IntSum!.Value));
        double[] sums = [.. RowIndex(bytes, 0, 2).Select(static e => e.Statistics.DoubleSum!.Value)];
        for (int g = 0; g < 5; g++)
        {
            double sum = 0;
            for (int i = 1000 * g; i < Math.Min(rows, 1000 * (g + 1)); i++) sum += 0.1 * i;
            Assert.Equal(sum, sums[g]);
        }
        using OrcFile file = OrcFile.Open(bytes);
        OrcColumnStatistics[] stripe = (await file.ReadStripeStatisticsAsync(true, default))[0];
        Assert.Equal(long.MaxValue, stripe[1].IntSum);
        Assert.Equal(sums.Aggregate(0.0, static (a, s) => a + s), stripe[2].DoubleSum);
        Assert.Equal(long.MaxValue, result.Statistics[1].IntSum);
    }

    [Fact]
    public void A_null_late_in_the_stripe_gives_the_groups_before_it_their_PRESENT_positions()
    {
        // The PRESENT bits are written when the stripe's first null comes (row 4200): the groups before it get the
        // positions the true bits would have had, as ORC Java writes them as they come.
        long?[] values = [.. Enumerable.Range(0, 4500).Select(static i => i == 4200 ? null : (long?)i)];
        var (bytes, _) = Write("rowindex_late_null", Stride1000, Batch(("v", Fixed(Int64Type.Default, values), true)));
        Assert.Equal([[0, 0, 0], [0, 125, 0], [2, 120, 0], [4, 115, 0], [6, 110, 0]], Positions(bytes, 1).Select(static p => p[..3]));
        Assert.Equal([[0, 0], [4, 488], [14, 464], [24, 440], [34, 416]], Positions(bytes, 1).Select(static p => p[3..]));
        Assert.Equal(ArrowRender.Rows(Batch(("v", Fixed(Int64Type.Default, values), true))), Read(bytes));
    }

    [Fact]
    public async Task Strings_are_judged_when_the_first_row_group_ends()
    {
        // As ORC Java judges (DictFacts): on the first group's values (rows, not values: the list's 3000 items count as
        // its 1000 rows), a group without values keeping the dictionary.
        const int rows = 4500;
        int[] offsets = [.. Enumerable.Range(0, rows + 1).Select(static i => 3 * i)];
        string[] items = [.. Enumerable.Range(0, 3 * rows).Select(static k => k < 3000 ? "c" + k : "x" + k % 3)];
        RecordBatch batch = Batch(
            ("a", Strings([.. Enumerable.Range(0, rows).Select(static i => i < 1000 ? "a" + i : "r" + i % 3)]), true),
            ("b", Strings([.. Enumerable.Range(0, rows).Select(static i => i < 1000 ? null : "b" + i)]), true),
            ("c", List(new ListType(new Field("item", StringType.Default, true)), offsets, Strings(items), [.. Enumerable.Repeat(true, rows)]), true),
            ("d", Strings([.. Enumerable.Range(0, rows).Select(static i => i < 1000 ? "r" + i % 3 : "d" + i)]), true),
            ("e", Strings([.. Enumerable.Range(0, rows).Select(static i => "r" + i % 3)]), true));
        var (bytes, _) = Write("rowindex_dictionary", Stride1000, batch);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        using OrcFile file = OrcFile.Open(bytes);
        using OrcStripe stripe = await file.ReadStripeAsync(0, static _ => true, false, default);
        Assert.Equal(
            [OrcEncodingKind.DirectV2, OrcEncodingKind.DictionaryV2, OrcEncodingKind.DirectV2, OrcEncodingKind.DictionaryV2],
            [stripe.Encoding(1), stripe.Encoding(2), stripe.Encoding(4), stripe.Encoding(5)]);
        // Dictionary-encoded: PRESENT where the stripe has nulls, then the indices' run position, taken as they were written.
        Assert.Equal([0, 0, 0, 0, 0], Positions(bytes, 2)[0]);
        Assert.Equal(2, Positions(bytes, 5)[1].Length);
        // A group's bounds over its own values.
        var d = RowIndex(bytes, 0, 5);
        Assert.Equal(("r0", "r2"), Bounds(d[0].Statistics));
        Assert.Equal(("d1000", "d1999"), Bounds(d[1].Statistics));
        Assert.Equal(0ul, RowIndex(bytes, 0, 2)[0].Statistics.Values);
        // Values every group repeats: each group's bounds over them.
        Assert.All(RowIndex(bytes, 0, 6), static e => Assert.Equal(("r0", "r2"), Bounds(e.Statistics)));
    }

    [Fact]
    public async Task A_first_group_of_more_than_10000_values_is_judged_when_it_ends()
    {
        // Lists of 3 strings: the first group (10000 rows) holds 30000 values, 9000 distinct then 3 repeating: judged
        // on all of them (as ORC Java judges at its first row group), not on the first 10000 (which would go direct).
        const int rows = 12_000;
        int[] offsets = [.. Enumerable.Range(0, rows + 1).Select(static i => 3 * i)];
        string[] items = [.. Enumerable.Range(0, 3 * rows).Select(static k => k < 9000 ? "c" + k : "x" + k % 3)];
        RecordBatch batch = Batch(("c", List(new ListType(new Field("item", StringType.Default, true)), offsets, Strings(items), [.. Enumerable.Repeat(true, rows)]), true));
        var (bytes, _) = Write("rowindex_dictionary_nested", new OrcWriteOptions(), batch);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        using OrcFile file = OrcFile.Open(bytes);
        using OrcStripe stripe = await file.ReadStripeAsync(0, static _ => true, false, default);
        Assert.Equal(OrcEncodingKind.DictionaryV2, stripe.Encoding(2));
    }

    [Fact]
    public void Many_entries_every_group_repeats_bound_each_group()
    {
        // 799 entries (too many to sort for 5000 values: each group's distinct entries compared as they first came),
        // each group holding all of them: every group's bounds over them.
        RecordBatch batch = Batch(("s", Strings([.. Enumerable.Range(0, 5000).Select(static i => "s" + i % 799)]), true));
        var (bytes, _) = Write("rowindex_dictionary_many", Stride1000, batch);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        Assert.All(RowIndex(bytes, 0, 1), static e => Assert.Equal(("s0", "s99"), Bounds(e.Statistics)));
    }

    [Fact]
    public async Task Exactly_eight_tenths_distinct_goes_direct_as_ORC_Java_judges()
    {
        // ORC Java compares the share (a float) with its threshold 0.8 as a double: 800 of 1000 lies above (IndexCheck's
        // twin), 799 of 1000 below.
        RecordBatch batch = Batch(("a", Strings([.. Enumerable.Range(0, 1000).Select(static i => "s" + i % 800)]), true),
            ("b", Strings([.. Enumerable.Range(0, 1000).Select(static i => "s" + i % 799)]), true));
        var (bytes, _) = Write("rowindex_dictionary_ratio", Stride1000, batch);
        using OrcFile file = OrcFile.Open(bytes);
        using OrcStripe stripe = await file.ReadStripeAsync(0, static _ => true, false, default);
        Assert.Equal([OrcEncodingKind.DirectV2, OrcEncodingKind.DictionaryV2], [stripe.Encoding(1), stripe.Encoding(2)]);
    }

    [Fact]
    public void A_stripe_judged_direct_in_its_only_group_gives_the_direct_streams_positions()
    {
        // Compressed: the data's 2 position values and the lengths' 3, even where no later group takes them again; a
        // dictionary-encoded column's indices 3.
        RecordBatch batch = Batch(("s", Strings([.. Enumerable.Range(0, 500).Select(static i => "u" + i)]), true),
            ("d", Strings([.. Enumerable.Range(0, 500).Select(static i => "r" + i % 3)]), true));
        var (bytes, _) = Write("rowindex_direct_one_group", Stride1000 with { Compression = OrcCompression.Zlib }, batch);
        Assert.Equal([[0, 0, 0, 0, 0]], Positions(bytes, 1));
        Assert.Equal([[0, 0, 0]], Positions(bytes, 2));
    }

    [Fact]
    public async Task A_group_starting_where_a_chunk_ends_points_into_that_chunk()
    {
        // As ORC Java spills a chunk when more bytes come (SpillFacts: [3932, 4096]): doubles, 1024 to a group, 8 bytes
        // each, chunks of 4096 bytes; group 1 starts at the end of the second chunk, so in it: the first chunk's stored
        // bytes, then 4096.
        RecordBatch batch = Batch(("d", Fixed(DoubleType.Default, [.. Enumerable.Range(0, 4096).Select(static i => (double?)(Math.Sin(i) * 1e6))]), false));
        var (bytes, _) = Write("rowindex_chunk_end", new OrcWriteOptions { CompressionBlockSize = 4096, RowIndexStride = 1024 }, batch);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        using OrcFile file = OrcFile.Open(bytes);
        using OrcStripe stripe = await file.ReadStripeAsync(0, static _ => true, false, default);
        ReadOnlySpan<byte> data = stripe.Raw(1, OrcStreamKind.Data);
        int first = 3 + ((data[0] | data[1] << 8 | data[2] << 16) >> 1);
        Assert.Equal([[0, 0], [first, 4096]], Positions(bytes, 1)[..2]);
    }

    [Fact]
    public void Ascending_columns_give_each_group_its_own_bounds()
    {
        // ORC Java's search arguments skip the groups whose bounds miss (SargCheck.java over the file left here).
        RecordBatch batch = Batch(
            ("id", Fixed(Int32Type.Default, [.. Enumerable.Range(0, 40_000).Select(static i => (int?)i)]), false),
            ("s", Strings([.. Enumerable.Range(0, 40_000).Select(static i => $"s{i:D7}")]), true));
        var (bytes, result) = Write("rowindex_sarg", new OrcWriteOptions { Compression = OrcCompression.Zlib }, batch);
        Assert.Single(result.Stripes);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        int first = 0;
        for (int s = 0; s < result.Stripes.Length; s++)
        {
            var entries = RowIndex(bytes, s, 1);
            for (int g = 0; g < entries.Count; g++)
            {
                int start = first + 10_000 * g, end = (int)Math.Min(first + (long)result.Stripes[s].Rows, start + 10_000) - 1;
                Assert.Equal((start, end), ((int)entries[g].Statistics.IntMin!.Value, (int)entries[g].Statistics.IntMax!.Value));
                Assert.Equal(($"s{start:D7}", $"s{end:D7}"), Bounds(RowIndex(bytes, s, 2)[g].Statistics));
            }
            first += (int)result.Stripes[s].Rows;
        }
    }

    [Fact]
    public void Groups_start_again_with_each_stripe()
    {
        // A stripe ended on a group's end has no empty entry after it; one ended within a group closes it there.
        RecordBatch batch = Batch(("v", Fixed(Int64Type.Default, [.. Enumerable.Range(0, 3000).Select(static i => (long?)i)]), true));
        using var stream = new MemoryStream();
        using (var writer = OrcWriter.Create(stream, batch.Schema, Stride1000 with { LeaveOpen = true }))
        {
            writer.Write(batch);
            writer.FlushStripe();
            writer.Write(batch.Slice(0, 1500));
            writer.FlushStripe();
            writer.Write(batch.Slice(0, 10));
            writer.Complete();
        }
        byte[] bytes = stream.ToArray();
        Assert.Equal([3, 2, 1], Enumerable.Range(0, 3).Select(s => RowIndex(bytes, s, 1).Count));
        Assert.Equal([1000ul, 500], RowIndex(bytes, 1, 0).Select(static e => e.Statistics.Values!.Value));
        Assert.Equal([0, 0], Positions(bytes, 1, stripe: 1)[0]);
    }

    [Fact]
    public void Without_a_row_index_no_ROW_INDEX_streams_are_written()
    {
        RecordBatch batch = Everything(3000, 5);
        var (bytes, result) = Write("rowindex_none", new OrcWriteOptions { RowIndexStride = 0 }, batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        Assert.All(result.Stripes, static s => Assert.Equal(0ul, s.IndexLength));
        using OrcFile file = OrcFile.Open(bytes);
        Assert.Equal(0, file.RowIndexStride);
    }

    [Theory]
    [InlineData(OrcCompression.None)]
    [InlineData(OrcCompression.Zlib)]
    [InlineData(OrcCompression.Snappy)]
    [InlineData(OrcCompression.Zstd)]
    [InlineData(OrcCompression.Lz4)]
    public void Every_type_round_trips_in_row_groups(OrcCompression codec)
    {
        // Small chunks and stripes: positions inside compressed chunks, stripes ending within groups.
        RecordBatch batch = Everything(25_000, 13);
        var (bytes, result) = Write($"rowindex_everything_{codec.ToString().ToLowerInvariant()}",
            new OrcWriteOptions { Compression = codec, CompressionBlockSize = 1024, RowIndexStride = 1000, StripeBytes = 96 * 1024 }, batch);
        Assert.Equal(Expected(batch), Read(bytes, batch.Schema));
        Assert.True(result.Stripes.Length > 2, $"{result.Stripes.Length} stripes");
        for (int s = 0; s < result.Stripes.Length; s++)
            Assert.Equal((int)Math.Ceiling(result.Stripes[s].Rows / 1000.0), RowIndex(bytes, s, 0).Count);
    }

    [Fact]
    public void A_PRESENT_stream_past_a_chunk_before_its_first_null_round_trips()
    {
        // 600000 true bits before the first null: their byte runs pass a 1024-byte chunk, the groups' PRESENT positions
        // in the chunks after the first (checked by IndexCheck's seeks).
        long?[] values = [.. Enumerable.Range(0, 600_000).Select(static i => i == 590_000 ? null : (long?)(i % 1000))];
        RecordBatch batch = Batch(("v", Fixed(Int64Type.Default, values), true));
        var (bytes, _) = Write("rowindex_late_null_zlib", new OrcWriteOptions { CompressionBlockSize = 1024 }, batch);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        long[][] positions = Positions(bytes, 1);
        Assert.Equal(60, positions.Length);
        Assert.Contains(positions, static p => p[0] > 0);
    }
}
