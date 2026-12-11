using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Files.Parquet.Pruning;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Row groups ruled out by the row index and Bloom filters of a filter's columns (<see cref="OrcReader"/> with a filter
/// on a file with a row index): every group statistic taken holds every value of its group, over the writers of the
/// test corpora and this library's; a group holding a value equal to a literal (or at or beyond it) is never ruled out;
/// the rows delivered are those of the groups left, numbered as in the file, with the rows selected and the most rows
/// asked for; a stripe without a group left has no data read; Bloom filters only from the writers that hash as ORC
/// Java does; a dataset rules out the same groups.
/// </summary>
public sealed class OrcRowGroupTests
{
    private const int Rows = 25_000, Stride = 1000;

    // ORC Java's hashing: zstd, a group per 1000 rows, filters on every column but the sorted one.
    private static readonly OrcWriteOptions Indexed = new()
    {
        Compression = OrcCompression.Zstd, RowIndexStride = Stride, BloomFilterColumns = "i,d,f,day,s", BloomFilterFpp = 0.0001,
    };

    private static ulong Mix(long row)
    {
        ulong x = (ulong)row * 0x9E3779B97F4A7C15UL;
        x ^= x >> 29;
        x *= 0xBF58476D1CE4E5B9UL;
        return x ^ x >> 32;
    }

    private static string S(long row) => $"k{Mix(row):x16}";

    private static int I(long row) => (int)(Mix(row) % 1_000_000);

    // A random double, never zero but at row 7777 (-0.0, the only zero).
    private static double D(long row) => row == 7777 ? -0.0 : (Mix(row) % 2_000_001 + 1) * (Mix(row) % 2 == 0 ? 1.5 : -1.5);

    private static float F(long row) => (float)(Mix(row + 1) % 100_000) / 8;

    private static int Day(long row) => (int)(Mix(row + 2) % 40_000) - 10_000;

    /// <summary>
    /// id (0 to 24999, sorted: one group per thousand), i, d, f, day and s random (s null every 97th row), st a struct of
    /// a (the id).
    /// </summary>
    private static RecordBatch Data()
    {
        long?[] ids = [.. Enumerable.Range(0, Rows).Select(static r => (long?)r)];
        var st = new StructType([new Field("a", Int64Type.Default, true)]);
        return Batch(
            ("id", Fixed(Int64Type.Default, ids), false),
            ("i", Fixed(Int32Type.Default, [.. Enumerable.Range(0, Rows).Select(static r => (int?)I(r))]), true),
            ("d", Fixed(DoubleType.Default, [.. Enumerable.Range(0, Rows).Select(static r => (double?)D(r))]), true),
            ("f", Fixed(FloatType.Default, [.. Enumerable.Range(0, Rows).Select(static r => (float?)F(r))]), true),
            ("day", Fixed(Date32Type.Default, [.. Enumerable.Range(0, Rows).Select(static r => (int?)Day(r))]), true),
            ("s", Strings([.. Enumerable.Range(0, Rows).Select(static r => r % 97 == 0 ? null : S(r))]), true),
            ("st", Struct(st, [Fixed(Int64Type.Default, ids)], [.. Enumerable.Repeat(true, Rows)]), true));
    }

    private static byte[] Write(OrcWriteOptions options, string name = "rowgroups")
    {
        using RecordBatch data = Data();
        return OrcWriterTests.Write(name, options, data).Bytes;
    }

    private static readonly Lazy<byte[]> File1 = new(() => Write(Indexed));

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Lit(LiteralValue value) => ScalarExpr.NewLiteral(value);

    private static ScalarExpr B(BinaryOp op, ScalarExpr left, ScalarExpr right) => ScalarExpr.NewBinary(op, left, right);

    private static ScalarExpr Field(string column, string field) =>
        ScalarExpr.NewFunction(ScalarFunction.StructFieldByName, Microsoft.FSharp.Collections.ListModule.OfSeq<ScalarExpr>([Col(column), Lit(LiteralValue.NewString(field))]),
            Kaminari.Samidare.IR.LogicalType.Unknown);

    private static ScalarExpr Between(long from, long to) =>
        B(BinaryOp.And, B(BinaryOp.GtEq, Col("id"), Lit(LiteralValue.NewInt64(from))), B(BinaryOp.Lt, Col("id"), Lit(LiteralValue.NewInt64(to))));

    /// <summary>Counts the bytes read from a file in memory.</summary>
    internal sealed class Counting(byte[] bytes) : IRandomAccess
    {
        public long Read, Calls;

        public long Length => bytes.Length;

        public int ReadAt(long offset, Span<byte> destination)
        {
            int n = (int)Math.Min(destination.Length, bytes.Length - offset);
            bytes.AsSpan((int)offset, n).CopyTo(destination);
            Interlocked.Add(ref Read, n); // parts of a long read come from several threads
            Interlocked.Increment(ref Calls);
            return n;
        }

        public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ReadAt(offset, destination.Span));
    }

    private sealed record Result(List<long> Ids, long GroupsPruned, int StripesSkipped, long BytesRead);

    /// <summary>
    /// The ids a read delivers (each row's number in the file checked against its id: the ids are the row numbers) and
    /// what it ruled out.
    /// </summary>
    private static Result Read(byte[] bytes, ScalarExpr filter, bool filterRows = true, bool prune = true, RowRanges? rows = null, long? max = null)
    {
        var source = new Counting(bytes);
        using OrcFile file = OrcFile.Open(source);
        long tail = source.Read;
        using OrcReader reader = file.OpenReader(new OrcReadOptions
        {
            Columns = ["id"], RowIndexColumn = "n", Filter = filter, FilterRows = filterRows, PruneRowGroups = prune, Rows = rows, MaxRows = max,
        });
        List<long> ids = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var n = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("n"));
                var id = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                for (int r = 0; r < batch.Length; r++)
                {
                    Assert.Equal(id.GetValue(r), n.GetValue(r));
                    ids.Add(id.GetValue(r)!.Value);
                }
            }
        }
        return new Result(ids, reader.GroupsPruned, reader.StripesSkippedByGroups, source.Read - tail);
    }

    private static IEnumerable<long> Range(long from, long to) => Enumerable.Range((int)from, (int)(to - from)).Select(static i => (long)i);

    [Fact]
    public void A_range_on_a_sorted_column_delivers_only_the_groups_that_may_hold_its_rows()
    {
        byte[] bytes = File1.Value;
        using (OrcFile file = OrcFile.Open(bytes))
        {
            Assert.Equal(1, file.StripeCount); // the stripe's statistics rule nothing out: the groups do
            Assert.Equal(Stride, file.RowIndexStride);
        }
        Result kept = Read(bytes, Between(5500, 6200));
        Assert.Equal(Range(5500, 6200), kept.Ids);
        Assert.Equal(23, kept.GroupsPruned);
        // Rows not filtered: the two groups whole, numbered as in the file.
        Result groups = Read(bytes, Between(5500, 6200), filterRows: false);
        Assert.Equal(Range(5000, 7000), groups.Ids);
        // The same rows without the row index, every row decoded.
        Result all = Read(bytes, Between(5500, 6200), prune: false);
        Assert.Equal(kept.Ids, all.Ids);
        Assert.Equal(0, all.GroupsPruned);
        Assert.Equal(Range(0, Rows), Read(bytes, Between(5500, 6200), filterRows: false, prune: false).Ids);
        // The last group (ids 24000 to 24999) through a struct's field.
        Result nested = Read(bytes, B(BinaryOp.GtEq, Field("st", "a"), Lit(LiteralValue.NewInt64(24_500))));
        Assert.Equal(Range(24_500, Rows), nested.Ids);
        Assert.Equal(24, nested.GroupsPruned);
    }

    [Fact]
    public void A_point_lookup_reads_the_groups_its_Bloom_filters_may_hold()
    {
        byte[] bytes = File1.Value;
        // Random values: the groups' bounds hold nearly every value, their Bloom filters few.
        (ScalarExpr Filter, Func<long, bool> Holds, bool Selective)[] lookups =
        [
            (B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString(S(17_345)))), static r => r % 97 != 0 && S(r) == S(17_345), true),
            (B(BinaryOp.Eq, Col("i"), Lit(LiteralValue.NewInt64(I(12_345)))), static r => I(r) == I(12_345), true),
            (B(BinaryOp.Eq, Col("d"), Lit(LiteralValue.NewFloat64(D(3_456)))), static r => D(r) == D(3_456), true),
            (B(BinaryOp.Eq, Col("f"), Lit(LiteralValue.NewFloat64(F(23_456)))), static r => F(r) == F(23_456), true),
            (B(BinaryOp.Eq, Col("day"), Lit(LiteralValue.NewDate(DateOnly.FromDayNumber(new DateOnly(1970, 1, 1).DayNumber + Day(9_876))))),
                static r => Day(r) == Day(9_876), true),
            // 0.0 equals the one -0.0 (row 7777), whose bits differ: both zeros are looked up. Not selective: 0.0's
            // hash is 0 (Thomas Wang's mix of 0), so each of its probes tests bit 0 (in ORC Java's reader as well).
            (B(BinaryOp.Eq, Col("d"), Lit(LiteralValue.NewFloat64(0.0))), static r => r == 7777, false),
            // Either of two values (an IN list).
            (B(BinaryOp.Or, B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString(S(100)))), B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString(S(20_100))))),
                static r => r is 100 or 20_100, true),
            // Two columns read, the Bloom filters of the one tested for equality looked up.
            (B(BinaryOp.And, B(BinaryOp.GtEq, Col("id"), Lit(LiteralValue.NewInt64(0))), B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString(S(17_345))))),
                static r => r % 97 != 0 && S(r) == S(17_345), true),
        ];
        foreach (var (filter, holds, selective) in lookups)
        {
            long[] expected = [.. Range(0, Rows).Where(holds)];
            Assert.NotEmpty(expected);
            Result kept = Read(bytes, filter);
            Assert.True(expected.SequenceEqual(kept.Ids), $"{filter}: {string.Join(", ", kept.Ids.Take(5))} delivered");
            int groups = expected.Select(static r => r / Stride).Distinct().Count();
            if (selective) Assert.True(kept.GroupsPruned >= 25 - groups - 2, $"{filter}: {kept.GroupsPruned} groups ruled out");
            // Without the Bloom filters' answers (the row index's only), every group of random values is read.
            Assert.Equal(expected, Read(bytes, filter, prune: false).Ids);
        }
    }

    [Fact]
    public void A_stripe_without_a_group_left_has_no_data_read()
    {
        // Small stripes, each ruled on by its statistics first: a value within every stripe's bounds that no row holds.
        byte[] bytes = Write(Indexed with { StripeBytes = 64 * 1024 }, "rowgroups_stripes");
        int stripes;
        using (OrcFile file = OrcFile.Open(bytes)) stripes = file.StripeCount;
        Assert.True(stripes > 3, $"{stripes} stripes");
        ScalarExpr absent = B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString("k8000000000000000")));
        Result pruned = Read(bytes, absent);
        Assert.Empty(pruned.Ids);
        Assert.Equal(stripes, pruned.StripesSkipped);
        // Only the stripes' statistics, footers and index streams read (the row indexes of the columns decoded too, and
        // what lies between them): none of their data.
        Result all = Read(bytes, absent, prune: false);
        Assert.Empty(all.Ids);
        Assert.Equal(0, all.StripesSkipped);
        using (OrcFile file = OrcFile.Open(bytes))
        {
            long indexes = file.Footer.Stripes.Sum(s => (long)(s.IndexLength + s.FooterLength)) + (long)file.PostScript.MetadataLength;
            Assert.True(pruned.BytesRead <= indexes && pruned.BytesRead < all.BytesRead,
                $"{pruned.BytesRead} bytes read, {indexes} in the stripes' indexes and footers and the metadata, {all.BytesRead} without the row index");
        }
        // A value one stripe holds: that stripe's group read, the others skipped.
        Result one = Read(bytes, B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString(S(12_001)))));
        Assert.Equal([12_001L], one.Ids);
        Assert.Equal(stripes - 1, one.StripesSkipped);
        // Stripes of a single group (their statistics told already): their Bloom filters still looked up.
        byte[] single = Write(Indexed with { StripeBytes = 64 * 1024, RowIndexStride = 10_000 }, "rowgroups_single");
        int singleStripes;
        using (OrcFile file = OrcFile.Open(single))
        {
            singleStripes = file.StripeCount;
            Assert.True(singleStripes > 1 && Enumerable.Range(0, file.StripeCount).All(s => file.StripeRows(s) <= 10_000));
        }
        Result singles = Read(single, absent);
        Assert.Empty(singles.Ids);
        Assert.Equal(singleStripes, singles.StripesSkipped);
        Assert.Equal(0, Read(single, Between(5500, 6200)).StripesSkipped); // no index read for a range: nothing ruled out by groups
    }

    [Fact]
    public void The_rows_selected_and_the_most_rows_asked_for_apply_to_the_groups_left()
    {
        byte[] bytes = File1.Value;
        // Selected 5000–5599: of the groups left (5000–6999), the rows filtered from 5500.
        Assert.Equal(Range(5500, 5600), Read(bytes, Between(5500, 6200), rows: RowRanges.Of([(5000, 600)])).Ids);
        Assert.Equal(Range(5000, 5600), Read(bytes, Between(5500, 6200), filterRows: false, rows: RowRanges.Of([(4000, 1600)])).Ids);
        Assert.Empty(Read(bytes, Between(5500, 6200), rows: RowRanges.Of([(100, 4000), (8000, 10)])).Ids);
        Assert.Equal(Range(5500, 5510), Read(bytes, Between(5500, 6200), max: 10).Ids);
        Assert.Equal(Range(5000, 5010), Read(bytes, Between(5500, 6200), filterRows: false, max: 10).Ids);
    }

    /// <summary>
    /// Rows selected only outside the groups the filter leaves (selected 2000–2999, the filter's groups 5000–6999):
    /// no batch at all, not an empty one, whether the groups are read from their positions or the stripe front to back.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Rows_selected_only_outside_the_groups_left_deliver_no_batch(bool seek)
    {
        using OrcFile file = OrcFile.Open(File1.Value);
        using OrcReader reader = file.OpenReader(new OrcReadOptions
        {
            Columns = ["id"], Rows = RowRanges.Of([(2000, 1000)]), Filter = Between(5500, 6200), FilterRows = true, SeekRowGroups = seek,
        });
        int batches = 0;
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) batches++;
        }
        Assert.Equal(0, batches);
    }

    /// <summary>
    /// The ids a read of the rows selected delivers (each checked against its row number), the groups left out as holding
    /// none of them, the stripes decoded as runs, the data bytes read and the stripes skipped, no group left.
    /// </summary>
    private static (List<long> Ids, long NotSelected, int Seeked, long BytesRead, int Skipped) Selected(byte[] bytes, RowRanges rows, bool seek = true, ScalarExpr? filter = null)
    {
        var source = new Counting(bytes);
        using OrcFile file = OrcFile.Open(source);
        long tail = source.Read;
        using OrcReader reader = file.OpenReader(new OrcReadOptions
        {
            Columns = ["id", "s"], RowIndexColumn = "n", Rows = rows, SeekRowGroups = seek, Filter = filter, FilterRows = filter is not null,
        });
        List<long> ids = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var n = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("n"));
                var id = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                var text = (StringArray)batch.Column(batch.Schema.GetFieldIndex("s"));
                for (int r = 0; r < batch.Length; r++)
                {
                    long row = id.GetValue(r)!.Value;
                    Assert.Equal(row, n.GetValue(r));
                    Assert.Equal(row % 97 == 0 ? null : S(row), text.GetString(r));
                    ids.Add(row);
                }
            }
        }
        return (ids, reader.GroupsNotSelected, reader.StripesSeeked, source.Read - tail, reader.StripesSkippedByGroups);
    }

    [Fact]
    public void Groups_holding_no_row_selected_are_neither_read_nor_decoded()
    {
        byte[] bytes = File1.Value; // one stripe of 25 groups
        (RowRanges Rows, int NotSelected)[] cases =
        [
            (RowRanges.Of([(5500, 100)]), 24),
            (RowRanges.Of([(0, 10), (24_990, 10)]), 23), // the first and last groups: what lies between left out
            (RowRanges.Of([(999, 2), (7000, 2500), (20_500, 1)]), 19), // across a group's end; whole groups; one row
            (RowRanges.Of([(3000, 22_000)]), 3), // up to the stripe's end, the groups before it left out
        ];
        foreach (var (rows, notSelected) in cases)
        {
            var seeked = Selected(bytes, rows);
            var decoded = Selected(bytes, rows, seek: false);
            List<long> expected = [.. rows.SelectMany(static r => Range(r.Start, r.Start + r.Count))];
            Assert.Equal(expected, seeked.Ids);
            Assert.Equal(expected, decoded.Ids);
            Assert.Equal((notSelected, 1), (seeked.NotSelected, seeked.Seeked));
            Assert.Equal((0, 0), ((int)decoded.NotSelected, decoded.Seeked));
            Assert.True(seeked.BytesRead < decoded.BytesRead, $"{rows}: {seeked.BytesRead} bytes read, {decoded.BytesRead} decoding every group");
        }
        // Rows in every group (a deletion vector's scattered rows), or from the start to a group's end: read as before.
        foreach (RowRanges rows in (RowRanges[])[RowRanges.FromIndices([.. Range(0, Rows).Where(static r => r % 10 == 3)]).Complement(Rows), RowRanges.Of([(0, 4321)])])
        {
            var read = Selected(bytes, rows);
            Assert.Equal([.. rows.SelectMany(static r => Range(r.Start, r.Start + r.Count))], read.Ids);
            Assert.Equal((0L, 0), (read.NotSelected, read.Seeked));
        }
        // With a filter: the groups it leaves that hold rows selected (5000 to 6999 by the filter, 6000 to 8999 selected).
        var both = Selected(bytes, RowRanges.Of([(6000, 3000)]), filter: Between(5500, 6200));
        Assert.Equal(Range(6000, 6200), both.Ids);
        Assert.Equal((22L, 1), (both.NotSelected, both.Seeked));
        // The groups the filter leaves hold none selected (8000 to 8999): the stripe's data not read.
        var neither = Selected(bytes, RowRanges.Of([(8000, 1000)]), filter: Between(5500, 6200));
        var unfiltered = Selected(bytes, RowRanges.Of([(8000, 1000)]));
        Assert.Empty(neither.Ids);
        Assert.Equal(1, neither.Skipped);
        Assert.True(neither.BytesRead < unfiltered.BytesRead, $"{neither.BytesRead} bytes read, {unfiltered.BytesRead} reading the group selected");
    }

    /// <summary>ORC Java's reader leaves out the Bloom filters of ORC C++ versions it lists (and of C++ files without a version); others hash otherwise.</summary>
    [Theory]
    [InlineData(null, null, true)] // ORC Java
    [InlineData(0u, "1.6.0", true)]
    [InlineData(OrcWriter.WriterId, "1.3.0", true)]
    [InlineData(1u, null, false)] // ORC C++
    [InlineData(1u, "1.6.0", false)]
    [InlineData(1u, "1.6.7", false)]
    [InlineData(1u, "1.6.11", false)]
    [InlineData(1u, "1.6.11-SNAPSHOT", false)]
    [InlineData(1u, "1.7.0", false)]
    [InlineData(1u, "1.5.12", true)]
    [InlineData(1u, "1.6.12", true)]
    [InlineData(1u, "1.7.1", true)]
    [InlineData(1u, "2.0.0-SNAPSHOT", true)]
    [InlineData(2u, "0.1", false)] // Presto
    [InlineData(4u, "400", false)] // Trino
    [InlineData(99u, null, false)]
    public void Bloom_filters_are_taken_from_the_writers_that_hash_as_ORC_Java(uint? writer, string? version, bool taken) =>
        Assert.Equal(taken, OrcStripePruning.TrustsBlooms(writer, version));

    [Theory]
    [InlineData(1u, "1.6.5", false)]
    [InlineData(1u, null, false)]
    [InlineData(2u, "0.1", false)]
    [InlineData(1u, "1.8.0", true)]
    [InlineData(0u, "2.2.1", true)]
    public void A_file_whose_Bloom_filters_are_not_taken_is_ruled_on_by_its_row_index_only(uint writer, string? version, bool blooms)
    {
        byte[] bytes = WithWriter(Write(Indexed with { Compression = OrcCompression.None }), writer, version);
        ScalarExpr lookup = B(BinaryOp.Eq, Col("i"), Lit(LiteralValue.NewInt64(I(12_345))));
        Result kept = Read(bytes, lookup);
        Assert.Equal(Range(0, Rows).Where(static r => I(r) == I(12_345)), kept.Ids);
        if (blooms) Assert.True(kept.GroupsPruned > 20, $"{kept.GroupsPruned} groups ruled out");
        else Assert.Equal(0, kept.GroupsPruned);
        // The row index's statistics still rule.
        Assert.Equal(23, Read(bytes, Between(5500, 6200)).GroupsPruned);
    }

    /// <summary>
    /// A FLOAT column looked up by a double: 0.1 is no float (the column's 0.1f is 0.100000001…), whichever width the
    /// filter compares in, its Bloom filters rule out no group the read without them delivers from.
    /// </summary>
    [Fact]
    public void A_float_column_looked_up_by_a_double_delivers_what_the_filter_keeps()
    {
        const int n = 5000;
        using RecordBatch data = Batch(
            ("id", Fixed(Int64Type.Default, [.. Enumerable.Range(0, n).Select(static r => (long?)r)]), false),
            ("f", Fixed(FloatType.Default, [.. Enumerable.Range(0, n).Select(static r => (float?)(r == 3456 ? 0.1f : (r % 4000 + 1) * 0.125f))]), true));
        byte[] bytes = OrcWriterTests.Write("rowgroups_float", new OrcWriteOptions { Compression = OrcCompression.None, RowIndexStride = Stride, BloomFilterColumns = "f" }, data).Bytes;
        foreach (double literal in (double[])[0.1, 0.1f, 0.125, 1e-30])
        {
            ScalarExpr filter = B(BinaryOp.Eq, Col("f"), Lit(LiteralValue.NewFloat64(literal)));
            Result on = Read(bytes, filter), off = Read(bytes, filter, prune: false);
            Assert.Equal(off.Ids, on.Ids);
        }
        Result exact = Read(bytes, B(BinaryOp.Eq, Col("f"), Lit(LiteralValue.NewFloat64(0.1f))));
        Assert.Equal([3456L], exact.Ids);
        Assert.True(exact.GroupsPruned >= 3, $"{exact.GroupsPruned} groups ruled out");
    }

    /// <summary>
    /// A group of -0.0 looked up by 0.0: equal, their bits not (0.0 hashes to 0, which probes one bit only, that the
    /// group's filter of -0.0 leaves clear): both zeros are looked up.
    /// </summary>
    [Fact]
    public void A_zero_is_looked_up_as_both_zeros()
    {
        const int n = 3000;
        using RecordBatch data = Batch(
            ("id", Fixed(Int64Type.Default, [.. Enumerable.Range(0, n).Select(static r => (long?)r)]), false),
            ("d", Fixed(DoubleType.Default, [.. Enumerable.Range(0, n).Select(static r => (double?)(r / Stride == 1 ? -0.0 : r % 7 + 1.5))]), true));
        byte[] bytes = OrcWriterTests.Write("rowgroups_zero", new OrcWriteOptions { Compression = OrcCompression.None, RowIndexStride = Stride, BloomFilterColumns = "d" }, data).Bytes;
        foreach (double zero in (double[])[0.0, -0.0])
        {
            Result kept = Read(bytes, B(BinaryOp.Eq, Col("d"), Lit(LiteralValue.NewFloat64(zero))));
            Assert.Equal(Range(Stride, 2 * Stride), kept.Ids);
            Assert.Equal(2, kept.GroupsPruned); // the others by their bounds
        }
    }

    /// <summary>A footer whose row index stride does not give the stripe's row indexes and filters an entry per group: they tell nothing.</summary>
    [Theory]
    [InlineData(500u)]
    [InlineData(2000u)]
    public void Row_indexes_without_an_entry_per_group_rule_nothing_out(uint stride)
    {
        byte[] bytes = PatchFooter(Write(Indexed with { Compression = OrcCompression.None }), [8], [.. Varint(8 << 3), .. Varint(stride)]);
        using (OrcFile file = OrcFile.Open(bytes)) Assert.Equal(stride, file.RowIndexStride);
        foreach (ScalarExpr filter in (ScalarExpr[])[Between(5500, 6200), B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString(S(17_345))))])
        {
            Result kept = Read(bytes, filter);
            Assert.Equal(0, kept.GroupsPruned);
            Assert.Equal(Read(bytes, filter, prune: false).Ids, kept.Ids);
        }
    }

    /// <summary>
    /// ORC's examples of the Bloom filters of ORC C++ 1.6.0 (no software version written) and 1.6.11, which ORC Java's
    /// reader leaves out: taken, they would rule out integers the file holds (those versions hashed longs otherwise);
    /// left out, every value is found.
    /// </summary>
    [Theory]
    [InlineData("bad_bloom_filter_1.6.0.orc")]
    [InlineData("bad_bloom_filter_1.6.11.orc")]
    public async Task The_Bloom_filters_of_the_ORC_Cpp_versions_ORC_Java_leaves_out_are_not_taken(string name)
    {
        using OrcFile file = OrcFile.Open(Path.Combine(AppContext.BaseDirectory, "TestData", "orc", "apache", name));
        Assert.False(OrcStripePruning.TrustsBlooms(file.Footer.Writer, file.SoftwareVersion));
        List<string?> names = [];
        List<long?> ids = [];
        using (OrcReader all = file.OpenReader())
        {
            foreach (RecordBatch batch in all.ReadBatches())
            {
                using (batch)
                {
                    names.AddRange(Enumerable.Range(0, batch.Length).Select(r => ((StringArray)batch.Column(1)).GetString(r)));
                    ids.AddRange(Enumerable.Range(0, batch.Length).Select(r => ((Int64Array)batch.Column(0)).GetValue(r)));
                }
            }
        }
        List<string> lost = [];
        ScalarExpr[] filters =
        [
            .. names.OfType<string>().Select(v => B(BinaryOp.Eq, Col("name"), Lit(LiteralValue.NewString(v)))),
            .. ids.OfType<long>().Select(v => B(BinaryOp.Eq, Col("id"), Lit(LiteralValue.NewInt64(v)))),
        ];
        foreach (ScalarExpr filter in filters)
        {
            using (OrcReader reader = file.OpenReader(new OrcReadOptions { Filter = filter, FilterRows = true }))
                Assert.NotEqual(0, reader.ReadBatches().Sum(b => { using (b) return b.Length; }));
            if (await KeptGroups(file, 0, filter, blooms: true) is { IsEmpty: true }) lost.Add(filter.ToString());
        }
        Assert.True(lost.Count > 0, $"the filters rule out no value the file holds: {string.Join(", ", names)} / {string.Join(", ", ids)}");
    }

    /// <summary>The rows of a stripe's row groups a filter's row index (and Bloom filters, when taken) leave; null: every row.</summary>
    private static async Task<RowRanges?> KeptGroups(OrcFile file, int stripe, ScalarExpr filter, bool blooms)
    {
        (Field, Field, int)[] fields = [.. file.Schema.FieldsList.Select((f, i) => (f, f, file.OrcSchema.Columns[i]))];
        OrcStripePruning pruning = OrcStripePruning.Create(file, fields, filter)!;
        OrcStripeFooter footer = await file.ReadStripeFooterAsync(stripe, false, default);
        var pieces = OrcStripe.IndexPieces(stripe, file.Footer.Stripes[stripe], footer, file.OrcSchema.Types.Length, static _ => true, static _ => true)!;
        using OrcStripe index = await file.ReadPiecesAsync(stripe, footer, pieces, null, null, null, false, default);
        return pruning.KeptGroups(index, file.RowIndexStride, blooms, file.OrcSchema.Types.Length, out _);
    }

    /// <summary>The file with its footer's writer and software version replaced (none: left out).</summary>
    internal static byte[] WithWriter(byte[] bytes, uint writer, string? version)
    {
        byte[] patched = PatchFooter(bytes, [9, 12],
            [.. Varint(9 << 3), .. Varint(writer), .. version is null ? [] : (byte[])[.. Varint(12 << 3 | 2), .. Varint((ulong)version.Length), .. System.Text.Encoding.UTF8.GetBytes(version)]]);
        using (OrcFile file = OrcFile.Open(patched))
        {
            Assert.Equal(writer, file.Footer.Writer);
            Assert.Equal(version, file.SoftwareVersion);
        }
        return patched;
    }

    /// <summary>
    /// A file with its footer written again without the fields <paramref name="dropped"/> and with
    /// <paramref name="added"/> after the others, its new length appended to the postscript (a reader takes the last
    /// value of a field); compressed, the footer is written as chunks stored as they are.
    /// </summary>
    private static byte[] PatchFooter(byte[] bytes, int[] dropped, byte[] added)
    {
        int psLength = bytes[^1];
        byte[] postScript = bytes[^(1 + psLength)..^1];
        ulong footerLength = 0, block = 256 * 1024;
        var codec = OrcCompression.None;
        var ps = new Kaminari.Sazanami.Encodings.ProtobufReader(postScript);
        while (ps.TryNext(out int field, out var type))
        {
            if (field == 1) footerLength = ps.ReadVarint();
            else if (field == 2) codec = (OrcCompression)ps.ReadUInt32();
            else if (field == 3) block = ps.ReadVarint();
            else ps.Skip(type);
        }
        int footerStart = bytes.Length - 1 - psLength - (int)footerLength;
        byte[] old = bytes[footerStart..(footerStart + (int)footerLength)];
        if (codec != OrcCompression.None)
        {
            using var scratch = new Kaminari.Sazanami.Buffers.NativeByteBuffer(0);
            old = OrcCodec.Decompress(codec, (int)block, old, scratch, "footer").ToArray();
        }
        List<byte> footer = [];
        var reader = new Kaminari.Sazanami.Encodings.ProtobufReader(old);
        int at = 0;
        while (reader.TryNext(out int field, out var type))
        {
            reader.Skip(type);
            if (!dropped.Contains(field)) footer.AddRange(old[at..reader.Position]);
            at = reader.Position;
        }
        footer.AddRange(added);
        if (codec != OrcCompression.None)
        {
            // Stored chunks: a header of the length × 2 + 1 (little-endian, 3 bytes), then the bytes as they are.
            List<byte> stored = [];
            foreach (byte[] chunk in footer.Chunk((int)block))
            {
                int header = chunk.Length * 2 + 1;
                stored.AddRange([(byte)header, (byte)(header >> 8), (byte)(header >> 16), .. chunk]);
            }
            footer = stored;
        }
        byte[] newPs = [.. postScript, .. Varint(1 << 3), .. Varint((ulong)footer.Count)];
        Assert.True(newPs.Length < 256);
        return [.. bytes[..footerStart], .. footer, .. newPs, (byte)newPs.Length];
    }

    private static byte[] Varint(ulong value)
    {
        List<byte> b = [];
        while (value >= 0x80)
        {
            b.Add((byte)(value | 0x80));
            value >>= 7;
        }
        b.Add((byte)value);
        return [.. b];
    }

    [Fact]
    public void A_dataset_rules_out_the_same_row_groups()
    {
        string folder = Path.Combine(Path.GetTempPath(), $"orc-rowgroups-{Guid.NewGuid():N}");
        Directory.CreateDirectory(folder);
        try
        {
            string a = Path.Combine(folder, "a.orc"), b = Path.Combine(folder, "b.orc");
            System.IO.File.WriteAllBytes(a, File1.Value);
            System.IO.File.WriteAllBytes(b, Write(Indexed with { StripeBytes = 64 * 1024 }, "rowgroups_stripes"));
            using OrcDataset dataset = OrcDataset.Open([a, b]);
            ScalarExpr[] filters =
            [
                Between(5500, 6200),
                B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString(S(17_345)))),
                B(BinaryOp.Eq, Col("s"), Lit(LiteralValue.NewString("k8000000000000000"))),
            ];
            foreach (ScalarExpr filter in filters)
            {
                foreach (bool filterRows in (bool[])[true, false])
                {
                    var (on, ruledOut) = Ids(filter, filterRows, prune: true);
                    var (off, none) = Ids(filter, filterRows, prune: false);
                    if (filterRows) Assert.Equal(off, on);
                    else Assert.Empty(Ids(filter, true, true).Ids.Except(on));
                    Assert.True(ruledOut > 0, $"{filter}: no row group ruled out");
                    Assert.Equal(0, none);
                }
            }

            (List<long> Ids, long RuledOut) Ids(ScalarExpr filter, bool filterRows, bool prune)
            {
                using OrcDatasetReader reader = dataset.OpenReader(new OrcReadOptions { Columns = ["id"], Filter = filter, FilterRows = filterRows, PruneRowGroups = prune });
                List<long> ids = [];
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    using (batch)
                    {
                        var id = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                        for (int r = 0; r < batch.Length; r++) ids.Add(id.GetValue(r)!.Value);
                    }
                }
                return (ids, reader.RowsInGroupsRuledOut);
            }
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    /// <summary>
    /// Over the test corpora and this library's files (the full corpus with <c>SESERAGI_ORC_CORPUS</c>): every row index
    /// gives an entry per group; every group statistic taken holds the group's values; a group holding a value is not
    /// ruled out by an equality with it (Bloom filters included), nor by a bound at it; the rows a filtered read
    /// delivers are the same with and without the row index.
    /// </summary>
    [Fact]
    public async Task Row_groups_are_ruled_out_only_without_a_row_the_filter_keeps()
    {
        List<string> failures = [];
        Dictionary<string, int> told = new(StringComparer.Ordinal);
        long lookups = 0, ruledOut = 0, ruledOutByBlooms = 0, differentials = 0;
        List<(string Name, Func<OrcFile> Open)> files = [.. OrcStripePruningTests.Files().Select(p => (Path.GetFileName(p), (Func<OrcFile>)(() => OrcFile.Open(p))))];
        byte[] ours = File1.Value, oursStripes = Write(Indexed with { StripeBytes = 64 * 1024, Compression = OrcCompression.Snappy }, "rowgroups_snappy");
        files.Add(("ours zstd", () => OrcFile.Open(ours)));
        files.Add(("ours snappy stripes", () => OrcFile.Open(oursStripes)));
        foreach (var (name, open) in files)
        {
            OrcFile file;
            try
            {
                file = open();
            }
            catch (OrcFormatException)
            {
                continue; // damaged or encrypted on purpose
            }
            using (file)
            {
                if (file.RowIndexStride <= 0) continue;
                OrcReader reader;
                try
                {
                    reader = file.OpenReader();
                }
                catch (Exception e) when (e is OrcFormatException or ArgumentException)
                {
                    continue;
                }
                using (reader)
                {
                    (Field, Field, int)[] fields = [.. file.Schema.FieldsList.Select((f, i) => (f, f, file.OrcSchema.Columns[i]))];
                    OrcStripePruning? any = fields.Select(f => OrcStripePruning.Create(file, fields,
                        ScalarExpr.NewUnary(UnaryOp.IsNotNull, Col(f.Item1.Name)))).FirstOrDefault(p => p is not null);
                    if (any is null) continue;
                    var leaves = any.Leaves.ToArray();
                    bool blooms = OrcStripePruning.TrustsBlooms(file.Footer.Writer, file.Footer.SoftwareVersion);
                    List<ScalarExpr> candidates = [];
                    for (int s = 0; s < file.StripeCount; s++)
                    {
                        RecordBatch? batch;
                        try
                        {
                            batch = await reader.ReadStripeAsync(s, long.MaxValue, false, default);
                        }
                        catch (OrcFormatException)
                        {
                            break;
                        }
                        if (batch is null) continue;
                        using (batch)
                        {
                            long stride = file.RowIndexStride;
                            int groups = (int)((file.StripeRows(s) + stride - 1) / stride);
                            OrcStripeFooter footer = await file.ReadStripeFooterAsync(s, false, default);
                            var pieces = OrcStripe.IndexPieces(s, file.Footer.Stripes[s], footer, file.OrcSchema.Types.Length, static _ => true, static _ => true);
                            if (pieces is not { Length: > 0 }) continue;
                            using OrcStripe index = await file.ReadPiecesAsync(s, footer, pieces, null, null, null, false, default);
                            var statistics = new Dictionary<int, OrcColumnStatistics?[]>();
                            foreach (int column in leaves.Select(static l => l.Column).Distinct())
                            {
                                if (!index.Has(column, OrcStreamKind.RowIndex)) continue;
                                using var scratch = new Kaminari.Sazanami.Buffers.NativeByteBuffer(0, pooled: true);
                                OrcColumnStatistics?[] entries = OrcProto.RowIndex(index.Stream(column, OrcStreamKind.RowIndex, scratch));
                                if (entries.Length != groups) failures.Add($"{name} stripe {s} column {column}: {entries.Length} row index entries, {groups} groups");
                                else statistics[column] = entries;
                            }
                            for (int l = 0; l < leaves.Length; l++)
                            {
                                if (!statistics.TryGetValue(leaves[l].Column, out OrcColumnStatistics?[]? entries)) continue;
                                string kind = OrcStripePruningTests.Kind(leaves[l].Type, file.OrcSchema.Types[leaves[l].Column].Kind);
                                for (int g = 0; g < groups; g++)
                                {
                                    int start = (int)(g * stride), count = (int)Math.Min(stride, batch.Length - start);
                                    if (entries[g] is not { } entry) continue;
                                    var all = new OrcColumnStatistics[file.OrcSchema.Types.Length];
                                    all[leaves[l].Column] = entry;
                                    if (!any.TryGetLeaf(l, all, count, out LeafStatistics stats)) continue;
                                    told[kind] = told.GetValueOrDefault(kind) + 1;
                                    if (OrcStripePruningTests.Check(batch, leaves[l].Path, leaves[l].Type, stats, start, count) is { } failure)
                                        failures.Add($"{name} stripe {s} group {g} {string.Join('.', leaves[l].Path)} ({kind}): {failure}");
                                }
                            }
                            // Lookups of values the groups hold (a few groups of a stripe, the first value of each found).
                            for (int l = 0; l < leaves.Length; l++)
                            {
                                IArrowArray? array = batch.Schema.GetFieldIndex(leaves[l].Path[0]) is int c and >= 0 ? batch.Column(c) : null;
                                if (array is null) continue;
                                for (int g = 0; g < groups; g += Math.Max(1, groups / 8))
                                {
                                    int start = (int)(g * stride), end = (int)Math.Min(start + stride, batch.Length);
                                    for (int row = start + (end - start) / 3; row < end; row++)
                                    {
                                        if (Literal(array, leaves[l].Path, row) is not { } value) continue;
                                        ScalarExpr leaf = leaves[l].Path.Length == 1 ? Col(leaves[l].Path[0]) : Field(leaves[l].Path[0], leaves[l].Path[1]);
                                        foreach (BinaryOp op in (BinaryOp[])[BinaryOp.Eq, BinaryOp.GtEq, BinaryOp.LtEq])
                                        {
                                            if (leaves[l].Path.Length > 2) break;
                                            OrcStripePruning? pruning = OrcStripePruning.Create(file, fields, B(op, leaf, Lit(value)));
                                            if (pruning is null) continue;
                                            lookups++;
                                            candidates.Add(B(op, leaf, Lit(value)));
                                            RowRanges? kept = pruning.KeptGroups(index, stride, blooms, file.OrcSchema.Types.Length, out int none);
                                            RowRanges? statsOnly = pruning.KeptGroups(index, stride, false, file.OrcSchema.Types.Length, out int byStats);
                                            ruledOut += none;
                                            ruledOutByBlooms += none - byStats;
                                            if (kept is not null && !kept.Contains(row))
                                                failures.Add($"{name} stripe {s} group {g} row {row}: {string.Join('.', leaves[l].Path)} {op} {value} ruled out");
                                        }
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    // Reads of a spread of the lookups, with the row index and without, blocking and not: the same rows
                    // delivered (numbered as in the file); rows not filtered, those of the groups left, the kept among them.
                    ScalarExpr[] chosen = [.. candidates.Where((_, i) => i % Math.Max(1, candidates.Count / 10) == 0).Take(10)];
                    try
                    {
                        for (int i = 0; i < chosen.Length; i++)
                        {
                            bool useAsync = i % 2 == 1;
                            var (off, exact) = await Delivered(file, chosen[i], filterRows: true, prune: false, useAsync);
                            if (!exact) continue;
                            var (on, _) = await Delivered(file, chosen[i], filterRows: true, prune: true, useAsync);
                            var (unfiltered, _) = await Delivered(file, chosen[i], filterRows: false, prune: true, useAsync);
                            differentials++;
                            if (!on.SequenceEqual(off)) failures.Add($"{name} {chosen[i]}: {on.Count} rows delivered with the row index, {off.Count} without");
                            else if (off.Except(unfiltered).Any()) failures.Add($"{name} {chosen[i]}: rows kept missing from the groups delivered");
                        }
                    }
                    catch (OrcFormatException)
                    {
                        // a value its type cannot hold: not this test's
                    }
                }
            }
        }
        Assert.True(failures.Count == 0, string.Join('\n', failures.Take(30)));
        Assert.True(differentials > 30, $"{differentials} reads compared");
        foreach (string kind in (string[])["integer", "floating", "string", "date"])
            Assert.True(told.GetValueOrDefault(kind) > 0, $"no {kind} group bound checked: {string.Join(", ", told.Select(p => $"{p.Key} {p.Value}"))}");
        Assert.True(ruledOut > 100 && ruledOutByBlooms > 50, $"{lookups} lookups ruled out {ruledOut} groups, {ruledOutByBlooms} by Bloom filters");
    }

    /// <summary>The numbers of the rows a filtered read of every row delivers, and whether it filters exactly.</summary>
    private static async Task<(List<long> Rows, bool Exact)> Delivered(OrcFile file, ScalarExpr filter, bool filterRows, bool prune, bool useAsync)
    {
        using OrcReader reader = file.OpenReader(new OrcReadOptions
        {
            Columns = [], RowIndexColumn = "\u0001row", Filter = filter, FilterRows = filterRows, PruneRowGroups = prune,
        });
        List<long> rows = [];
        if (useAsync)
        {
            await foreach (RecordBatch batch in reader.ReadBatchesAsync()) Take(batch);
        }
        else
        {
            foreach (RecordBatch batch in reader.ReadBatches()) Take(batch);
        }
        return (rows, reader.FiltersExactly);

        void Take(RecordBatch batch)
        {
            using (batch)
            {
                var numbers = (Int64Array)batch.Column(0);
                for (int r = 0; r < batch.Length; r++) rows.Add(numbers.GetValue(r)!.Value);
            }
        }
    }

    /// <summary>The value at a leaf of a row as an IR literal (null: null, NaN, or a type not looked up here).</summary>
    private static LiteralValue? Literal(IArrowArray array, string[] path, int row)
    {
        for (int depth = 1; depth < path.Length; depth++)
        {
            var st = (StructArray)array;
            if (st.IsNull(row)) return null;
            array = st.Fields[((StructType)st.Data.DataType).GetFieldIndex(path[depth])];
        }
        if (array.IsNull(row)) return null;
        return array switch
        {
            Int8Array a => LiteralValue.NewInt64(a.GetValue(row)!.Value),
            Int16Array a => LiteralValue.NewInt64(a.GetValue(row)!.Value),
            Int32Array a => LiteralValue.NewInt64(a.GetValue(row)!.Value),
            Int64Array a => LiteralValue.NewInt64(a.GetValue(row)!.Value),
            FloatArray a when !float.IsNaN(a.GetValue(row)!.Value) => LiteralValue.NewFloat64(a.GetValue(row)!.Value),
            DoubleArray a when !double.IsNaN(a.GetValue(row)!.Value) => LiteralValue.NewFloat64(a.GetValue(row)!.Value),
            StringArray a => LiteralValue.NewString(a.GetString(row)),
            Date32Array a => LiteralValue.NewDate(DateOnly.FromDayNumber(new DateOnly(1970, 1, 1).DayNumber + a.GetValue(row)!.Value)),
            _ => null,
        };
    }
}
