using System.Numerics;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The statistics the ORC writer stores, read back by the reader, and the rules ORC Java follows that they mirror
/// (checked against ORC Java's own statistics of the same rows with StatsTwin.java): string bounds cut past 1024 bytes
/// on a character's end, the upper one raised to the next code point; sums dropped on overflow, decimal sums rounded as
/// HiveDecimal rounds; NaN compared as Java compares it; timestamps' nanoseconds left out at their defaults; the
/// writer's result equal to what the footer holds; stripe statistics merged into the file's.
/// </summary>
public class OrcWriterStatisticsTests
{
    private static (OrcColumnStatistics[] File, OrcWriteResult Result, byte[] Bytes) Statistics(string name, RecordBatch batch, OrcWriteOptions? options = null)
    {
        var (bytes, result) = OrcWriterTests.Write(name, options ?? new OrcWriteOptions(), batch);
        using OrcFile file = OrcFile.Open(bytes);
        return (file.FileStatistics, result, bytes);
    }

    [Fact]
    public void Strings_longer_than_1024_bytes_keep_cut_bounds()
    {
        string head = new('a', 1022);
        // 1022 + "é" (2 bytes) reaches 1024 exactly; + "日" (3 bytes) would cross it: cut before.
        string[] values = [head + "é" + "zzz", head + "日本", "b", head + "\U0010FFFF\U0010FFFF", "m" + new string('q', 2000)];
        RecordBatch batch = Batch(("s", Strings(values), true));
        var (stats, _, _) = Statistics("long_strings", batch);
        OrcColumnStatistics s = stats[1];
        Assert.Null(s.StringMin);
        Assert.Null(s.StringMax);
        Assert.Equal(Encoding.UTF8.GetBytes(head + "é"), s.StringLower);
        // The least value cut: its first 1024 bytes. The greatest ("m" + q…) cut to 1024 bytes, its last character raised.
        Assert.Equal(Encoding.UTF8.GetBytes("m" + new string('q', 1022) + "r"), s.StringUpper);
        foreach (string v in values)
        {
            byte[] bytes = Encoding.UTF8.GetBytes(v);
            Assert.True(s.StringLower.AsSpan().SequenceCompareTo(bytes) <= 0);
            Assert.True(s.StringUpper.AsSpan().SequenceCompareTo(bytes) >= 0);
        }
        // An upper bound whose kept prefix ends in U+10FFFF: the character before it raised.
        string last = new string('a', 1020) + "\U0010FFFF" + "zz";
        Assert.Equal(Encoding.UTF8.GetBytes(new string('a', 1019) + "b"), OrcStatisticsBuilder.UpperBound(Encoding.UTF8.GetBytes(last)));
        var (lastStats, _, _) = Statistics("long_string_max", Batch(("s", Strings([last, "a"]), true)));
        Assert.Equal(Encoding.UTF8.GetBytes(new string('a', 1019) + "b"), lastStats[1].StringUpper);
        // No character of the kept prefix has a successor (all U+10FFFF, or bytes that are not UTF-8): the prefix and 0xFF.
        byte[] tops = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("\U0010FFFF", 275)));
        Assert.Equal([.. tops.AsSpan(0, 1024), (byte)0xFF], OrcStatisticsBuilder.UpperBound(tops));
        byte[] invalid = Enumerable.Repeat((byte)0xFF, 1100).ToArray();
        Assert.Equal([.. invalid.AsSpan(0, 1024), (byte)0xFF], OrcStatisticsBuilder.UpperBound(invalid));
        // Short strings keep exact bounds.
        var (shortStats, _, _) = Statistics("short_strings", Batch(("s", Strings(["b", "", null, "é"]), true)));
        Assert.Equal(""u8.ToArray(), shortStats[1].StringMin);
        Assert.Equal("é"u8.ToArray(), shortStats[1].StringMax);
        Assert.Null(shortStats[1].StringLower);
    }

    [Fact]
    public async Task Dictionary_encoded_strings_keep_the_bounds_their_values_give_in_order()
    {
        // A cut lower bound (1022 bytes: the next character would cross 1024) and a value between it and the value it
        // was cut from: first the long value, then the short one, the cut bound stays; the other way round, the short
        // one does. Repeated (a dictionary stripe), the bounds are those the values give one after another.
        string cut = new string('a', 1022) + "日本", between = new string('a', 1022) + "é", high = "zz" + new string('y', 1100);
        foreach (string[] order in (string[][])[[cut, between, high], [between, cut, high], [high, between, cut]])
        {
            string[] values = [.. Enumerable.Range(0, 30).Select(i => order[i % 3])];
            var (stats, _, bytes) = Statistics("dictionary_bounds", Batch(("s", Strings(values), false)));
            using var expected = new OrcStatisticsBuilder(OrcStatisticsKind.String);
            foreach (string v in values) expected.AddString(Encoding.UTF8.GetBytes(v));
            OrcColumnStatistics want = expected.ToStatistics(), got = stats[1];
            Assert.Equal(want.StringMin, got.StringMin);
            Assert.Equal(want.StringMax, got.StringMax);
            Assert.Equal(want.StringLower, got.StringLower);
            Assert.Equal(want.StringUpper, got.StringUpper);
            Assert.Equal(want.Values, got.Values);
            using OrcFile file = OrcFile.Open(bytes);
            using OrcStripe stripe = await file.ReadStripeAsync(0, static _ => true, false, default);
            Assert.Equal(OrcEncodingKind.DictionaryV2, stripe.Encoding(1));
        }
    }

    [Fact]
    public void Doubles_compare_NaN_as_ORC_Java_does()
    {
        // A NaN first stays the minimum and maximum (nothing compares below or above it); later, it changes nothing.
        var (first, firstResult, _) = Statistics("nan_first", Batch(("d", Fixed<double>(DoubleType.Default, [double.NaN, 1.5, -2, double.NaN]), true)));
        Assert.True(double.IsNaN(first[1].DoubleMin!.Value));
        Assert.True(double.IsNaN(first[1].DoubleMax!.Value));
        // What the file does not keep, for Iceberg's metrics: the NaN values, the others' range.
        Assert.Equal(2ul, firstResult.NanCounts[1]);
        Assert.Equal((-2d, 1.5), firstResult.NumberRanges[1]);
        Assert.Null(firstResult.NumberRanges[0]);
        var (_, allNaN, _) = Statistics("nan_only", Batch(("d", Fixed<double>(DoubleType.Default, [double.NaN]), true)));
        Assert.Equal((1ul, ((double, double)?)null), (allNaN.NanCounts[1], allNaN.NumberRanges[1]));
        var (later, _, _) = Statistics("nan_later", Batch(("d", Fixed<double>(DoubleType.Default, [1.5, double.NaN, -2, -0.0]), true)));
        Assert.Equal((-2d, 1.5), (later[1].DoubleMin, later[1].DoubleMax));
        var (zeros, zeroResult, _) = Statistics("signed_zeros", Batch(("f", Fixed<float>(FloatType.Default, [0f, -0f]), true)));
        Assert.Equal(0d, zeros[1].DoubleMin);
        Assert.False(double.IsNegative(zeros[1].DoubleMin!.Value)); // the first of equal values stays
        // In the range Iceberg takes, -0.0 lies below 0.0.
        Assert.True(double.IsNegative(zeroResult.NumberRanges[1]!.Value.Min));
        Assert.False(double.IsNegative(zeroResult.NumberRanges[1]!.Value.Max));
    }

    [Fact]
    public void Sums_are_dropped_on_overflow_and_decimal_sums_rounded_as_HiveDecimal_rounds()
    {
        var ints = new OrcStatisticsBuilder(OrcStatisticsKind.Integer);
        ints.Add(long.MaxValue);
        ints.Add(1);
        Assert.Null(Sum(ints, 2));
        var fine = new OrcStatisticsBuilder(OrcStatisticsKind.Integer);
        fine.Add(long.MaxValue);
        fine.Add(long.MinValue);
        Assert.Equal("-1", Sum(fine, 2));

        Int128 max = Int128.Parse("99999999999999999999999999999999999999");
        // Exact below 38 digits; trailing zeros dropped.
        Assert.Equal((new BigInteger(15), 1), OrcStatisticsBuilder.HiveAdd(100, 2, 50, 2));
        // 10^38 at scale 10: 39 digits; the trailing zeros dropped first, it fits.
        Assert.Equal((BigInteger.Pow(10, 28), 0), OrcStatisticsBuilder.HiveAdd((BigInteger)max, 10, 1, 10));
        // Past 38 digits the fraction is rounded half up (away from zero).
        Assert.Equal((BigInteger.Parse("19999999999999999999999999999999999999"), 9),
            OrcStatisticsBuilder.HiveAdd((BigInteger)max, 10, (BigInteger)max - 4, 10));
        Assert.Equal((new BigInteger(-2), 0), OrcStatisticsBuilder.HiveAdd(-15, 1, -5, 1));
        // A whole part past 38 digits: no sum.
        Assert.Null(OrcStatisticsBuilder.HiveAdd((BigInteger)max, 0, 1, 0));

        var decimals = new OrcStatisticsBuilder(OrcStatisticsKind.Decimal);
        decimals.AddDecimal(max, 10);
        decimals.AddDecimal(max, 10);
        Assert.Equal("\"20000000000000000000000000000\"", Sum(decimals, 6));
        decimals.AddDecimal(-max, 10);
        Assert.Equal("\"10000000000000000000000000000\"", Sum(decimals, 6));
        var noSum = new OrcStatisticsBuilder(OrcStatisticsKind.Decimal);
        noSum.AddDecimal(max, 0);
        noSum.AddDecimal(1, 0);
        Assert.Null(Sum(noSum, 6));
    }

    /// <summary>The sum a builder writes in its typed member (field <paramref name="member"/> of ColumnStatistics), as text; null when it writes none.</summary>
    [Fact]
    public void Values_added_at_once_and_stripes_merged_give_the_statistics_of_values_one_by_one()
    {
        // Integers in batches (the first value of the first batch starting the sum; overflow inside a later batch, up
        // and down) against Add(long) value by value.
        var random = new Random(17);
        long[][] integerCases =
        [
            [.. Enumerable.Range(0, 300).Select(_ => random.NextInt64(-1_000_000, 1_000_000))],
            [5, 7, long.MaxValue - 20, 3, 9, 11, -4],
            [-5, long.MinValue + 10, -3, -9, 2],
        ];
        foreach (long[] values in integerCases)
        {
            using var one = new OrcStatisticsBuilder(OrcStatisticsKind.Integer);
            using var batched = new OrcStatisticsBuilder(OrcStatisticsKind.Integer);
            foreach (long v in values) one.Add(v);
            for (int at = 0; at < values.Length; at += 3) batched.AddIntegers(values.AsSpan(at, Math.Min(3, values.Length - at)));
            Assert.Equal(Serialized(one), Serialized(batched));
        }

        // Strings counted per batch, bounds per value, against AddString value by value; then two stripes merged
        // against one builder over all their values (bounds of at most 1024 bytes: exact, whatever the order).
        string[] strings = [.. Enumerable.Range(0, 200).Select(_ => new string((char)('a' + random.Next(26)), random.Next(0, 30)) + random.Next(1000))];
        using var each = new OrcStatisticsBuilder(OrcStatisticsKind.String);
        using var counted = new OrcStatisticsBuilder(OrcStatisticsKind.String);
        foreach (string s in strings) each.AddString(Encoding.UTF8.GetBytes(s));
        counted.AddStrings(strings.Length, strings.Sum(static s => (long)Encoding.UTF8.GetByteCount(s)));
        foreach (string s in strings) counted.AddStringBound(Encoding.UTF8.GetBytes(s));
        Assert.Equal(Serialized(each), Serialized(counted));
        Assert.Equal(strings.Sum(static s => (long)Encoding.UTF8.GetByteCount(s)).ToString(System.Globalization.CultureInfo.InvariantCulture), Sum(counted, 4));
        foreach (int cut in (int[])[0, 1, 77, 199])
        {
            using var merged = new OrcStatisticsBuilder(OrcStatisticsKind.String);
            using var first = new OrcStatisticsBuilder(OrcStatisticsKind.String);
            using var second = new OrcStatisticsBuilder(OrcStatisticsKind.String);
            foreach (string s in strings[..cut]) first.AddString(Encoding.UTF8.GetBytes(s));
            foreach (string s in strings[cut..]) second.AddString(Encoding.UTF8.GetBytes(s));
            merged.Merge(first);
            merged.Merge(second);
            Assert.Equal(Serialized(each), Serialized(merged));
        }

        static byte[] Serialized(OrcStatisticsBuilder builder)
        {
            using var output = new NativeBufferWriter();
            builder.Write(new ProtobufWriter(output), 1);
            return output.WrittenSpan.ToArray();
        }
    }

    private static string? Sum(OrcStatisticsBuilder builder, int member)
    {
        using var output = new NativeBufferWriter();
        builder.Write(new ProtobufWriter(output), 1);
        var outer = new ProtobufReader(output.WrittenSpan);
        Assert.True(outer.TryNext(out _, out _));
        var statistics = new ProtobufReader(outer.ReadBytes());
        while (statistics.TryNext(out int field, out var type))
        {
            if (field != member)
            {
                statistics.Skip(type);
                continue;
            }
            var typed = new ProtobufReader(statistics.ReadBytes());
            while (typed.TryNext(out int f, out var t))
            {
                if (f != 3)
                {
                    typed.Skip(t);
                    continue;
                }
                return t == ProtobufWireType.Varint ? typed.ReadSInt64().ToString(System.Globalization.CultureInfo.InvariantCulture) : $"\"{Encoding.UTF8.GetString(typed.ReadBytes())}\"";
            }
            return null;
        }
        return null;
    }

    [Fact]
    public void Timestamp_nanoseconds_are_left_out_at_their_defaults()
    {
        // Minimum 1 ms + 0 ns (left out); maximum 2 ms + 999999 ns (left out).
        var (stats, _, _) = Statistics("ts_nanos_defaults", Batch(("t", Fixed<long>(new TimestampType(TimeUnit.Nanosecond, "UTC"), [1_000_000L, 2_999_999L]), true)));
        Assert.Equal((1L, 2L), (stats[1].TimestampMinUtc, stats[1].TimestampMaxUtc));
        Assert.Null(stats[1].TimestampMinNanos);
        Assert.Null(stats[1].TimestampMaxNanos);
        // Minimum 1 ms + 1 ns; maximum 2 ms + 0 ns: both written, plus one.
        var (other, _, _) = Statistics("ts_nanos_set", Batch(("t", Fixed<long>(new TimestampType(TimeUnit.Nanosecond, "UTC"), [1_000_001L, 2_000_000L]), true)));
        Assert.Equal((2, 1), (other[1].TimestampMinNanos, other[1].TimestampMaxNanos));
    }

    [Fact]
    public async Task The_writers_result_is_what_the_footer_holds_and_the_file_merges_its_stripes()
    {
        RecordBatch batch = OrcWriterTests.Everything(40_000, 21);
        var (bytes, result) = OrcWriterTests.Write("merged", new OrcWriteOptions { StripeBytes = 32 * 1024 }, batch);
        using OrcFile file = OrcFile.Open(bytes);
        Assert.True(file.StripeCount > 2);
        Assert.Equal(file.FileStatistics.Length, result.Statistics.Length);
        for (int c = 0; c < result.Statistics.Length; c++) Assert.Equal(Render(file.FileStatistics[c]), Render(result.Statistics[c]));
        OrcColumnStatistics[][] stripes = await file.ReadStripeStatisticsAsync(false, default);
        Assert.Equal(file.StripeCount, stripes.Length);
        for (int c = 0; c < result.Statistics.Length; c++)
        {
            OrcColumnStatistics whole = file.FileStatistics[c];
            Assert.Equal(whole.Values, (ulong)stripes.Sum(s => (long)s[c].Values!.Value));
            Assert.Equal(whole.HasNull, stripes.Any(s => s[c].HasNull == true));
            if (whole.IntMin is long min) Assert.Equal(min, stripes.Where(s => s[c].IntMin.HasValue).Min(s => s[c].IntMin!.Value));
            if (whole.IntMax is long max) Assert.Equal(max, stripes.Where(s => s[c].IntMax.HasValue).Max(s => s[c].IntMax!.Value));
        }
        // Every column's streams counted once: the columns' bytes are the stripes' data.
        Assert.Equal(result.Stripes.Sum(static s => (long)s.DataLength), result.ColumnBytes.Sum(static b => (long)b));
    }

    private static string Render(OrcColumnStatistics s) => string.Join(", ",
        s.Values, s.HasNull, s.IntMin, s.IntMax, s.DoubleMin, s.DoubleMax, Hex(s.StringMin), Hex(s.StringMax), Hex(s.StringLower), Hex(s.StringUpper),
        s.Buckets is null ? "" : string.Join('/', s.Buckets), s.DecimalMin, s.DecimalMax, s.DateMin, s.DateMax, s.TimestampMinUtc, s.TimestampMaxUtc,
        s.TimestampMinNanos, s.TimestampMaxNanos);

    private static string Hex(byte[]? b) => b is null ? "-" : Convert.ToHexString(b);

    [Fact]
    public void The_dataset_format_writes_ranges_measures_and_completes_with_the_result()
    {
        RecordBatch batch = OrcWriterTests.Everything(5000, 5);
        var format = new OrcFileFormat(new OrcWriteOptions { StripeBytes = 16 * 1024 });
        format.Prepare(batch.Schema, sideBySide: false, threads: 1, measured: true);
        using var stream = new MemoryStream();
        DatasetFileWriter writer = format.Open(stream);
        long last = 0;
        for (int start = 0; start < batch.Length; start += 700)
        {
            writer.Write(batch, start, Math.Min(700, batch.Length - start));
            long bytes = writer.Bytes(long.MaxValue);
            Assert.True(bytes >= last, "the measure only grows");
            last = bytes;
            Assert.True(writer.HeldBytes > 0);
        }
        var result = (OrcWriteResult)writer.Complete()!;
        Assert.Equal(5000, result.Rows);
        Assert.Equal(stream.Length, result.Length);
        Assert.True(last <= stream.Length + 64 * 1024, $"measured {last}, wrote {stream.Length}");
        Assert.Equal(".orc", format.Extension);
        Assert.Equal(OrcWriterTests.Expected(batch), OrcWriterTests.Read(stream.ToArray(), batch.Schema));
    }
}
