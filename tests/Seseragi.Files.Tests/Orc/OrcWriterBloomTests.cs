using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.OrcWriterTests;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The Bloom filters the ORC writer writes for the columns <see cref="OrcWriteOptions.BloomFilterColumns"/> names: per
/// stripe and column a BLOOM_FILTER_UTF8 stream right after the column's ROW_INDEX, a filter per row group, the
/// column's encoding marked (bloomEncoding 1). Names, layout and sizes are ORC Java 2.2.1's (NameFacts.java,
/// BloomFacts.java of the step-4 probes); the bits of every filter are checked by ORC Java rebuilding each group's
/// filter from the values it reads (BloomFacts.java dump over the files these tests leave with SESERAGI_ORC_WRITE_OUT).
/// </summary>
public class OrcWriterBloomTests
{
    private static readonly OrcWriteOptions Stride1000 = new() { Compression = OrcCompression.None, RowIndexStride = 1000, BloomFilterFpp = 0.05 };

    /// <summary>The filters of a column in a stripe: hash functions and bitset per group.</summary>
    private static List<(int HashFunctions, byte[] Bitset)> Filters(byte[] bytes, int stripe, int column)
    {
        using OrcFile file = OrcFile.Open(bytes);
        using OrcStripe read = file.ReadStripeAsync(stripe, static _ => true, false, default).AsTask().GetAwaiter().GetResult();
        long at = (long)file.Footer.Stripes[stripe].Offset;
        ReadOnlySpan<byte> raw = default;
        bool found = false;
        foreach (OrcStreamInfo stream in read.Footer.Streams)
        {
            if (stream.Kind == OrcStreamKind.BloomFilterUtf8 && stream.Column == column)
            {
                raw = bytes.AsSpan((int)at, (int)stream.Length);
                found = true;
            }
            at += (long)stream.Length;
        }
        Assert.True(found, $"no BLOOM_FILTER_UTF8 stream of column {column} in stripe {stripe}");
        using var scratch = new NativeByteBuffer(0, pooled: true);
        ReadOnlySpan<byte> index = OrcCodec.Decompress(file.PostScript.Compression, file.CompressionBlockSize, raw, scratch, "bloom filters");
        List<(int, byte[])> filters = [];
        var reader = new ProtobufReader(index);
        while (reader.TryNext(out int field, out ProtobufWireType _))
        {
            Assert.Equal(1, field);
            var filter = new ProtobufReader(reader.ReadBytes());
            int functions = 0;
            byte[] bitset = [];
            while (filter.TryNext(out int f, out ProtobufWireType t))
            {
                if (f == 1) functions = (int)filter.ReadUInt32();
                else if (f == 3) bitset = filter.ReadBytes().ToArray();
                else Assert.Fail($"BloomFilter field {f} written");
            }
            filters.Add((functions, bitset));
        }
        return filters;
    }

    private static OrcStripeFooter Footer(byte[] bytes, int stripe)
    {
        using OrcFile file = OrcFile.Open(bytes);
        using OrcStripe read = file.ReadStripeAsync(stripe, static _ => true, false, default).AsTask().GetAwaiter().GetResult();
        return read.Footer;
    }

    // The filter ORC Java builds for a group of values (as the given adds record them), as its bytes.
    private static byte[] FilterOf(Action<HiveBloomFilter> add, long entries = 1000, double fpp = 0.05)
    {
        using var filter = new HiveBloomFilter(entries, fpp);
        add(filter);
        byte[] bytes = new byte[filter.ByteCount];
        filter.CopyTo(bytes);
        return bytes;
    }

    private static readonly Schema Names1 = new([
        new Field("a", Int32Type.Default, true),
        new Field("st", new StructType([new Field("a", Int32Type.Default, true), new Field("Bx", StringType.Default, true)]), true),
        new Field("li", new ListType(new Field("item", new StructType([new Field("q", Int32Type.Default, true)]), true)), true),
        new Field("m", new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true)), true),
        new Field("x.y", Int32Type.Default, true),
        new Field("1", Int32Type.Default, true)], null);

    private static readonly Schema Names2 = new([new Field("A", Int32Type.Default, true), new Field("a", Int32Type.Default, true)], null);

    private static readonly Schema Names3 = new([
        new Field("my col", Int32Type.Default, true),
        new Field("x.y", Int32Type.Default, true),
        new Field("st", new StructType([new Field("B", Int32Type.Default, true), new Field("b", Int32Type.Default, true)]), true),
        new Field("a`b", Int32Type.Default, true),
        new Field("é", Int32Type.Default, true)], null);

    // ORC Java's OrcUtils.includeColumns on the same trees (names.out, names2.out of NameFacts*.java).
    [Theory]
    [InlineData(1, "*", "0 1 2 3 4 5 6 7 8 9 10 11 12")]
    [InlineData(1, "a", "1")]
    [InlineData(1, "A", "1")]
    [InlineData(1, "st.a", "3")]
    [InlineData(1, "ST.bx", "4")]
    [InlineData(1, "st.nosuch", "")]
    [InlineData(1, "nosuch.a", "")]
    [InlineData(1, "st.a.b", "3")]
    [InlineData(1, "st", "2 3 4")]
    [InlineData(1, "li", "5 6 7")]
    [InlineData(1, "li._elem.q", "5 6 7")]
    [InlineData(1, "li.q", "5 6 7")]
    [InlineData(1, "m._value", "8 9 10")]
    [InlineData(1, "x.y", "")]
    [InlineData(1, "`x.y`", "")]
    [InlineData(1, "1", "12")]
    [InlineData(1, "0", "")]
    [InlineData(1, " a , m ", "1 8 9 10")]
    [InlineData(1, "a;b", "")]
    [InlineData(1, "*,a", "1")]
    [InlineData(1, "", "")]
    [InlineData(2, "a", "1")]
    [InlineData(2, "A", "1")]
    [InlineData(2, "`a`", "")]
    [InlineData(3, "my col", "1")]
    [InlineData(3, "`my col`", "")]
    [InlineData(3, "st.b", "4")]
    [InlineData(3, "st.`b`", "")]
    [InlineData(3, "st . b", "")]
    [InlineData(3, "st.", "3 4 5")]
    [InlineData(3, ".st", "")]
    [InlineData(3, "st..b", "")]
    [InlineData(3, ".", "0 1 2 3 4 5 6 7")]
    [InlineData(3, "..", "0 1 2 3 4 5 6 7")]
    [InlineData(3, "a`b", "6")]
    [InlineData(3, "É", "7")]
    [InlineData(3, " * ", "")]
    [InlineData(3, "*,", "")]
    [InlineData(3, "st.b,", "4")]
    [InlineData(3, ",", "")]
    public void Names_select_columns_as_ORC_Java_does(int schema, string names, string ids)
    {
        OrcWriteSchema tree = OrcWriteSchema.Of(schema switch { 1 => Names1, 2 => Names2, _ => Names3 });
        bool[] selected = tree.ColumnsNamed(names);
        Assert.Equal(tree.Nodes.Count, selected.Length);
        Assert.Equal(ids, string.Join(' ', Enumerable.Range(0, selected.Length).Where(c => selected[c])));
    }

    [Fact]
    public void Each_group_gets_the_filter_of_its_values_after_its_row_index()
    {
        const int rows = 4500;
        long?[] ints = [.. Enumerable.Range(0, rows).Select(static i => i % 11 == 0 ? null : (long?)(i * 3))];
        string[] distinct = [.. Enumerable.Range(0, rows).Select(static i => "u" + i * 7919L)]; // direct from the first group's end
        string[] repeated = [.. Enumerable.Range(0, rows).Select(static i => "v" + i % 20)];       // dictionary-encoded
        double?[] floats = [.. Enumerable.Range(0, rows).Select(static i => i switch { 5 => -0.0, 6 => double.NaN, _ when i % 17 == 0 => null, _ => (double?)(i * 0.1f) })];
        int[] offsets = [.. Enumerable.Range(0, rows + 1).Select(static i => i / 2 * 3 + (i % 2) * 1)]; // lengths 1, 2, 1, 2, ...
        var listType = new ListType(new Field("item", Int64Type.Default, true));
        var structType = new StructType([new Field("x", Int32Type.Default, true)]);
        var b = new BooleanArray.Builder();
        for (int i = 0; i < rows; i++) b.Append(i % 3 == 0);
        RecordBatch batch = Batch(
            ("i", Fixed(Int64Type.Default, ints), true),
            ("su", Strings(distinct), false),
            ("sd", Strings(repeated), false),
            ("f", Fixed(FloatType.Default, [.. floats.Select(static d => d is double v ? (float?)v : null)]), true),
            ("li", List(listType, offsets, Fixed(Int64Type.Default, [.. Enumerable.Range(0, offsets[^1]).Select(static i => (long?)i)]), [.. Enumerable.Repeat(true, rows)]), false),
            ("st", Struct(structType, [Fixed(Int32Type.Default, [.. Enumerable.Range(0, rows).Select(static i => (int?)i)])], [.. Enumerable.Repeat(true, rows)]), false),
            ("b", b.Build(), false));
        var (bytes, result) = Write("bloom_groups", Stride1000 with { BloomFilterColumns = "*" }, batch);
        Assert.Equal(ArrowRender.Rows(batch), Read(bytes));
        Assert.Single(result.Stripes);

        OrcStripeFooter footer = Footer(bytes, 0);
        // ROW_INDEX then BLOOM_FILTER_UTF8 per column, in column order, ahead of the data streams
        (OrcStreamKind, int)[] index = [.. footer.Streams.Where(static s => s.Kind is OrcStreamKind.RowIndex or OrcStreamKind.BloomFilterUtf8).Select(static s => (s.Kind, s.Column))];
        Assert.Equal([.. Enumerable.Range(0, 10).SelectMany(static c => (List<(OrcStreamKind, int)>)[(OrcStreamKind.RowIndex, c), (OrcStreamKind.BloomFilterUtf8, c)])], index);
        Assert.Equal(20, footer.Streams.TakeWhile(static s => s.Kind is OrcStreamKind.RowIndex or OrcStreamKind.BloomFilterUtf8).Count());
        Assert.All(footer.Encodings, static e => Assert.Equal(1u, e.BloomEncoding));
        Assert.Equal(OrcEncodingKind.DirectV2, footer.Encodings[2].Kind);
        Assert.Equal(OrcEncodingKind.DictionaryV2, footer.Encodings[3].Kind);

        for (int c = 0; c < 10; c++)
        {
            var filters = Filters(bytes, 0, c);
            Assert.Equal(5, filters.Count);
            Assert.All(filters, static f => Assert.Equal((4, 784), (f.HashFunctions, f.Bitset.Length)));
        }
        for (int g = 0; g < 5; g++)
        {
            int[] group = [.. Enumerable.Range(g * 1000, Math.Min(1000, rows - g * 1000))];
            byte[] none = FilterOf(static _ => { });
            Assert.Equal(none, Filters(bytes, 0, 0)[g].Bitset);  // root: no values
            Assert.Equal(none, Filters(bytes, 0, 7)[g].Bitset);  // struct
            Assert.Equal(none, Filters(bytes, 0, 9)[g].Bitset);  // boolean
            Assert.Equal(FilterOf(f => { foreach (int i in group) if (ints[i] is long v) f.AddLong(v); }), Filters(bytes, 0, 1)[g].Bitset);
            Assert.Equal(FilterOf(f => { foreach (int i in group) f.AddBytes(Encoding.UTF8.GetBytes(distinct[i])); }), Filters(bytes, 0, 2)[g].Bitset);
            Assert.Equal(FilterOf(f => { foreach (int i in group) f.AddBytes(Encoding.UTF8.GetBytes(repeated[i])); }), Filters(bytes, 0, 3)[g].Bitset);
            Assert.Equal(FilterOf(f => { foreach (int i in group) if (floats[i] is double v) f.AddDouble((float)v); }), Filters(bytes, 0, 4)[g].Bitset);
            Assert.Equal(FilterOf(f => { foreach (int i in group) f.AddLong(offsets[i + 1] - offsets[i]); }), Filters(bytes, 0, 5)[g].Bitset);
            Assert.Equal(FilterOf(f => { foreach (int i in group) for (int k = offsets[i]; k < offsets[i + 1]; k++) f.AddLong(k); }), Filters(bytes, 0, 6)[g].Bitset);
            Assert.Equal(FilterOf(f => { foreach (int i in group) f.AddLong(i); }), Filters(bytes, 0, 8)[g].Bitset);
        }
        // Present values test true, as readers test them; most absent ones false.
        using HiveBloomFilter last = HiveBloomFilter.FromBytes(Filters(bytes, 0, 2)[4].Bitset, 4);
        Assert.All(distinct[4000..], v => Assert.True(last.TestBytes(Encoding.UTF8.GetBytes(v))));
        Assert.InRange(distinct[..1000].Count(v => last.TestBytes(Encoding.UTF8.GetBytes(v))), 0, 100);
    }

    [Fact]
    public void Bytes_binaries_decimals_and_timestamps_go_in_as_ORC_Java_hashes_them()
    {
        // Bytes as signed longs, binaries by their bytes, decimals by HiveDecimal's text (trailing zeros of the fraction
        // left out), timestamps by their milliseconds (floored, before 1970 too).
        const int rows = 1000;
        sbyte[] bytes = [.. Enumerable.Range(0, rows).Select(static i => (sbyte)(i % 50 - 25))];
        byte[][] binaries = [.. Enumerable.Range(0, rows).Select(static i => (byte[])[(byte)i, (byte)(i >> 8), 0xFF])];
        Int128[] unscaled = [.. Enumerable.Range(0, rows).Select(static i => (Int128)(i * 37 - 5000))];
        long[] micros = [.. Enumerable.Range(0, rows).Select(static i => (i - 500) * 1_234_567L + i % 3)];
        var binary = new BinaryArray.Builder();
        foreach (byte[] b in binaries) binary.Append(b);
        RecordBatch batch = Batch(
            ("y", Fixed<sbyte>(Int8Type.Default, [.. bytes.Select(static b => (sbyte?)b)]), false),
            ("bin", binary.Build(), false),
            ("dec", Fixed<Int128>(new Decimal128Type(10, 2), [.. unscaled.Select(static u => (Int128?)u)]), false),
            ("ts", Fixed<long>(new TimestampType(TimeUnit.Microsecond, (string?)null), [.. micros.Select(static m => (long?)m)]), false));
        var (file, _) = Write("bloom_value_types", Stride1000 with { BloomFilterColumns = "*" }, batch);
        Assert.Equal(FilterOf(f => { foreach (sbyte b in bytes) f.AddLong(b); }), Filters(file, 0, 1)[0].Bitset);
        Assert.Equal(FilterOf(f => { foreach (byte[] b in binaries) f.AddBytes(b); }), Filters(file, 0, 2)[0].Bitset);
        Assert.Equal(FilterOf(f =>
        {
            foreach (Int128 u in unscaled) f.AddBytes(Encoding.ASCII.GetBytes(((decimal)(long)u / 100m).ToString("0.##", System.Globalization.CultureInfo.InvariantCulture)));
        }), Filters(file, 0, 3)[0].Bitset);
        Assert.Equal(FilterOf(f => { foreach (long m in micros) f.AddLong((long)Math.Floor(m / 1000.0)); }), Filters(file, 0, 4)[0].Bitset);
    }

    [Fact]
    public void Only_the_named_columns_get_filters_and_their_encoding_says_so()
    {
        var listType = new ListType(new Field("item", Int64Type.Default, true));
        RecordBatch batch = Batch(
            ("i", Fixed<int>(Int32Type.Default, [1, 2, 3]), false),
            ("s", Strings(["a", "b", "c"]), false),
            ("li", List(listType, [0, 1, 1, 3], Fixed<long>(Int64Type.Default, [7, 8, 9]), [true, true, true]), false));
        var (bytes, _) = Write("bloom_named", new OrcWriteOptions { BloomFilterColumns = "S, nosuch,LI._elem" }, batch);
        OrcStripeFooter footer = Footer(bytes, 0);
        Assert.Equal([2, 3, 4], footer.Streams.Where(static s => s.Kind == OrcStreamKind.BloomFilterUtf8).Select(static s => s.Column));
        Assert.Equal([0u, 0, 1, 1, 1], footer.Encodings.Select(static e => e.BloomEncoding));
        Assert.Equal(DefaultSize(), (Filters(bytes, 0, 2)[0].HashFunctions, Filters(bytes, 0, 2)[0].Bitset.Length));

        // stride 10000 at ORC Java's default fpp 0.01: 95872 bits, 7 functions
        static (int, int) DefaultSize() => (7, 95872 / 8);
    }

    [Fact]
    public void Without_a_row_index_no_filters_are_written()
    {
        RecordBatch batch = Batch(("s", Strings(["a", "b"]), false));
        var (bytes, _) = Write("bloom_no_index", new OrcWriteOptions { RowIndexStride = 0, BloomFilterColumns = "*" }, batch);
        OrcStripeFooter footer = Footer(bytes, 0);
        Assert.DoesNotContain(footer.Streams, static s => s.Kind is OrcStreamKind.BloomFilterUtf8 or OrcStreamKind.RowIndex);
        Assert.All(footer.Encodings, static e => Assert.Equal(0u, e.BloomEncoding));
    }

    [Fact]
    public void Filters_start_again_with_each_stripe()
    {
        // A stripe ended within a group closes its filter there; the next stripe's first group holds its own values only.
        RecordBatch batch = Batch(("v", Fixed(Int64Type.Default, [.. Enumerable.Range(0, 3000).Select(static i => (long?)i)]), false));
        using var stream = new MemoryStream();
        using (var writer = OrcWriter.Create(stream, batch.Schema, Stride1000 with { BloomFilterColumns = "v", LeaveOpen = true }))
        {
            writer.Write(batch);
            writer.FlushStripe();
            writer.Write(batch.Slice(1000, 1500));
            writer.FlushStripe();
            writer.Write(batch.Slice(2990, 10));
            writer.Complete();
        }
        byte[] bytes = stream.ToArray();
        Assert.Equal([3, 2, 1], Enumerable.Range(0, 3).Select(s => Filters(bytes, s, 1).Count));
        Assert.Equal(FilterOf(static f => { for (long v = 1000; v < 2000; v++) f.AddLong(v); }), Filters(bytes, 1, 1)[0].Bitset);
        Assert.Equal(FilterOf(static f => { for (long v = 2000; v < 2500; v++) f.AddLong(v); }), Filters(bytes, 1, 1)[1].Bitset);
        Assert.Equal(FilterOf(static f => { for (long v = 2990; v < 3000; v++) f.AddLong(v); }), Filters(bytes, 2, 1)[0].Bitset);
    }

    [Fact]
    public void Dictionary_encoded_strings_hash_each_stripes_own_entries()
    {
        // Each stripe's dictionary starts again: its entries' hashes are its own (entry 0 is "a0" in one, "b0" in the next).
        string[] values = [.. Enumerable.Range(0, 3000).Select(static i => i < 1500 ? "a" + i % 5 : "b" + i % 7)];
        RecordBatch batch = Batch(("s", Strings(values), false));
        using var stream = new MemoryStream();
        using (var writer = OrcWriter.Create(stream, batch.Schema, Stride1000 with { BloomFilterColumns = "s", LeaveOpen = true }))
        {
            writer.Write(batch.Slice(0, 1500));
            writer.FlushStripe();
            writer.Write(batch.Slice(1500, 1500));
            writer.Complete();
        }
        byte[] bytes = stream.ToArray();
        Assert.All(Enumerable.Range(0, 2), s => Assert.Equal(OrcEncodingKind.DictionaryV2, Footer(bytes, s).Encodings[1].Kind));
        for (int s = 0; s < 2; s++)
        {
            var filters = Filters(bytes, s, 1);
            for (int g = 0; g < 2; g++)
            {
                int from = s * 1500 + g * 1000, to = Math.Min(s * 1500 + 1500, from + 1000);
                Assert.Equal(FilterOf(f => { for (int i = from; i < to; i++) f.AddBytes(Encoding.UTF8.GetBytes(values[i])); }), filters[g].Bitset);
            }
        }
    }

    [Theory]
    [InlineData(OrcCompression.None)]
    [InlineData(OrcCompression.Zlib)]
    [InlineData(OrcCompression.Zstd)]
    public void Every_type_round_trips_with_filters(OrcCompression codec)
    {
        // Small chunks and stripes: filter streams across compressed chunks, stripes ending within groups (bits: BloomFacts).
        RecordBatch batch = Everything(25_000, 13);
        var (bytes, result) = Write($"bloom_everything_{codec.ToString().ToLowerInvariant()}",
            new OrcWriteOptions { Compression = codec, CompressionBlockSize = 1024, RowIndexStride = 1000, StripeBytes = 96 * 1024, BloomFilterColumns = "*", BloomFilterFpp = 0.05 }, batch);
        Assert.Equal(OrcWriterTests.Expected(batch), Read(bytes, batch.Schema));
        Assert.True(result.Stripes.Length > 2, $"{result.Stripes.Length} stripes");
        int columns = OrcWriteSchema.Of(batch.Schema).Nodes.Count;
        for (int s = 0; s < result.Stripes.Length; s++)
        {
            int groups = (int)Math.Ceiling(result.Stripes[s].Rows / 1000.0);
            for (int c = 0; c < columns; c++) Assert.Equal(groups, Filters(bytes, s, c).Count);
        }
    }

    [Fact]
    public void Filters_rule_out_values_the_statistics_cannot()
    {
        // Each group's values span the whole range, so its bounds rule no value out; its filter rules out most absent
        // ones (ORC Java skips those groups for equality predicates: BloomSarg.java over the file left here).
        const int rows = 20_000;
        long[] values = [.. Enumerable.Range(0, rows).Select(static i => i % 20 * 1_000_000L + i)];
        RecordBatch batch = Batch(
            ("v", Fixed(Int64Type.Default, [.. values.Select(static v => (long?)v)]), false),
            ("s", Strings([.. values.Select(static v => "k" + v)]), false));
        var (bytes, _) = Write("bloom_sarg", new OrcWriteOptions { RowIndexStride = 1000, BloomFilterColumns = "v,s", BloomFilterFpp = 0.05 }, batch);
        var filters = Filters(bytes, 0, 1);
        var strings = Filters(bytes, 0, 2);
        Assert.Equal(20, filters.Count);
        int passed = 0;
        for (int g = 0; g < 20; g++)
        {
            using HiveBloomFilter v = HiveBloomFilter.FromBytes(filters[g].Bitset, filters[g].HashFunctions);
            using HiveBloomFilter s = HiveBloomFilter.FromBytes(strings[g].Bitset, strings[g].HashFunctions);
            Assert.Equal(g == 0, v.TestLong(5_000_005) && s.TestBytes("k5000005"u8)); // row 5 only
            passed += v.TestLong(5_000_006) ? 1 : 0;                                 // in no group
        }
        Assert.InRange(passed, 0, 3);
    }

    [Fact]
    public void Without_filters_the_bytes_are_those_of_a_file_without_them()
    {
        RecordBatch batch = Everything(3000, 7);
        var (plain, _) = Write("bloom_off", new OrcWriteOptions { RowIndexStride = 1000 }, batch);
        var (unmatched, _) = Write("bloom_unmatched", new OrcWriteOptions { RowIndexStride = 1000, BloomFilterColumns = "nosuch" }, batch);
        Assert.Equal(plain, unmatched);
    }

    [Theory]
    [InlineData(0.0)]
    [InlineData(1.0)]
    [InlineData(double.NaN)]
    public void An_fpp_outside_zero_to_one_is_refused(double fpp) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new OrcWriteOptions { BloomFilterFpp = fpp });
}
