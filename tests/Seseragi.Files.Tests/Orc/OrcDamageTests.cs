using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.HandBuiltOrc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Damage no writer produces, in files built by hand (<see cref="HandBuiltOrc"/>), refused with
/// <see cref="OrcFormatException"/> naming it: list lengths beyond 2^31 items, encodings this reader does not read,
/// decimals beyond their precision (negative ones too), null map keys, null rows at the root.
/// </summary>
public class OrcDamageTests
{
    private static List<RecordBatch> Read(byte[] file)
    {
        using OrcFile orc = OrcFile.Open(file.AsMemory());
        using OrcReader reader = orc.OpenReader();
        return [.. reader.ReadBatches()];
    }

    private static string Refused(byte[] file) => Assert.Throws<OrcFormatException>(() => Read(file)).Message;

    [Fact]
    public void A_hand_built_file_reads()
    {
        byte[] file = File([new(Struct, [1], ["a"]), new(Int)], 3, [new(1, Data, Integers(true, 1, -2, 3))]);
        RecordBatch batch = Assert.Single(Read(file));
        Assert.Equal([1, -2, 3], ((Int32Array)batch.Column(0)).Values.ToArray());
        batch.Dispose();
    }

    [Fact]
    public void Narrow_integers_beyond_their_type_and_doubles_short_of_their_values_are_refused()
    {
        Assert.Contains("value 1099511627776 does not fit its Int32 type",
            Refused(File([new(Struct, [1], ["i"]), new(Int)], 1, [new(1, Data, Integers(true, 1L << 40))])));
        // (ORC kind 6: DOUBLE)
        Assert.Contains("its DATA stream holds 8 bytes for 2 values", Refused(File([new(Struct, [1], ["f"]), new(6)], 2, [new(1, Data, new byte[8])])));
    }

    [Fact]
    public void Decimals_of_19_digits_read_past_what_longs_check()
    {
        Node[] types = [new(Struct, [1], ["d"]), new(Dec, Precision: 19, Scale: 2)];
        RecordBatch batch = Assert.Single(Read(File(types, 2, [new(1, Data, Varints(123, -4567)), new(1, Secondary, Integers(true, 2, 2))])));
        var d = (Decimal128Array)batch.Column(0);
        Assert.Equal(["1.23", "-45.67"], [d.GetString(0), d.GetString(1)]);
        batch.Dispose();
    }

    [Fact]
    public void List_lengths_beyond_two_to_the_31_items_are_refused()
    {
        byte[] file = File([new(Struct, [1], ["l"]), new(List, [2]), new(Int)], 2,
            [new(1, Length, Integers(false, 1L << 40, 1)), new(2, Data, Integers(true, 7))]);
        Assert.Contains("list 0 has length 1099511627776", Refused(file));
    }

    [Fact]
    public void Encodings_this_reader_does_not_read_are_refused()
    {
        Node[] strings = [new(Struct, [1], ["s"]), new(Utf8)];
        Part[] one = [new(1, Length, Integers(false, 1)), new(1, Data, "a"u8.ToArray())];
        Assert.Contains("as encoding 9", Refused(File(strings, 1, one, new() { [1] = (9, 0) })));
        // A dictionary for an integer column.
        byte[] ints = File([new(Struct, [1], ["i"]), new(Int)], 1, [new(1, Data, Integers(false, 0))], new() { [1] = (DictionaryV2, 1) });
        Assert.Contains("encodes column 1 (Int) as DictionaryV2", Refused(ints));
    }

    [Fact]
    public void Decimals_beyond_their_precision_are_refused_negative_ones_too()
    {
        Node[] types = [new(Struct, [1], ["d"]), new(Dec, Precision: 5, Scale: 2)];
        string message = Refused(File(types, 2, [new(1, Data, Varints(12345, -100000)), new(1, Secondary, Integers(true, 2, 2))]));
        Assert.Contains("value 1 (-100000 × 10^-2) does not fit decimal(5, 2)", message);
        RecordBatch batch = Assert.Single(Read(File(types, 2, [new(1, Data, Varints(12345, -99999)), new(1, Secondary, Integers(true, 2, 2))])));
        Assert.Equal(["123.45", "-999.99"], [((Decimal128Array)batch.Column(0)).GetString(0), ((Decimal128Array)batch.Column(0)).GetString(1)]);
        batch.Dispose();
    }

    [Fact]
    public void Decimals_read_to_the_bounds_of_their_precision_beyond_64_bits_too()
    {
        Int128 most18 = 999_999_999_999_999_999, past18 = 1_000_000_000_000_000_000;
        Node[] eighteen = [new(Struct, [1], ["d"]), new(Dec, Precision: 18, Scale: 0)];
        RecordBatch batch = Assert.Single(Read(File(eighteen, 2, [new(1, Data, Varints(most18, -most18)), new(1, Secondary, Integers(true, 0, 0))])));
        Assert.Equal([most18, -most18], Unscaled(batch.Column(0)));
        batch.Dispose();
        Assert.Contains("value 1 (1000000000000000000 × 10^-0) does not fit decimal(18, 0)",
            Refused(File(eighteen, 2, [new(1, Data, Varints(1, past18)), new(1, Secondary, Integers(true, 0, 0))])));
        Assert.Contains("value 0 (-1000000000000000000 × 10^-0) does not fit decimal(18, 0)",
            Refused(File(eighteen, 1, [new(1, Data, Varints(-past18)), new(1, Secondary, Integers(true, 0))])));
        // 38 digits: the 64-bit bounds (10-byte varints) and values beyond them (more bytes), of the column's scale or not.
        Node[] wide = [new(Struct, [1], ["d"]), new(Dec, Precision: 38, Scale: 2)];
        Int128 beyond = (Int128)long.MaxValue * 1000 + 7, most38 = Int128.Parse("99999999999999999999999999999999999999");
        batch = Assert.Single(Read(File(wide, 6,
        [
            new(1, Data, Varints(long.MaxValue, long.MinValue, beyond, -beyond, most38, beyond * 10)),
            new(1, Secondary, Integers(true, 2, 2, 2, 2, 2, 3)),
        ])));
        Assert.Equal([long.MaxValue, long.MinValue, beyond, -beyond, most38, beyond], Unscaled(batch.Column(0)));
        batch.Dispose();
        Assert.Contains("does not fit decimal(38, 2)", Refused(File(wide, 1, [new(1, Data, Varints(most38 + 1)), new(1, Secondary, Integers(true, 2))])));
    }

    [Fact]
    public void Decimals_of_other_scales_are_brought_to_the_columns_exactly_else_refused()
    {
        // decimal(10, 2): 0.5 (scale 1), 1.230 (scale 3), 7 (scale 0), 4.25 (its own scale).
        Node[] types = [new(Struct, [1], ["d"]), new(Dec, Precision: 10, Scale: 2)];
        RecordBatch batch = Assert.Single(Read(File(types, 4, [new(1, Data, Varints(5, 1230, 7, 425)), new(1, Secondary, Integers(true, 1, 3, 0, 2))])));
        var d = (Decimal128Array)batch.Column(0);
        Assert.Equal(["0.50", "1.23", "7.00", "4.25"], Enumerable.Range(0, 4).Select(i => d.GetString(i)));
        batch.Dispose();
        Assert.Contains("value 1 (1231 × 10^-3) does not fit decimal(10, 2) exactly",
            Refused(File(types, 2, [new(1, Data, Varints(5, 1231)), new(1, Secondary, Integers(true, 1, 3))])));
    }

    /// <summary>The unscaled values of a decimal column.</summary>
    private static Int128[] Unscaled(IArrowArray column) =>
        System.Runtime.InteropServices.MemoryMarshal.Cast<byte, Int128>(((Decimal128Array)column).ValueBuffer.Span)[..column.Length].ToArray();

    private const long Base2015 = 1_420_070_400;

    /// <summary>A TIMESTAMP column (the writer in UTC) of values given as seconds from 1970 and encoded nanoseconds.</summary>
    private static byte[] Timestamps(long[] seconds, long[] encodedNanos) =>
        File([new(Struct, [1], ["ts"]), new(Timestamp)], seconds.Length,
            [new(1, Data, Integers(true, [.. seconds.Select(s => s - Base2015)])), new(1, Secondary, Integers(false, encodedNanos))]);

    private static List<RecordBatch> ReadAs(byte[] file, TimeUnit unit)
    {
        using OrcFile orc = OrcFile.Open(file.AsMemory());
        using OrcReader reader = orc.OpenReader(new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["ts"] = new TimestampType(unit, (string?)null) } });
        return [.. reader.ReadBatches()];
    }

    [Fact]
    public void Timestamp_nanoseconds_read_with_every_count_of_trailing_zeros()
    {
        // Code 0: the nanoseconds as they are; code z: 3 followed by z + 1 zeros.
        long[] nanos = [123_456_789, .. Enumerable.Range(1, 7).Select(z => 3 * (long)Math.Pow(10, z + 1))];
        long[] encoded = [123_456_789L << 3, .. Enumerable.Range(1, 7).Select(z => 3L << 3 | (long)z)];
        RecordBatch batch = Assert.Single(Read(Timestamps([.. nanos.Select(_ => Base2015)], encoded)));
        Assert.Equal(nanos.Select(n => Base2015 * 1_000_000_000 + n), ((TimestampArray)batch.Column(0)).Values.ToArray());
        batch.Dispose();
    }

    [Theory]
    [InlineData(TimeUnit.Nanosecond)]
    [InlineData(TimeUnit.Microsecond)]
    public void Timestamps_read_to_the_ends_of_their_unit_and_are_refused_past_them(TimeUnit unit)
    {
        // The largest and smallest values of the unit (the smallest stored as writers truncate negative seconds: one
        // second up, its nanoseconds counted back), and one step past each.
        (long Seconds, long Nanos) most = unit == TimeUnit.Nanosecond ? (9_223_372_036, 854_775_807) : (9_223_372_036_854, 775_807_000);
        (long Seconds, long Nanos) least = unit == TimeUnit.Nanosecond ? (-9_223_372_036, 145_224_192) : (-9_223_372_036_854, 224_192_000);
        long step = unit == TimeUnit.Nanosecond ? 1 : 1_000;
        List<RecordBatch> read = ReadAs(Timestamps([most.Seconds, least.Seconds], [most.Nanos << 3, least.Nanos << 3]), unit);
        Assert.Equal([long.MaxValue, long.MinValue], ((TimestampArray)Assert.Single(read).Column(0)).Values.ToArray());
        read[0].Dispose();
        (long Seconds, long Nanos)[] past = [(most.Seconds, most.Nanos + step), (least.Seconds, least.Nanos - step)];
        foreach ((long seconds, long nanos) in past)
        {
            var e = Assert.Throws<OrcFormatException>(() => ReadAs(Timestamps([seconds], [nanos << 3]), unit));
            Assert.Contains("value 0 (", e.Message);
            Assert.Contains($"is out of the {unit} range of Arrow timestamps", e.Message);
        }
    }

    [Fact]
    public void Null_map_keys_are_refused()
    {
        byte[] file = File([new(Struct, [1], ["m"]), new(Map, [2, 3]), new(Int), new(Int)], 1,
        [
            new(1, Length, Integers(false, 2)),
            new(2, Present, Bits(true, false)), new(2, Data, Integers(true, 5)),
            new(3, Data, Integers(true, 1, 2)),
        ]);
        Assert.Contains("a map key is null", Refused(file));
    }

    [Fact]
    public void Null_rows_at_the_root_are_refused()
    {
        byte[] file = File([new(Struct, [1], ["a"]), new(Int)], 2, [new(0, Present, Bits(true, false)), new(1, Data, Integers(true, 1))]);
        Assert.Contains("1 null rows at its root", Refused(file));
    }

    /// <summary>A struct holding a column of <paramref name="lists"/> lists nested in each other, of ints; one row, a null.</summary>
    private static byte[] Nested(int lists)
    {
        List<Node> types = [new(Struct, [1], ["a"])];
        for (int c = 1; c <= lists; c++) types.Add(new(List, [c + 1]));
        types.Add(new(Int));
        return File([.. types], 1, [new(1, Present, Bits(false))]);
    }

    [Fact]
    public void Types_nested_deeper_than_200_levels_are_refused_before_they_exhaust_the_stack()
    {
        // The int 200 levels below the root reads; 201 levels, and 50,000 (which overflowed the stack), are refused.
        RecordBatch batch = Assert.Single(Read(Nested(199)));
        Assert.Equal(1, batch.Column(0).NullCount);
        batch.Dispose();
        foreach (int lists in (int[])[200, 50_000])
        {
            string message = Assert.Throws<OrcFormatException>(() => OrcFile.Open(Nested(lists).AsMemory())).Message;
            Assert.Contains("more than 200 levels below the root", message);
        }
    }

    [Fact]
    public async Task Stripe_statistics_that_do_not_decompress_are_no_statistics()
    {
        // A ZLIB file of 4 stripes (x 0..3999), the first chunk header of its metadata giving a length past the section.
        var schema = new Schema([new Field("x", Int64Type.Default, nullable: true)], null);
        var stream = new MemoryStream();
        using (OrcWriter writer = OrcWriter.Create(stream, schema, new OrcWriteOptions { Compression = OrcCompression.Zlib, LeaveOpen = true }))
        {
            for (int s = 0; s < 4; s++)
            {
                using var batch = new RecordBatch(schema, [new Int64Array.Builder().AppendRange(Enumerable.Range(s * 1000, 1000).Select(i => (long)i)).Build()], 1000);
                writer.Write(batch);
                writer.FlushStripe();
            }
            writer.Complete();
        }
        byte[] bytes = stream.ToArray();
        using (OrcFile intact = OrcFile.Open(bytes))
        {
            Assert.Equal(4, (await intact.ReadStripeStatisticsAsync(false, default)).Length);
            long start = bytes.Length - 1 - bytes[^1] - (long)intact.PostScript.FooterLength - (long)intact.PostScript.MetadataLength;
            int damaged = 0x3FFFFF << 1 | (bytes[start] & 1);
            (bytes[start], bytes[start + 1], bytes[start + 2]) = ((byte)damaged, (byte)(damaged >> 8), (byte)(damaged >> 16));
        }
        using OrcFile file = OrcFile.Open(bytes);
        Assert.Empty(await file.ReadStripeStatisticsAsync(true, default));
        // A filtered read reads every stripe, as ORC Java's reader does (it never reads the metadata).
        var filter = Kaminari.Samidare.IR.ScalarExpr.NewBinary(Kaminari.Samidare.IR.BinaryOp.Gt, Kaminari.Samidare.IR.ScalarExpr.NewColumn("x"),
            Kaminari.Samidare.IR.ScalarExpr.NewLiteral(Kaminari.Samidare.IR.LiteralValue.NewInt64(2500)));
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Filter = filter, FilterRows = true });
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        Assert.Equal(1499, batches.Sum(b => b.Length));
        Assert.Equal(0, reader.StripesPruned);
        foreach (RecordBatch batch in batches) batch.Dispose();
    }
}
