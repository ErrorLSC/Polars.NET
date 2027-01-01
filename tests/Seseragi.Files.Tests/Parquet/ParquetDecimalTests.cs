using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Buffers;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Reading;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Decimals in big-endian bytes (FIXED_LEN_BYTE_ARRAY of every width up to 20, BYTE_ARRAY) and in INT32 / INT64 read
/// as the BigInteger the bytes hold, wherever a value sits among its page's (the last ones lacking 8 bytes after their
/// start are read apart, none past the page's end); values of as many digits as the precision allows are read, one more digit is refused, naming
/// the value.
/// </summary>
public class ParquetDecimalTests
{
    /// <summary>The most digits every value of <paramref name="width"/> bytes holds (at most 38).</summary>
    private static int Digits(int width)
    {
        BigInteger max = BigInteger.Pow(2, 8 * width - 1) - 1;
        int p = 0;
        while (p < 38 && BigInteger.Pow(10, p + 1) - 1 <= max) p++;
        return p;
    }

    private static byte[] BigEndian(BigInteger value, int width)
    {
        byte[] bytes = value.ToByteArray(isUnsigned: false, isBigEndian: true);
        byte[] padded = new byte[width];
        padded.AsSpan().Fill(value.Sign < 0 ? (byte)0xFF : (byte)0);
        bytes.CopyTo(padded, width - bytes.Length);
        return padded;
    }

    private static BigInteger RandomBelow(Random random, BigInteger bound)
    {
        byte[] bytes = new byte[bound.GetByteCount() + 1];
        random.NextBytes(bytes);
        bytes[^1] = 0;
        BigInteger v = new BigInteger(bytes) % bound;
        return random.Next(2) == 0 ? v : -v;
    }

    private static LeafType Fixed(int width, int precision) => new(new Decimal128Type(precision, 2), ValueKind.DecimalFromBytes) { Precision = precision, TypeLength = width };

    private static Int128[] Convert(byte[] plain, int count, LeafType type)
    {
        var values = new Int128[count];
        FixedBytesDecimal128.Convert(plain, values, type);
        if (type.Precision > 18) return values;
        var narrow = new long[count];
        FixedBytesDecimal64.Convert(plain, narrow, type);
        Assert.Equal(values, narrow.Select(static v => (Int128)v));
        return values;
    }

    public static TheoryData<int> Widths() => [.. Enumerable.Range(1, 20)];

    [Theory]
    [MemberData(nameof(Widths))]
    public void Fixed_length_values_read_as_their_bytes_at_every_position(int width)
    {
        var random = new Random(width);
        int precision = Digits(width);
        BigInteger bound = BigInteger.Pow(10, precision);
        LeafType type = Fixed(width, precision);
        for (int count = 0; count < 24; count++)
        {
            BigInteger[] values = [.. Enumerable.Range(0, count).Select(i => (i % 5) switch
            {
                0 => bound - 1,
                1 => 1 - bound,
                2 => i % 2 == 0 ? BigInteger.Zero : BigInteger.MinusOne,
                _ => RandomBelow(random, bound),
            })];
            byte[] plain = [.. values.SelectMany(v => BigEndian(v, width))];
            Assert.Equal(values, Convert(plain, count, type).Select(v => (BigInteger)v));
            if (!OperatingSystem.IsLinux()) continue;
            // The values end at a guard page: no load reads past them.
            using var guarded = GuardedMemory.Block.Copy(plain);
            var read = new Int128[count];
            FixedBytesDecimal128.Convert(guarded.GetSpan(), read, type);
            Assert.Equal(values, read.Select(v => (BigInteger)v));
        }
    }

    [Theory]
    [MemberData(nameof(Widths))]
    public void A_value_of_one_digit_more_is_refused_wherever_it_is(int width)
    {
        int precision = Digits(width);
        BigInteger bound = BigInteger.Pow(10, precision);
        // 10^precision fits the width (else no value of the width is too wide: see below).
        if (bound > BigInteger.Pow(2, 8 * width - 1) - 1) return;
        LeafType type = Fixed(width, precision);
        foreach (BigInteger tooWide in (BigInteger[])[bound, -bound])
        {
            for (int count = 1; count < 12; count++)
            {
                foreach (int at in (int[])[0, count / 2, count - 1])
                {
                    byte[] plain = [.. Enumerable.Range(0, count).SelectMany(i => BigEndian(i == at ? tooWide : BigInteger.One, width))];
                    string message = Assert.Throws<ParquetFormatException>(() => Convert(plain, count, type)).Message;
                    Assert.Contains($"value {tooWide} (unscaled) has more digits than the column's precision {precision}", message);
                }
            }
        }
    }

    [Fact]
    public void A_precision_beyond_what_the_width_holds_checks_nothing_more()
    {
        // 4 bytes hold at most 10 digits: at precision 20 every value is read.
        int[] values = [int.MaxValue, int.MinValue, 0, -1];
        byte[] plain = [.. values.SelectMany(v => BigEndian(v, 4))];
        Assert.Equal(values.Select(v => (Int128)v), Convert(plain, values.Length, Fixed(4, 20)));
        // 8 bytes at precision 19 and more: the extremes of 64 bits too.
        long[] longs = [long.MaxValue, long.MinValue];
        plain = [.. longs.SelectMany(v => BigEndian(v, 8))];
        Assert.Equal(longs.Select(v => (Int128)v), Convert(plain, 2, Fixed(8, 19)));
        Assert.Contains("precision 18", Assert.Throws<ParquetFormatException>(() => Convert(plain, 2, Fixed(8, 18))).Message);
    }

    [Fact]
    public void A_dictionary_page_longer_than_its_values_reads_only_those()
    {
        // A dictionary page's values are converted from a page that may hold more bytes than they take.
        byte[] plain = [.. BigEndian(-5, 3), .. BigEndian(7, 3), 0xFF, 0xFF];
        Assert.Equal([(Int128)(-5), 7], Convert(plain, 2, Fixed(3, 6)));
    }

    [Theory]
    [MemberData(nameof(Widths))]
    public void Byte_array_values_read_as_their_bytes(int length)
    {
        var random = new Random(100 + length);
        int precision = Digits(length);
        BigInteger bound = BigInteger.Pow(10, precision);
        LeafType type = Fixed(0, precision);
        for (int i = 0; i < 50; i++)
        {
            BigInteger v = i switch { 0 => bound - 1, 1 => 1 - bound, _ => RandomBelow(random, bound) };
            Assert.Equal(v, (BigInteger)Decimals.ToInt128(BigEndian(v, length), type));
        }
        if (bound <= BigInteger.Pow(2, 8 * length - 1) - 1)
            Assert.Contains($"value {-bound} (unscaled)", Assert.Throws<ParquetFormatException>(() => Decimals.ToInt128(BigEndian(-bound, length), type)).Message);
    }

    /// <summary>Decimal256 values (big-endian, sign-extended to any length) read as their bytes; one more digit than the precision is refused.</summary>
    [Theory]
    [InlineData(39, 17)]
    [InlineData(50, 22)]
    [InlineData(76, 32)]
    [InlineData(76, 40)]
    public void Wide_decimal_values_read_and_are_checked_against_the_precision(int precision, int length)
    {
        var random = new Random(precision * 100 + length);
        BigInteger bound = BigInteger.Pow(10, precision);
        LeafType type = new(new Decimal256Type(precision, 0), ValueKind.DecimalFromBytes) { Precision = precision };
        Span<byte> little = stackalloc byte[32];
        for (int i = 0; i < 50; i++)
        {
            BigInteger v = i switch { 0 => bound - 1, 1 => 1 - bound, 2 => 0, _ => RandomBelow(random, bound) };
            Int256Bits read = Decimals.ToInt256(BigEndian(v, length), type);
            System.Runtime.InteropServices.MemoryMarshal.Write(little, in read);
            Assert.Equal(v, new BigInteger(little, isUnsigned: false, isBigEndian: false));
        }
        foreach (BigInteger tooWide in (BigInteger[])[bound, -bound])
            Assert.Contains($"value {tooWide} (unscaled)", Assert.Throws<ParquetFormatException>(() => Decimals.ToInt256(BigEndian(tooWide, Math.Max(length, 33)), type)).Message);
    }

    /// <summary>Bytes beyond the last 16 must be sign extension, the 17th from the end's sign included, for a value to fit 128 bits.</summary>
    [Fact]
    public void Values_wider_than_128_bits_do_not_fit()
    {
        byte[] fits = [0xFF, 0xFF, 0x80, .. new byte[15]], positive = [0x00, 0x80, .. new byte[15]], negative = [0xFF, 0x7F, .. Enumerable.Repeat((byte)0xFF, 15)];
        Assert.True(Kaminari.Sazanami.Kernels.TwosComplement.TryReadInt128(fits, out Int128 value));
        Assert.Equal(Int128.MinValue, value);
        Assert.False(Kaminari.Sazanami.Kernels.TwosComplement.TryReadInt128(positive, out _)); // 2^127
        Assert.False(Kaminari.Sazanami.Kernels.TwosComplement.TryReadInt128(negative, out _)); // -2^127 - 1
        Assert.False(Kaminari.Sazanami.Kernels.TwosComplement.TryReadInt128([0x01, .. new byte[16]], out _));
    }

    [Theory]
    [InlineData(false, 3)]
    [InlineData(false, 9)]
    [InlineData(false, 10)]
    [InlineData(true, 1)]
    [InlineData(true, 18)]
    [InlineData(true, 19)]
    public void Integer_values_read_and_are_checked_against_the_precision(bool wide, int precision)
    {
        LeafType type = new(new Decimal128Type(Math.Max(precision, 1), 0), wide ? ValueKind.DecimalFromInt64 : ValueKind.DecimalFromInt32) { Precision = precision };
        long limit = wide ? long.MaxValue : int.MaxValue;
        long largest = precision <= 18 ? Math.Min((long)BigInteger.Pow(10, precision) - 1, limit) : limit;
        long[] values = [largest, -largest, 0, 7 % (largest + 1)];
        Assert.Equal(values.Select(v => (Int128)v), Read(values));
        if (precision <= 18) Assert.Equal([.. values, .. values, largest], Narrow([.. values, .. values, largest]));
        if (largest < limit)
        {
            string message = Assert.Throws<ParquetFormatException>(() => Read([1, -(largest + 1)])).Message;
            Assert.Contains($"value {-(largest + 1)} (unscaled) has more digits than the column's precision {precision}", message);
            // In 64 bits the same, wherever it is among the four looked at together and those behind them.
            for (int at = 0; precision <= 18 && at < 6; at++)
            {
                long[] one = [1, 2, 3, 4, 5, 6];
                one[at] = largest + 1;
                Assert.Equal(message.Replace($"{-(largest + 1)}", $"{largest + 1}"), Assert.Throws<ParquetFormatException>(() => Narrow(one)).Message);
            }
        }

        byte[] Plain(long[] longs) => [.. longs.SelectMany(v => wide ? BitConverter.GetBytes(v) : BitConverter.GetBytes((int)v))];

        long[] Narrow(long[] longs)
        {
            var destination = new long[longs.Length];
            IntegerDecimal64.Convert(Plain(longs), destination, type);
            return destination;
        }

        Int128[] Read(long[] longs)
        {
            byte[] plain = Plain(longs);
            var destination = new Int128[longs.Length];
            IntegerDecimal.Convert(plain, destination, type);
            return destination;
        }
    }

    [Theory]
    [InlineData(3)]
    [InlineData(6)]
    [InlineData(9)]
    [InlineData(16)]
    public void A_file_of_fixed_length_decimals_with_nulls_reads_back(int width)
    {
        int precision = Digits(width);
        var random = new Random(width);
        BigInteger bound = BigInteger.Pow(10, precision);
        BigInteger?[] values = [.. Enumerable.Range(0, 3000).Select(i => i % 7 == 3 ? (BigInteger?)null : RandomBelow(random, bound))];
        var leaf = new ParquetLeaf("d", Repetition.Optional, PhysicalType.FixedLenByteArray, Annotation: Annotation.Decimal, Precision: precision, Scale: 2, TypeLength: width);
        byte[] file = MinimalParquetWriter.Write([leaf],
            [.. values.Select(v => (IReadOnlyDictionary<string, object?>)new Dictionary<string, object?> { ["d"] = v is { } x ? BigEndian(x, width) : null })]);
        using var parquet = ParquetFile.Open(new MemoryStream(file));
        using var reader = parquet.OpenReader();
        List<BigInteger?> read = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                var column = (Decimal128Array)batch.Column(0);
                for (int i = 0; i < column.Length; i++)
                    read.Add(column.IsNull(i) ? null : new BigInteger(column.ValueBuffer.Span.Slice(16 * (column.Offset + i), 16), isUnsigned: false, isBigEndian: false));
            }
        }
        Assert.Equal(values, read);
    }

    [Fact]
    public void A_file_whose_digits_the_dataset_has_no_room_for_is_refused_in_the_same_words()
    {
        var store = new MemoryFileStore();
        var leaf = new ParquetLeaf("d", Repetition.Optional, PhysicalType.Int64, Annotation: Annotation.Decimal, Precision: 12, Scale: 2);
        store.Add("0.parquet", MinimalParquetWriter.Write([leaf], [new Dictionary<string, object?> { ["d"] = 1L }]));
        ParquetDataset dataset = ParquetDataset.Open([new ParquetDatasetFile("0.parquet")], new ParquetDatasetOptions { Store = store, Schema = new([new Field("d", new Decimal128Type(7, 2), true)], null) });
        string[] said = [.. ((string[]?[])[null, ["d"]]).Select(narrow =>
        {
            using var reader = dataset.OpenReader(new ParquetReadOptions { NarrowDecimals = narrow });
            return Assert.Throws<ParquetFormatException>(() => reader.ReadBatches().ToList()).Message;
        })];
        Assert.Contains("decimal128(7, 2)", said[0]);
        Assert.Equal(said[0], said[1]);
    }

    /// <summary>
    /// A column asked for in 64 bits (<see cref="ParquetReadOptions.NarrowDecimals"/>) over files that store it in INT32, INT64, fixed and variable bytes, some with fewer digits than the
    /// dataset gives it: the values, nulls and rows kept by filters are those of 128 bits.
    /// </summary>
    [Theory]
    [InlineData(null, false)]
    [InlineData("-3.5", false)]
    [InlineData("0.015", false)] // between two values
    [InlineData("100000000000000000000", false)] // beyond 64 bits
    [InlineData("-3.5", true)] // the column filtered by alone
    public void Files_of_every_storage_read_in_64_bits_as_in_128(string? above, bool onlyFiltered)
    {
        (PhysicalType Physical, int Precision, int Width)[] stored = [(PhysicalType.Int32, 7, 0), (PhysicalType.Int64, 18, 0), (PhysicalType.FixedLenByteArray, 7, 4), (PhysicalType.FixedLenByteArray, 18, 9), (PhysicalType.ByteArray, 12, 0)];
        List<ParquetDatasetFile> files = [];
        var store = new MemoryFileStore();
        foreach (var (f, (physical, precision, width)) in stored.Index())
        {
            long most = (long)BigInteger.Pow(10, precision) - 1;
            long?[] values = [most, -most, null, 0, 1, 2, -349, -350, -351, .. Enumerable.Range(0, 91).Select(i => i % 5 == 0 ? (long?)null : 7L * i - 300)];
            var leaf = new ParquetLeaf("d", Repetition.Optional, physical, Annotation: Annotation.Decimal, Precision: precision, Scale: 2, TypeLength: width);
            var number = new ParquetLeaf("n", Repetition.Required, PhysicalType.Int64);
            byte[] file = MinimalParquetWriter.Write([number, leaf], [.. values.Select((v, i) => (IReadOnlyDictionary<string, object?>)new Dictionary<string, object?>
            {
                ["n"] = (long)i,
                ["d"] = v is not { } x ? null : physical switch { PhysicalType.Int32 => (object)(int)x, PhysicalType.Int64 => x, _ => BigEndian(x, width == 0 ? 7 : width) },
            })]);
            store.Add($"{f}.parquet", file);
            files.Add(new($"{f}.parquet"));
        }
        ParquetDataset dataset = ParquetDataset.Open(files, new ParquetDatasetOptions { Store = store, Schema = new([new Field("n", Int64Type.Default, true), new Field("d", new Decimal128Type(18, 2), true)], null) });
        ScalarExpr? filter = above is null ? null : ScalarExpr.NewBinary(BinaryOp.Gt, ScalarExpr.NewColumn("d"),
            ScalarExpr.NewLiteral(LiteralValue.NewDecimal(decimal.Parse(above, System.Globalization.CultureInfo.InvariantCulture))));
        List<string> wide = Read(false), narrow = Read(true);
        Assert.Equal(wide, narrow);
        Assert.Equal(above == "100000000000000000000", wide.Count == 0);

        List<string> Read(bool isNarrow)
        {
            using var reader = dataset.OpenReader(new ParquetReadOptions { Columns = onlyFiltered ? ["n"] : ["n", "d"], Filter = filter, FilterRows = true, NarrowDecimals = isNarrow ? ["d"] : null });
            Assert.True(reader.FiltersExactly);
            if (!onlyFiltered) Assert.IsType(isNarrow ? typeof(Decimal64Type) : typeof(Decimal128Type), reader.Schema.GetFieldByName("d").DataType);
            List<string> rows = [];
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++) rows.Add($"{((Int64Array)batch.Column(0)).GetValue(i)} {(onlyFiltered ? "" : $"{batch.Column(1) switch { Decimal64Array d => d.GetValue(i), Decimal128Array d => d.GetValue(i), _ => throw new NotSupportedException() }:F2}")}");
                }
            }
            return rows;
        }
    }
}
