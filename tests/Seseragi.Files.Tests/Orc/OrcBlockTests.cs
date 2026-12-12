using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.HandBuiltOrc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// A stripe of more rows than the reader decodes at a time (blocks of 4096 rows), every column with nulls: values,
/// nulls and offsets come out whole across the blocks (integers, direct and dictionary strings plain and as views,
/// lists, decimals of two scales, timestamps, doubles), stored or in chunks of a compressed file that the reading
/// crosses (runs, values and strings straddling them), and a refused value is numbered across them. A column without
/// values is read without its value streams decompressed (a damaged one too).
/// </summary>
public class OrcBlockTests
{
    private const int Rows = 9000; // two blocks and a part
    private const long Base2015 = 1_420_070_400;
    private const int DoubleKind = 6;

    private static readonly string[] Entries = [.. Enumerable.Range(0, 50).Select(e => new string((char)('a' + e % 26), e % 23))];

    private static bool Has(int row, int every) => row % every != 0;

    private static int Integer(int row) => row * 7 - 30_000;

    private static string Direct(int row) => new((char)('A' + row % 26), row % 31);

    private static int Entry(int row) => row * 13 % Entries.Length;

    private static int ListLength(int row) => row % 4;

    private static Int128 Unscaled(int row) => (Int128)row * 1_000_003 - 4_000_000_000;

    private static long Seconds(int row) => row * 3_600L - 50_000_000;

    private static long Nanos(int row) => row * 1_001L % 1_000_000_000;

    private static double Double(int row) => row * 0.25 - 100;

    /// <summary>A chunk whose header gives more bytes than follow it: damaged.</summary>
    private static readonly byte[] DamagedChunk = [101, 0, 0, 1, 2];

    private static byte[] File(int chunk = 0)
    {
        int[] rows = [.. Enumerable.Range(0, Rows)];
        int[] withList = [.. rows.Where(r => Has(r, 13))];
        long[] items = [.. withList.SelectMany(r => Enumerable.Range(0, ListLength(r)).Select(k => (long)r * 10 + k))];
        int[] decimals = [.. rows.Where(r => Has(r, 9))];
        Node[] types =
        [
            new(Struct, [1, 2, 3, 4, 6, 7, 8, 9], ["i", "s", "w", "l", "d", "t", "f", "z"]),
            new(Int), new(Utf8), new(Utf8), new(List, [5]), new(Long), new(Dec, Precision: 12, Scale: 2), new(Timestamp), new(DoubleKind), new(Long),
        ];
        Part[] streams =
        [
            new(1, Present, Bits([.. rows.Select(r => Has(r, 7))])),
            new(1, Data, Integers(true, [.. rows.Where(r => Has(r, 7)).Select(r => (long)Integer(r))])),
            new(2, Present, Bits([.. rows.Select(r => Has(r, 5))])),
            new(2, Length, Integers(false, [.. rows.Where(r => Has(r, 5)).Select(r => (long)Direct(r).Length)])),
            new(2, Data, [.. rows.Where(r => Has(r, 5)).SelectMany(r => Encoding.UTF8.GetBytes(Direct(r)))]),
            new(3, Present, Bits([.. rows.Select(r => Has(r, 11))])),
            new(3, Data, Integers(false, [.. rows.Where(r => Has(r, 11)).Select(r => (long)Entry(r))])),
            new(3, Length, Integers(false, [.. Entries.Select(e => (long)e.Length)])),
            new(3, DictionaryData, [.. Entries.SelectMany(Encoding.UTF8.GetBytes)]),
            new(4, Present, Bits([.. rows.Select(r => Has(r, 13))])),
            new(4, Length, Integers(false, [.. withList.Select(r => (long)ListLength(r))])),
            new(5, Data, Integers(true, items)),
            new(6, Present, Bits([.. rows.Select(r => Has(r, 9))])),
            // Every third value one digit short (scale 1): brought to the column's scale.
            new(6, Data, Varints([.. decimals.Select(r => r % 3 == 0 ? Unscaled(r) / 10 : Unscaled(r))])),
            new(6, Secondary, Integers(true, [.. decimals.Select(r => r % 3 == 0 ? 1L : 2L)])),
            new(7, Present, Bits([.. rows.Select(r => Has(r, 6))])),
            new(7, Data, Integers(true, [.. rows.Where(r => Has(r, 6)).Select(Seconds)])),
            new(7, Secondary, Integers(false, [.. rows.Where(r => Has(r, 6)).Select(r => Nanos(r) << 3)])),
            new(8, Present, Bits([.. rows.Select(r => Has(r, 4))])),
            new(8, Data, [.. rows.Where(r => Has(r, 4)).SelectMany(r => BitConverter.GetBytes(Double(r)))]),
            // No values, and a DATA stream that does not decompress.
            new(9, Present, Bits([.. rows.Select(_ => false)])),
            new(9, Data, chunk > 0 ? DamagedChunk : Integers(true, 1), AsIs: true),
        ];
        return HandBuiltOrc.File(types, Rows, streams, new() { [3] = (DictionaryV2, Entries.Length) }, chunk);
    }

    private static RecordBatch ReadOne(byte[] file, OrcReadOptions? options = null)
    {
        using OrcFile orc = OrcFile.Open(file.AsMemory());
        using OrcReader reader = orc.OpenReader(options);
        return Assert.Single(reader.ReadBatches().ToList());
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(false, 97)]
    [InlineData(true, 1000)]
    public void Columns_with_nulls_come_out_whole_across_blocks(bool views, int chunk)
    {
        OrcReadOptions? options = views
            ? new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["s"] = StringViewType.Default, ["w"] = StringViewType.Default } }
            : null;
        using RecordBatch batch = ReadOne(File(chunk), options);
        Assert.Equal(Rows, batch.Length);
        int[] rows = [.. Enumerable.Range(0, Rows)];

        var i = (Int32Array)batch.Column(0);
        Assert.Equal(rows.Select(r => Has(r, 7) ? Integer(r) : (int?)null), Enumerable.Range(0, Rows).Select(r => i.GetValue(r)));
        Assert.Equal(rows.Select(r => Has(r, 5) ? Direct(r) : null), Strings(batch.Column(1)));
        Assert.Equal(rows.Select(r => Has(r, 11) ? Entries[Entry(r)] : null), Strings(batch.Column(2)));

        var l = (ListArray)batch.Column(3);
        var values = (Int64Array)l.Values;
        for (int r = 0; r < Rows; r++)
        {
            Assert.Equal(!Has(r, 13), l.IsNull(r));
            int length = Has(r, 13) ? ListLength(r) : 0;
            Assert.Equal(length, l.GetValueLength(r));
            for (int k = 0; k < length; k++) Assert.Equal((long)r * 10 + k, values.GetValue(l.ValueOffsets[r] + k));
        }

        var d = (Decimal128Array)batch.Column(4);
        var t = (TimestampArray)batch.Column(5);
        var f = (DoubleArray)batch.Column(6);
        for (int r = 0; r < Rows; r++)
        {
            // (a value of scale 1 lost its last digit)
            long unscaled = (long)(r % 3 == 0 ? Unscaled(r) / 10 * 10 : Unscaled(r));
            Assert.Equal(Has(r, 9) ? unscaled / 100m : null, d.GetValue(r));
            Assert.Equal(Has(r, 6) ? (Seconds(r) + Base2015) * 1_000_000_000 + Nanos(r) : null, t.GetValue(r));
            Assert.Equal(Has(r, 4) ? Double(r) : null, f.GetValue(r));
        }
        Assert.Equal(Rows, batch.Column(7).NullCount);
    }

    [Fact]
    public void A_refused_value_is_numbered_across_blocks()
    {
        // The 5001st decimal is beyond its precision; the 6001st string runs past its data.
        Node[] decimals = [new(Struct, [1], ["d"]), new(Dec, Precision: 5, Scale: 2)];
        Int128[] unscaled = [.. Enumerable.Range(0, Rows).Select(r => r == 5000 ? (Int128)100_000 : r % 1000)];
        string message = Assert.Throws<OrcFormatException>(() => ReadOne(HandBuiltOrc.File(decimals, Rows,
            [new(1, Data, Varints(unscaled)), new(1, Secondary, Integers(true, [.. Enumerable.Repeat(2L, Rows)]))]))).Message;
        Assert.Contains("value 5000 (100000 × 10^-2)", message);

        Node[] strings = [new(Struct, [1], ["s"]), new(Utf8)];
        long[] lengths = [.. Enumerable.Range(0, Rows).Select(r => r == 6000 ? 1000L : 1L)];
        message = Assert.Throws<OrcFormatException>(() => ReadOne(HandBuiltOrc.File(strings, Rows,
            [new(1, Length, Integers(false, lengths)), new(1, Data, new byte[6500])]))).Message;
        Assert.Contains("value 6000 has length 1000, beyond the 500 bytes left", message);

        // The 5001st timestamp's nanoseconds are past a second; the 5001st string refers past its dictionary.
        Node[] timestamps = [new(Struct, [1], ["t"]), new(Timestamp)];
        long[] nanos = [.. Enumerable.Range(0, Rows).Select(r => r == 5000 ? 2_000_000_000L << 3 : 0)];
        message = Assert.Throws<OrcFormatException>(() => ReadOne(HandBuiltOrc.File(timestamps, Rows,
            [new(1, Data, Integers(true, new long[Rows])), new(1, Secondary, Integers(false, nanos))]))).Message;
        Assert.Contains("value 5000 has 2000000000 nanoseconds", message);

        Node[] dictionary = [new(Struct, [1], ["w"]), new(Utf8)];
        long[] indices = [.. Enumerable.Range(0, Rows).Select(r => r == 5000 ? 3L : r % 3)];
        message = Assert.Throws<OrcFormatException>(() => ReadOne(HandBuiltOrc.File(dictionary, Rows,
            [new(1, Data, Integers(false, indices)), new(1, Length, Integers(false, 1, 1, 1)), new(1, DictionaryData, "abc"u8.ToArray())],
            new() { [1] = (DictionaryV2, 3) }))).Message;
        Assert.Contains("value 5000 refers to dictionary entry 3 of 3", message);
    }

    private static IEnumerable<string?> Strings(IArrowArray column) => column switch
    {
        StringArray plain => Enumerable.Range(0, plain.Length).Select(r => plain.IsNull(r) ? null : plain.GetString(r)),
        StringViewArray views => Enumerable.Range(0, views.Length).Select(r => views.IsNull(r) ? null : views.GetString(r)),
        _ => throw new InvalidOperationException(column.GetType().Name),
    };
}
