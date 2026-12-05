using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.HandBuiltOrc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The reader's hooks for datasets: columns read straight into the dataset's types (nested ones too), the file's
/// columns under the dataset's names, and a selection of rows by number (stripes holding none not read).
/// </summary>
public class OrcReadHookTests
{
    private static readonly string Data = Path.Combine(AppContext.BaseDirectory, "TestData", "orc");

    private static string Apache(string name) => Path.Combine(Data, "apache", name);

    /// <summary>b BINARY, t LONG, l LIST&lt;BINARY&gt;: two rows.</summary>
    private static byte[] Bytes(long[] lengths, byte[] data, long[] times) =>
        File([new(Struct, [1, 2, 3], ["b", "t", "l"]), new(Binary), new(Long), new(List, [4]), new(Binary)], 2,
        [
            new(1, Length, Integers(false, lengths)), new(1, HandBuiltOrc.Data, data), new(2, HandBuiltOrc.Data, Integers(true, times)),
            new(3, Length, Integers(false, 1, 0)), new(4, Length, Integers(false, 4)), new(4, HandBuiltOrc.Data, [.. "1234"u8]),
        ]);

    private static readonly OrcReadOptions FixedAndTime = new()
    {
        Types = new Dictionary<string, IArrowType>
        {
            ["b"] = new FixedSizeBinaryType(4),
            ["t"] = new Time64Type(TimeUnit.Microsecond),
            ["l"] = new ListType(new FixedSizeBinaryType(4)),
        },
    };

    [Fact]
    public void Binaries_and_longs_decode_straight_into_fixed_size_binaries_and_times()
    {
        using OrcFile file = OrcFile.Open(Bytes([4, 4], [.. "abcdwxyz"u8], [0, 86_399_999_999]).AsMemory());
        using OrcReader reader = file.OpenReader(FixedAndTime);
        Assert.Equal(["fixed_size_binary[4]", "time64[us]", "list<fixed_size_binary[4]>"],
            reader.Schema.FieldsList.Select(f => Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.Describe(f.DataType)));
        using RecordBatch batch = Assert.Single(reader.ReadBatches());
        var b = (FixedSizeBinaryArray)batch.Column(0);
        Assert.Equal("abcd"u8.ToArray(), b.GetBytes(0).ToArray());
        Assert.Equal("wxyz"u8.ToArray(), b.GetBytes(1).ToArray());
        Assert.Equal([0L, 86_399_999_999L], ((Time64Array)batch.Column(1)).Values.ToArray());
        var l = (ListArray)batch.Column(2);
        Assert.Equal([1, 0], [l.GetValueLength(0), l.GetValueLength(1)]);
        Assert.Equal("1234"u8.ToArray(), ((FixedSizeBinaryArray)l.Values).GetBytes(0).ToArray());
    }

    [Fact]
    public void Values_that_do_not_fit_the_type_decoded_into_are_refused_by_column_and_value()
    {
        using (OrcFile file = OrcFile.Open(Bytes([4, 3], [.. "abcdxyz"u8], [0, 0]).AsMemory()))
        using (OrcReader reader = file.OpenReader(FixedAndTime))
        {
            var e = Assert.Throws<OrcFormatException>(() => reader.ReadBatches().ToList());
            Assert.Contains("ORC column 'b'", e.Message);
            Assert.Contains("value 1 has 3 bytes, not the 4 of the fixed-size binary", e.Message);
        }
        foreach (long time in (long[])[86_400_000_000, -1])
        {
            using OrcFile file = OrcFile.Open(Bytes([4, 4], [.. "abcdwxyz"u8], [0, time]).AsMemory());
            using OrcReader reader = file.OpenReader(FixedAndTime);
            var e = Assert.Throws<OrcFormatException>(() => reader.ReadBatches().ToList());
            Assert.Contains("ORC column 't'", e.Message);
            Assert.Contains($"value 1 ({time}) is not a time of day in microseconds", e.Message);
        }
    }

    [Fact]
    public void Types_that_values_do_not_decode_straight_into_leave_the_files_own()
    {
        // A dataset converts these (or refuses them) after reading: the reader keeps the file's types.
        using OrcFile file = OrcFile.Open(Bytes([4, 4], [.. "abcdwxyz"u8], [0, 1]).AsMemory());
        using OrcReader reader = file.OpenReader(new OrcReadOptions
        {
            Types = new Dictionary<string, IArrowType>
            {
                ["b"] = StringType.Default,
                ["t"] = new Time64Type(TimeUnit.Nanosecond),
                ["l"] = Int32Type.Default,
            },
        });
        Assert.Equal(["binary", "int64", "list<binary>"], reader.Schema.FieldsList.Select(f => Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.Describe(f.DataType)));
        foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
    }

    [Fact]
    public void Struct_fields_decode_into_the_types_of_the_fields_of_their_name()
    {
        // s: struct<ts: TIMESTAMP, d: DECIMAL(5, 2)>, one row: 2015-01-01 00:00:00.000001 and 1.23.
        byte[] bytes = File([new(Struct, [1], ["s"]), new(Struct, [2, 3], ["ts", "d"]), new(Timestamp), new(Dec, Precision: 5, Scale: 2)], 1,
        [
            new(2, HandBuiltOrc.Data, Integers(true, 0)), new(2, Secondary, Integers(false, 1000 << 3)),
            new(3, HandBuiltOrc.Data, Varints(123)), new(3, Secondary, Integers(true, 2)),
        ]);
        using OrcFile file = OrcFile.Open(bytes.AsMemory());
        // The wanted struct names its fields in another order, has one the file lacks, and a decimal holding (5, 2).
        var wanted = new StructType([
            new Field("x", Int32Type.Default, true), new Field("d", new Decimal128Type(10, 4), true), new Field("ts", new TimestampType(TimeUnit.Microsecond, (string?)null), true)]);
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["s"] = wanted } });
        var s = (StructType)reader.Schema.FieldsList[0].DataType;
        Assert.Equal(["ts", "d"], s.Fields.Select(f => f.Name));
        Assert.Equal(TimeUnit.Microsecond, ((TimestampType)s.Fields[0].DataType).Unit);
        Assert.Equal((10, 4), (((Decimal128Type)s.Fields[1].DataType).Precision, ((Decimal128Type)s.Fields[1].DataType).Scale));
        using RecordBatch batch = Assert.Single(reader.ReadBatches());
        var row = (StructArray)batch.Column(0);
        Assert.Equal(1_420_070_400_000_001L, ((TimestampArray)row.Fields[0]).GetValue(0));
        Assert.Equal(1.23m, ((Decimal128Array)row.Fields[1]).GetValue(0));
        // A decimal that would not hold every value of the file's type is left to the dataset: the file's own.
        var narrower = new StructType([new Field("d", new Decimal128Type(4, 2), true)]);
        using OrcReader kept = file.OpenReader(new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["s"] = narrower } });
        Assert.Equal(5, ((Decimal128Type)((StructType)kept.Schema.FieldsList[0].DataType).Fields[1].DataType).Precision);
    }

    [Fact]
    public void Names_given_rename_the_columns_for_selection_types_and_filters()
    {
        using OrcFile file = OrcFile.Open(Apache("TestOrcFile.testMemoryManagementV11.orc"));
        Schema own = file.Schema;
        Assert.Equal(["int1", "string1"], own.FieldsList.Select(f => f.Name));
        var names = new Schema([new Field("a", own.FieldsList[0].DataType, true), new Field("b", own.FieldsList[1].DataType, true)], null);
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("a"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1000)));
        using OrcReader renamed = file.OpenReader(new OrcReadOptions { Names = names, Columns = ["b"], Filter = filter, FilterRows = true });
        using OrcReader plain = file.OpenReader(new OrcReadOptions
        {
            Columns = ["string1"],
            Filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("int1"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1000))),
            FilterRows = true,
        });
        Assert.Equal(["b"], renamed.Schema.FieldsList.Select(f => f.Name));
        List<string> rows = ArrowRender.Rows(plain.ReadBatches());
        Assert.NotEmpty(rows);
        Assert.Equal(rows, ArrowRender.Rows(renamed.ReadBatches()));
        var e = Assert.Throws<ArgumentException>(() => file.OpenReader(new OrcReadOptions { Names = new Schema([names.FieldsList[0]], null) }));
        Assert.Contains("hold 1 columns, the ORC file 2", e.Message);
    }

    [Fact]
    public void Rows_selected_by_number_are_read_with_their_numbers_and_stripes_holding_none_are_not_read()
    {
        // 25 stripes of 100 rows.
        using OrcFile file = OrcFile.Open(Apache("TestOrcFile.testMemoryManagementV11.orc"));
        using OrcReader all = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n" });
        List<string> every = ArrowRender.Rows(all.ReadBatches());
        RowRanges rows = RowRanges.Of([(50, 200), (1000, 1), (2499, 1)]);
        using OrcReader selected = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n", Rows = rows });
        Assert.Equal(Enumerable.Range(0, 25).Select(s => s is 0 or 1 or 2 or 10 or 24), Enumerable.Range(0, 25).Select(selected.Reads));
        List<RecordBatch> batches = [.. selected.ReadBatches()];
        Assert.Equal([50, 100, 50, 1, 1], batches.Select(b => b.Length));
        List<long> numbers = [.. Enumerable.Range(50, 200).Select(i => (long)i), 1000, 2499];
        Assert.Equal(numbers.Select(n => every[(int)n]), ArrowRender.Rows(batches));
        // With a row limit: as many rows as asked for, of those selected.
        using OrcReader limited = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n", Rows = rows, MaxRows = 120 });
        Assert.Equal(numbers.Take(120).Select(n => every[(int)n]), ArrowRender.Rows(limited.ReadBatches()));
        // With a filter: the rows both keep, in one copy (int1 below the median of the rows selected).
        using OrcReader ints = file.OpenReader(new OrcReadOptions { Columns = ["int1"] });
        List<int> int1 = [.. ints.ReadBatches().SelectMany(b => ((Int32Array)b.Column(0)).Values.ToArray())];
        int median = numbers.Select(n => int1[(int)n]).Order().ElementAt(numbers.Count / 2);
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("int1"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(median)));
        using OrcReader filtered = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n", Rows = rows, Filter = filter, FilterRows = true });
        using OrcReader filterOnly = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n", Filter = filter, FilterRows = true });
        HashSet<string> chosen = [.. numbers.Select(n => every[(int)n])];
        List<string> expected = [.. ArrowRender.Rows(filterOnly.ReadBatches()).Where(chosen.Contains)];
        Assert.NotEmpty(expected);
        Assert.NotEqual(numbers.Count, expected.Count);
        Assert.Equal(expected, ArrowRender.Rows(filtered.ReadBatches()));
        // No row selected: nothing read.
        using OrcReader none = file.OpenReader(new OrcReadOptions { Rows = RowRanges.Empty });
        Assert.DoesNotContain(true, Enumerable.Range(0, 25).Select(none.Reads));
        Assert.Empty(none.ReadBatches());
        foreach (RecordBatch b in batches) b.Dispose();
    }

    [Fact]
    public void Rows_selected_a_filter_and_a_row_limit_together_deliver_the_first_rows_both_keep()
    {
        using OrcFile file = OrcFile.Open(Apache("TestOrcFile.testMemoryManagementV11.orc"));
        RowRanges rows = RowRanges.Of([(50, 200), (1000, 1), (2499, 1)]);
        // int1 at or above the median of the rows selected: about half of them kept, the later ones where int1 grows
        // with the rows (cutting the selection to the limit before filtering would keep the wrong ones).
        using OrcReader ints = file.OpenReader(new OrcReadOptions { Columns = ["int1"] });
        List<int> int1 = [.. ints.ReadBatches().SelectMany(b => ((Int32Array)b.Column(0)).Values.ToArray())];
        int median = rows.SelectMany(r => Enumerable.Range((int)r.Start, (int)r.Count)).Select(i => int1[i]).Order().ElementAt(101);
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.GtEq, ScalarExpr.NewColumn("int1"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(median)));
        using OrcReader every = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n", Rows = rows, Filter = filter, FilterRows = true });
        List<string> kept = ArrowRender.Rows(every.ReadBatches());
        Assert.True(kept.Count > 20, $"{kept.Count} rows kept");
        // The limit counts rows delivered: the selection is not cut to it before the filter.
        using OrcReader limited = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n", Rows = rows, Filter = filter, FilterRows = true, MaxRows = 20 });
        Assert.Equal(kept.Take(20), ArrowRender.Rows(limited.ReadBatches()));
    }

    [Fact]
    public void Rows_selected_in_stripes_of_unequal_rows_keep_their_numbers()
    {
        using OrcFile file = OrcFile.Open(Apache("TestOrcFile.testStripeLevelStats.orc"));
        long[] stripes = [.. Enumerable.Range(0, file.StripeCount).Select(file.StripeRows)];
        Assert.True(stripes.Distinct().Count() > 1, string.Join(", ", stripes));
        using OrcReader all = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n" });
        List<string> every = ArrowRender.Rows(all.ReadBatches());
        // A range across each boundary between stripes, and the last row.
        long first = stripes[0], second = stripes[0] + stripes[1];
        RowRanges rows = RowRanges.Of([(first - 3, 6), (second - 2, 5), (file.RowCount - 1, 1)]);
        using OrcReader selected = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n", Rows = rows });
        Assert.Equal(rows.SelectMany(r => Enumerable.Range((int)r.Start, (int)r.Count)).Select(i => every[i]), ArrowRender.Rows(selected.ReadBatches()));
    }

    [Fact]
    public void Fixed_size_binaries_keep_their_nulls_in_place()
    {
        // b BINARY: abcd, null, wxyz.
        byte[] bytes = File([new(Struct, [1], ["b"]), new(Binary)], 3,
            [new(1, Present, Bits(true, false, true)), new(1, Length, Integers(false, 4, 4)), new(1, HandBuiltOrc.Data, [.. "abcdwxyz"u8])]);
        using OrcFile file = OrcFile.Open(bytes.AsMemory());
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["b"] = new FixedSizeBinaryType(4) } });
        using RecordBatch batch = Assert.Single(reader.ReadBatches());
        var b = (FixedSizeBinaryArray)batch.Column(0);
        Assert.Equal("abcd"u8.ToArray(), b.GetBytes(0).ToArray());
        Assert.True(b.IsNull(1));
        Assert.Equal("wxyz"u8.ToArray(), b.GetBytes(2).ToArray());
    }

    [Fact]
    public void Map_values_decode_into_the_type_of_the_maps_values()
    {
        // m MAP<STRING, BINARY>: one row {"k": 1234}.
        byte[] bytes = File([new(Struct, [1], ["m"]), new(Map, [2, 3]), new(Utf8), new(Binary)], 1,
        [
            new(1, Length, Integers(false, 1)),
            new(2, Length, Integers(false, 1)), new(2, HandBuiltOrc.Data, [.. "k"u8]),
            new(3, Length, Integers(false, 4)), new(3, HandBuiltOrc.Data, [.. "1234"u8]),
        ]);
        using OrcFile file = OrcFile.Open(bytes.AsMemory());
        var wanted = new MapType(new Field("key", StringType.Default, false), new Field("value", new FixedSizeBinaryType(4), true));
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["m"] = wanted } });
        Assert.Equal("map<utf8, fixed_size_binary[4]>", Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.Describe(reader.Schema.FieldsList[0].DataType));
        using RecordBatch batch = Assert.Single(reader.ReadBatches());
        var values = (FixedSizeBinaryArray)((MapArray)batch.Column(0)).Values;
        Assert.Equal("1234"u8.ToArray(), values.GetBytes(0).ToArray());
    }

    /// <summary>The type with every string and binary in it (struct fields, list items, map entries) a view.</summary>
    private static IArrowType Viewed(IArrowType type) => type switch
    {
        StringType => StringViewType.Default,
        BinaryType => BinaryViewType.Default,
        ListType l => new ListType(Viewed(l.ValueField)),
        MapType m => new MapType(Viewed(m.KeyField), Viewed(m.ValueField), m.KeySorted),
        StructType t => new StructType([.. t.Fields.Select(Viewed)]),
        _ => type,
    };

    private static Field Viewed(Field field) => new(field.Name, Viewed(field.DataType), field.IsNullable, field.Metadata);

    private static OrcReadOptions AsViews(Schema schema) =>
        new() { Types = schema.FieldsList.ToDictionary(f => f.Name, f => Viewed(f.DataType)) };

    private static List<string> Rows(OrcFile file, OrcReadOptions? options = null)
    {
        using OrcReader reader = file.OpenReader(options);
        return ArrowRender.Rows(reader.ReadBatches());
    }

    /// <summary>The checked-in files that read (those with pyarrow's reading beside them).</summary>
    public static TheoryData<string> Readable() =>
        [.. Directory.GetFiles(Path.Combine(Data, "pyarrow"), "*.orc").Concat(Directory.GetFiles(Path.Combine(Data, "apache"), "*.orc"))
            .Where(f => System.IO.File.Exists(Path.ChangeExtension(f, ".arrow"))).Select(Path.GetFileName).OfType<string>().Order()];

    [Theory]
    [MemberData(nameof(Readable))]
    public void Strings_and_binaries_decode_straight_into_views_as_they_read_as_strings(string name)
    {
        string path = System.IO.File.Exists(Path.Combine(Data, "pyarrow", name)) ? Path.Combine(Data, "pyarrow", name) : Apache(name);
        using OrcFile file = OrcFile.Open(path);
        OrcReadOptions views = AsViews(file.Schema);
        using (OrcReader reader = file.OpenReader(views))
            Assert.Equal([.. file.Schema.FieldsList.Select(f => Viewed(f.DataType).TypeId)], reader.Schema.FieldsList.Select(f => f.DataType.TypeId));
        Assert.Equal(Rows(file), Rows(file, views));
    }

    [Theory]
    [InlineData("corrupt_missing_blob_stream_in_string_dict.orc")]
    [InlineData("corrupt_missing_length_stream_in_string_dict.orc")]
    [InlineData("corrupt_negative_dict_entry_lengths.orc")]
    public void Damaged_dictionaries_are_refused_alike_read_as_views(string name)
    {
        using OrcFile file = OrcFile.Open(Apache(name));
        string asStrings = Assert.Throws<OrcFormatException>(() => Rows(file)).Message;
        Assert.Equal(asStrings, Assert.Throws<OrcFormatException>(() => Rows(file, AsViews(file.Schema))).Message);
    }

    [Fact]
    public void Dictionary_and_direct_strings_decode_into_views_inline_or_not_null_or_not_under_lists_and_null_structs()
    {
        // s STRING (dictionary: "", "short" and a long entry; a null), l LIST<STRING> (direct), t STRUCT<u STRING> (a null
        // struct; u a dictionary of one long entry, null once).
        byte[] longer = [.. "a value of more than twelve bytes"u8], item = [.. "an item longer than twelve"u8];
        byte[] bytes = File(
            [new(Struct, [1, 2, 4], ["s", "l", "t"]), new(Utf8), new(List, [3]), new(Utf8), new(Struct, [5], ["u"]), new(Utf8)], 4,
            [
                new(1, Present, Bits(true, true, false, true)), new(1, Length, Integers(false, 0, 5, longer.Length)),
                new(1, DictionaryData, [.. "short"u8, .. longer]), new(1, HandBuiltOrc.Data, Integers(false, 2, 0, 1)),
                new(2, Length, Integers(false, 2, 0, 1, 1)),
                new(3, Length, Integers(false, 1, item.Length, 0, 2)), new(3, HandBuiltOrc.Data, [.. "x"u8, .. item, .. "yz"u8]),
                new(4, Present, Bits(true, false, true, true)),
                new(5, Present, Bits(true, true, false)), new(5, Length, Integers(false, longer.Length)),
                new(5, DictionaryData, longer), new(5, HandBuiltOrc.Data, Integers(false, 0, 0)),
            ],
            new() { [1] = (DictionaryV2, 3), [5] = (DictionaryV2, 1) });
        using OrcFile file = OrcFile.Open(bytes.AsMemory());
        List<string> asStrings = Rows(file);
        Assert.Equal(asStrings, Rows(file, AsViews(file.Schema)));
        using OrcReader reader = file.OpenReader(AsViews(file.Schema));
        Assert.Equal(["utf8view", "list<utf8view>", "struct<u: utf8view>"],
            reader.Schema.FieldsList.Select(f => Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.Describe(f.DataType)));
        using RecordBatch batch = Assert.Single(reader.ReadBatches());
        var s = (StringViewArray)batch.Column(0);
        Assert.Equal(["a value of more than twelve bytes", "", null, "short"], Enumerable.Range(0, 4).Select(i => s.IsNull(i) ? null : s.GetString(i)));
        var items = (StringViewArray)((ListArray)batch.Column(1)).Values;
        Assert.Equal(["x", "an item longer than twelve", "", "yz"], Enumerable.Range(0, 4).Select(i => items.GetString(i)));
        var t = (StructArray)batch.Column(2);
        var u = (StringViewArray)t.Fields[0];
        Assert.True(t.IsNull(1));
        Assert.Equal(["a value of more than twelve bytes", null, "a value of more than twelve bytes", null],
            Enumerable.Range(0, 4).Select(i => u.IsNull(i) ? null : u.GetString(i)));
    }
}
