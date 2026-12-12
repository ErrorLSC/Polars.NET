using System.Globalization;
using System.IO.Compression;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Orc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The ORC reader on the files kept in <c>TestData/orc</c> (see its README): files pyarrow wrote and Apache ORC's
/// examples read as pyarrow reads them; files only ORC Java reads (a root that is not a struct, LZO) as its own JSON
/// says; versions, encrypted columns and damaged files refused with their reason; timestamps beyond the nanosecond range
/// read in a coarser unit; columns, row limits, the row index, filters, asynchronous and in-memory reads.
/// </summary>
public class OrcReaderTests
{
    private static readonly string Data = Path.Combine(AppContext.BaseDirectory, "TestData", "orc");

    private static string Pyarrow(string name) => Path.Combine(Data, "pyarrow", name);

    private static string Apache(string name) => Path.Combine(Data, "apache", name);

    private static string Java(string name) => Path.Combine(Data, "java", name);

    public static TheoryData<string> PyarrowFiles() =>
        // (empty_struct: its own test, Arrow C# having no struct without fields)
        [.. Directory.GetFiles(Path.Combine(Data, "pyarrow"), "*.orc").Where(f => File.Exists(Path.ChangeExtension(f, ".arrow")) && !f.EndsWith("empty_struct.orc"))
            .Select(Path.GetFileName).OfType<string>().Order()];

    public static TheoryData<string> ApacheFiles() =>
        [.. Directory.GetFiles(Path.Combine(Data, "apache"), "*.arrow").Select(Path.GetFileNameWithoutExtension).OfType<string>().Order()];

    public static TheoryData<string> JavaFiles() =>
        [.. Directory.GetFiles(Path.Combine(Data, "java"), "*.orc").Select(Path.GetFileName).OfType<string>().Order()];

    [Theory]
    [MemberData(nameof(PyarrowFiles))]
    public void Pyarrow_files_read_as_pyarrow_reads_them(string name) =>
        OrcOracle.Compare(Pyarrow(name), Path.ChangeExtension(Pyarrow(name), ".arrow"));

    [Theory]
    [MemberData(nameof(ApacheFiles))]
    public void Apache_examples_read_as_pyarrow_reads_them(string name) =>
        OrcOracle.Compare(Apache(name + ".orc"), Apache(name + ".arrow"));

    [Theory]
    [MemberData(nameof(JavaFiles))]
    public void ORC_Java_files_of_every_codec_read_as_pyarrow_reads_them(string name) =>
        OrcOracle.Compare(Java(name), Java("seek.arrow"));

    [Fact]
    public void A_root_that_is_not_a_struct_reads_as_one_column_as_ORC_Java_reads_it()
    {
        // TIMESTAMP at the root, file version 0.11, written in US/Pacific: ORC Java's own reading (examples/expected).
        List<string> java = [.. JavaJson(Apache("TestOrcFile.testTimestamp.jsn.gz")).Select(e => e.GetString()!)];
        using (OrcFile file = OrcFile.Open(Apache("TestOrcFile.testTimestamp.orc")))
        using (OrcReader reader = file.OpenReader())
        {
            Field field = Assert.Single(reader.Schema.FieldsList);
            Assert.Equal("value", field.Name);
            Assert.Equal(new TimestampType(TimeUnit.Nanosecond, (string?)null).ToString(), field.DataType.ToString());
            List<string> read = [.. reader.ReadBatches().SelectMany(b => Values<long>(b.Column(0))).Select(ns => Wall(ns!.Value))];
            Assert.Equal(java.Select(Trim), read);
        }
        // LONG at the root, Snappy, the postscript without a compression block size: ORC Java's test writes 1..100.
        using (OrcFile file = OrcFile.Open(Apache("TestOrcFile.testWithoutCompressionBlockSize.orc")))
        using (OrcReader reader = file.OpenReader())
        {
            Assert.Equal(OrcCompression.Snappy, file.Compression);
            Assert.Equal(256 * 1024, file.CompressionBlockSize);
            Assert.Equal(Enumerable.Range(1, 100).Select(i => (long?)i), reader.ReadBatches().SelectMany(b => Values<long>(b.Column(0))));
        }

        static string Trim(string java) => java.Contains('.') ? java.TrimEnd('0').TrimEnd('.') : java;
    }

    [Fact]
    public void LZO_files_read_as_ORC_Java_reads_them()
    {
        List<JsonElement> java = [.. JavaJson(Apache("TestVectorOrcFile.testLzo.jsn.gz"))];
        using OrcFile file = OrcFile.Open(Apache("TestVectorOrcFile.testLzo.orc"));
        Assert.Equal(OrcCompression.Lzo, file.Compression);
        Assert.Equal(2, file.StripeCount);
        using OrcReader reader = file.OpenReader();
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        List<long?> x = [.. batches.SelectMany(b => Values<long>(b.Column(0)))], z = [.. batches.SelectMany(b => Values<long>(b.Column(2)))];
        List<int?> y = [.. batches.SelectMany(b => Values<int>(b.Column(1)))];
        Assert.Equal(java.Count, x.Count);
        for (int i = 0; i < java.Count; i++)
        {
            Assert.Equal(java[i].GetProperty("x").GetInt64(), x[i]);
            Assert.Equal(java[i].GetProperty("y").GetInt32(), y[i]);
            Assert.Equal(java[i].GetProperty("z").GetInt64(), z[i]);
        }
        foreach (RecordBatch b in batches) b.Dispose();
    }

    [Fact]
    public void Metadata_of_the_file()
    {
        using OrcFile java = OrcFile.Open(Apache("TestOrcFile.testMemoryManagementV11.orc"));
        Assert.Equal("0.11", java.FileVersion);
        Assert.Equal("ORC Java", java.Writer);
        Assert.Equal(OrcCompression.None, java.Compression);
        Assert.Equal(2500, java.RowCount);
        Assert.Equal(25, java.StripeCount);
        Assert.Equal(100, java.StripeRows(0));
        Assert.Equal(0, java.RowIndexStride);
        using OrcFile cpp = OrcFile.Open(Apache("TestOrcFile.testSargSkipPickupGroupWithoutIndexCPlusPlus.orc"));
        Assert.Equal("ORC C++", cpp.Writer);
        Assert.Equal("1.9.0-SNAPSHOT", cpp.SoftwareVersion);
        Assert.Equal("0.12", cpp.FileVersion);
        // Hive 0.11 files without a version, the magic at the start only.
        using OrcFile old = OrcFile.Open(Apache("orc_no_format.orc"));
        Assert.Equal("0.11", old.FileVersion);
    }

    [Fact]
    public void Versions_this_reader_does_not_read_are_refused_by_version()
    {
        var future = Assert.Throws<OrcFormatException>(() => OrcFile.Open(Apache("version1999.orc")));
        Assert.Contains("version is 19.99", future.Message);
        Assert.Contains("versions 0.11 and 0.12", future.Message);
        var unstable = Assert.Throws<OrcFormatException>(() => OrcFile.Open(Apache("decimal64_v2.orc")));
        Assert.Contains("1.9999 (UNSTABLE-PRE-2.0", unstable.Message);
        var empty = Assert.Throws<OrcFormatException>(() => OrcFile.Open(Apache("zero.orc")));
        Assert.Contains("empty (0 bytes)", empty.Message);
    }

    [Fact]
    public void Files_that_do_not_say_ORC_or_whose_stripes_miss_rows_are_refused()
    {
        // Hive 0.11 files have no postscript magic: their start says ORC; without it the data is not ORC.
        byte[] old = File.ReadAllBytes(Apache("orc_no_format.orc"));
        old[0] = (byte)'X';
        var notOrc = Assert.Throws<OrcFormatException>(() => OrcFile.Open(old.AsMemory()));
        Assert.Contains("neither its postscript nor its start says ORC", notOrc.Message);
        // The footer's row count (field 6: 2500, uncompressed file) made 2501.
        byte[] bytes = File.ReadAllBytes(Apache("TestOrcFile.testMemoryManagementV11.orc"));
        int at = bytes.AsSpan().LastIndexOf((ReadOnlySpan<byte>)[0x30, 0xC4, 0x13]);
        Assert.True(at > 0);
        bytes[at + 1] = 0xC5;
        var rows = Assert.Throws<OrcFormatException>(() => OrcFile.Open(bytes.AsMemory()));
        Assert.Contains("gives 2501 rows but its stripes hold 2500", rows.Message);
    }

    [Fact]
    public void Encrypted_columns_are_refused_and_the_others_read()
    {
        using OrcFile file = OrcFile.Open(Apache("encrypted_sample1.orc"));
        Assert.Equal(["ssn", "email", "name"], file.Schema.FieldsList.Select(f => f.Name));
        var e = Assert.Throws<OrcFormatException>(() => file.OpenReader());
        Assert.Contains("'ssn' is encrypted", e.Message);
        Assert.Contains("key 'pii'", e.Message);
        Assert.Contains("masked by 'nullify'", e.Message);
        Assert.Throws<OrcFormatException>(() => file.OpenReader(new OrcReadOptions { Columns = ["email"] }));
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Columns = ["name"] });
        RecordBatch batch = Assert.Single(reader.ReadBatches());
        Assert.Equal("Dongjoon Hyun", ((StringArray)batch.Column(0)).GetString(0));
        batch.Dispose();
    }

    public static TheoryData<string, string> Damaged() => new()
    {
        { "corrupt_missing_blob_stream_in_string_dict.orc", "DICTIONARY_DATA" },
        { "corrupt_missing_length_stream_in_string_dict.orc", "Length stream" },
        { "corrupt_negative_dict_entry_lengths.orc", "has length -" },
        { "corrupt_stripe_footer_bad_column_encodings.orc", "stripe" },
    };

    [Theory]
    [MemberData(nameof(Damaged))]
    public void Damaged_files_are_refused_naming_the_damage(string name, string says)
    {
        var e = Assert.Throws<OrcFormatException>(() =>
        {
            using OrcFile file = OrcFile.Open(Apache(name));
            using OrcReader reader = file.OpenReader();
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
        });
        Assert.Contains(says, e.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Timestamps_beyond_the_nanosecond_range_are_refused_and_read_in_a_coarser_unit()
    {
        using OrcFile file = OrcFile.Open(Pyarrow("ts_far.orc"));
        using (OrcReader reader = file.OpenReader())
        {
            var e = Assert.Throws<OrcFormatException>(() => reader.ReadBatches().ToList());
            Assert.Contains("'ts'", e.Message);
            Assert.Contains("0001-01-01 00:00:00", e.Message);
            Assert.Contains("coarser unit", e.Message);
        }
        var micros = new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["ts"] = new TimestampType(TimeUnit.Microsecond, (string?)null) } };
        using (OrcReader reader = file.OpenReader(micros))
        {
            using IpcFile source = IpcFile.Open(Pyarrow("ts_far.source.arrow"));
            using IpcReader sourceReader = source.OpenReader();
            Assert.Equal(ArrowRender.Rows(sourceReader.ReadBatches()), ArrowRender.Rows(reader.ReadBatches()));
            Assert.Equal(TimeUnit.Microsecond, ((TimestampType)reader.Schema.FieldsList[0].DataType).Unit);
        }
        // A finer fraction than the unit asked for is refused, not cut.
        var seconds = new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["ts"] = new TimestampType(TimeUnit.Second, (string?)null) } };
        using (OrcReader reader = file.OpenReader(seconds))
        {
            var e = Assert.Throws<OrcFormatException>(() => reader.ReadBatches().ToList());
            Assert.Contains("finer than the Second unit", e.Message);
        }
    }

    [Fact]
    public void Columns_are_selected_by_name_in_file_order()
    {
        string path = Apache("TestOrcFile.test1.orc");
        using OrcFile file = OrcFile.Open(path);
        using OrcReader all = file.OpenReader();
        List<RecordBatch> full = [.. all.ReadBatches()];
        using OrcReader some = file.OpenReader(new OrcReadOptions { Columns = ["map", "int1", "middle"] });
        Assert.Equal(["int1", "middle", "map"], some.Schema.FieldsList.Select(f => f.Name));
        RecordBatch batch = Assert.Single(some.ReadBatches());
        foreach (string name in (string[])["int1", "middle", "map"])
        {
            int c = all.Schema.GetFieldIndex(name);
            Assert.Equal(ArrowRender.Rows(new RecordBatch(new Schema([all.Schema.FieldsList[c]], null), [full[0].Column(c)], full[0].Length)),
                ArrowRender.Rows(new RecordBatch(new Schema([some.Schema.GetFieldByName(name)], null), [batch.Column(some.Schema.GetFieldIndex(name))], batch.Length)));
        }
        var e = Assert.Throws<ArgumentException>(() => file.OpenReader(new OrcReadOptions { Columns = ["nope"] }));
        Assert.Contains("no column 'nope'", e.Message);
        Assert.Contains("boolean1", e.Message);
        batch.Dispose();
        foreach (RecordBatch b in full) b.Dispose();
    }

    [Fact]
    public void A_row_limit_stops_within_a_stripe_and_the_row_index_numbers_rows()
    {
        // 25 stripes of 100 rows.
        using OrcFile file = OrcFile.Open(Apache("TestOrcFile.testMemoryManagementV11.orc"));
        using OrcReader all = file.OpenReader();
        List<string> rows = ArrowRender.Rows(all.ReadBatches());
        using OrcReader limited = file.OpenReader(new OrcReadOptions { MaxRows = 250, RowIndexColumn = "n" });
        List<RecordBatch> batches = [.. limited.ReadBatches()];
        Assert.Equal([100, 100, 50], batches.Select(b => b.Length));
        Assert.Equal("n", limited.Schema.FieldsList[0].Name);
        Assert.Equal(Enumerable.Range(0, 250).Select(i => (long?)i), batches.SelectMany(b => Values<long>(b.Column(0))));
        Assert.Equal(rows.Take(250), batches.SelectMany(b => ArrowRender.Rows(new RecordBatch(all.Schema, [.. Enumerable.Range(1, b.ColumnCount - 1).Select(b.Column)], b.Length))));
        using OrcReader none = file.OpenReader(new OrcReadOptions { MaxRows = 0 });
        Assert.Empty(none.ReadBatches());
        Assert.Throws<ArgumentException>(() => file.OpenReader(new OrcReadOptions { RowIndexColumn = "int1" }));
        foreach (RecordBatch b in batches) b.Dispose();
    }

    [Fact]
    public void A_filter_keeps_its_rows_with_their_row_numbers()
    {
        using OrcFile file = OrcFile.Open(Apache("TestOrcFile.testMemoryManagementV11.orc"));
        using OrcReader all = file.OpenReader(new OrcReadOptions { RowIndexColumn = "n" });
        List<RecordBatch> full = [.. all.ReadBatches()];
        // int1 is a column; keep rows whose int1 is below 1000, delivering string1 only (int1 read for the filter).
        ScalarExpr filter = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("int1"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1000)));
        using OrcReader filtered = file.OpenReader(new OrcReadOptions { Columns = ["string1"], Filter = filter, FilterRows = true, RowIndexColumn = "n", MaxRows = 30 });
        Assert.True(filtered.FiltersExactly);
        Assert.Equal(["n", "string1"], filtered.Schema.FieldsList.Select(f => f.Name));
        List<string> expected = [];
        foreach (RecordBatch b in full)
        {
            var n = (Int64Array)b.Column(0);
            var int1 = (Int32Array)b.Column(1);
            var string1 = (StringArray)b.Column(2);
            for (int i = 0; i < b.Length; i++)
            {
                if (int1.GetValue(i) is < 1000) expected.Add($"{n.GetValue(i)} | \"{string1.GetString(i)}\"");
            }
        }
        Assert.NotEmpty(expected);
        Assert.Equal(expected.Take(30), ArrowRender.Rows(filtered.ReadBatches()));
        foreach (RecordBatch b in full) b.Dispose();
    }

    public static TheoryData<string> FuzzFindings() =>
        [.. Directory.GetFiles(Path.Combine(Data, "fuzz"), "*.orc").Select(Path.GetFileName).OfType<string>().Order()];

    /// <summary>Inputs the fuzzer found failing otherwise: each reads to the end or is refused with <see cref="OrcFormatException"/>.</summary>
    [Theory]
    [MemberData(nameof(FuzzFindings))]
    public void Fuzz_findings_read_or_are_refused(string name)
    {
        try
        {
            using OrcFile file = OrcFile.Open(Path.Combine(Data, "fuzz", name));
            using OrcReader reader = file.OpenReader();
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
        }
        catch (OrcFormatException)
        {
        }
    }

    /// <summary>
    /// A string length past the data (the fuzzer's: summed first, the lengths wrapped around and the copy read out of
    /// bounds) is refused by name, each length checked against the bytes left.
    /// </summary>
    [Fact]
    public void String_lengths_past_their_data_are_refused_before_any_copy()
    {
        using OrcFile file = OrcFile.Open(Path.Combine(Data, "fuzz", "string_lengths_overflowing.orc"));
        using OrcReader reader = file.OpenReader();
        var e = Assert.Throws<OrcFormatException>(() => reader.ReadBatches().ToList());
        Assert.Contains("'union.field1'", e.Message);
        Assert.Contains("beyond the 243 bytes left", e.Message);
    }

    [Fact]
    public void A_struct_without_fields_reads_as_nulls()
    {
        // pyarrow reads [{}, null, {}]; Arrow C# has no struct without fields: nulls, as the Avro reader reads an empty record.
        using OrcFile file = OrcFile.Open(Pyarrow("empty_struct.orc"));
        using OrcReader reader = file.OpenReader();
        Assert.IsType<NullType>(reader.Schema.FieldsList[0].DataType);
        RecordBatch batch = Assert.Single(reader.ReadBatches());
        Assert.Equal(3, batch.Column(0).NullCount);
        Assert.Equal([1L, 2L, 3L], Values<long>(batch.Column(1)).Select(v => v!.Value));
        batch.Dispose();
    }

    [Fact]
    public void Selecting_no_column_gives_the_rows_without_columns()
    {
        using OrcFile file = OrcFile.Open(Apache("TestOrcFile.testMemoryManagementV11.orc"));
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Columns = [] });
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        Assert.All(batches, b => Assert.Equal(0, b.ColumnCount));
        Assert.Equal(2500, batches.Sum(b => b.Length));
        using OrcReader numbered = file.OpenReader(new OrcReadOptions { Columns = [], RowIndexColumn = "n", MaxRows = 120 });
        Assert.Equal(Enumerable.Range(0, 120).Select(i => (long?)i), numbered.ReadBatches().SelectMany(b => Values<long>(b.Column(0))));
    }

    [Fact]
    public async Task Asynchronous_streamed_and_in_memory_reads_read_alike()
    {
        string path = Apache("TestOrcFile.testUnionAndTimestamp.orc");
        List<string> expected;
        using (OrcFile file = OrcFile.Open(path))
        using (OrcReader reader = file.OpenReader())
            expected = ArrowRender.Rows(reader.ReadBatches());
        await using (OrcFile file = await OrcFile.OpenAsync(path))
        {
            using OrcReader reader = file.OpenReader();
            List<RecordBatch> batches = [];
            await foreach (RecordBatch b in reader.ReadBatchesAsync()) batches.Add(b);
            Assert.Equal(expected, ArrowRender.Rows(batches));
        }
        byte[] bytes = File.ReadAllBytes(path);
        using (OrcFile file = OrcFile.Open(bytes.AsMemory()))
        using (OrcReader reader = file.OpenReader())
            Assert.Equal(expected, ArrowRender.Rows(reader.ReadBatches()));
        // A stream that cannot seek is copied into native memory first.
        using (OrcFile file = OrcFile.Open(new ForwardOnly(new MemoryStream(bytes))))
        using (OrcReader reader = file.OpenReader())
            Assert.Equal(expected, ArrowRender.Rows(reader.ReadBatches()));
    }

    private static IEnumerable<T?> Values<T>(IArrowArray array) where T : struct, IEquatable<T>
    {
        var a = (PrimitiveArray<T>)array;
        for (int i = 0; i < a.Length; i++) yield return a.GetValue(i);
    }

    private static string Wall(long nanoseconds)
    {
        long seconds = Math.DivRem(nanoseconds, 1_000_000_000, out long nanos);
        if (nanos < 0)
        {
            seconds--;
            nanos += 1_000_000_000;
        }
        string text = DateTime.UnixEpoch.AddSeconds(seconds).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        return nanos == 0 ? text : text + "." + nanos.ToString("D9", CultureInfo.InvariantCulture).TrimEnd('0');
    }

    private static IEnumerable<JsonElement> JavaJson(string path)
    {
        using var reader = new StreamReader(new GZipStream(File.OpenRead(path), CompressionMode.Decompress));
        while (reader.ReadLine() is { } line)
        {
            if (line.Length > 0) yield return JsonDocument.Parse(line).RootElement.Clone();
        }
    }

    private sealed class ForwardOnly(Stream inner) : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing) inner.Dispose();
            base.Dispose(disposing);
        }
    }
}
