using System.IO.Compression;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Excel;

namespace Seseragi.Files.Tests;

/// <summary>
/// How values cross into and out of Excel at their edges: batches whose types differ from the writer's schema,
/// text read through schema overrides (ISO 8601 only), times of day at the end of a day, instants outside Excel's
/// dates, refusals of malformed cells, and kept empty rows across batches.
/// </summary>
public class ExcelValueRulesTests
{
    private static string Cell(string reference, string text) => $"<c r=\"{reference}\" t=\"str\"><v>{text}</v></c>";

    private static IArrowArray Longs(IArrowType type, params long[] values) => ArrowArrayFactory.BuildArray(
        new ArrayData(type, values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer.Builder<long>().AppendRange(values).Build()]));

    private static IArrowArray Ints(IArrowType type, params int[] values) => ArrowArrayFactory.BuildArray(
        new ArrayData(type, values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer.Builder<int>().AppendRange(values).Build()]));

    private static RecordBatch Batch(string name, IArrowArray array) => new(new Schema([new Field(name, array.Data.DataType, true)], null), [array], array.Length);

    private static Schema SchemaOf(string name, IArrowType type) => new([new Field(name, type, true)], null);

    private static List<RecordBatch> ReadAll(Stream xlsx, ExcelReadOptions options)
    {
        using var reader = ExcelReader.Open(xlsx, options);
        return [.. reader.ReadBatches()];
    }

    // One text cell under the header "h", read with "h" overridden to a type.
    private static IArrowArray ReadText(string text, IArrowType type)
    {
        var batches = ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), Cell("A2", text)),
            new() { SchemaOverrides = new Dictionary<string, IArrowType> { ["h"] = type } });
        return Assert.Single(batches).Column(0);
    }

    private static ExcelValueException RefusedText(string text, IArrowType type) =>
        Assert.Throws<ExcelValueException>(() => ReadText(text, type));

    [Fact]
    public void Writer_RefusesABatchWhoseUnitOrScaleDiffersFromItsSchema()
    {
        void Refused(IArrowType schemaType, IArrowArray values)
        {
            using var writer = ExcelWriter.Create(new MemoryStream(), SchemaOf("v", schemaType));
            var e = Assert.Throws<ArgumentException>(() => writer.Write(Batch("v", values)));
            Assert.Contains("the writer's schema says", e.Message);
        }
        Refused(DurationType.Second, Longs(DurationType.Millisecond, 1500));
        Refused(new Time32Type(TimeUnit.Second), Ints(new Time32Type(TimeUnit.Millisecond), 1500));
        Refused(new TimestampType(TimeUnit.Microsecond, "UTC"), Longs(new TimestampType(TimeUnit.Microsecond, "Asia/Tokyo"), 0));
        var scale0 = new Decimal128Array.Builder(new Decimal128Type(10, 0)).Append(12345m).Build();
        Refused(new Decimal128Type(10, 2), scale0);
    }

    [Fact]
    public void Overrides_TimestampText_IsIso8601_OffsetsGiveTheInstant()
    {
        var naive = new TimestampType(TimeUnit.Microsecond, (string?)null);
        var tokyo = new TimestampType(TimeUnit.Microsecond, "Asia/Tokyo");
        long Value(string text, TimestampType type) => ((TimestampArray)ReadText(text, type)).GetValue(0)!.Value;
        long Micros(int y, int mo, int d, int h, int mi, int s) => new DateTimeOffset(y, mo, d, h, mi, s, TimeSpan.Zero).ToUnixTimeMilliseconds() * 1000;

        Assert.Equal(Micros(2024, 1, 2, 3, 4, 5), Value("2024-01-02T03:04:05", naive));
        Assert.Equal(Micros(2024, 1, 2, 3, 4, 5) + 123_456, Value(" 2024-01-02 03:04:05.123456 ", naive));
        // An offset names the instant, in a column with or without a zone (shifted once, never twice).
        Assert.Equal(Micros(2024, 1, 1, 18, 4, 5), Value("2024-01-02T03:04:05+09:00", naive));
        Assert.Equal(Micros(2024, 1, 1, 18, 4, 5), Value("2024-01-02T03:04:05+09:00", tokyo));
        // Without one, a zoned column reads the zone's clock time.
        Assert.Equal(Micros(2024, 1, 1, 18, 4, 5), Value("2024-01-02T03:04:05", tokyo));
        foreach (string text in (string[])["01/02/2024 03:04", "Jan 2 2024", "13:00", "1:2:3"])
            Assert.Contains("not an ISO 8601 datetime", RefusedText(text, naive).Message);
        Assert.Contains("does not exist in time zone", RefusedText("2024-03-10T02:30:00", new TimestampType(TimeUnit.Second, "America/New_York")).Message);
        // Nanoseconds end in 2262: later dates are refused, not wrapped around.
        var nanos = new TimestampType(TimeUnit.Nanosecond, (string?)null);
        Assert.Contains("outside what its timestamp[ns] column holds", RefusedText("2300-01-01T00:00:00", nanos).Message);
        Assert.Contains("finer than its timestamp[s] column holds", RefusedText("2024-01-02T03:04:05.5", new TimestampType(TimeUnit.Second, (string?)null)).Message);
    }

    [Fact]
    public void Overrides_DurationText_ReadsWhatCellTextWrites()
    {
        long Value(string text) => ((DurationArray)ReadText(text, DurationType.Microsecond)).GetValue(0)!.Value;
        const long Hour = 3_600_000_000;
        Assert.Equal(26 * Hour, Value("26:00:00"));
        Assert.Equal(-26 * Hour - 500_000, Value("-26:00:00.5"));
        Assert.Equal(26 * Hour, Value("PT26H"));
        Assert.Equal(26 * Hour, Value("1.02:00:00"));
        Assert.Equal(13 * Hour, Value("13:00"));
        Assert.Equal(Hour + 123_000_000, Value("1:2:3")); // .NET's TimeSpan text, as the JSON reader takes it
        Assert.Contains("not a duration", RefusedText("26 hours", DurationType.Microsecond).Message);

        // A 26-hour duration written, read as text, then that text read as a duration again.
        var ms = new MemoryStream();
        ExcelWriter.Write(ms, SchemaOf("h", DurationType.Second), [Batch("h", Longs(DurationType.Second, 26 * 3600))], new() { LeaveOpen = true });
        ms.Position = 0;
        var asText = (StringArray)Assert.Single(ReadAll(ms, new() { SchemaOverrides = new Dictionary<string, IArrowType> { ["h"] = StringType.Default } })).Column(0);
        Assert.Equal("26:00:00", asText.GetString(0));
        Assert.Equal(26 * Hour, Value(asText.GetString(0)));
    }

    [Fact]
    public void Overrides_TimeAndDateText_AreIso8601()
    {
        var time = new Time64Type(TimeUnit.Microsecond);
        Assert.Equal(13 * 3_600_000_000L, ((Time64Array)ReadText("13:00", time)).GetValue(0));
        Assert.Contains("not an HH:mm[:ss] time", RefusedText("1:2:3", time).Message);
        Assert.Equal(19_724, ((Date32Array)ReadText("2024-01-02", Date32Type.Default)).GetValue(0));
        Assert.Contains("not a yyyy-mm-dd date", RefusedText("01/02/2024", Date32Type.Default).Message);
    }

    [Fact]
    public void TimeCells_RoundingToAWholeDay_AreTheDaysLastMicrosecond()
    {
        foreach (string serial in (string[])["0.999999999999", "0.99999999999999989"])
        {
            var inferred = Assert.Single(ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), ExcelReadTests.Num("A2", serial, 2)), new()));
            Assert.Equal(86_399_999_999L, ((Time64Array)inferred.Column(0)).GetValue(0));
            var text = Assert.Single(ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), ExcelReadTests.Num("A2", serial, 2)),
                new() { SchemaOverrides = new Dictionary<string, IArrowType> { ["h"] = StringType.Default } }));
            Assert.Equal("23:59:59.999999", ((StringArray)text.Column(0)).GetString(0));
        }
    }

    [Fact]
    public void Writer_RefusesInstantsOutsideExcelsDates_AndTimesOutsideADay()
    {
        NotSupportedException Refused(IArrowType type, long value)
        {
            using var writer = ExcelWriter.Create(new MemoryStream(), SchemaOf("v", type));
            return Assert.Throws<NotSupportedException>(() => writer.Write(Batch("v", Longs(type, value))));
        }
        foreach (var (type, value) in new (IArrowType, long)[]
        {
            (new TimestampType(TimeUnit.Millisecond, "Asia/Tokyo"), long.MinValue / 1000),
            (new TimestampType(TimeUnit.Second, "Asia/Tokyo"), 253_402_300_000L), // past 9999-12-31 in Tokyo
            (new TimestampType(TimeUnit.Second, (string?)null), long.MaxValue),
        })
        {
            var e = Refused(type, value);
            Assert.Contains("Column 'v', row 2", e.Message);
            Assert.Contains("outside Excel's dates", e.Message);
        }
        Assert.Contains("outside 00:00 to 24:00", Refused(new Time64Type(TimeUnit.Nanosecond), 2 * 86_400_000_000_000L).Message);
        Assert.Contains("outside 00:00 to 24:00", Refused(new Time64Type(TimeUnit.Microsecond), -1).Message);

        // The longest durations are numbers of days, not an overflow.
        using var w = ExcelWriter.Create(new MemoryStream(), SchemaOf("v", DurationType.Second));
        w.Write(Batch("v", Longs(DurationType.Second, long.MaxValue, long.MinValue)));
        w.Complete();
    }

    [Fact]
    public void Writer_ZonedTimestamps_AreTheirWallClock()
    {
        var tokyo = new TimestampType(TimeUnit.Second, "Asia/Tokyo");
        var ms = new MemoryStream();
        long utc = new DateTimeOffset(2024, 1, 1, 18, 4, 5, TimeSpan.Zero).ToUnixTimeSeconds();
        ExcelWriter.Write(ms, SchemaOf("t", tokyo), [Batch("t", Longs(tokyo, utc))], new() { LeaveOpen = true });
        ms.Position = 0;
        var text = Assert.Single(ReadAll(ms, new() { SchemaOverrides = new Dictionary<string, IArrowType> { ["t"] = StringType.Default } }));
        Assert.Equal("2024-01-02 03:04:05", ((StringArray)text.Column(0)).GetString(0));
    }

    [Fact]
    public void Refusals_ShortenValues_AndNameTypesAsArrowDoes()
    {
        string big = new('x', 5000);
        var inferred = Assert.Throws<ExcelValueException>(() =>
            ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), ExcelReadTests.Num("A2", "1"), Cell("A3", big)), new() { InferSchemaLength = 1 }));
        Assert.True(inferred.Message.Length < 300, inferred.Message);
        Assert.Contains("…' in a column of type int64", inferred.Message);
        var given = RefusedText(big, Int64Type.Default);
        Assert.True(given.Message.Length < 300, given.Message);
        Assert.Contains("not an Int64 integer", given.Message);
        Assert.Contains("which is not an Int32 integer", Assert.Throws<ExcelValueException>(() =>
            ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), ExcelReadTests.Num("A2", "1.5")),
                new() { SchemaOverrides = new Dictionary<string, IArrowType> { ["h"] = Int32Type.Default } })).Message);
        var list = Assert.Throws<NotSupportedException>(() => ExcelWriter.Create(new MemoryStream(), SchemaOf("l", new ListType(Int32Type.Default))));
        Assert.Contains("of type list<int32> has no Excel cell form", list.Message);
        var number = Assert.Throws<ExcelFormatException>(() => ReadAll(ExcelReadTests.Sheet("", ExcelReadTests.Num("A1", new string('9', 400) + "x")), new()));
        Assert.True(number.Message.Length < 200, number.Message);
    }

    [Fact]
    public void Numbers_InfinityAsXsdWritesIt()
    {
        var batch = Assert.Single(ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), ExcelReadTests.Num("A2", "INF"), ExcelReadTests.Num("A3", "-INF"), ExcelReadTests.Num("A4", "NaN")), new()));
        var values = (DoubleArray)batch.Column(0);
        Assert.Equal(double.PositiveInfinity, values.GetValue(0));
        Assert.Equal(double.NegativeInfinity, values.GetValue(1));
        Assert.True(double.IsNaN(values.GetValue(2)!.Value));
    }

    [Fact]
    public void MalformedSharedStringIndexesAndBooleans_AreRefused()
    {
        var index = Assert.Throws<ExcelFormatException>(() => ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), """<c r="A2" t="s"><v>abc</v></c>"""), new()));
        Assert.Contains("Invalid shared string index 'abc' in cell A2", index.Message);
        foreach (string value in (string[])["yes", "2"])
        {
            var boolean = Assert.Throws<ExcelFormatException>(() => ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), $"""<c r="A2" t="b"><v>{value}</v></c>"""), new()));
            Assert.Contains($"Invalid boolean '{value}' in cell A2", boolean.Message);
        }
        var ok = Assert.Single(ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), """<c r="A2" t="b"><v>true</v></c>""", """<c r="A3" t="b"><v>0</v></c>"""), new()));
        Assert.Equal([true, false], ((BooleanArray)ok.Column(0)).Select(b => b!.Value));
    }

    [Fact]
    public void CorruptZipEntries_AreFormatErrorsNamingThePart()
    {
        foreach (string part in (string[])["xl/workbook.xml", "xl/s.xml"])
        {
            var bytes = ExcelReadTests.Sheet("", Cell("A1", "h"), ExcelReadTests.Num("A2", "1")).ToArray();
            int data = EntryData(bytes, part);
            for (int i = 0; i < 6; i++) bytes[data + 2 + i] ^= 0x5A;
            var e = Assert.Throws<ExcelFormatException>(() => ReadAll(new MemoryStream(bytes), new()));
            Assert.Contains($"part '{part}' is corrupt", e.Message);
        }

        // Where an entry's compressed data starts (after its local header).
        static int EntryData(byte[] zip, string name)
        {
            var n = Encoding.UTF8.GetBytes(name);
            for (int i = 0; i + 30 < zip.Length; i++)
            {
                if (zip[i] != 0x50 || zip[i + 1] != 0x4B || zip[i + 2] != 3 || zip[i + 3] != 4) continue;
                int nameLength = zip[i + 26] | zip[i + 27] << 8, extra = zip[i + 28] | zip[i + 29] << 8;
                if (zip.AsSpan(i + 30, nameLength).SequenceEqual(n)) return i + 30 + nameLength + extra;
            }
            throw new InvalidOperationException(name);
        }
    }

    [Fact]
    public void KeptEmptyRows_FillBatchesOfTheirSize()
    {
        var sheet = ExcelReadTests.Sheet("", [Cell("A1", "h"), ExcelReadTests.Num("A2", "1"), .. Enumerable.Repeat("", 2500), ExcelReadTests.Num("A2503", "2")]);
        var batches = ReadAll(sheet, new() { DropEmptyRows = false, BatchSize = 1000 });
        Assert.Equal([1000, 1000, 502], batches.Select(b => b.Length));
        var first = (Int64Array)batches[0].Column(0);
        Assert.Equal(1, first.GetValue(0));
        Assert.Equal(2500, batches.Sum(b => b.Column(0).NullCount));
        Assert.Equal(2, ((Int64Array)batches[2].Column(0)).GetValue(501));
    }

    [Fact]
    public void AutofitWidths_CountCharacters()
    {
        var names = new StringArray.Builder().Append("日本語日本語").Build();
        var ms = new MemoryStream();
        ExcelWriter.Write(ms, SchemaOf("名前", StringType.Default), [Batch("名前", names)], new() { Autofit = true, LeaveOpen = true });
        using var zip = new ZipArchive(new MemoryStream(ms.ToArray()));
        using var sheet = new StreamReader(zip.GetEntry("xl/worksheets/sheet1.xml")!.Open());
        // Six characters: 6 * 1.1 + 2 = 8.6 (eighteen UTF-8 bytes would make 21.8).
        Assert.Contains("width=\"8.6\"", sheet.ReadToEnd());
    }

    [Fact]
    public void AHeaderTooLongToWrite_LeavesNothingBehind()
    {
        var e = Assert.Throws<NotSupportedException>(() => ExcelWriter.Create(new MemoryStream(), SchemaOf(new string('n', 40_000), Int32Type.Default)));
        Assert.Contains("exceeds Excel's limit of 32767", e.Message);
    }

    [Fact]
    public void IsoDateCells_AreTheirClockTime_OffsetsIgnored()
    {
        var batch = Assert.Single(ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"),
            """<c r="A2" t="d"><v>2024-01-02T03:04:05+09:00</v></c>""", """<c r="A3" t="d"><v>2024-01-02T03:04:05.5Z</v></c>"""), new()));
        var values = (TimestampArray)batch.Column(0);
        long at = new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero).ToUnixTimeMilliseconds() * 1000;
        Assert.Equal(at, values.GetValue(0));
        Assert.Equal(at + 500_000, values.GetValue(1));
        Assert.Contains("Invalid ISO 8601 date '01/02/2024'", Assert.Throws<ExcelFormatException>(() =>
            ReadAll(ExcelReadTests.Sheet("", Cell("A1", "h"), """<c r="A2" t="d"><v>01/02/2024</v></c>"""), new())).Message);
    }

    [Fact]
    public void Utf16Parts_AreRefused()
    {
        foreach (string part in (string[])["xl/workbook.xml", "xl/s.xml"])
        {
            var ms = new MemoryStream();
            using (var zip = new ZipArchive(ms, ZipArchiveMode.Create, true))
            {
                void Part(string name, string text)
                {
                    using var s = zip.CreateEntry(name).Open();
                    s.Write(name == part ? [.. Encoding.Unicode.GetPreamble(), .. Encoding.Unicode.GetBytes(text)] : Encoding.UTF8.GetBytes(text));
                }
                Part("_rels/.rels", """<Relationships><Relationship Id="r" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>""");
                Part("xl/workbook.xml", """<workbook xmlns:r="r"><sheets><sheet name="S" sheetId="1" r:id="rId1"/></sheets></workbook>""");
                Part("xl/_rels/workbook.xml.rels", """<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="s.xml"/></Relationships>""");
                Part("xl/s.xml", """<worksheet><sheetData><row r="1"><c r="A1"><v>1</v></c></row></sheetData></worksheet>""");
            }
            ms.Position = 0;
            var e = Assert.Throws<ExcelFormatException>(() => ReadAll(ms, new() { HasHeader = false }));
            Assert.Contains("UTF-16", e.Message);
        }
    }

    [Fact]
    public void Decimals_OfEveryWidth_AreNumbersWhenADoubleHoldsThem()
    {
        IArrowArray Fixed<T>(IArrowType type, params T[] values) where T : unmanaged => ArrowArrayFactory.BuildArray(new ArrayData(type, values.Length, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(System.Runtime.InteropServices.MemoryMarshal.AsBytes(values.AsSpan()).ToArray())]));
        var d32 = new Decimal32Type(9, 2);
        var d64 = new Decimal64Type(18, 3);
        var batch = new RecordBatch(new Schema([new Field("a", d32, true), new Field("b", d64, true)], null),
            [Fixed(d32, 123_456_789, -98_765), Fixed(d64, 12_345_678_901_234L, -5L)], 2);
        var ms = new MemoryStream();
        ExcelWriter.Write(ms, batch.Schema, [batch], new() { LeaveOpen = true });
        ms.Position = 0;
        var read = Assert.Single(ReadAll(ms, new()));
        Assert.Equal([1_234_567.89, -987.65], ((DoubleArray)read.Column(0)).Select(v => v!.Value));
        Assert.Equal([12_345_678_901.234, -0.005], ((DoubleArray)read.Column(1)).Select(v => v!.Value));
    }
}
