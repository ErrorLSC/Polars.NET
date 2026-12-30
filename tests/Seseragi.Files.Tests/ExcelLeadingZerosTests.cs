using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Excel;

namespace Seseragi.Files.Tests;

/// <summary>
/// Numbers whose format shows leading zeros are codes: a column of them is text, as the sheet shows it. The texts
/// expected of the fixture are those LibreOffice shows (the paragraphs of its .ods).
/// </summary>
public class ExcelLeadingZerosTests
{
    private static string Fixture(string file) => Path.Combine(AppContext.BaseDirectory, "TestData", "excel", file);

    private static (List<string> Types, List<string> Rows) Read(ExcelReader reader)
    {
        using (reader) return ([.. reader.Schema.FieldsList.Select(f => $"{f.Name}:{f.DataType.Name}")], ArrowRender.Rows(reader.ReadBatches()));
    }

    [Theory]
    [InlineData("leading_zeros.xlsx")]
    [InlineData("leading_zeros.xls")]
    [InlineData("leading_zeros.ods")]
    [InlineData("leading_zeros.fods")]
    public void Codes_are_read_as_shown(string file)
    {
        var (types, rows) = Read(ExcelReader.Open(Fixture(file)));
        Assert.Equal(["code:utf8", "postal:utf8", "jp:utf8", "signed:utf8", "mixed:utf8", "amount:double", "text:utf8"], types);
        Assert.Equal(
        [
            "\"0001\" | \"060-0001\" | \"060-0001\" | \"0007\" | \"A001\" | 1.5 | \"0001\"",
            "\"1234\" | \"100-0001\" | \"060\" | \"-0007\" | \"001\" | 2 | \"0002\"",
            "\"12345\" | \"999-9999\" | \"060-01\" | \"0000\" | \"002\" | 3 | \"0003\"",
        ], rows);
    }

    [Theory]
    [InlineData("leading_zeros.xlsx")]
    [InlineData("leading_zeros.ods")]
    public void A_type_given_reads_the_numbers(string file)
    {
        var (types, rows) = Read(ExcelReader.Open(Fixture(file), new() { Columns = ["code", "postal"], SchemaOverrides = new Dictionary<string, IArrowType> { ["code"] = Int32Type.Default, ["postal"] = Int64Type.Default } }));
        Assert.Equal(["code:int32", "postal:int64"], types);
        Assert.Equal(["1 | 600001", "1234 | 1000001", "12345 | 9999999"], rows);
    }

    /// <summary>As Polars.NET's ReadExcel was released: the format's zeros are not looked at, neither for the type nor for the text.</summary>
    [Fact]
    public void Leading_zeros_may_be_left_to_the_numbers()
    {
        var (types, rows) = Read(ExcelReader.Open(Fixture("leading_zeros.xlsx"), new() { Columns = ["code", "mixed"], LeadingZerosAreNumbers = true }));
        Assert.Equal(["code:int64", "mixed:utf8"], types);
        Assert.Equal(["1 | \"A001\"", "1234 | \"1\"", "12345 | \"2\""], rows);
    }

    [Fact]
    public void Binary_workbooks_read_alike()
    {
        var b = new XlsbBuilder();
        int code = b.Style(164, "0000");
        MemoryStream book = b.Sheet("S").Row(0).Text(0, "code").Row(1).Rk(0, 1 << 2 | 2, code).Row(2).Real(0, 42, code).Row(3).FormulaNumber(0, 7, code).EndSheet().Build();
        var (types, rows) = Read(ExcelReader.Open(book));
        Assert.Equal(["code:utf8"], types);
        Assert.Equal(["\"0001\"", "\"0042\"", "\"0007\""], rows);
    }

    /// <summary>Negative numbers are no codes, nor are fractions: such a column stays one of numbers. Past the rows inferred from nothing changes a column's type.</summary>
    [Fact]
    public void Signed_numbers_fractions_and_later_rows()
    {
        var b = new XlsbBuilder();
        int code = b.Style(164, "0000");
        MemoryStream book = b.Sheet("S").Row(0).Text(0, "signed").Text(1, "fraction").Text(2, "late")
            .Row(1).Real(0, -7, code).Real(1, 1.5, code).Real(2, 12)
            .Row(2).Real(0, -8, code).Real(1, 2.5, code).Real(2, 7, code).EndSheet().Build();
        var (types, rows) = Read(ExcelReader.Open(book, new() { InferSchemaLength = 1 }));
        Assert.Equal(["signed:int64", "fraction:double", "late:int64"], types);
        Assert.Equal(["-7 | 1.5 | 12", "-8 | 2.5 | 7"], rows);
    }

    [Theory]
    [InlineData("0000", 7, "0007")]
    [InlineData("00", 123, "123")]
    [InlineData("000-0000", 600001, "060-0001")]
    [InlineData("000\"-\"0000", 600001, "060-0001")]
    [InlineData("000-0000-0000", 9012345678, "090-1234-5678")]
    [InlineData("[$-411]0000_ ;[Red]-0000", 7, "0007")]
    [InlineData("[<=999]000;[<=9999]000\\-00;000\\-0000", 999, "999")]
    [InlineData("[<=999]000;[<=9999]000\\-00;000\\-0000", 1000, "010-00")]
    [InlineData("[>=100]000-000;General", 1234, "001-234")]
    [InlineData("[>=100]000-000;General", 99, null)]
    [InlineData("[>=100]000-000", 99, null)]
    [InlineData("0000", 0, "0000")]
    [InlineData("0000", -7, "-0007")]
    [InlineData("0000", 7.5, null)]
    [InlineData("0000", 1e15, null)]
    [InlineData("0", 7, null)]
    [InlineData("0.00", 7, null)]
    [InlineData("00.00", 7, null)]
    [InlineData("#,##0", 7, null)]
    [InlineData("#000", 7, null)]
    [InlineData("0000%", 7, null)]
    [InlineData("00E+00", 7, null)]
    [InlineData("-0000", 7, null)]
    [InlineData("0000-", 7, null)]
    [InlineData("00--00", 7, null)]
    [InlineData("\"No.\"0000", 7, null)]
    [InlineData("\\Y000000", 7, null)]
    [InlineData("[DBNum1]0000", 7, null)]
    [InlineData("[$¥-411]0000", 7, null)]
    [InlineData("General", 7, null)]
    [InlineData("", 7, null)]
    [InlineData("00000000000000000000000000000000", 7, "00000000000000000000000000000007")] // 32 digits, the most
    [InlineData("000000000000000000000000000000000", 7, null)]
    [InlineData("00/00/0000", 7, null)]
    public void Formats(string code, double value, string? shown)
    {
        uint layout = CellFormat.Of(code).Zeros?.LayoutOf(value) ?? 0;
        if (shown is null)
        {
            Assert.Equal(0u, layout);
            return;
        }
        Span<byte> text = stackalloc byte[64];
        Assert.True(ExcelZeroPadding.TryFormat(value, layout, text, out int written));
        Assert.Equal(shown, Encoding.UTF8.GetString(text[..written]));
    }

    /// <summary>OpenDocument number styles that show more than digits and hyphens, or fewer digits than two, are plain numbers.</summary>
    [Theory]
    [InlineData("""<number:number number:min-integer-digits="4"/>""", "utf8")]
    [InlineData("""<number:number number:decimal-places="0" number:min-integer-digits="4"/>""", "utf8")]
    [InlineData("""<number:number number:min-integer-digits="1"/>""", "int64")]
    [InlineData("""<number:number number:decimal-places="2" number:min-integer-digits="4"/>""", "int64")]
    [InlineData("""<number:number number:min-integer-digits="4" number:grouping="true"/>""", "int64")]
    [InlineData("""<number:text>No.</number:text><number:number number:min-integer-digits="4"/>""", "int64")]
    [InlineData("""<number:text>-</number:text><number:number number:min-integer-digits="4"/>""", "int64")]
    [InlineData("""<number:number number:min-integer-digits="4"><number:embedded-text number:position="2">/</number:embedded-text></number:number>""", "int64")]
    [InlineData("""<number:number number:min-integer-digits="4"><number:embedded-text number:position="4">-</number:embedded-text></number:number>""", "int64")]
    [InlineData("""<number:scientific-number number:min-integer-digits="4" number:min-exponent-digits="2"/>""", "int64")]
    public void Open_document_styles(string number, string type)
    {
        MemoryStream book = OdsBuilder.Build(flat: true,
            OdsBuilder.Table("S", OdsBuilder.Text("n"), """<table:table-cell table:style-name="c" office:value-type="float" office:value="7"/>"""),
            $"""<number:number-style style:name="N">{number}</number:number-style><style:style style:name="c" style:family="table-cell" style:data-style-name="N"/>""");
        var (types, rows) = Read(ExcelReader.Open(book));
        Assert.Equal([$"n:{type}"], types);
        Assert.Equal([type == "utf8" ? "\"0007\"" : "7"], rows);
    }
}
