using System.Text;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Csv;

namespace Seseragi.Files.Tests.Csv;

/// <summary>
/// A number written with a leading zero is a code: inference takes its column as text (as DuckDB 2.0 does, which agrees
/// on every text here; Polars infers numbers, and Polars.NET's released readers keep to it).
/// </summary>
public class CsvLeadingZerosTests
{
    private static string Read(string text, CsvReadOptions? options = null) => CsvBehaviourTests.Read(Encoding.UTF8.GetBytes(text), options ?? new());

    [Theory]
    [InlineData("0001", "str")]
    [InlineData("\"0001\"", "str")]
    [InlineData("00", "str")]
    [InlineData("01.10", "str")]
    [InlineData("007.5", "str")]
    [InlineData("00e5", "str")]
    [InlineData("00000000000000000000001", "str")]
    [InlineData("0", "i64")]
    [InlineData("-0", "i64")]
    [InlineData("-0001", "i64")]
    [InlineData("10", "i64")]
    [InlineData("0.5", "f64")]
    [InlineData("0e5", "f64")]
    [InlineData("-007.5", "f64")]
    public void What_is_a_code(string value, string type)
    {
        string read = Read($"a\n{value}\n");
        Assert.StartsWith($"a:{type} |", read);
        if (type == "str") Assert.Equal($"a:str | \"{value.Trim('"')}\"", read);
    }

    [Fact]
    public void One_code_makes_the_column_text() => Assert.Equal("a:str | \"12\" | \"0034\" | \"1.5\"", Read("a\n12\n0034\n1.5\n"));

    [Fact]
    public void Dates_and_times_begin_with_zeros_too() => Assert.StartsWith("d:date,t:time", Read("d,t\n01/02/2024,03:04:05\n").Replace(" ", ""));

    [Theory]
    [InlineData("001.234", "str")] // 1234 in groups, written with zeros
    [InlineData("1.234", "i64")]
    public void Grouped_numbers(string value, string type) =>
        Assert.StartsWith($"a:{type} |", Read($"a\n{value}\n", new() { DecimalComma = true, ThousandsSeparator = ".", Separator = ';' }));

    [Fact]
    public void A_type_given_reads_the_number() =>
        Assert.Equal("a:i64 | 1", Read("a\n0001\n", new() { SchemaOverrides = new Dictionary<string, IArrowType> { ["a"] = Int64Type.Default } }));

    /// <summary>Past the rows inferred from a code is the number it spells: no error (the user's decision).</summary>
    [Fact]
    public void Codes_past_the_rows_inferred_from_are_numbers() =>
        Assert.Equal("a:i64 | 12 | 7", Read("a\n12\n0007\n", new() { InferSchemaLength = 1 }));

    [Fact]
    public void The_released_readers_infer_numbers() =>
        Assert.Equal("a:i64,b:f64 | 1,1.1", Read("a,b\n0001,01.10\n", new() { LeadingZerosAreNumbers = true }).Replace(", ", ","));

    /// <summary>A code in any file inferred from makes a dataset's column text; the partition values keep to numbers.</summary>
    [Fact]
    public void Datasets()
    {
        string root = Directory.CreateTempSubdirectory("codes").FullName;
        try
        {
            foreach (var (month, code) in (ReadOnlySpan<(string, string)>)[("01", "12"), ("02", "0034")])
                File.WriteAllText(Path.Combine(Directory.CreateDirectory(Path.Combine(root, $"month={month}")).FullName, "a.csv"), $"code\n{code}\n");
            using CsvDataset dataset = CsvDataset.Open(root);
            using CsvDatasetReader reader = dataset.OpenReader();
            Assert.Equal(["code:utf8view", "month:int64"], reader.Schema.FieldsList.Select(f => $"{f.Name}:{f.DataType.Name}"));
            Assert.Equal(["\"12\" | 1", "\"0034\" | 2"], ArrowRender.Rows(reader.ReadBatches()));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }
}
