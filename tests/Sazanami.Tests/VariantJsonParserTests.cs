using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Variants;

namespace Sazanami.Tests;

/// <summary>JSON text as variants, against the bytes Spark 4.1's parse_json writes (TestData/variants/parse_json.jsonl).</summary>
public class VariantJsonParserTests
{
    /// <summary>
    /// The oracle's cases this parser answers otherwise, deliberately: Spark reads the first value of text that holds
    /// more and ignores the rest (we refuse such text); Spark lists an object's fields by Java's UTF-16 order of their
    /// names, this encoder by their UTF-8 bytes as the specification orders them ("unsigned byte ordering for UTF-8"):
    /// the two differ for names with characters past U+DFFF.
    /// </summary>
    private static readonly HashSet<string> Differ = ["1 2", "[1]]", "{\"\\uffff\":1,\"😀\":2}"];

    public static TheoryData<string> Cases()
    {
        TheoryData<string> data = [];
        foreach (string line in File.ReadLines(Path.Combine(AppContext.BaseDirectory, "TestData", "variants", "parse_json.jsonl")))
            data.Add(line);
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Texts_are_encoded_as_Spark_parse_json_encodes_them(string line)
    {
        using JsonDocument c = JsonDocument.Parse(line);
        string json = c.RootElement.GetProperty("json").GetString()!;
        using var parser = new VariantJsonParser();
        byte[] text = Encoding.UTF8.GetBytes(json);
        if (Differ.Contains(json))
        {
            if (json.StartsWith('{')) // the same value, its fields listed in another order
            {
                // The same metadata; the fields by UTF-8 bytes, as the specification orders them (U+FFFF's EF BF BF before
                // the emoji's F0 9F 98 80), where Spark lists the emoji first (and so writes what the specification does not allow).
                parser.Parse(text);
                Assert.Equal(c.RootElement.GetProperty("metadata").GetString(), Convert.ToHexStringLower(parser.Metadata));
                Assert.Equal("{\"\uffff\":1,\"😀\":2}", VariantJson.ToJson(parser.Metadata, parser.Value));
            }
            else Assert.Throws<FormatException>(() => parser.Parse(text));
            return;
        }
        if (c.RootElement.TryGetProperty("error", out _))
        {
            Assert.Throws<FormatException>(() => parser.Parse(text));
            return;
        }
        parser.Parse(text);
        Assert.Equal(c.RootElement.GetProperty("metadata").GetString(), Convert.ToHexStringLower(parser.Metadata));
        Assert.Equal(c.RootElement.GetProperty("value").GetString(), Convert.ToHexStringLower(parser.Value));
    }

    [Fact]
    public void A_parser_is_reused_without_leftovers()
    {
        using var parser = new VariantJsonParser();
        parser.Parse("""{"b":1,"a":[1,2,{"c":"x"}]}"""u8);
        parser.Parse("""{"z":true}"""u8);
        Assert.Equal("""{"z":true}""", VariantJson.ToJson(parser.Metadata, parser.Value));
        parser.Parse("7"u8);
        Assert.Equal("010000", Convert.ToHexStringLower(parser.Metadata));
        Assert.Equal("0c07", Convert.ToHexStringLower(parser.Value));
    }

    [Fact]
    public void Refusals_say_what_is_wrong()
    {
        using var parser = new VariantJsonParser();
        Assert.Contains("twice", Assert.Throws<FormatException>(() => parser.Parse("""{"a":1,"a":2}"""u8)).Message);
        Assert.Contains("not JSON", Assert.Throws<FormatException>(() => parser.Parse("{"u8)).Message);
        Assert.Contains("not JSON", Assert.Throws<FormatException>(() => parser.Parse(""u8)).Message);
    }

    [Fact]
    public void Nesting_deeper_than_the_reader_reads_is_refused()
    {
        using var parser = new VariantJsonParser();
        string deep = new string('[', VariantJsonParser.MaxDepth) + new string(']', VariantJsonParser.MaxDepth);
        parser.Parse(Encoding.UTF8.GetBytes(deep));
        Assert.Equal(deep, VariantJson.ToJson(parser.Metadata, parser.Value));
        string deeper = "[" + deep + "]";
        Assert.Throws<FormatException>(() => parser.Parse(Encoding.UTF8.GetBytes(deeper)));
    }

    [Fact]
    public void A_column_of_texts_becomes_variants_nulls_kept_and_a_bad_row_named()
    {
        using var parser = new VariantJsonParser();
        using StringArray texts = new StringArray.Builder().Append("""{"a":1}""").AppendNull().Append("[true]").Build(PooledArrowAllocator.Instance);
        using StructArray variants = parser.ParseColumn(texts);
        Assert.Equal(3, variants.Length);
        Assert.True(variants.IsNull(1));
        var metadata = (BinaryArray)variants.Fields[0];
        var values = (BinaryArray)variants.Fields[1];
        Assert.Equal("""{"a":1}""", VariantJson.ToJson(metadata.GetBytes(0), values.GetBytes(0)));
        Assert.Equal("[true]", VariantJson.ToJson(metadata.GetBytes(2), values.GetBytes(2)));

        using StringArray bad = new StringArray.Builder().Append("1").Append("{").Build(PooledArrowAllocator.Instance);
        Assert.StartsWith("Row 1:", Assert.Throws<FormatException>(() => parser.ParseColumn(bad)).Message);
    }
}
