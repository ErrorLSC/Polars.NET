using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Json;
using static Seseragi.Files.Tests.Json.JsonReadTests;

namespace Seseragi.Files.Tests.Json;

/// <summary>
/// Escaped text reads as the same text written plainly: values, map keys, field names and inferred names, long ones
/// (beyond any buffer on the stack) before short ones, since a unit's decoders share one scratch for unescaping.
/// </summary>
public class JsonEscapedTextTests
{
    // Every character as \uXXXX.
    private static string Escaped(string text) => string.Concat(text.Select(c => $"\\u{(int)c:x4}"));

    private static readonly string Long = new('x', 300);

    public static TheoryData<string> TextTypes => ["utf8", "utf8_view", "large_utf8", "dictionary"];

    private static IArrowType Text(string name) => name switch
    {
        "utf8" => StringType.Default,
        "utf8_view" => StringViewType.Default,
        "large_utf8" => LargeStringType.Default,
        _ => new DictionaryType(Int32Type.Default, StringType.Default, false),
    };

    [Theory]
    [MemberData(nameof(TextTypes))]
    public void EscapedStrings_ReadAsTheirText_LongBeforeShort(string type)
    {
        var options = new JsonReadOptions { Schema = Schema(("s", Text(type))) };
        string[] values = [Long, "ab", "é\"\\", Long + "y", "c"];
        string plain = string.Concat(values.Select(v => $"{{\"s\":\"{v.Replace("\\", "\\\\").Replace("\"", "\\\"")}\"}}\n"));
        string escaped = string.Concat(values.Select(v => $"{{\"s\":\"{Escaped(v)}\"}}\n"));
        foreach (Source source in Sources) Assert.Equal(Read(plain, options, source).Rows, Read(escaped, options, source).Rows);
    }

    [Fact]
    public void EscapedBase64_DecodesAsTheSameText()
    {
        // '/' escaped as "\/" or "/": long values (decoded in place over their unescaped text) and short ones.
        var options = new JsonReadOptions { Schema = Schema(("b", BinaryType.Default)) };
        string[] values = [Convert.ToBase64String([.. Enumerable.Repeat((byte)0xFF, 300)]), "a/8=", Convert.ToBase64String([.. Enumerable.Range(0, 256).Select(i => (byte)i)]), "AQ=="];
        string plain = string.Concat(values.Select(v => $"{{\"b\":\"{v}\"}}\n"));
        string slashes = string.Concat(values.Select(v => $"{{\"b\":\"{v.Replace("/", "\\/")}\"}}\n"));
        string unicode = string.Concat(values.Select(v => $"{{\"b\":\"{Escaped(v)}\"}}\n"));
        var expected = Read(plain, options).Rows;
        Assert.Equal(expected, Read(slashes, options).Rows);
        Assert.Equal(expected, Read(unicode, options).Rows);
        // Not base64, escaped or not: refused alike.
        Assert.Equal(Fails("{\"b\":\"a/8\"}", options).Message, Fails("{\"b\":\"a\\/8\"}", options).Message.Replace("a\\/8", "a/8"));
    }

    [Fact]
    public void EscapedMapKeys_AreTheirText()
    {
        var options = new JsonReadOptions { Schema = Schema(("m", new MapType(new Field("key", StringType.Default, false), new Field("value", Int64Type.Default, true)))) };
        string plain = $"{{\"m\":{{\"{Long}\":1,\"a\":2}}}}\n{{\"m\":{{\"b\":3}}}}\n";
        string escaped = $"{{\"m\":{{\"{Escaped(Long)}\":1,\"{Escaped("a")}\":2}}}}\n{{\"m\":{{\"{Escaped("b")}\":3}}}}\n";
        Assert.Equal(Read(plain, options).Rows, Read(escaped, options).Rows);
    }

    [Fact]
    public void EscapedFieldNames_MatchTheirColumns_AndInferAsTheirText()
    {
        string plain = $"{{\"{Long}\":1,\"a\":{{\"b\":2}}}}\n{{\"a\":{{\"b\":3}},\"{Long}\":4}}\n";
        string escaped = $"{{\"{Escaped(Long)}\":1,\"{Escaped("a")}\":{{\"{Escaped("b")}\":2}}}}\n{{\"a\":{{\"{Escaped("b")}\":3}},\"{Escaped(Long)}\":4}}\n";
        // Given: matched by name, exactly and ignoring case.
        var given = new JsonReadOptions { Schema = Schema((Long, Int64Type.Default), ("a", new StructType([new Field("b", Int64Type.Default, true)]))) };
        Assert.Equal(Read(plain, given).Rows, Read(escaped, given).Rows);
        var folded = given with { Schema = Schema((Long.ToUpperInvariant(), Int64Type.Default), ("A", new StructType([new Field("B", Int64Type.Default, true)]))), KeysIgnoreCase = true };
        Assert.Equal(Read(plain, folded).Rows, Read(escaped, folded).Rows);
        // Inferred: the same columns, named by the text.
        var (plainSchema, plainRows) = Read(plain);
        var (escapedSchema, escapedRows) = Read(escaped);
        Assert.Equal(Types(plainSchema), Types(escapedSchema));
        Assert.Equal(plainRows, escapedRows);
    }

    [Fact]
    public void ColumnsLeftOut_OfAnInferredDocument_PassOver_EscapedOrNot_OthersStillFail()
    {
        string document = $"[{{\"a\":1,\"{Long}\":2,\"c\":3}},{{\"{Escaped(Long)}\":4,\"a\":5,\"{Escaped("c")}\":6}}]";
        var options = new JsonReadOptions { Format = JsonFormat.Document, Columns = ["a"] };
        Assert.Equal(["1", "5"], DocumentRows(document, options));
        // No columns at all: the records are still checked against the inferred fields.
        Assert.Equal(2, DocumentRows(document, options with { Columns = [] }).Count);
        // A field the inference did not see fails, named as its text, escaped or not.
        string late = $"[{{\"a\":1}},{{\"a\":2,\"{Escaped("zé")}\":3}}]";
        foreach (IReadOnlyList<string> columns in (IReadOnlyList<string>[])[["a"], []])
        {
            var e = Assert.Throws<JsonValueException>(() => DocumentRows(late, new JsonReadOptions { Format = JsonFormat.Document, Columns = columns, InferSchemaLength = 1 }));
            Assert.Contains("The field 'zé' is not in the records", e.Message);
        }
    }

    [Theory]
    [InlineData("float64", "a Float64 number")]
    [InlineData("float32", "a Float32 number")]
    [InlineData("float16", "a Float16 number")]
    public void NumbersBeyondTheFloat_AreRefused_NamingTheType(string type, string named)
    {
        IArrowType arrow = type switch { "float64" => DoubleType.Default, "float32" => FloatType.Default, _ => HalfFloatType.Default };
        var options = new JsonReadOptions { Schema = Schema(("f", arrow)) };
        Assert.Equal($"Line 1: Column 'f': the number 1e999 is not {named} (out of range).", Fails("{\"f\":1e999}", options).Message);
        Assert.Equal(["null"], Read("{\"f\":1e999}", options with { IgnoreErrors = true }).Rows);
    }

    private static List<string> DocumentRows(string document, JsonReadOptions options)
    {
        using JsonReader reader = JsonReader.Parse(document, options);
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        try { return ArrowRender.Rows(batches); }
        finally { batches.ForEach(b => b.Dispose()); }
    }
}
