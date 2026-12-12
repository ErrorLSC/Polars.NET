using System.Text.Json;
using Kaminari.Sazanami.Json;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="JsonNormalizeHelper.Parse"/> (JSON text as .NET objects, one token pass) against what JsonNormalize made
/// of a <see cref="JsonDocument"/> before: the same objects for every text, the same exception for text that is not JSON.
/// </summary>
public class JsonNormalizeParseTests
{
    [Theory]
    [InlineData("""{"a":1,"b":{"c":[1,2.5,"x",null,true,false,{}]},"d":null}""")]
    [InlineData("""[{"a":1},{"a":-9223372036854775808},{"a":9223372036854775808},{"a":1e400},{"a":-0.0},{"a":1E2}]""")]
    [InlineData("""{"a":1,"b":2,"a":3}""")]                          // a name given twice: its last value, in its first place
    [InlineData("""{"café":"😀\n","":""}""")]
    [InlineData("""  "text"  """)]
    [InlineData("12")]
    [InlineData("null")]
    [InlineData("[[[[]]],[]]")]
    public void Texts_read_as_the_document_reading_made_them(string json)
    {
        object? expected;
        using (JsonDocument doc = JsonDocument.Parse(json)) expected = Old(doc.RootElement);
        Assert.Equal(Shown(expected), Shown(JsonNormalizeHelper.Parse(json)));
    }

    [Theory]
    [InlineData("")]
    [InlineData("{")]
    [InlineData("""{"a":1} x""")]
    [InlineData("""{"a":1}{}""")]
    [InlineData("""{'a':1}""")]
    [InlineData("""[1,]""")]
    public void Text_that_is_not_JSON_is_a_JsonException(string json)
    {
        Assert.ThrowsAny<JsonException>(() => JsonDocument.Parse(json).Dispose());
        Assert.IsType<JsonException>(Record.Exception(() => JsonNormalizeHelper.Parse(json)));
    }

    [Fact]
    public void A_lone_surrogate_is_a_JsonException_too() =>
        // (the document reading threw an InvalidOperationException when it took the string)
        Assert.IsType<JsonException>(Record.Exception(() => JsonNormalizeHelper.Parse("""{"a":"\uD800"}""")));

    // How JsonNormalize converted a JsonElement before (ConvertJsonElement), kept as the oracle.
    private static object? Old(JsonElement element) => element.ValueKind switch
    {
        JsonValueKind.Null => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.String => element.GetString(),
        JsonValueKind.Number => element.TryGetInt64(out long i) ? (object)i : element.TryGetDouble(out double d) ? (object)d : element.GetRawText(),
        JsonValueKind.Object => element.EnumerateObject().Aggregate(new Dictionary<string, object?>(), (dict, p) =>
        {
            dict[p.Name] = Old(p.Value);
            return dict;
        }),
        JsonValueKind.Array => element.EnumerateArray().Select(Old).ToList(),
        _ => element.GetRawText(),
    };

    // A value with its types, in order.
    private static string Shown(object? value) => value switch
    {
        null => "null",
        Dictionary<string, object?> dict => "{" + string.Join(",", dict.Select(p => $"{p.Key}:{Shown(p.Value)}")) + "}",
        List<object?> list => "[" + string.Join(",", list.Select(Shown)) + "]",
        double d => $"double {d:R}",
        _ => $"{value.GetType().Name} {value}",
    };
}
