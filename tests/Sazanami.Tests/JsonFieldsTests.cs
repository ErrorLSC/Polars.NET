using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;

namespace Sazanami.Tests;

/// <summary><see cref="JsonFields.Root"/>: one JSON value, with nothing but whitespace around it.</summary>
public class JsonFieldsTests
{
    [Theory]
    [InlineData("""{"a":1}""", JsonTokenType.StartObject)]
    [InlineData(" \t\r\n{\"a\":1} \t\r\n", JsonTokenType.StartObject)]
    [InlineData("[1,2]\n", JsonTokenType.StartArray)]
    [InlineData(" \"text\" ", JsonTokenType.String)]
    [InlineData("12", JsonTokenType.Number)]
    public void One_value_is_read(string text, JsonTokenType type) =>
        Assert.Equal(type, JsonFields.Root(Encoding.UTF8.GetBytes(text)).Type);

    [Theory]
    [InlineData("""{"a":1}{"b":2}""", 7)]
    [InlineData("""{"a":1} x""", 8)]
    [InlineData("""[1] [2]""", 4)]
    [InlineData("\"a\" \"b\"", 4)]
    [InlineData("{}\u000b", 2)]
    public void Anything_after_the_value_is_refused(string text, int position)
    {
        var e = Assert.Throws<JsonSyntaxException>(() => JsonFields.Root(Encoding.UTF8.GetBytes(text)));
        Assert.Equal("Only whitespace may follow the JSON value.", e.Message);
        Assert.Equal(position, e.Position);
        Assert.ThrowsAny<JsonException>(() => JsonDocument.Parse(text)); // as a JSON document reader refuses it
    }

    [Theory]
    [InlineData("")]
    [InlineData("  ")]
    public void No_value_is_refused(string text) =>
        Assert.Throws<JsonSyntaxException>(() => JsonFields.Root(Encoding.UTF8.GetBytes(text)));
}
