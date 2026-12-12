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

    [Fact]
    public void A_depth_limit_refuses_deeper_values_and_the_default_is_the_readers_own()
    {
        byte[] text = Encoding.UTF8.GetBytes("{\"a\":" + new string('[', 70) + new string(']', 70) + ",\"b\":2}");
        byte[][] names = JsonFields.Names("a", "b");
        JsonSlot[] slots = new JsonSlot[2];
        var reader = JsonTokenReader.Value(text);
        reader.Read();
        JsonFields.Collect(ref reader, names, slots);
        Assert.Equal(JsonTokenType.StartArray, slots[0].Type);
        Assert.Equal(JsonTokenType.Number, slots[1].Type);

        bool refused = false;
        try
        {
            var limited = JsonTokenReader.Value(text);
            limited.Read();
            JsonFields.Collect(ref limited, names, new JsonSlot[2], maxDepth: 64);
        }
        catch (JsonSyntaxException e)
        {
            refused = e.Message == "Nesting deeper than 64 levels.";
        }
        Assert.True(refused);
    }

    [Fact]
    public void IndexOfName_finds_escaped_names_and_ignores_others()
    {
        byte[][] names = JsonFields.Names("add", "remove");
        var reader = JsonTokenReader.Value("{\"x\":1,\"rem\\u006fve\":2}"u8);
        reader.Read();
        reader.Read();
        Assert.Equal(-1, JsonFields.IndexOfName(in reader, names));
        reader.Read();
        reader.Read();
        Assert.Equal(1, JsonFields.IndexOfName(in reader, names));
    }

    private static readonly byte[][] AB = JsonFields.Names("a", "b");

    [Fact]
    public void TryObject_reads_the_root_objects_fields_in_one_pass_and_clears_the_others()
    {
        byte[] text = Encoding.UTF8.GetBytes(""" {"b":"x","a":1,"c":[{"a":2}],"a":3} """);
        JsonSlot[] slots = [new(JsonTokenType.True, 9, 9, false), new(JsonTokenType.True, 9, 9, false)];
        Assert.True(JsonFields.TryObject(text, AB, slots));
        Assert.Equal(3L, JsonFields.Int64(text, slots[0], "a")); // the last of a name named twice; nested ones are not its
        Assert.Equal("x", JsonFields.String(text, slots[1], "b"));

        JsonSlot[] none = [new(JsonTokenType.True, 9, 9, false), default];
        Assert.True(JsonFields.TryObject("{\"c\":1}"u8, AB, none));
        Assert.All(none, s => Assert.False(s.IsPresent)); // slots of an earlier text are not kept
    }

    [Theory]
    [InlineData("[1,2]")]
    [InlineData("\"a\"")]
    [InlineData("null")]
    [InlineData(" 12 ")]
    public void TryObject_is_false_for_another_value(string text)
    {
        JsonSlot[] slots = new JsonSlot[2];
        Assert.False(JsonFields.TryObject(Encoding.UTF8.GetBytes(text), AB, slots));
        Assert.All(slots, s => Assert.False(s.IsPresent));
        Assert.Equal("The stats is not a JSON object.",
            Assert.Throws<FormatException>(() => JsonFields.Object(Encoding.UTF8.GetBytes(text), AB, new JsonSlot[2], "The stats")).Message);
    }

    [Theory]
    [InlineData("")]
    [InlineData("{\"a\":1")]          // cut inside the object
    [InlineData("{\"a\":1,")]
    [InlineData("{\"a\":[1,")]        // cut inside a nested value
    [InlineData("{\"a\":1} x")]       // text after the root
    [InlineData("{\"a\":1}{}")]
    [InlineData("[1] x")]
    [InlineData("{\"a\":tru}")]
    public void TryObject_refuses_what_a_JSON_document_reader_refuses(string text)
    {
        Assert.Throws<JsonSyntaxException>(() => JsonFields.TryObject(Encoding.UTF8.GetBytes(text), AB, new JsonSlot[2]));
        Assert.ThrowsAny<JsonException>(() => JsonDocument.Parse(text));
    }

    [Theory]
    [InlineData("{}")]
    [InlineData("{\"z\":{\"a\":1}}")]
    public void TryObject_leaves_fields_not_there_default(string text)
    {
        JsonSlot[] slots = new JsonSlot[2];
        Assert.True(JsonFields.TryObject(Encoding.UTF8.GetBytes(text), AB, slots));
        Assert.All(slots, s => Assert.False(s.IsPresent));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(246)]
    [InlineData(247)]   // the JSON is 256 chars: the longest text encoded on the stack
    [InlineData(248)]
    [InlineData(5000)]
    public void ReadText_reads_the_strings_UTF8_short_or_long(int length)
    {
        string text = string.Concat(Enumerable.Range(0, length).Select(i => "aé€😀"[i % 4] is var c && char.IsSurrogate(c) ? "x" : c.ToString()));
        string json = $"{{\"s\":\"{text}\"}}";
        Assert.Equal(Encoding.UTF8.GetBytes(json), JsonFields.ReadText(json, static utf8 => utf8.ToArray()));
        Assert.Equal(text, JsonFields.ReadText(json, "s", static (utf8, name) =>
        {
            Span<JsonSlot> slot = stackalloc JsonSlot[1];
            JsonFields.Object(utf8, JsonFields.Names(name), slot, "it");
            return JsonFields.String(utf8, slot[0], name);
        }));
    }

    [Theory]
    [InlineData("""{"x":1,"a":2}""", "a", "2")]
    [InlineData("""{"a":1,"x":{"a":5},"a":[3]}""", "a", "[3]")]       // the last one; a nested member is not the object's
    [InlineData("""{"r\u00e9gion":"\"e\""}""", "région", "\"\\\"e\\\"\"")] // an escaped name, the value as written
    [InlineData("""{"a":1}""", "b", null)]
    [InlineData("""{"ab":1}""", "a", null)]
    [InlineData("""{"\u0061":1}""", "ab", null)]
    public void Member_finds_the_last_value_of_a_name(string json, string name, string? expected)
    {
        byte[] text = Encoding.UTF8.GetBytes(json);
        JsonSlot root = JsonFields.Root(text);
        foreach (JsonSlot found in (JsonSlot[])[JsonFields.Member(text, root, name), JsonFields.Member(text, root, Encoding.UTF8.GetBytes(name))])
        {
            if (expected is null) Assert.False(found.IsPresent);
            else Assert.Equal(expected, Encoding.UTF8.GetString(JsonFields.Text(text, found)));
        }
    }

    [Fact]
    public void Member_matches_long_and_escaped_names_and_is_default_on_other_values()
    {
        string name = new('n', 300);
        byte[] text = Encoding.UTF8.GetBytes($$"""{"{{name[..^1]}}\u006e":7}""");
        JsonSlot root = JsonFields.Root(text);
        Assert.Equal(7L, JsonFields.Int64(text, JsonFields.Member(text, root, name), "n"));
        Assert.False(JsonFields.Member(text, root, name[..^1]).IsPresent);
        Assert.False(JsonFields.Member("[1]"u8, JsonFields.Root("[1]"u8), "a").IsPresent);
    }

    [Theory]
    [InlineData("0.1")]
    [InlineData("-0")]
    [InlineData("16777217")]
    [InlineData("1.00000005960464477539")]
    [InlineData("1.0000000596046447753906251")] // just above a halfway point of floats: through a double it is the halfway point, and rounds down
    [InlineData("3.4028235e38")]
    [InlineData("3.5e38")]                  // beyond the floats: an infinity
    [InlineData("1e-46")]
    [InlineData("-1.5E+3")]
    [InlineData("123456789012345678901234567890")]
    public void Single_reads_a_number_as_Utf8JsonReader_does(string number)
    {
        byte[] text = Encoding.UTF8.GetBytes(number);
        using JsonDocument expected = JsonDocument.Parse(number);
        Assert.Equal(expected.RootElement.GetSingle(), JsonFields.Single(text, JsonFields.Root(text), "f"));
    }

    [Fact]
    public void Single_is_null_for_null_and_refuses_other_values()
    {
        Assert.Null(JsonFields.Single("null"u8, JsonFields.Root("null"u8), "f"));
        Assert.Null(JsonFields.Single([], default, "f"));
        Assert.Throws<FormatException>(() => JsonFields.Single("\"1\""u8, JsonFields.Root("\"1\""u8), "f"));
    }

    [Fact]
    public void WriteRaw_copies_values_as_written()
    {
        byte[] text = Encoding.UTF8.GetBytes("""{"s":"\u00e9\/x","o":{ "a" : [1, 2.50] },"n":1E2,"t":true,"z":null}""");
        JsonSlot root = JsonFields.Root(text);
        var output = new System.Buffers.ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(output))
        {
            writer.WriteStartArray();
            foreach (var (_, value) in JsonFields.Members(text, root, "it")) JsonFields.WriteRaw(writer, text, value);
            writer.WriteEndArray();
        }
        Assert.Equal("""["\u00e9\/x",{ "a" : [1, 2.50] },1E2,true,null]""", Encoding.UTF8.GetString(output.WrittenSpan));
    }

    [Theory]
    [InlineData("12", true, 12L, true)]
    [InlineData("-9223372036854775808", true, long.MinValue, false)]
    [InlineData("9223372036854775808", false, 0L, false)]
    [InlineData("2147483648", true, 2147483648L, false)]
    [InlineData("1.0", false, 0L, false)]
    [InlineData("1e2", false, 0L, false)]
    [InlineData("\"12\"", false, 0L, false)]
    [InlineData("null", false, 0L, false)]
    public void TryInt64_and_TryInt32_read_integers_as_JsonElement_does(string json, bool isLong, long expected, bool isInt)
    {
        byte[] text = Encoding.UTF8.GetBytes(json);
        JsonSlot slot = JsonFields.Root(text);
        using JsonDocument doc = JsonDocument.Parse(json);
        bool number = doc.RootElement.ValueKind == JsonValueKind.Number;
        Assert.Equal(number && doc.RootElement.TryGetInt64(out _), isLong);
        Assert.Equal(number && doc.RootElement.TryGetInt32(out _), isInt);
        Assert.Equal(isLong, JsonFields.TryInt64(text, slot, out long l));
        Assert.Equal(expected, l);
        Assert.Equal(isInt, JsonFields.TryInt32(text, slot, out int i));
        Assert.Equal(isInt ? (int)expected : 0, i);
        Assert.False(JsonFields.TryInt64(text, default, out _));
    }

    [Fact]
    public void Values_are_the_members_values_in_order()
    {
        byte[] text = Encoding.UTF8.GetBytes(""" {"a":1, "\u0001b":{"x":[2]},"a":"s","c":null} """);
        JsonSlot[] values = JsonFields.Values(text, JsonFields.Root(text), "it");
        Assert.Equal(["1", """{"x":[2]}""", "\"s\"", "null"], values.Select(v => Encoding.UTF8.GetString(JsonFields.Text(text, v))));
        Assert.Empty(JsonFields.Values("{}"u8, JsonFields.Root("{}"u8), "it"));
        Assert.Throws<FormatException>(() => JsonFields.Values("[1]"u8, JsonFields.Root("[1]"u8), "it"));
    }
}
