using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Json;

namespace Sazanami.Tests;

/// <summary>JSON texts checked and values found in them by a path: System.Text.Json is the oracle.</summary>
public sealed unsafe class JsonPathTests
{
    private static readonly string[] s_names = ["a", "b", "", "a.b", "é", "$", "a b", "x\"y", "long name of more than sixteen bytes"];

    // A document with white space, escapes, names given twice and nested values.
    private static void Write(Random random, StringBuilder to, int depth)
    {
        void White() => to.Append(random.Next(8) switch { 0 => " ", 1 => "\n\t", _ => "" });
        White();
        switch (random.Next(depth > 4 ? 6 : 9))
        {
            case 0: to.Append(((string[])["0", "-1", "12", "1.5", "-0", "1e3", "1.25E-2", "18446744073709551616", "-9223372036854775809"])[random.Next(9)]); break;
            case 1: to.Append("true"); break;
            case 2: to.Append("false"); break;
            case 3: to.Append("null"); break;
            case 4 or 5: Text(random, to, s_names[random.Next(s_names.Length)] + (random.Next(4) == 0 ? "\n tail of a longer string, 😀" : "")); break;
            case 6:
                to.Append('[');
                for (int i = 0, n = random.Next(5); i < n; i++)
                {
                    if (i > 0) to.Append(',');
                    Write(random, to, depth + 1);
                }
                to.Append(']');
                break;
            default:
                to.Append('{');
                for (int i = 0, n = random.Next(5); i < n; i++)
                {
                    if (i > 0) to.Append(',');
                    White();
                    Text(random, to, s_names[random.Next(s_names.Length)]);
                    White();
                    to.Append(':');
                    Write(random, to, depth + 1);
                }
                White();
                to.Append('}');
                break;
        }
        White();
    }

    private static void Text(Random random, StringBuilder to, string value)
    {
        to.Append('"');
        foreach (char c in value)
        {
            if (c is '"' or '\\') to.Append('\\').Append(c);
            else if (c == '\n') to.Append("\\n");
            else if (random.Next(12) == 0 || char.IsSurrogate(c)) to.Append($"\\u{(int)c:x4}");
            else to.Append(c);
        }
        to.Append('"');
    }

    private static bool IsJson(byte[] text)
    {
        try
        {
            Utf8JsonReader reader = new(text, new JsonReaderOptions { MaxDepth = 512 });
            while (reader.Read())
            {
                if (reader.TokenType is JsonTokenType.String or JsonTokenType.PropertyName) _ = reader.GetString();
            }
            return true;
        }
        catch (Exception e) when (e is JsonException or InvalidOperationException)
        {
            return false;
        }
    }

    [Fact]
    public void Texts_AreJson_AsDotNetSays()
    {
        Random random = new(17);
        int valid = 0;
        for (int round = 0; round < 60_000; round++)
        {
            StringBuilder made = new();
            Write(random, made, 0);
            // Most with a byte or two changed, left out or put in.
            for (int i = round % 3; i > 0 && made.Length > 0; i--)
            {
                int at = random.Next(made.Length);
                const string Others = "{}[],:\"\\0-.eE+tnu \n1";
                char c = Others[random.Next(Others.Length)];
                if (random.Next(3) is var kind && kind == 0) made[at] = c;
                else if (kind == 1) made.Remove(at, 1);
                else made.Insert(at, c);
            }
            byte[] text = Encoding.UTF8.GetBytes(made.ToString());
            if (!System.Text.Unicode.Utf8.IsValid(text) || made.ToString().Any(char.IsSurrogate)) continue;
            bool expected = IsJson(text);
            if (expected) valid++;
            Assert.True(expected == JsonScan.IsValid(text), $"{(expected ? "JSON" : "no JSON")}: {made}");
            Assert.Equal(expected, JsonPath.Parse("$.a[0].b").TryFind(text, out _));
            Assert.Equal(expected, JsonPath.Parse("$[-1][1]").TryFind(text, out _));
            if (!expected) Assert.NotEmpty(JsonScan.Failure(text));
        }
        Assert.InRange(valid, 15_000, 45_000);
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("01")]
    [InlineData("1.")]
    [InlineData(".5")]
    [InlineData("+1")]
    [InlineData("1e")]
    [InlineData("NaN")]
    [InlineData("[1,]")]
    [InlineData("{\"a\":1,}")]
    [InlineData("{\"a\" 1}")]
    [InlineData("{a:1}")]
    [InlineData("'a'")]
    [InlineData("\"a")]
    [InlineData("\"a\nb\"")]
    [InlineData("\"\\ud800\"")]
    [InlineData("\"\\udc00\\ud800\"")]
    [InlineData("\"\\x\"")]
    [InlineData("1 2")]
    [InlineData("[1}")]
    [InlineData("tru")]
    [InlineData("nullx")]
    public void WhatIsNoJson(string text)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(text);
        Assert.False(JsonScan.IsValid(bytes));
        Assert.False(JsonPath.Parse("$").TryFind(bytes, out _));
        Assert.NotEmpty(JsonScan.Failure(bytes));
    }

    [Fact]
    public void Nesting_AsDeepAsTheReaderGoes()
    {
        foreach (int depth in (int[])[1, 63, 64, 65, 128, 511, 512, 513])
        {
            byte[] lists = Encoding.UTF8.GetBytes(new string('[', depth) + new string(']', depth)), objects = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("{\"a\":", depth)) + "1" + new string('}', depth));
            Assert.Equal(depth <= 512, JsonScan.IsValid(lists));
            Assert.Equal(depth <= 512, JsonScan.IsValid(objects));
            Assert.Equal(depth <= 512, JsonPath.Parse("$.a.a").TryFind(objects, out _));
        }
    }

    [Fact]
    public void Values_AreFoundWhereTheyAre()
    {
        Random random = new(23);
        int found = 0;
        for (int round = 0; round < 20_000; round++)
        {
            StringBuilder made = new();
            Write(random, made, 0);
            byte[] text = Encoding.UTF8.GetBytes(made.ToString());
            using JsonDocument document = JsonDocument.Parse(text, new() { MaxDepth = 512 });
            string path = "$";
            JsonElement? expected = document.RootElement;
            for (int step = random.Next(4); step > 0; step--)
            {
                // Mostly a step there is.
                if (expected is { ValueKind: JsonValueKind.Array } array ? random.Next(8) > 0 : random.Next(8) == 0)
                {
                    int index = random.Next(-4, 4), length = expected is { ValueKind: JsonValueKind.Array } list ? list.GetArrayLength() : 0;
                    path += index < 0 && random.Next(2) == 0 ? $"[#{index}]" : $"[{index}]";
                    int at = index < 0 ? index + length : index;
                    expected = at >= 0 && at < length ? expected!.Value[at] : null;
                }
                else
                {
                    string name = s_names[random.Next(s_names.Length)];
                    path += JsonPath.OfName(name)[1..];
                    expected = expected is { ValueKind: JsonValueKind.Object } o && o.TryGetProperty(name, out JsonElement member) ? member : null;
                }
            }
            Assert.True(JsonPath.Parse(path).TryFind(text, out JsonFound value), $"{path} of {made}");
            if (expected is not { } element)
            {
                Assert.True(value.Kind == JsonKind.Missing, $"{path} of {made}");
                continue;
            }
            found++;
            Assert.Equal(element.ValueKind.ToString(), value.Kind.ToString());
            Assert.Equal(element.ValueKind == JsonValueKind.Array ? element.GetArrayLength() : 0, value.Items);
            string written = Encoding.UTF8.GetString(text, value.Start, value.Length);
            Assert.Equal(element.GetRawText(), value.Kind == JsonKind.String ? $"\"{written}\"" : written);
        }
        Assert.InRange(found, 5_000, 20_000);
    }

    [Theory]
    [InlineData("a", "begins with $")]
    [InlineData("$a", "Character 2 is none")]
    [InlineData("$.", "no name behind the point")]
    [InlineData("$..a", "at any depth")]
    [InlineData("$[", "no whole number")]
    [InlineData("$[1", "not closed")]
    [InlineData("$[a]", "'a' between brackets")]
    [InlineData("$[+1]", "'+1' between brackets")]
    [InlineData("$.\"a", "no \" at its end")]
    [InlineData("$['a'", "not closed")]
    public void APathThatIsNone_IsRefused(string path, string message) => Assert.Contains(message, Assert.Throws<FormatException>(() => JsonPath.Parse(path)).Message);

    /// <summary>Several paths at once find what each finds alone, and refuse what each refuses: with steps in common, one inside another, from either end, twice the same.</summary>
    [Fact]
    public void PathsTogether_FindWhatEachFinds()
    {
        Random random = new(31);
        string[] steps = [".a", ".b", ".\"a.b\"", ".é", "[0]", "[1]", "[-1]", "[-2]"];
        for (int round = 0; round < 20_000; round++)
        {
            StringBuilder made = new();
            Write(random, made, 0);
            if (round % 10 == 0 && made.Length > 1) made.Remove(random.Next(made.Length), 1);
            byte[] text = Encoding.UTF8.GetBytes(made.ToString());
            JsonPath[] paths = [.. Enumerable.Range(0, random.Next(1, 6)).Select(_ => JsonPath.Parse("$" + string.Concat(Enumerable.Range(0, random.Next(0, 4)).Select(_ => steps[random.Next(steps.Length)]))))];
            JsonFound[] found = new JsonFound[paths.Length];
            found.AsSpan().Fill(new(JsonKind.True, 1, 2, true));
            bool isJson = new JsonPaths(paths).TryFind(text, found);
            for (int i = 0; i < paths.Length; i++)
            {
                Assert.Equal(paths[i].TryFind(text, out JsonFound alone), isJson);
                if (isJson) Assert.Equal(alone, found[i]);
            }
        }
    }

    private struct Sink() : IJsonSink
    {
        public List<JsonFound> Found { get; } = [];

        public readonly int Count => Found.Count;

        public readonly void Add(in JsonFound found) => Found.Add(found);

        public readonly void KeepFirst(int count) => Found.RemoveRange(count, Found.Count - count);
    }

    /// <summary>Every item and every member, at any step: as walked by hand.</summary>
    [Fact]
    public void ManyValues_AreFoundInTheirOrder()
    {
        static IEnumerable<JsonElement> Every(JsonElement e, string step) => (step, e.ValueKind) switch
        {
            ("[*]", JsonValueKind.Array) => e.EnumerateArray(),
            (".*", JsonValueKind.Object) => e.EnumerateObject().Select(static p => p.Value),
            (".a", JsonValueKind.Object) => e.TryGetProperty("a", out JsonElement a) ? [a] : [],
            ("[0]", JsonValueKind.Array) => e.EnumerateArray().Take(1),
            ("[-1]", JsonValueKind.Array) => e.EnumerateArray().TakeLast(1),
            _ => [],
        };
        Random random = new(29);
        int many = 0;
        for (int round = 0; round < 20_000; round++)
        {
            StringBuilder made = new();
            Write(random, made, 0);
            byte[] text = Encoding.UTF8.GetBytes(made.ToString());
            using JsonDocument document = JsonDocument.Parse(text, new() { MaxDepth = 512 });
            string[] steps = [.. Enumerable.Range(0, random.Next(1, 4)).Select(_ => ((string[])["[*]", ".*", ".a", "[0]", "[-1]"])[random.Next(5)])];
            IEnumerable<JsonElement> expected = [document.RootElement];
            foreach (string step in steps) expected = expected.SelectMany(e => Every(e, step));
            Sink sink = new();
            JsonPath path = JsonPath.Parse("$" + string.Concat(steps));
            Assert.Equal(steps.Any(static s => s.Contains('*')), path.IsMany);
            Assert.True(path.TryFind(text, ref sink));
            string[] written = [.. sink.Found.Select(f => f.Kind == JsonKind.String ? $"\"{Encoding.UTF8.GetString(text, f.Start, f.Length)}\"" : Encoding.UTF8.GetString(text, f.Start, f.Length))];
            Assert.Equal(expected.Select(static e => e.GetRawText()), written);
            if (written.Length > 1) many++;
        }
        Assert.InRange(many, 200, 20_000);
    }

    /// <summary>Strings with escapes beside parts of the text itself: short, long, and in a room that goes on from block to block.</summary>
    [Fact]
    public void Blocks_WithAndWithoutEscapes()
    {
        string[] values = ["short", "a\nb", "", "long enough to lie outside of its view", "long enough\tto lie outside of its view", new string('é', 200) + "\"", "\\"];
        using BlockScratch scratch = new();
        using MapMemo memo = new();
        for (int block = 0; block < 3; block++)
        {
            string[] texts = [.. Enumerable.Range(0, 300).Select(i => i % 11 == 10 ? "no json" : JsonSerializer.Serialize(new { k = values[(i + block) % values.Length], n = i % 5 == 0 ? null : "x" }))];
            ulong[] valid = new ulong[5];
            for (int i = 0; i < 300; i++) if (i % 11 != 10 && i % 13 != 12) valid[i >> 6] |= 1UL << (i & 63);
            fixed (ulong* bits = valid)
            {
                ColumnBlock given = ValueMapTests.Texts(texts, scratch);
                given.Valid = bits;
                ColumnBlock read = TextBlocks.JsonRead(given, JsonPath.Parse("$.k"), JsonAsked.Text, scratch, out ulong* failed, memo);
                Assert.True(failed == null);
                ColumnBlock json = TextBlocks.JsonRead(given, JsonPath.Parse("$.k"), JsonAsked.Json, scratch, out _, memo: null);
                ColumnBlock nulls = TextBlocks.JsonRead(given, JsonPath.Parse("$.n"), JsonAsked.Text, scratch, out _, memo: null);
                for (int i = 0; i < 300; i++)
                {
                    bool isValid = (valid[i >> 6] >> (i & 63) & 1) != 0;
                    Assert.Equal(isValid, (read.Valid[i >> 6] >> (i & 63) & 1) != 0);
                    if (!isValid) continue;
                    Assert.Equal(values[(i + block) % values.Length], Encoding.UTF8.GetString(read.Bytes(i)));
                    Assert.Equal(JsonSerializer.Serialize(values[(i + block) % values.Length]), Encoding.UTF8.GetString(json.Bytes(i)));
                    Assert.Equal(i % 5 != 0, (nulls.Valid[i >> 6] >> (i & 63) & 1) != 0);
                }
                given.Valid = null;
                TextBlocks.JsonRead(given, JsonPath.Parse("$.k"), JsonAsked.Text, scratch, out failed, memo);
                for (int i = 0; i < 300; i++) Assert.Equal(i % 11 == 10, (failed[i >> 6] >> (i & 63) & 1) != 0);
            }
            scratch.Reset();
        }
    }

    /// <summary>The names of an object, those with escapes among them, each its own text.</summary>
    [Fact]
    public void Names_WithEscapes()
    {
        string[] names = [.. Enumerable.Range(0, 400).Select(static i => (i % 3) switch { 0 => $"n{i}", 1 => $"a name with\nescapes that is long {i}", _ => $"\t{i}" })];
        using BlockScratch scratch = new();
        ColumnBlock given = ValueMapTests.Texts([JsonSerializer.Serialize(names.ToDictionary(static n => n, static _ => (int[])[1])), "[1]", "{}"], scratch);
        ColumnBlock lists = TextBlocks.JsonNames(given, JsonPath.Parse("$"), scratch, out ulong* failed);
        Assert.True(failed == null);
        int* offsets = (int*)lists.Values;
        Assert.Equal((0, 400, 400, 400), (offsets[0], offsets[1], offsets[2], offsets[3]));
        ColumnBlock items = *lists.Entries;
        Assert.Equal(names, Enumerable.Range(0, 400).Select(i => Encoding.UTF8.GetString(items.Bytes(i))));
    }
}
