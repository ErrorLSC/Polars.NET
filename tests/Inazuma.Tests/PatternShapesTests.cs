using System.Text.RegularExpressions;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;

namespace Inazuma.Tests;

/// <summary>Patterns that are searches for plain texts, and SQL's written in .NET's syntax.</summary>
public sealed class PatternShapesTests
{
    /// <summary>What a pattern is read as holds for the texts it matches and no others.</summary>
    [Fact]
    public void ASearchForTexts_IsThePattern()
    {
        Random random = new(13);
        string[] pieces = ["a", "b", "ab", "日", @"\.", ".*", ".*?", "(", ")", "(?:", "|", "^", "$", @"\A", @"\z", @"\Z", "+", "\n", @"\n", "(?s:.)*", "[a]", "👨"];
        string[] characters = ["a", "b", "ab", "日", ".", "\n", "👨"];
        int read = 0;
        for (int round = 0; round < 60_000; round++)
        {
            string pattern = string.Concat(Enumerable.Range(0, random.Next(1, 8)).Select(_ => pieces[random.Next(pieces.Length)]));
            if (random.Next(3) == 0) pattern = $"^({pattern})$";
            if (PatternShapes.read(pattern) is not { Value: var shape }) continue;
            Regex regex;
            try
            {
                regex = new(pattern);
            }
            catch (ArgumentException)
            {
                Assert.Fail($"{pattern} is no pattern, and is read as one");
                throw;
            }
            read++;
            string[] texts = [.. shape.Texts];
            if (shape.End.IsLastLine) texts = [.. texts, .. texts.Select(static t => t + "\n")];
            for (int i = 0; i < 12; i++)
            {
                string text = string.Concat(Enumerable.Range(0, random.Next(5)).Select(_ => characters[random.Next(characters.Length)]));
                if (random.Next(2) == 0) text = (random.Next(3) == 0 ? "b" : "") + texts[random.Next(texts.Length)] + (random.Next(3) == 0 ? "\n" : "") + (random.Next(3) == 0 ? "a" : "");
                bool holds = texts.Any(t => (shape.AtStart, shape.End.IsAnywhere) switch
                {
                    (true, true) => text.StartsWith(t, StringComparison.Ordinal),
                    (true, false) => text == t,
                    (false, true) => text.Contains(t, StringComparison.Ordinal),
                    (false, false) => text.EndsWith(t, StringComparison.Ordinal),
                });
                Assert.True(holds == regex.IsMatch(text), $"{pattern} over '{text}': {holds}");
            }
        }
        Assert.True(read > 2000, $"{read} patterns read");
    }

    /// <summary>The plain ones are plain: no step of a regular expression is made for them.</summary>
    [Theory]
    [InlineData("abc", "Contains abc")]
    [InlineData("^abc", "StartsWith abc")]
    [InlineData("abc$", "EndsWith abc")]
    [InlineData("^abc$", "Is abc")]
    [InlineData("^(a|b\\.c)$", "Is a, b.c")]
    [InlineData("a|b", "Contains a, b")]
    [InlineData(".*abc.*", "Contains abc")]
    [InlineData("a|^b", null)]
    [InlineData("a+", null)]
    [InlineData("a.c", null)]
    public void OfSQL(string pattern, string? expected)
    {
        SqlPattern net = SqlPatterns.translate(new(false, false), false, pattern).ResultValue;
        string? given = PatternShapes.read(net.Net) is { Value: var shape }
            ? $"{(shape.AtStart ? shape.End.IsAnywhere ? "StartsWith" : "Is" : shape.End.IsAnywhere ? "Contains" : "EndsWith")} {string.Join(", ", shape.Texts)}" : null;
        Assert.Equal(expected, given);
    }
}
