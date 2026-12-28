using System.Text;
using System.Text.RegularExpressions;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary><see cref="BytePattern"/> beside .NET's expressions: which patterns it takes, and that every match and every group of theirs is where .NET has it.</summary>
public sealed class BytePatternTests
{
    private static List<string> ByNet(string pattern, string text)
    {
        List<string> found = [];
        foreach (Match match in new Regex(pattern, RegexOptions.CultureInvariant).Matches(text))
        {
            found.Add(string.Join(" ", match.Groups.Cast<Group>().Select(g => g.Success ? $"{Encoding.UTF8.GetByteCount(text.AsSpan(0, g.Index))}-{Encoding.UTF8.GetByteCount(text.AsSpan(0, g.Index + g.Length))}" : "none")));
        }
        return found;
    }

    private static List<string> ByBytes(BytePattern pattern, string text)
    {
        List<string> found = [];
        byte[] bytes = Encoding.UTF8.GetBytes(text);
        int[] places = new int[2 * (pattern.Groups + 1)];
        for (int at = 0; pattern.Next(bytes, at, places); at = places[1])
            found.Add(string.Join(" ", Enumerable.Range(0, pattern.Groups + 1).Select(g => places[2 * g] < 0 ? "none" : $"{places[2 * g]}-{places[2 * g + 1]}")));
        return found;
    }

    private static void Same(string pattern, string text)
    {
        BytePattern bytes = BytePattern.Of(pattern) ?? throw new InvalidOperationException($"{pattern} is not taken.");
        List<string> net = ByNet(pattern, text), ours = ByBytes(bytes, text);
        Assert.True(net.SequenceEqual(ours), $"{pattern} in {text.ReplaceLineEndings("~")}: [{string.Join(", ", net)}], not [{string.Join(", ", ours)}]");
    }

    [Theory]
    [InlineData(@"^https?://(?:www\.)?([^/]+)/.*$", "http://www.example.org/a/b", "https://пример.рф/ж?x=1", "http://www./x", "ftp://a/", "http://a/b\n", "http://a/b\nc", "http:///x", "http://www.a")]
    [InlineData(@"^https?://(?:www\.)?([^/]+)/(?s:.)*\z", "http://www.example.org/a\nb", "https:///", "http://a/")]
    [InlineData(@"([0-9]{4})-([0-9]{1,2})(-([0-9]+))?", "2024-1-12 and 2023-11, 99999-123-", "12024-1", "")]
    [InlineData(@"\A(?:Clerk#[0-9]+)\z", "Clerk#0001", "Clerk#0001x", "xClerk#1")]
    [InlineData(@"([a-z]+)@([a-z.]+)", "ab@c.d, éx@y @z q@", "a@b@c")]
    [InlineData(@"<([^>]*)>", "<a><><b c>é<ж>", "<", "<<a>>")]
    [InlineData(@"(x(a)?)b", "xab xb xaab", "xaxb")]
    [InlineData(@"(a)?(b)?c", "abc ac bc c aabbc", "ab")]
    [InlineData("ж[0-9]+", "ж12жж3", "12")]
    [InlineData(@"\Ahttps?://(?:www\.)?((?:[^\u002F\uD800-\uDFFF]|[\uD800-\uDBFF][\uDC00-\uDFFF])+)/.*\z", "http://www.a.org/b", "https://\U0001F600ж.рф/", "http:///")]
    [InlineData(@"\u0061(?:[^\uD800-\uDFFF]|[\uD800-\uDBFF][\uDC00-\uDFFF])*", "xa\U0001F600b\n", "b")]
    [InlineData(@"[\u002D\u0030-\u0039]+", "a-12-", "x")]
    [InlineData(@"[^,;]+", "aé,b;;ж", ",")]
    public void Matches_AreDotNets(string pattern, params string[] texts)
    {
        foreach (string text in texts) Same(pattern, text);
    }

    /// <summary>Those with a choice of how much a class takes, or with a construct it does not know.</summary>
    [Theory]
    [InlineData("a*")]
    [InlineData("a*b*")]
    [InlineData("[a-z]+ing")]
    [InlineData(".*x")]
    [InlineData("a|b")]
    [InlineData("a+?b")]
    [InlineData("(?i)abc")]
    [InlineData("(a+)+b")]
    [InlineData(@"(a)\1")]
    [InlineData(@"\bword")]
    [InlineData(@"\w+")]
    [InlineData("[é]+x")]
    [InlineData("[^a]{2}b")]
    [InlineData("a^b")]
    [InlineData("(?=a)a")]
    [InlineData("(?<name>a)b")]
    [InlineData("")]
    [InlineData("^")]
    [InlineData(@"(?:[^x-\uD800-\uDFFF]|[\uD800-\uDBFF][\uDC00-\uDFFF])+")]
    [InlineData("a**")]
    [InlineData("[a")]
    [InlineData("(a")]
    public void OtherPatterns_AreDotNets(string pattern) => Assert.Null(BytePattern.Of(pattern));

    /// <summary>Patterns put together at random, of those .NET takes, over texts of the same few characters.</summary>
    [Fact]
    public void RandomPatterns_FindWhatDotNetFinds()
    {
        Random random = new(17);
        string[] pieces = ["a", "b", "ab", "é", "-", "[a]", "[^a]", "[^-]", "[ab]", "[^ab-]", "(?s:.)", ".", @"\-", "[a-b]"], times = ["", "", "", "?", "*", "+", "{2}", "{1,2}", "{2,}"];
        string[] characters = ["a", "b", "a", "b", "-", "é", "ж", "\n", "\U0001F600"];
        int taken = 0, found = 0;
        for (int round = 0; round < 60_000; round++)
        {
            string pattern = (random.Next(6) == 0 ? "^" : "") + Made(0) + (random.Next(6) switch { 0 => "$", 1 => @"\z", _ => "" });
            if (BytePattern.Of(pattern) is null) continue;
            taken++;
            for (int t = 0; t < 4; t++)
            {
                string text = string.Concat(Enumerable.Range(0, random.Next(12)).Select(_ => characters[random.Next(characters.Length)]));
                Same(pattern, text);
                found += ByNet(pattern, text).Count;
            }
        }
        Assert.True(taken > 5_000 && found > 10_000, $"{taken} patterns, {found} matches");

        string Made(int depth)
        {
            StringBuilder made = new();
            for (int i = random.Next(1, 5); i > 0; i--)
            {
                if (depth < 2 && random.Next(4) == 0) made.Append(random.Next(2) == 0 ? "(" : "(?:").Append(Made(depth + 1)).Append(')').Append(random.Next(2) == 0 ? "?" : "");
                else made.Append(pieces[random.Next(pieces.Length)]).Append(times[random.Next(times.Length)]);
            }
            return made.ToString();
        }
    }
}
