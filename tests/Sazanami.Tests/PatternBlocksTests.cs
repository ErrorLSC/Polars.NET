using System.Text.RegularExpressions;
using Apache.Arrow;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>Strings read by patterns, against .NET's own reading of each.</summary>
public sealed unsafe class PatternBlocksTests
{
    private static readonly string[] s_atoms = ["a", "b", "ab", "é", "日", "x", @"\.", ".", "[ab]", "[^a]", @"\w", @"\d", "(a|b)", "(ab|日)", "(?:x|é)", "(a)(b)?", "(b)?", "(?=b)", "(?<!a)", @"\b", "(?i:A)", @"\u0061", "[a-c]b"];

    private static readonly string[] s_quantifiers = ["", "", "", "", "*", "+", "?", "{2}", "{1,2}", "*?"];

    // One class of characters, repeated or not, as LINQ and as SQL write it: read over bytes.
    private static string Class(Random random)
    {
        string items = ((string[])["ab", "a-c", @"\u0061-\u007A", "1 ", @"\.x", "a1.", @"\n", "^a", "A-Za-z0-9", "x-"])[random.Next(10)];
        string one = random.Next(3) == 0 ? $@"(?:[^{items.TrimStart('^')}\uD800-\uDFFF]|[\uD800-\uDBFF][\uDC00-\uDFFF])" : $"[{items}]";
        string repeated = one + ((string[])["", "+", "{2}", "{2,}", "{1,3}", "{3}", "+"])[random.Next(7)];
        if (random.Next(4) == 0) repeated = $"({repeated})";
        if (random.Next(6) == 0) repeated = $"(?:{repeated})";
        return (random.Next(5) == 0 ? random.Next(2) == 0 ? "^" : @"\A" : "") + repeated + (random.Next(5) == 0 ? @"\z" : "");
    }

    private static string Pattern(Random random)
    {
        if (random.Next(3) == 0) return Class(random);
        string pattern = string.Concat(Enumerable.Range(0, random.Next(1, 5)).Select(_ => s_atoms[random.Next(s_atoms.Length)] is var atom && atom.StartsWith("(?<!") || atom == @"\b" || atom.StartsWith("(?=") || atom.EndsWith('?') ? atom
            : (atom.Length > 1 && atom[0] is not ('(' or '[' or '\\') ? $"(?:{atom})" : atom) + s_quantifiers[random.Next(s_quantifiers.Length)]));
        if (random.Next(8) == 0) pattern += "|" + s_atoms[random.Next(4)];
        return (random.Next(8) == 0 ? "^" : "") + pattern + (random.Next(8) == 0 ? "$" : "");
    }

    private static string? Text(Random random) => random.Next(9) == 0 ? null
        : string.Concat(Enumerable.Range(0, random.Next(2) == 0 ? random.Next(6) : random.Next(30)).Select(_ => ((string[])["a", "b", "ab", "é", "日", "x", ".", "1", " ", "\n", "A", "👨"])[random.Next(12)]));

    [Fact]
    public void WhatAPatternReads_IsWhatDotNetReads()
    {
        Random random = new(11);
        int runs = 0;
        for (int round = 0; round < 3000; round++)
        {
            string pattern = Pattern(random);
            Regex plain = new(pattern, RegexOptions.CultureInvariant);
            TextPattern compiled = new(pattern, mayBacktrack: true);
            runs += compiled.Runs is null ? 0 : 1;
            string?[] rows = [.. Enumerable.Range(0, 20).Select(_ => Text(random))];
            // A needed text is in every text that has a match.
            string needed = TextPattern.NeededBy(pattern);
            foreach (string? row in rows)
                if (row is not null && plain.IsMatch(row) && !row.Contains(needed, StringComparison.Ordinal)) Assert.Fail($"{pattern}: '{row}' has a match and no '{needed}'");
            using BlockScratch scratch = new();
            using StringViewArray array = FunctionBlocksTests.Texts(rows);
            using ArrowBlocks blocks = new();
            blocks.Open([array]);
            ColumnBlock texts = blocks.Block(0, 0, rows.Length, scratch);
            using TextBlocks.PatternWork work = new(compiled);
            TextPattern.Reader reader = work.Reader;
            int group = random.Next(compiled.Groups + 1);
            string replacement = ((string[])["", "-", "日", "<$0>", "$$", "${0}$0"])[random.Next(6)];
            Same("test", Bits(TextBlocks.Matched(texts, reader, default, scratch)), r => plain.IsMatch(r) ? "true" : "false");
            Same("first", FunctionBlocksTests.Read(TextBlocks.Extracted(texts, reader, group, default, scratch)), r => plain.Match(r).Groups[group] is { Success: true } g ? g.Value : null);
            int most = random.Next(3) == 0 ? 1 : int.MaxValue;
            Same("replaced", FunctionBlocksTests.Read(TextBlocks.Replaced(texts, work, replacement, !replacement.Contains('$'), most, default, scratch)), r => plain.Replace(r, replacement, most == 1 ? 1 : -1));
            Same("all", Lists(TextBlocks.AllExtracted(texts, reader, group, default, scratch)), r => string.Join('|', plain.Matches(r).Select(m => m.Groups[group] is { Success: true } g ? g.Value : "null")));
            Same("split", Lists(TextBlocks.Split(texts, reader, default, scratch)), r => string.Join('|', plain.Split(r)));
            uint* counts = (uint*)TextBlocks.CountMatches(texts, reader, default, scratch).Values;
            for (int r = 0; r < rows.Length; r++) Assert.Equal(rows[r] is { } counted ? (uint)plain.Count(counted) : 0, counts[r]);

            void Same(string what, string?[] given, Func<string, string?> expected)
            {
                for (int r = 0; r < rows.Length; r++)
                {
                    string? wanted = rows[r] is { } row ? expected(row) : null;
                    // (A pattern of .NET's may part the two units of a character: no text of UTF-8 has one of them.)
                    if (wanted is not null && !IsWhole(wanted)) continue;
                    if (wanted != given[r]) Assert.Fail($"{what} of '{rows[r]}' by {pattern} (group {group}, '{replacement}'): '{given[r]}', not '{wanted}'");
                }
            }
        }

        Assert.True(runs > 600, $"{runs} patterns read over bytes");

        static bool IsWhole(string text) => !text.EnumerateRunes().Contains(System.Text.Rune.ReplacementChar);

        static string?[] Bits(ColumnBlock block) => [.. Enumerable.Range(0, block.Length).Select(r => block.Valid != null && (block.Valid[r >> 6] >> (r & 63) & 1) == 0 ? null : (block.Bits[r >> 6] >> (r & 63) & 1) != 0 ? "true" : "false")];
    }

    private static string?[] Lists(ColumnBlock lists)
    {
        string?[] items = FunctionBlocksTests.Read(lists.Items);
        int* offsets = (int*)lists.Values;
        return [.. Enumerable.Range(0, lists.Length).Select(r => lists.Valid != null && (lists.Valid[r >> 6] >> (r & 63) & 1) == 0 ? null : string.Join('|', items[offsets[r]..offsets[r + 1]].Select(static i => i ?? "null")))];
    }

    /// <summary>A pattern that goes over a text again and again tells at once whether it matches; where it does is given up in time, by name.</summary>
    [Fact]
    public void APatternWithoutAnEnd_IsGivenUp()
    {
        TextPattern pattern = new("(a+)+$", mayBacktrack: false, TimeSpan.FromMilliseconds(50));
        string text = new string('a', 60) + "!";
        using TextPattern.Reader reader = new(pattern);
        Assert.False(reader.IsMatch(text));
        Assert.Throws<RegexMatchTimeoutException>(() => reader.Places.Count(text));
        Assert.StartsWith("The pattern '(a+)+$' was not done with one text in 0.05 seconds", pattern.TooSlow().Message);
    }

    /// <summary>LIKE over bytes, a character of any length for each <c>_</c>, against the pattern as a regular expression of characters.</summary>
    [Fact]
    public void Like_IsThatOfCharacters()
    {
        Random random = new(12);
        const string AnyOne = @"(?:[^\uD800-\uDFFF]|[\uD800-\uDBFF][\uDC00-\uDFFF])";
        for (int round = 0; round < 4000; round++)
        {
            string?[][] runs = [.. Enumerable.Range(0, random.Next(1, 5)).Select(_ => (string?[])[.. Enumerable.Range(0, random.Next(4)).Select(_ => random.Next(2) == 0 ? null : ((string[])["a", "b", "ab", "é", "日", "👨", "\n"])[random.Next(7)])])];
            LikePattern like = new(runs);
            Regex expected = new(@"\A(?s:" + string.Join($"{AnyOne}*", runs.Select(static run => string.Concat(run.Select(static p => p is null ? AnyOne : Regex.Escape(p))))) + @")\z");
            for (int i = 0; i < 20; i++)
            {
                if (Text(random) is not { } text) continue;
                Assert.True(like.Matches(System.Text.Encoding.UTF8.GetBytes(text)) == expected.IsMatch(text), $"'{text}' LIKE {expected}");
            }
        }
    }
}
