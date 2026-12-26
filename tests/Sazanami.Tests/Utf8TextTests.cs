using System.Buffers;
using System.Text.Unicode;
using System.Text;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>
/// Where UTF-8 stops being valid (against .NET's decoding rune by rune) and values shortened for messages: 60 bytes at
/// most, cut between whole characters, "…" after.
/// </summary>
public class Utf8TextTests
{
    // The first byte .NET's rune decoder refuses, or -1.
    private static int Reference(ReadOnlySpan<byte> bytes)
    {
        for (int at = 0; at < bytes.Length;)
        {
            if (Rune.DecodeFromUtf8(bytes[at..], out _, out int length) != OperationStatus.Done) return at;
            at += length;
        }
        return -1;
    }

    [Fact]
    public void FirstInvalid_And_ValidPrefix_FindTheFirstByteRuneDecodingRefuses()
    {
        var random = new Random(20261210);
        byte[][] pieces = [[(byte)'a'], [(byte)'z', (byte)','], "é"u8.ToArray(), "語"u8.ToArray(), "😀"u8.ToArray(), [0x80], [0xC3], [0xE8, 0xAA], [0xFF], [0xF0, 0x9F, 0x98], [0xED, 0xA0, 0x80], [0xC0, 0x80]];
        for (int i = 0; i < 20000; i++)
        {
            byte[] bytes = [.. Enumerable.Range(0, random.Next(0, 40)).SelectMany(_ => random.Next(4) == 0 ? pieces[random.Next(pieces.Length)] : pieces[random.Next(5)])];
            int expected = Reference(bytes);
            Assert.Equal(expected, Utf8Text.FirstInvalid(bytes));
            Assert.Equal(expected < 0 ? bytes.Length : expected, Utf8Text.ValidPrefix(bytes));
        }
        // Long ASCII runs before the first invalid byte (the vectorized skip).
        byte[] longRun = [.. Enumerable.Repeat((byte)'x', 1000), .. "é"u8, .. Enumerable.Repeat((byte)'y', 500), 0xC3];
        Assert.Equal(longRun.Length - 1, Utf8Text.FirstInvalid(longRun));
        Assert.Equal(-1, Utf8Text.FirstInvalid([]));
    }

    [Theory]
    [InlineData(0, "")]
    [InlineData(60, "")]
    [InlineData(61, "…")]
    public void ShortValues_AreShownWhole_LongerOnesCut(int length, string after)
    {
        string text = new('a', length);
        Assert.Equal(text[..Math.Min(length, 60)] + after, Utf8Text.Shown(Encoding.UTF8.GetBytes(text)));
        Assert.Equal(text[..Math.Min(length, 60)] + after, Utf8Text.Shown(text));
    }

    [Fact]
    public void CodePoints_AreTheRunesOfAText_OfAnyLength()
    {
        Random random = new(5);
        string[] pieces = ["a", "é", "日", "😀", " ", "e\u0301", "z"];
        for (int round = 0; round < 2000; round++)
        {
            // Around the 16 bytes a vector takes at a time, and beyond.
            string text = string.Concat(Enumerable.Range(0, random.Next(60)).Select(_ => pieces[random.Next(pieces.Length)]));
            Assert.Equal(text.EnumerateRunes().Count(), Utf8Text.CodePoints(Encoding.UTF8.GetBytes(text)));
        }
        Assert.Equal(0, Utf8Text.CodePoints([]));
        // A byte that starts no character counts as one; one that continues none does not.
        Assert.Equal(2, Utf8Text.CodePoints([0xFF, (byte)'a', 0x80]));
    }

    [Fact]
    public void ACutNeverSplitsACharacter_AndKeepsTheLastWholeOne()
    {
        // 58 ASCII bytes, then three-byte characters: the 59th–61st bytes are one, cut before it; the 58th–60th are kept.
        foreach (int ascii in (int[])[56, 57, 58, 59])
        {
            string text = new string('a', ascii) + "語語語";
            int kept = ascii + 3 * ((60 - ascii) / 3);
            string expected = text[..(ascii + (60 - ascii) / 3)] + "…";
            Assert.Equal(expected, Utf8Text.Shown(Encoding.UTF8.GetBytes(text)));
            Assert.Equal(expected, Utf8Text.Shown(text));
            Assert.Equal(kept, Encoding.UTF8.GetByteCount(expected[..^1]));
        }
        // A four-byte character (a surrogate pair in a string) is kept or cut whole.
        string emoji = new string('b', 57) + "😀😀";
        Assert.Equal(new string('b', 57) + "…", Utf8Text.Shown(emoji));
        Assert.Equal(new string('b', 57) + "…", Utf8Text.Shown(Encoding.UTF8.GetBytes(emoji)));
        // Short strings of wide characters are counted in bytes too: 21 characters of three bytes are 63.
        string wide = string.Concat(Enumerable.Repeat("語", 21));
        Assert.Equal(wide[..20] + "…", Utf8Text.Shown(wide));
        Assert.Equal(wide[..20] + "…", Utf8Text.Shown(Encoding.UTF8.GetBytes(wide)));
        string fits = new string('b', 56) + "😀x";
        Assert.Equal(new string('b', 56) + "😀…", Utf8Text.Shown(fits));
        Assert.Equal(new string('b', 56) + "😀…", Utf8Text.Shown(Encoding.UTF8.GetBytes(fits)));
    }

    // Text of every UTF-8 length, U+10FFFF and U+D7FF runs, and (when asked) bytes that are not UTF-8.
    private static byte[] Text(Random random, int length, bool invalid)
    {
        var bytes = new List<byte>();
        while (bytes.Count < length)
        {
            switch (random.Next(invalid ? 7 : 6))
            {
                case 0: bytes.Add((byte)random.Next(0x20, 0x7F)); break;
                case 1: bytes.AddRange(Encoding.UTF8.GetBytes("é")); break;
                case 2: bytes.AddRange(Encoding.UTF8.GetBytes("\uD7FF")); break;
                case 3: bytes.AddRange(Encoding.UTF8.GetBytes("😀")); break;
                case 4: bytes.AddRange(Encoding.UTF8.GetBytes(char.ConvertFromUtf32(0x10FFFF))); break;
                case 5: bytes.Add(0x7F); break;
                default: bytes.Add((byte)random.Next(0x80, 0x100)); break;
            }
        }
        return [.. bytes];
    }

    // ORC's UpperBound before it moved here (06-2026 writer): the oracle for every input, valid or not.
    private static int OrcBound(ReadOnlySpan<byte> value, int limit, Span<byte> bound)
    {
        ReadOnlySpan<byte> prefix = value[..End(value, limit)];
        while (!prefix.IsEmpty)
        {
            int last = End(prefix, prefix.Length - 1);
            if (Rune.DecodeFromUtf8(prefix[last..], out Rune rune, out _) == OperationStatus.Done && rune.Value < 0x10FFFF)
            {
                int next = rune.Value + 1;
                if (next == 0xD800) next = 0xE000;
                prefix[..last].CopyTo(bound);
                return last + new Rune(next).EncodeToUtf8(bound[last..]);
            }
            prefix = prefix[..last];
        }
        return -1;

        static int End(ReadOnlySpan<byte> value, int limit)
        {
            if (limit >= value.Length) return value.Length;
            int end = limit;
            while (end > 0 && (value[end] & 0xC0) == 0x80) end--;
            return end;
        }
    }

    // Parquet's UTF-8 upper bound before it moved here (valid text only).
    private static int ParquetBound(ReadOnlySpan<byte> value, int limit, Span<byte> into)
    {
        int length = Math.Min(limit, value.Length);
        while (length > 0 && length < value.Length && (value[length] & 0xC0) == 0x80) length--;
        value[..length].CopyTo(into);
        while (length > 0)
        {
            Rune.DecodeLastFromUtf8(into[..length], out Rune last, out int size);
            length -= size;
            int next = last.Value == 0xD7FF ? 0xE000 : last.Value + 1;
            if (next > 0x10FFFF) continue;
            return length + new Rune(next).EncodeToUtf8(into[length..]);
        }
        return -1;
    }

    [Fact]
    public void UpperBound_IsParquetsAndOrcsBound_AndBoundsTheText()
    {
        var random = new Random(1024);
        Span<byte> bound = stackalloc byte[64], orc = stackalloc byte[64], parquet = stackalloc byte[64];
        for (int round = 0; round < 20_000; round++)
        {
            bool invalid = round % 3 == 0;
            byte[] text = Text(random, random.Next(1, 40), invalid);
            int limit = random.Next(0, text.Length + 2);
            int end = Utf8Text.CharacterEnd(text, limit);
            Assert.InRange(end, 0, Math.Min(limit, text.Length));
            Assert.True(end == 0 || end == text.Length || (text[end] & 0xC0) != 0x80, "the end is not inside a sequence");
            int length = Utf8Text.UpperBound(text, limit, bound);
            int expected = OrcBound(text, limit, orc);
            Assert.Equal(expected, length);
            if (length < 0) continue;
            Assert.Equal(orc[..expected].ToArray(), bound[..length].ToArray());
            Assert.InRange(length, 1, limit + 1);
            if (!invalid)
            {
                Assert.True(Utf8.IsValid(bound[..length]));
                Assert.Equal(ParquetBound(text, limit, parquet), length);
                Assert.Equal(parquet[..length].ToArray(), bound[..length].ToArray());
            }
            if (end < text.Length) Assert.True(bound[..length].SequenceCompareTo(text) > 0, "a bound above the text it cuts");
        }
    }

    [Fact]
    public void UpperBound_Edges()
    {
        Span<byte> bound = stackalloc byte[16];
        string max = char.ConvertFromUtf32(0x10FFFF);
        Assert.Equal(-1, Utf8Text.UpperBound(Encoding.UTF8.GetBytes(max + max), 5, bound)); // no character has a successor
        int n = Utf8Text.UpperBound(Encoding.UTF8.GetBytes("a" + max + max), 6, bound);
        Assert.Equal("b", Encoding.UTF8.GetString(bound[..n])); // U+10FFFF dropped, the one before taken
        n = Utf8Text.UpperBound(Encoding.UTF8.GetBytes("x\uD7FFz"), 4, bound);
        Assert.Equal("x\uE000", Encoding.UTF8.GetString(bound[..n])); // past the surrogates
        Assert.Equal(1, Utf8Text.CharacterEnd(Encoding.UTF8.GetBytes("aé"), 2)); // é not cut
        Assert.Equal(3, Utf8Text.CharacterEnd(Encoding.UTF8.GetBytes("aé"), 9));
    }
    [Fact]
    public void CodePointEnd_CountsCharacters()
    {
        var random = new Random(4096);
        for (int round = 0; round < 20_000; round++)
        {
            var text = new StringBuilder();
            for (int i = random.Next(0, 30); i > 0; i--)
                text.Append(char.ConvertFromUtf32(random.Next(4) switch { 0 => random.Next(0x20, 0x80), 1 => random.Next(0x80, 0x800), 2 => random.Next(0xE000, 0x10000), _ => random.Next(0x10000, 0x110000) }));
            string s = text.ToString();
            byte[] utf8 = Encoding.UTF8.GetBytes(s);
            int characters = s.EnumerateRunes().Count();
            int count = random.Next(0, characters + 3);
            int end = Utf8Text.CodePointEnd(utf8, count);
            int expected = Encoding.UTF8.GetByteCount(string.Concat(s.EnumerateRunes().Take(count).Select(static r => r.ToString())));
            Assert.Equal(expected, end);
        }
    }

    [Fact]
    public void CodePointEnd_Edges()
    {
        Assert.Equal(0, Utf8Text.CodePointEnd("abc"u8, 0));
        Assert.Equal(0, Utf8Text.CodePointEnd([], 5));
        Assert.Equal(3, Utf8Text.CodePointEnd("aé"u8, 2));
        Assert.Equal(1, Utf8Text.CodePointEnd("aé"u8, 1));
        Assert.Equal(5, Utf8Text.CodePointEnd("😀x"u8, 2));
        // A byte that is not UTF-8 is a character, with the continuation bytes after it.
        Assert.Equal(3, Utf8Text.CodePointEnd([0x80, 0x80, 0x80, 0x41], 1));
        Assert.Equal(2, Utf8Text.CodePointEnd([0xFF, 0x41, 0x42], 2));
        Assert.Throws<ArgumentOutOfRangeException>(() => Utf8Text.CodePointEnd("a"u8, -1));
    }

    [Fact]
    public void Utf16UnitEnd_cuts_as_Java_counts_string_length()
    {
        var random = new Random(1601);
        for (int round = 0; round < 20_000; round++)
        {
            var text = new StringBuilder();
            for (int i = random.Next(0, 40); i > 0; i--)
                text.Append(char.ConvertFromUtf32(random.Next(4) switch { 0 => random.Next(0x20, 0x80), 1 => random.Next(0x80, 0x800), 2 => random.Next(0xE000, 0x10000), _ => random.Next(0x10000, 0x110000) }));
            string s = text.ToString();
            byte[] utf8 = Encoding.UTF8.GetBytes(s);
            int count = random.Next(0, s.Length + 3);
            // The longest prefix of at most count UTF-16 units that does not split a surrogate pair.
            int units = Math.Min(count, s.Length);
            if (units > 0 && units < s.Length && char.IsHighSurrogate(s[units - 1])) units--;
            Assert.Equal(Encoding.UTF8.GetByteCount(s.AsSpan(0, units)), Utf8Text.Utf16UnitEnd(utf8, count));
        }
    }

    [Fact]
    public void Utf16UnitEnd_edges()
    {
        Assert.Equal(0, Utf8Text.Utf16UnitEnd("abc"u8, 0));
        Assert.Equal(0, Utf8Text.Utf16UnitEnd([], 5));
        Assert.Equal(3, Utf8Text.Utf16UnitEnd("aé"u8, 2));
        Assert.Equal(1, Utf8Text.Utf16UnitEnd("a😀"u8, 2)); // the pair is two units: not cut in half
        Assert.Equal(5, Utf8Text.Utf16UnitEnd("a😀"u8, 3));
        Assert.Equal(4, Utf8Text.Utf16UnitEnd("€x"u8, 2));
        Assert.Throws<ArgumentOutOfRangeException>(() => Utf8Text.Utf16UnitEnd("a"u8, -1));
    }
}
