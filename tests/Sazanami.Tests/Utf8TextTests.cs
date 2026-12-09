using System.Buffers;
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
}
