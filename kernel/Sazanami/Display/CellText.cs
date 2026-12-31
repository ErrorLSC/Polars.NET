using System.Buffers;
using System.Globalization;
using System.Text;

namespace Kaminari.Sazanami.Display;

/// <summary>
/// Text measured in the cells of a terminal, where a character of Chinese, Japanese or Korean and most emoji take two and marks set upon others none. What one reads as a character
/// (a letter with its accents, an emoji put together of several) is never cut apart.
/// </summary>
internal static class CellText
{
    // The first and the last of each range of code points two cells wide (Unicode 16, East_Asian_Width W and F), those not assigned between two of them included.
    private static ReadOnlySpan<int> Wide =>
    [
        0x1100, 0x115F, 0x231A, 0x231B, 0x2329, 0x232A, 0x23E9, 0x23EC, 0x23F0, 0x23F0, 0x23F3, 0x23F3, 0x25FD, 0x25FE, 0x2614, 0x2615, 0x2630, 0x2637, 0x2648, 0x2653, 0x267F, 0x267F,
        0x268A, 0x268F, 0x2693, 0x2693, 0x26A1, 0x26A1, 0x26AA, 0x26AB, 0x26BD, 0x26BE, 0x26C4, 0x26C5, 0x26CE, 0x26CE, 0x26D4, 0x26D4, 0x26EA, 0x26EA, 0x26F2, 0x26F3, 0x26F5, 0x26F5,
        0x26FA, 0x26FA, 0x26FD, 0x26FD, 0x2705, 0x2705, 0x270A, 0x270B, 0x2728, 0x2728, 0x274C, 0x274C, 0x274E, 0x274E, 0x2753, 0x2755, 0x2757, 0x2757, 0x2795, 0x2797, 0x27B0, 0x27B0,
        0x27BF, 0x27BF, 0x2B1B, 0x2B1C, 0x2B50, 0x2B50, 0x2B55, 0x2B55, 0x2E80, 0x303E, 0x3041, 0x3247, 0x3250, 0xA4C6, 0xA960, 0xA97C, 0xAC00, 0xD7A3, 0xF900, 0xFAFF, 0xFE10, 0xFE19,
        0xFE30, 0xFE6B, 0xFF01, 0xFF60, 0xFFE0, 0xFFE6, 0x16FE0, 0x1B2FB, 0x1D300, 0x1D376, 0x1F004, 0x1F004, 0x1F0CF, 0x1F0CF, 0x1F18E, 0x1F18E, 0x1F191, 0x1F19A, 0x1F200, 0x1F320,
        0x1F32D, 0x1F335, 0x1F337, 0x1F37C, 0x1F37E, 0x1F393, 0x1F3A0, 0x1F3CA, 0x1F3CF, 0x1F3D3, 0x1F3E0, 0x1F3F0, 0x1F3F4, 0x1F3F4, 0x1F3F8, 0x1F43E, 0x1F440, 0x1F440, 0x1F442, 0x1F4FC,
        0x1F4FF, 0x1F53D, 0x1F54B, 0x1F54E, 0x1F550, 0x1F567, 0x1F57A, 0x1F57A, 0x1F595, 0x1F596, 0x1F5A4, 0x1F5A4, 0x1F5FB, 0x1F64F, 0x1F680, 0x1F6C5, 0x1F6CC, 0x1F6CC, 0x1F6D0, 0x1F6D2,
        0x1F6D5, 0x1F6DF, 0x1F6EB, 0x1F6EC, 0x1F6F4, 0x1F6FC, 0x1F7E0, 0x1F7F0, 0x1F90C, 0x1F93A, 0x1F93C, 0x1F945, 0x1F947, 0x1F9FF, 0x1FA70, 0x1FAF8, 0x20000, 0x3FFFD,
    ];

    // Characters a terminal acts on, or that turn the order of those behind them: none of them may reach a line of a table.
    private static readonly SearchValues<char> Acting = SearchValues.Create(
        [.. Enumerable.Range(0, 0x20).Concat(Enumerable.Range(0x7F, 0x21)).Concat(Enumerable.Range(0x2028, 7)).Concat(Enumerable.Range(0x2066, 4)).Select(static c => (char)c)]);

    /// <summary>The text on one line: line ends, tabs and what a terminal would act on as signs that stand for them.</summary>
    public static string OneLine(string text) =>
        !text.AsSpan().ContainsAny(Acting) ? text : string.Create(text.Length, text, static (to, from) =>
        {
            for (int i = 0; i < to.Length; i++)
            {
                to[i] = !Acting.Contains(from[i]) ? from[i] : from[i] switch
                {
                    < ' ' => (char)(0x2400 + from[i]),
                    '\x7F' => '\u2421',
                    _ => '\uFFFD',
                };
            }
        });

    /// <summary>How many cells the text takes.</summary>
    public static int Width(ReadOnlySpan<char> text)
    {
        if (Ascii.IsValid(text)) return text.Length;
        int width = 0;
        while (!text.IsEmpty)
        {
            int length = StringInfo.GetNextTextElementLength(text);
            width += WidthOfOne(text[..length]);
            text = text[length..];
        }
        return width;
    }

    /// <summary>The text where it fits into <paramref name="most"/> cells (1 at least), else its beginning and <see cref="ValueText.Rest"/>.</summary>
    public static string Cut(string text, int most)
    {
        if (Width(text) <= most) return text;
        int at = 0;
        for (int width = 1; at < text.Length;)
        {
            int length = StringInfo.GetNextTextElementLength(text.AsSpan(at));
            width += WidthOfOne(text.AsSpan(at, length));
            if (width > most) break;
            at += length;
        }
        return text[..at] + ValueText.Rest;
    }

    // The cells of what one reads as a character: two at most, however many code points it is made of.
    private static int WidthOfOne(ReadOnlySpan<char> element)
    {
        int width = 0;
        foreach (Rune rune in element.EnumerateRunes()) width += rune.Value == 0xFE0F ? 1 : WidthOf(rune); // (FE0F: shown as an emoji, two wide.)
        return Math.Min(width, 2);
    }

    private static int WidthOf(Rune rune)
    {
        if (rune.IsAscii) return 1;
        int at = Wide.BinarySearch(rune.Value);
        // (Between a first and a last: the place it would have is odd.)
        if (at >= 0 || (~at & 1) != 0) return 2;
        return Rune.GetUnicodeCategory(rune) is UnicodeCategory.NonSpacingMark or UnicodeCategory.EnclosingMark or UnicodeCategory.Format ? 0 : 1;
    }
}
