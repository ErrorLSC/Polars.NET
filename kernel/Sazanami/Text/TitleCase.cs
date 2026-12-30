using System.Globalization;
using System.Text;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Text in title case as .NET's <see cref="TextInfo.ToTitleCase(string)"/> has it, of the invariant culture: the first letter of each word is a capital,
/// the others are small, but a word all in capitals stays as it is.
/// </summary>
internal static class TitleCase
{
    /// <summary>The most bytes the text of <paramref name="text"/> takes.</summary>
    public static int Most(ReadOnlySpan<byte> text) => Ascii.IsValid(text) ? text.Length : checked(3 * text.Length);

    /// <summary>Writes <paramref name="text"/> (UTF-8) in title case to the start of <paramref name="to"/>: the bytes written.</summary>
    public static int Write(ReadOnlySpan<byte> text, Span<byte> to)
    {
        // (.NET takes a string alone. Text of ASCII, most there is, is written here by the same rules.)
        if (!Ascii.IsValid(text)) return Encoding.UTF8.GetBytes(CultureInfo.InvariantCulture.TextInfo.ToTitleCase(Encoding.UTF8.GetString(text)), to);
        int at = 0;
        while (at < text.Length)
        {
            byte first = text[at];
            if (!char.IsAsciiLetter((char)first))
            {
                to[at++] = first;
                continue;
            }
            to[at++] = (byte)(first & ~0x20);
            bool isLowered = char.IsAsciiLetterLower((char)first);
            // Up to the end of the word, or an apostrophe in it: what is behind that is written small whatever it is.
            while (at < text.Length && IsInWord(text[at]))
            {
                int start = at;
                while (at < text.Length && IsInWord(text[at]))
                {
                    isLowered |= char.IsAsciiLetterLower((char)text[at]);
                    if (text[at++] == '\'') break;
                }
                if (isLowered) Ascii.ToLower(text[start..at], to[start..at], out _);
                else text[start..at].CopyTo(to[start..]);
                isLowered |= text[at - 1] == '\'';
            }
        }
        return text.Length;

        static bool IsInWord(byte b) => char.IsAsciiLetterOrDigit((char)b) || b == '\'';
    }
}
