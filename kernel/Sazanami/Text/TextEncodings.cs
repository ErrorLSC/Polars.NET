using System.Text;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Text encodings by code page, name or <see cref="Encoding"/>: .NET's own encodings, the legacy code pages through
/// <see cref="CodePagesEncodingProvider"/> asked directly (never registered: that is process-wide), the byte order mark
/// rules, and the decoder that reads each into UTF-8.
/// </summary>
internal static class TextEncodings
{
    /// <summary>The encoding of a code page (932, 1252, 65001 …). Throws <see cref="NotSupportedException"/> for an unknown one.</summary>
    public static Encoding Resolve(int codePage) => CodePagesEncodingProvider.Instance.GetEncoding(codePage) ?? Encoding.GetEncoding(codePage);

    /// <summary>The encoding of a name ("shift_jis", "windows-1252", "utf-8" …). Throws <see cref="ArgumentException"/> for an unknown one.</summary>
    public static Encoding Resolve(string name) => CodePagesEncodingProvider.Instance.GetEncoding(name) ?? Encoding.GetEncoding(name);

    /// <summary>
    /// The encoding a byte order mark at the start of <paramref name="start"/> names (UTF-8, UTF-16 LE or BE; UTF-32 is
    /// not sniffed: FF FE 00 00 is UTF-16LE then a NUL), with the mark's <paramref name="length"/>; null without one.
    /// </summary>
    public static Encoding? DetectBom(ReadOnlySpan<byte> start, out int length)
    {
        (Encoding? encoding, length) = start switch
        {
            [0xEF, 0xBB, 0xBF, ..] => (Encoding.UTF8, 3),
            [0xFF, 0xFE, ..] => (Encoding.Unicode, 2),
            [0xFE, 0xFF, ..] => (Encoding.BigEndianUnicode, 2),
            _ => (null, 0),
        };
        return encoding;
    }

    /// <summary>
    /// The encoding to read a source with: its byte order mark's when none is given or UTF-8 is (the default); the given
    /// one otherwise, its own mark skipped. False when a given non-UTF-8 encoding meets another encoding's mark.
    /// </summary>
    public static bool TryChoose(Encoding? given, ReadOnlySpan<byte> start, out Encoding encoding, out int bomLength)
    {
        Encoding? marked = DetectBom(start, out bomLength);
        encoding = given ?? marked ?? Encoding.UTF8;
        if (marked is null) return true;
        if (given is null || given.CodePage == Encoding.UTF8.CodePage || given.CodePage == marked.CodePage)
        {
            encoding = marked;
            return true;
        }
        bomLength = 0;
        return false;
    }

    /// <summary>
    /// Whether <paramref name="c"/>, which .NET decodes a single byte of <paramref name="codePage"/> to, says that the page has no character there: .NET gives each such byte one of the private
    /// use characters U+F700 to U+F8FF (0xFF of GBK is U+F8F5) instead of refusing it, whatever its fallback. Those of two bytes are characters: the areas pages leave to their users (0xF040 to
    /// 0xF9FC of Shift_JIS). U+F8FF alone is one of Mac OS pages, the logo.
    /// </summary>
    public static bool IsUndefinedByte(int codePage, char c) => c is >= '\uE000' and <= '\uF8FF' && !(c == '\uF8FF' && codePage is >= 10000 and < 10100);

    /// <summary>The name messages give an encoding: .NET's, but for code page 936, which is GBK and not the GB 2312 its name there says.</summary>
    public static string NameOf(Encoding encoding) => encoding.CodePage == 936 ? "gbk" : encoding.WebName;

    /// <summary>
    /// The character that stands in Windows' Japanese code pages where other systems have <paramref name="c"/> for the same sign of JIS X 0208 (the wave dash U+301C is U+FF5E there); null for any other.
    /// </summary>
    public static char? JapaneseTwin(int codePage, char c) => codePage is not (932 or 51932 or 20932) ? null : c switch
    {
        '\u301C' => '\uFF5E', // wave dash
        '\u2212' => '\uFF0D', // minus
        '\u2016' => '\u2225', // double vertical line
        '\u2014' => '\u2015', // dash
        '\u00A2' => '\uFFE0', // cent
        '\u00A3' => '\uFFE1', // pound
        '\u00AC' => '\uFFE2', // not
        '\u00A5' => '\uFFE5', // yen
        '\u203E' => '\uFFE3', // overline
        _ => null,
    };

    /// <summary>The decoder of <paramref name="encoding"/> into UTF-8: strict, or <paramref name="replace"/> invalid units by U+FFFD.</summary>
    public static TextDecoder Decoder(Encoding encoding, bool replace) => encoding.CodePage switch
    {
        65001 => new Utf8TextDecoder(replace),
        1200 => new Utf16TextDecoder(bigEndian: false, replace),
        1201 => new Utf16TextDecoder(bigEndian: true, replace),
        int codePage => (TextDecoder?)LegacyText.For(codePage, replace) ?? new SequentialTextDecoder(encoding, replace),
    };
}
