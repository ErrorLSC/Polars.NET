using System.Buffers;
using System.Globalization;
using System.Text;

namespace Kaminari.Seseragi.Lakehouse.Storage.Http;

/// <summary>Percent-encoding of URL paths and query values: strict (RFC 3986), or as <c>java.net.URI</c> quotes a path.</summary>
internal static class PercentEncoding
{
    /// <summary>
    /// Letters, digits and <c>-_.~</c> stay, every other UTF-8 byte becomes <c>%XX</c> (upper case); <c>/</c> stays
    /// unless <paramref name="encodeSlash"/>.
    /// </summary>
    public static string Encode(string value, bool encodeSlash)
    {
        var builder = new StringBuilder(value.Length + 8);
        foreach (byte b in Encoding.UTF8.GetBytes(value))
        {
            char c = (char)b;
            if (c is >= 'A' and <= 'Z' or >= 'a' and <= 'z' or >= '0' and <= '9' or '-' or '_' or '.' or '~'
                || (c == '/' && !encodeSlash))
                builder.Append(c);
            else
                builder.Append('%').Append(b.ToString("X2", CultureInfo.InvariantCulture));
        }
        return builder.ToString();
    }

    /// <summary>The ASCII characters <c>java.net.URI</c> leaves in a path: unreserved, punctuation, <c>@</c> and <c>/</c>.</summary>
    private static readonly SearchValues<char> s_javaPathChars =
        SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-!.~'()*,;:$&+=@/");

    /// <summary>
    /// A path quoted as <c>java.net.URI</c>'s multi-argument constructors quote one (Hadoop's <c>Path.toUri</c>, which
    /// Spark writes a Delta log's absolute paths by): letters, digits, <c>_-!.~'()*,;:$&amp;+=@/</c> and non-ASCII
    /// characters other than spaces and controls stay; every other character becomes the <c>%XX</c> of its UTF-8 bytes
    /// (upper case), a <c>%</c> always.
    /// </summary>
    public static string JavaUriPath(string path)
    {
        if (path.AsSpan().IndexOfAnyExcept(s_javaPathChars) < 0) return path;
        var quoted = new StringBuilder(path.Length + 16);
        Span<byte> utf8 = stackalloc byte[4];
        foreach (Rune rune in path.EnumerateRunes())
        {
            if (rune.IsAscii ? s_javaPathChars.Contains((char)rune.Value) : Other(rune))
            {
                quoted.Append(rune.ToString());
                continue;
            }
            int bytes = rune.EncodeToUtf8(utf8);
            foreach (byte b in utf8[..bytes]) quoted.Append('%').Append(b.ToString("X2", CultureInfo.InvariantCulture));
        }
        return quoted.ToString();

        // Java's "other" characters: non-ASCII, neither controls nor spaces (Character.isSpaceChar).
        static bool Other(Rune rune) => Rune.GetUnicodeCategory(rune) is not (UnicodeCategory.Control or UnicodeCategory.SpaceSeparator
            or UnicodeCategory.LineSeparator or UnicodeCategory.ParagraphSeparator);
    }
}
