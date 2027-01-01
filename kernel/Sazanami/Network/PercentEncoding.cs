using System.Buffers;
using System.Globalization;
using System.Text;

namespace Kaminari.Sazanami.Network;

/// <summary>
/// Percent-encoding of URL paths and query strings: strict (RFC 3986, the object stores' and SigV4's), or as
/// <c>java.net.URI</c> quotes a path.
/// </summary>
internal static class PercentEncoding
{
    private static readonly UriCreationOptions s_asWritten = new() { DangerousDisablePathAndQueryCanonicalization = true };

    // What strict encoding keeps, by [encodeSlash ? 0 : 1, encodeEquals ? 0 : 2]: RFC 3986's unreserved characters,
    // then '/' and '='.
    private static readonly SearchValues<char>[] s_kept =
    [
        SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~"),
        SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~/"),
        SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~="),
        SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~/="),
    ];

    /// <summary>
    /// Letters, digits and <c>-_.~</c> stay, every other UTF-8 byte becomes <c>%XX</c> (upper case), an unpaired
    /// surrogate the bytes of U+FFFD: what <see cref="Uri.EscapeDataString(string)"/> gives. <c>/</c> stays unless
    /// <paramref name="encodeSlash"/>, <c>=</c> unless <paramref name="encodeEquals"/> (a partition directory, as
    /// Spark writes one in a Delta log). A value with nothing to encode is returned as it is.
    /// </summary>
    public static string Encode(string value, bool encodeSlash, bool encodeEquals = true)
    {
        SearchValues<char> kept = s_kept[(encodeSlash ? 0 : 1) + (encodeEquals ? 0 : 2)];
        int first = value.AsSpan().IndexOfAnyExcept(kept);
        if (first < 0) return value;
        int length = first;
        foreach (Rune rune in value.AsSpan(first).EnumerateRunes())
            length += rune.IsAscii && kept.Contains((char)rune.Value) ? 1 : 3 * rune.Utf8SequenceLength;
        return string.Create(length, (value, first, kept), static (destination, state) =>
        {
            var (value, first, kept) = state;
            value.AsSpan(0, first).CopyTo(destination);
            int at = first;
            Span<byte> utf8 = stackalloc byte[4];
            foreach (Rune rune in value.AsSpan(first).EnumerateRunes())
            {
                if (rune.IsAscii && kept.Contains((char)rune.Value))
                {
                    destination[at++] = (char)rune.Value;
                    continue;
                }
                foreach (byte b in utf8[..rune.EncodeToUtf8(utf8)])
                {
                    destination[at++] = '%';
                    destination[at++] = HexDigit(b >> 4);
                    destination[at++] = HexDigit(b & 0xF);
                }
            }
        });

        static char HexDigit(int nibble) => (char)(nibble < 10 ? '0' + nibble : 'A' + nibble - 10);
    }

    /// <summary>A query string of <paramref name="pairs"/>, names and values strictly encoded (<c>/</c> too), in their order.</summary>
    public static string Query(IEnumerable<KeyValuePair<string, string>> pairs) =>
        string.Join('&', pairs.Select(static p => Encode(p.Key, encodeSlash: true) + "=" + Encode(p.Value, encodeSlash: true)));

    /// <summary><paramref name="url"/> with <paramref name="pairs"/> added to its query (none: the URL as it is).</summary>
    public static string AppendQuery(string url, IEnumerable<KeyValuePair<string, string>> pairs)
    {
        string query = Query(pairs);
        return query.Length == 0 ? url : url + (url.Contains('?') ? '&' : '?') + query;
    }

    /// <summary>
    /// The URI of an encoded <paramref name="url"/>, its path and query sent exactly as written: the usual
    /// canonicalization would undo escapes that carry meaning (<c>%2E</c>, <c>%2F</c>) and change what was signed.
    /// </summary>
    public static Uri AsWritten(string url) => new(url, s_asWritten);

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
