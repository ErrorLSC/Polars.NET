using System.Buffers;
using System.Globalization;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// A regular expression that is one class of characters, repeated or not, matched over the bytes of UTF-8: <c>[aeiou]</c>, <c>[0-9]+</c>, <c>[^a-z]</c>,
/// <c>^[a-z]{2,}$</c>, <c>([0-9]+)</c>. Its matches are pieces of the runs of such characters: no character of a run ends one, so
/// nothing is ever gone back on. The class names ASCII characters, or all but some of them.
/// </summary>
internal sealed class CharacterRuns
{
    /// <summary>One character beyond U+FFFF, as SQL's patterns have it beside a class turned around (<c>SqlPatterns.classOf</c>).</summary>
    private const string Pair = @"|[\uD800-\uDBFF][\uDC00-\uDFFF])", Halves = @"\uD800-\uDFFF]";

    private readonly bool[] _belongs = new bool[256]; // by byte: of a character beyond ASCII all are, or none is
    private readonly SearchValues<byte> _bytes;
    private readonly int _least, _most;
    private readonly bool _atStart, _atEnd;

    private CharacterRuns(bool[] ascii, bool negated, int least, int most, bool atStart, bool atEnd)
    {
        for (int b = 0; b < 256; b++) _belongs[b] = b < 128 ? ascii[b] != negated : negated;
        _bytes = SearchValues.Create([.. Enumerable.Range(0, 256).Where(b => _belongs[b]).Select(static b => (byte)b)]);
        (_least, _most, _atStart, _atEnd) = (least, most, atStart, atEnd);
    }

    /// <summary>What a pattern of .NET's syntax is, or null for any other than such a one. <paramref name="grouped"/>: its one group captures the whole match.</summary>
    public static CharacterRuns? Of(string pattern, out bool grouped)
    {
        grouped = false;
        ReadOnlySpan<char> left = pattern;
        bool atStart = Accept(ref left, @"\A") || Accept(ref left, "^"), atEnd = false;
        // (.NET's $ stands before a last line feed too: such a pattern is not read here.)
        if (left.EndsWith(@"\z") && !left.EndsWith(@"\\z"))
        {
            left = left[..^2];
            atEnd = true;
        }
        while (true)
        {
            // What stands around the whole. (A class turned around begins as a group does.)
            if (left.StartsWith("(?:") && !left.StartsWith("(?:[^") && left.EndsWith(")")) left = left[3..^1];
            else if ((left.StartsWith("([") || left.StartsWith("((?:[^")) && left.EndsWith(")") && !grouped)
            {
                left = left[1..^1];
                grouped = true;
            }
            else break;
        }
        bool ofCharacters = Accept(ref left, "(?:");
        if (!Accept(ref left, "[")) return null;
        bool negated = Accept(ref left, "^");
        if (ofCharacters && !negated) return null;
        bool[] ascii = new bool[128];
        for (bool any = false; ; any = true)
        {
            if (ofCharacters && Accept(ref left, Halves)) break;
            if (Accept(ref left, "]"))
            {
                if (!any || ofCharacters) return null;
                break;
            }
            if (!One(ref left, out char from)) return null;
            char to = from;
            if (left.Length > 1 && left[0] == '-' && left[1] != ']')
            {
                left = left[1..];
                if (!One(ref left, out to)) return null;
            }
            if (from > to || to > 127) return null;
            ascii.AsSpan(from, to - from + 1).Fill(true);
        }
        if (ofCharacters && !Accept(ref left, Pair)) return null;
        int least = 1, most = 1;
        if (Accept(ref left, "+")) most = int.MaxValue;
        else if (Accept(ref left, "{"))
        {
            if (!Number(ref left, out least) || least == 0) return null;
            most = least;
            if (Accept(ref left, ",") && !Number(ref left, out most)) most = int.MaxValue;
            if (!Accept(ref left, "}") || most < least) return null;
        }
        // (A character beyond U+FFFF is two to .NET: only where as many as there are are taken is that the same.)
        if (!left.IsEmpty || negated && !ofCharacters && (least, most) != (1, int.MaxValue)) return null;
        CharacterRuns runs = new(ascii, negated, least, most, atStart, atEnd);
        return Array.IndexOf(runs._belongs, true) < 0 ? null : runs;

        static bool Accept(ref ReadOnlySpan<char> left, string text)
        {
            if (!left.StartsWith(text)) return false;
            left = left[text.Length..];
            return true;
        }

        static bool Number(ref ReadOnlySpan<char> left, out int number)
        {
            int digits = left.IndexOfAnyExceptInRange('0', '9');
            if (digits <= 0 || !int.TryParse(left[..digits], NumberStyles.None, CultureInfo.InvariantCulture, out number))
            {
                number = 0;
                return false;
            }
            left = left[digits..];
            return true;
        }

        // A character of a class as it is, or by an escape that is one character.
        static bool One(ref ReadOnlySpan<char> left, out char c)
        {
            c = '\0';
            if (left.IsEmpty) return false;
            c = left[0];
            if (c is '[' or ']') return false;
            if (c != '\\')
            {
                left = left[1..];
                return true;
            }
            if (left.Length < 2) return false;
            c = left[1];
            if (c == 'u')
            {
                if (left.Length < 6 || !ushort.TryParse(left.Slice(2, 4), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out ushort unit)) return false;
                c = (char)unit;
                left = left[6..];
                return true;
            }
            char? named = c switch { 'n' => '\n', 'r' => '\r', 't' => '\t', _ => char.IsAscii(c) && !char.IsAsciiLetterOrDigit(c) ? c : null };
            if (named is null) return false;
            c = named.Value;
            left = left[2..];
            return true;
        }
    }

    /// <summary>The next match in a text from <paramref name="at"/> on, where the last one ended (0: from the start), which it moves behind this one; false where there is none.</summary>
    public bool Next(ReadOnlySpan<byte> text, ref int at, out int from)
    {
        from = 0;
        if (_atEnd) return AtEnd(text, ref at, out from);
        if (_atStart && at > 0) return false;
        bool[] belongs = _belongs;
        while (at < text.Length)
        {
            if (!belongs[text[at]])
            {
                if (_atStart) return false;
                int skipped = text[at..].IndexOfAny(_bytes);
                if (skipped < 0) break;
                at += skipped;
            }
            from = at;
            int characters = 0;
            while (at < text.Length && characters < _most && belongs[text[at]])
            {
                at = Behind(text, at);
                characters++;
            }
            if (characters >= _least) return true;
            if (_atStart) return false;
        }
        at = text.Length;
        return false;
    }

    // The match that ends the text: of the run it ends with as much as may be.
    private bool AtEnd(ReadOnlySpan<byte> text, ref int at, out int from)
    {
        from = text.Length;
        if (at > 0) return false;
        int characters = 0;
        while (from > 0 && _belongs[text[from - 1]])
        {
            do from--;
            while (from > 0 && (text[from] & 0xC0) == 0x80);
            characters++;
        }
        if (characters < _least || _atStart && (from > 0 || characters > _most)) return false;
        for (; characters > _most; characters--) from = Behind(text, from);
        at = text.Length;
        return true;
    }

    // Behind the character that begins at a place.
    private static int Behind(ReadOnlySpan<byte> text, int at)
    {
        if (text[at++] < 0x80) return at;
        while (at < text.Length && (text[at] & 0xC0) == 0x80) at++;
        return at;
    }
}
