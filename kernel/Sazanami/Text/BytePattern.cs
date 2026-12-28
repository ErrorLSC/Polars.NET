using System.Buffers;
using System.Globalization;
using System.Text;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// The plainer regular expressions, matched over UTF-8 as it lies: texts, classes of characters repeated, groups that may be missing, and the ends of the text
/// (<c>^https?://(?:www\.)?([^/]+)/.*\z</c>). What each match and its groups take is what .NET finds; it is found without making UTF-16 of a text, nor a
/// <see cref="System.Text.RegularExpressions.Match"/> of a match.
/// </summary>
/// <remarks>
/// Taken are the patterns whose classes are repeated without a choice: what may stand behind one is not in it, so that it ends where its characters do and is never tried shorter.
/// Left to choose are the groups that may be missing: with them first, without them then, few of them (<see cref="MostChoices"/>). A class holds every character beyond ASCII or none (<c>[^/]</c>, <c>[a-z0-9]</c>):
/// its bytes are then as good as its characters. Every other pattern (<see cref="Of"/> gives null) is .NET's.
/// </remarks>
internal sealed class BytePattern
{
    private const int MostChoices = 4;

    private enum Kind : byte
    {
        /// <summary>A text.</summary>
        Literal,

        /// <summary>Characters of a class, as many as there are, between two numbers.</summary>
        Run,

        /// <summary>A group begins, or ends.</summary>
        Open, Close,

        /// <summary>What follows up to <see cref="Step.Behind"/> may be missing.</summary>
        Maybe,

        /// <summary>The end of the text; the end of the text or a line feed that is its last character.</summary>
        End, EndOrFeed,
    }

    private sealed record Step(Kind Kind)
    {
        public byte[] Text { get; init; } = [];

        /// <summary>By byte, what a run is made of; of what may be missing, what it begins with.</summary>
        public bool[] Class { get; init; } = [];

        /// <summary>The bytes that end a run.</summary>
        public SearchValues<byte>? Others { get; init; }

        public int Least { get; init; }

        public int Most { get; init; }

        public int Group { get; init; }

        public int Behind { get; set; }
    }

    private readonly Step[] _steps;
    private readonly bool _isAtStart;
    private readonly byte[] _begins; // the text every match begins with; empty: one of _first
    private readonly SearchValues<byte> _first;

    private BytePattern(Step[] steps, bool isAtStart, int groups)
    {
        (_steps, _isAtStart, Groups) = (steps, isAtStart, groups);
        _begins = steps.SkipWhile(static s => s.Kind == Kind.Open).FirstOrDefault() is { Kind: Kind.Literal } text ? text.Text : [];
        bool[] first = First(steps, 0, out _);
        _first = SearchValues.Create([.. Enumerable.Range(0, 256).Where(b => first[b]).Select(static b => (byte)b)]);
    }

    /// <summary>The groups it captures, the whole match aside.</summary>
    public int Groups { get; }

    /// <summary>The next match from <paramref name="at"/> on (0, or where the one before ended): where it and each group begin and end, by two numbers each (below 0: the group took no part).</summary>
    public bool Next(ReadOnlySpan<byte> text, int at, Span<int> places)
    {
        if (_isAtStart) return at == 0 && Matches(text, 0, places);
        for (; at < text.Length; at++)
        {
            int next = _begins.Length > 0 ? text[at..].IndexOf(_begins) : text[at..].IndexOfAny(_first);
            if (next < 0) return false;
            at += next;
            if (Matches(text, at, places)) return true;
        }
        return false;
    }

    private bool Matches(ReadOnlySpan<byte> text, int at, Span<int> places)
    {
        places.Fill(-1);
        places[0] = at;
        return Matches(text, at, 0, places, out places[1]);
    }

    private bool Matches(ReadOnlySpan<byte> text, int at, int from, Span<int> places, out int end)
    {
        end = -1;
        for (int s = from; s < _steps.Length; s++)
        {
            Step step = _steps[s];
            switch (step.Kind)
            {
                case Kind.Literal:
                    if (!text[at..].StartsWith(step.Text)) return false;
                    at += step.Text.Length;
                    break;
                case Kind.Run:
                {
                    ReadOnlySpan<byte> rest = text[at..];
                    if (step.Most < rest.Length) rest = rest[..step.Most];
                    int length = step.Others is { } others && rest.IndexOfAny(others) is >= 0 and var other ? other : rest.Length;
                    if (length < step.Least) return false;
                    at += length;
                    break;
                }
                case Kind.Open:
                    places[2 * step.Group] = at;
                    break;
                case Kind.Close:
                    places[2 * step.Group + 1] = at;
                    break;
                case Kind.Maybe:
                {
                    if (at < text.Length && step.Class[text[at]])
                    {
                        // With it, and if that comes to nothing without it: its groups then took no part.
                        if (Matches(text, at, s + 1, places, out end)) return true;
                        for (int g = s + 1; g < step.Behind; g++)
                        {
                            if (_steps[g].Kind == Kind.Open) (places[2 * _steps[g].Group], places[2 * _steps[g].Group + 1]) = (-1, -1);
                        }
                    }
                    s = step.Behind - 1;
                    break;
                }
                case Kind.End:
                    if (at != text.Length) return false;
                    break;
                default:
                    if (at != text.Length && !(at == text.Length - 1 && text[at] == '\n')) return false;
                    break;
            }
        }
        end = at;
        return true;
    }

    // ---- reading a pattern ----------------------------------------------------------------------------------------------

    /// <summary>The pattern, of .NET's syntax without options, over bytes; null where it is not one of those.</summary>
    public static BytePattern? Of(string pattern)
    {
        List<Step> steps = [];
        int at = 0, groups = 0;
        bool isAtStart = pattern.StartsWith('^') || pattern.StartsWith(@"\A", StringComparison.Ordinal);
        if (isAtStart) at = pattern[0] == '^' ? 1 : 2;
        if (!Sequence(pattern, ref at, steps, ref groups, isInner: false) || at != pattern.Length || steps.Count == 0) return null;
        Step[] made = [.. steps];
        // One that may match nothing goes on by characters, not bytes.
        _ = First(made, 0, out bool mayBeEmpty);
        if (mayBeEmpty || made.Count(static s => s.Kind == Kind.Maybe) > MostChoices) return null;
        for (int s = 0; s < made.Length; s++)
        {
            if (made[s].Kind == Kind.Run && made[s].Most > made[s].Least)
            {
                bool[] behind = First(made, s + 1, out _);
                for (int b = 0; b < 256; b++)
                {
                    if (behind[b] && made[s].Class[b]) return null; // it may have to give some back
                }
            }
            if (made[s].Kind == Kind.Maybe) made[s] = made[s] with { Class = First(made[..made[s].Behind], s + 1, out _) };
        }
        return new(made, isAtStart, groups);
    }

    // The bytes a match of the steps from one on may begin with; whether it may be of none.
    private static bool[] First(ReadOnlySpan<Step> steps, int from, out bool mayBeEmpty)
    {
        var first = new bool[256];
        mayBeEmpty = true;
        for (int s = from; s < steps.Length && mayBeEmpty; s++)
        {
            Step step = steps[s];
            switch (step.Kind)
            {
                case Kind.Literal:
                    first[step.Text[0]] = true;
                    mayBeEmpty = false;
                    break;
                case Kind.Run:
                    for (int b = 0; b < 256; b++) first[b] |= step.Class[b];
                    mayBeEmpty = step.Least == 0;
                    break;
                case Kind.Maybe:
                {
                    bool[] with = First(steps[..step.Behind], s + 1, out _);
                    for (int b = 0; b < 256; b++) first[b] |= with[b];
                    s = step.Behind - 1;
                    break;
                }
                case Kind.EndOrFeed:
                    first['\n'] = true; // (looked at, not taken)
                    break;
            }
        }
        return first;
    }

    private static bool Sequence(string pattern, ref int at, List<Step> steps, ref int groups, bool isInner)
    {
        StringBuilder text = new();
        while (at < pattern.Length)
        {
            char c = pattern[at];
            if (c == ')') break;
            bool[]? of = null;
            string? one = null;
            switch (c)
            {
                case '|' or '*' or '+' or '?' or '{' or '^':
                    return false;
                case '$':
                    at++;
                    Put(new(Kind.EndOrFeed));
                    if (at < pattern.Length) return false;
                    continue;
                case '(':
                {
                    if (pattern.AsSpan(at).StartsWith("(?s:.)"))
                    {
                        of = [.. Enumerable.Repeat(true, 256)];
                        at += 6;
                        break;
                    }
                    if (OthersAt(pattern, ref at) is { } others)
                    {
                        of = others;
                        break;
                    }
                    bool captures = !pattern.AsSpan(at).StartsWith("(?");
                    if (!captures && !pattern.AsSpan(at).StartsWith("(?:")) return false;
                    at += captures ? 1 : 3;
                    int group = captures ? ++groups : 0;
                    Flush();
                    int begins = steps.Count;
                    if (captures) steps.Add(new(Kind.Open) { Group = group });
                    if (!Sequence(pattern, ref at, steps, ref groups, isInner: true) || at >= pattern.Length || pattern[at] != ')') return false;
                    at++;
                    if (captures) steps.Add(new(Kind.Close) { Group = group });
                    if (at < pattern.Length && pattern[at] is '*' or '+' or '{') return false;
                    if (at < pattern.Length && pattern[at] == '?')
                    {
                        at++;
                        if (at < pattern.Length && pattern[at] is '?' or '+') return false;
                        // (What takes nothing would be there or not without a sign of it.)
                        _ = First(System.Runtime.InteropServices.CollectionsMarshal.AsSpan(steps), begins, out bool mayBeEmpty);
                        if (mayBeEmpty) return false;
                        foreach (Step inner in steps[begins..]) inner.Behind += inner.Kind == Kind.Maybe ? 1 : 0;
                        steps.Insert(begins, new(Kind.Maybe) { Behind = steps.Count + 1 });
                    }
                    continue;
                }
                case '[':
                    if (ClassAt(pattern, ref at) is not { } read) return false;
                    of = read;
                    break;
                case '.':
                    of = [.. Enumerable.Range(0, 256).Select(static b => b != '\n')];
                    at++;
                    break;
                case '\\':
                    if (at + 1 >= pattern.Length) return false;
                    if (pattern[at + 1] == 'z')
                    {
                        at += 2;
                        Put(new(Kind.End));
                        if (at < pattern.Length && !(isInner && pattern[at] == ')')) return false;
                        continue;
                    }
                    if (UnitAt(pattern, at) is { } unit)
                    {
                        if (char.IsSurrogate(unit)) return false;
                        one = unit.ToString();
                        at += 6;
                        break;
                    }
                    if (!char.IsAscii(pattern[at + 1]) || char.IsAsciiLetterOrDigit(pattern[at + 1])) return false;
                    one = pattern[at + 1].ToString();
                    at += 2;
                    break;
                default:
                    one = char.IsHighSurrogate(c) && at + 1 < pattern.Length ? pattern.Substring(at, 2) : c.ToString();
                    at += one.Length;
                    break;
            }
            if (!Repeated(pattern, ref at, out int least, out int most)) return false;
            if (one is not null)
            {
                if ((least, most) == (1, 1))
                {
                    text.Append(one);
                    continue;
                }
                if (!char.IsAscii(one[0])) return false;
                of = new bool[256];
                of[one[0]] = true;
            }
            // Of characters beyond ASCII the bytes are not counted: none is asked for by its number.
            if (of![0x80] && !(least <= 1 && most == int.MaxValue)) return false;
            Put(new(Kind.Run) { Class = of, Least = least, Most = most, Others = of.Contains(false) ? SearchValues.Create([.. Enumerable.Range(0, 256).Where(b => !of[b]).Select(static b => (byte)b)]) : null });
        }
        Flush();
        return true;

        void Flush()
        {
            if (text.Length == 0) return;
            steps.Add(new(Kind.Literal) { Text = Encoding.UTF8.GetBytes(text.ToString()) });
            text.Clear();
        }

        void Put(Step step)
        {
            Flush();
            steps.Add(step);
        }
    }

    // How often: once where nothing says it.
    private static bool Repeated(string pattern, ref int at, out int least, out int most)
    {
        (least, most) = (1, 1);
        if (at >= pattern.Length) return true;
        switch (pattern[at])
        {
            case '*': (least, most) = (0, int.MaxValue); at++; break;
            case '+': (least, most) = (1, int.MaxValue); at++; break;
            case '?': (least, most) = (0, 1); at++; break;
            case '{':
            {
                int end = pattern.IndexOf('}', at);
                if (end < 0) return false;
                string[] parts = pattern[(at + 1)..end].Split(',');
                if (parts.Length > 2 || !parts.All(static p => p.Length <= 6 && p.All(char.IsAsciiDigit)) || parts[0].Length == 0) return false;
                least = int.Parse(parts[0]);
                most = parts.Length == 1 ? least : parts[1].Length == 0 ? int.MaxValue : int.Parse(parts[1]);
                if (most < least || most == 0) return false;
                at = end + 1;
                break;
            }
            default: return true;
        }
        // (Lazy, or what .NET refuses.)
        return at >= pattern.Length || pattern[at] is not ('?' or '+' or '*' or '{');
    }

    // The unit that \uXXXX is.
    private static char? UnitAt(string pattern, int at) => at + 6 <= pattern.Length && pattern[at] == '\\' && pattern[at + 1] == 'u'
        && ushort.TryParse(pattern.AsSpan(at + 2, 4), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out ushort unit) ? (char)unit : null;

    // All characters but some, as SQL's patterns are written for .NET: one of a unit, or both units of one.
    private static bool[]? OthersAt(string pattern, ref int at)
    {
        const string Begins = "(?:[^", Ends = @"\uD800-\uDFFF]|[\uD800-\uDBFF][\uDC00-\uDFFF])";
        if (!pattern.AsSpan(at).StartsWith(Begins)) return null;
        int end = pattern.IndexOf(Ends, at, StringComparison.Ordinal), from = 0;
        if (end < 0) return null;
        if (pattern[end - 1] == '-') return null; // (a range up to the first of a pair)
        string own = pattern[(at + 3)..end] + "]";
        bool[]? of = own == "[^]" ? [.. Enumerable.Repeat(true, 256)] : ClassAt(own, ref from);
        if (of is null || own != "[^]" && from != own.Length) return null;
        at = end + Ends.Length;
        return of;
    }

    // A class of ASCII characters, or of all others: by byte.
    private static bool[]? ClassAt(string pattern, ref int at)
    {
        var of = new bool[256];
        int i = at + 1;
        bool isOther = i < pattern.Length && pattern[i] == '^';
        if (isOther) i++;
        for (bool isFirst = true; ; isFirst = false)
        {
            if (i >= pattern.Length) return null;
            if (pattern[i] == ']' && !isFirst) break;
            if (One(pattern, ref i) is not { } low) return null;
            char high = low;
            if (i + 1 < pattern.Length && pattern[i] == '-' && pattern[i + 1] != ']')
            {
                i++;
                if (pattern[i] == '[' || One(pattern, ref i) is not { } last || last < low) return null;
                high = last;
            }
            for (int b = low; b <= high; b++) of[b] = true;
        }
        at = i + 1;
        if (!isOther) return of;
        for (int b = 0; b < 256; b++) of[b] = !of[b];
        return of;

        static char? One(string pattern, ref int i)
        {
            char c = pattern[i++];
            if (c != '\\') return char.IsAscii(c) ? c : null;
            if (i >= pattern.Length) return null;
            if (UnitAt(pattern, i - 1) is { } unit)
            {
                i += 5;
                return char.IsAscii(unit) ? unit : null;
            }
            c = pattern[i++];
            return char.IsAscii(c) && !char.IsAsciiLetterOrDigit(c) ? c : c switch { 'n' => '\n', 't' => '\t', 'r' => '\r', _ => null };
        }
    }
}
