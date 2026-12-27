using System.Buffers;
using System.Text;
using System.Text.RegularExpressions;
using System.Text.Unicode;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// A regular expression of .NET's syntax over UTF-8 text, known only when a query is compiled: the one place where a <see cref="Regex"/> is made at run time.
/// Whether a text matches takes a time linear in it (<see cref="RegexOptions.NonBacktracking"/>) where the pattern has no lookaround, backreference or the like.
/// Safe for any number of threads; each has a <see cref="Reader"/> of its own.
/// </summary>
/// <remarks>
/// Where the matches are is asked of the engine that goes back: that of <see cref="RegexOptions.NonBacktracking"/> skips some (.NET 8 to 11: of
/// <c>-?[0-9]+</c> in "a-b 5 6" it gives 6 alone), though it always tells rightly whether there is one.
/// </remarks>
internal sealed class TextPattern
{
    /// <summary>How long the matches of one text are looked for: a pattern that goes back and forth over it without an end fails the query, by name.</summary>
    private static readonly TimeSpan s_patience = TimeSpan.FromSeconds(10);

    private readonly TimeSpan _patience;

    private const RegexOptions Options = RegexOptions.CultureInvariant;

    private readonly byte[] _needed;
    private readonly string _pattern;
    private readonly Regex _test;
    private readonly Regex _places;

    /// <param name="pattern">The pattern, its options written inline.</param>
    /// <param name="mayBacktrack">Whether one that cannot be tested in linear time is tested by trying.</param>
    /// <param name="patience">How long the matches of one text are looked for (null: ten seconds).</param>
    /// <exception cref="ArgumentException">It is no pattern.</exception>
    /// <exception cref="NotSupportedException">It cannot be tested in linear time.</exception>
    public TextPattern(string pattern, bool mayBacktrack, TimeSpan? patience = null)
    {
        _pattern = pattern;
        _patience = patience ?? s_patience;
        _places = new(pattern, Options, _patience);
        try
        {
            _test = new(pattern, Options | RegexOptions.NonBacktracking);
        }
        catch (NotSupportedException) when (mayBacktrack)
        {
            _test = _places;
        }
        Groups = _places.GetGroupNumbers().Length - 1;
        _needed = Encoding.UTF8.GetBytes(NeededBy(pattern));
    }

    /// <summary>Whether a text has a match.</summary>
    public bool IsMatch(ReadOnlySpan<char> text)
    {
        try
        {
            return _test.IsMatch(text);
        }
        catch (RegexMatchTimeoutException)
        {
            throw TooSlow();
        }
    }

    /// <summary>What finds the matches in a text, one after another.</summary>
    public Regex Places => _places;

    /// <summary>What is thrown where <see cref="Places"/> ran out of time.</summary>
    public InvalidOperationException TooSlow() => new($"The pattern '{_pattern}' was not done with one text in {_patience.TotalSeconds} seconds: it may repeat what is repeated already, as (a+)+ does. Write it without.");

    /// <summary>The groups it captures, the whole match aside.</summary>
    public int Groups { get; }

    /// <summary>A text that every match has in it, looked for before a text is read for the pattern; empty: none is known.</summary>
    public ReadOnlySpan<byte> Needed => _needed;

    /// <summary>
    /// The longest run of plain characters that a pattern of .NET's syntax has in every match, by a reading that rather finds none than a wrong one: none
    /// where the pattern sets options inline (they may ignore case or white space) or has an alternation around it.
    /// </summary>
    internal static string NeededBy(string pattern)
    {
        for (int i = pattern.IndexOf("(?", StringComparison.Ordinal); i >= 0; i = pattern.IndexOf("(?", i + 2, StringComparison.Ordinal))
        {
            // (`(?s:.)` alone changes no character.)
            if (i + 2 < pattern.Length && (char.IsAsciiLetter(pattern[i + 2]) || pattern[i + 2] is '-' or '(' or '#') && !pattern.AsSpan(i).StartsWith("(?s:.)")) return "";
        }
        int at = 0;
        return Longest(pattern, ref at) ?? "";

        // The longest of the pieces up to the end of the group or the pattern; null: there is an alternation.
        static string? Longest(string pattern, ref int at)
        {
            string best = "";
            StringBuilder run = new();
            bool either = false;
            while (at < pattern.Length && pattern[at] != ')')
            {
                char c = pattern[at];
                string? one = null, inner = null;
                switch (c)
                {
                    case '|':
                        either = true;
                        at++;
                        break;
                    case '(':
                    {
                        bool looks = false;
                        at++;
                        if (at < pattern.Length && pattern[at] == '?')
                        {
                            // (What a lookaround holds is no part of the match; a name ends with > or '.)
                            looks = at + 1 < pattern.Length && (pattern[at + 1] is '=' or '!' || pattern[at + 1] == '<' && at + 2 < pattern.Length && pattern[at + 2] is '=' or '!');
                            int close = looks ? at + 1 : pattern.AsSpan(at).IndexOfAny(":>'") is >= 0 and var named ? at + named : pattern.Length - 1;
                            if (close < pattern.Length && pattern[close] == '\'') close = pattern.IndexOf('\'', close + 1) is >= 0 and var quote ? quote : pattern.Length - 1;
                            at = close + 1;
                        }
                        inner = Longest(pattern, ref at);
                        if (looks) inner = null;
                        at++; // the )
                        break;
                    }
                    case '[':
                        at = EndOfClass(pattern, at);
                        break;
                    case '\\' when at + 1 < pattern.Length:
                    {
                        char escaped = pattern[at + 1];
                        if (char.IsAscii(escaped) && !char.IsAsciiLetterOrDigit(escaped)) (one, at) = (escaped.ToString(), at + 2);
                        else if (escaped == 'u' && at + 6 <= pattern.Length && ushort.TryParse(pattern.AsSpan(at + 2, 4), System.Globalization.NumberStyles.AllowHexSpecifier, null, out ushort unit) && !char.IsSurrogate((char)unit))
                            (one, at) = (((char)unit).ToString(), at + 6);
                        // Any other escape may be longer than two characters: what stands behind it is not told apart from it.
                        else if (escaped is 'd' or 'D' or 'w' or 'W' or 's' or 'S' or 'b' or 'B' or 'A' or 'z' or 'Z' or 'n' or 'r' or 't') at += 2;
                        else return null;
                        break;
                    }
                    case '.' or '^' or '$':
                        at++;
                        break;
                    case '*' or '+' or '?' or '{':
                        // (Behind another quantifier, or a { that is itself.)
                        at++;
                        if (c == '{') return null;
                        break;
                    default:
                        one = char.IsHighSurrogate(c) && at + 1 < pattern.Length ? pattern.Substring(at, 2) : c.ToString();
                        at += one.Length;
                        break;
                }
                // What may not be there at all is none of it, and a piece that is repeated ends the run.
                bool optional = at < pattern.Length && (pattern[at] is '*' or '?' || pattern[at] == '{'), repeated = at < pattern.Length && pattern[at] == '+';
                if (pattern.Length > at && pattern[at] == '{')
                {
                    int end = pattern.IndexOf('}', at);
                    if (end < 0) return null;
                    at = end + 1;
                }
                if (one is not null && !optional)
                {
                    run.Append(one);
                    if (!repeated) continue;
                }
                if (run.Length > best.Length) best = run.ToString();
                run.Clear();
                if (inner is not null && !optional && inner.Length > best.Length) best = inner;
            }
            if (run.Length > best.Length) best = run.ToString();
            return either ? null : best;
        }

        static int EndOfClass(string pattern, int at)
        {
            at++;
            if (at < pattern.Length && pattern[at] == '^') at++;
            if (at < pattern.Length && pattern[at] == ']') at++; // itself, at the start
            int depth = 1;
            for (; at < pattern.Length; at++)
            {
                switch (pattern[at])
                {
                    case '\\':
                        at++;
                        break;
                    case '[' when pattern[at - 1] == '-': // a class taken from another
                        depth++;
                        break;
                    case ']' when --depth == 0:
                        return at + 1;
                }
            }
            return pattern.Length;
        }
    }

    /// <summary>One thread's texts as UTF-16, in memory that is used again, and where its characters lie among the bytes.</summary>
    internal sealed unsafe class Reader(TextPattern pattern) : IDisposable
    {
        private NativeByteBuffer? _units;
        private byte* _text;
        private int _bytes;
        private bool _isAscii;
        private (int Unit, int Byte) _known;

        public TextPattern Pattern => pattern;

        /// <summary>Whether a match has what every one needs: false where <paramref name="text"/> has none, whatever else it is.</summary>
        public bool MayMatch(ReadOnlySpan<byte> text) => pattern.Needed.IsEmpty || text.IndexOf(pattern.Needed) >= 0;

        /// <summary>A text (of memory that stays where it is) as UTF-16, until the next one is read.</summary>
        public ReadOnlySpan<char> Read(ReadOnlySpan<byte> text)
        {
            if (_units is null || _units.Capacity < 2L * text.Length)
            {
                (_units as IDisposable)?.Dispose();
                _units = null; // (taken anew below, which may fail)
                _units = new((int)Math.Min(int.MaxValue & ~1, Math.Max(1024, 4L * text.Length)));
            }
            Span<char> units = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, char>(_units.Span);
            fixed (byte* start = text) _text = start;
            (_bytes, _known) = (text.Length, default);
            // A byte that is no UTF-8 is read as U+FFFD, as .NET reads it.
            if (Utf8.ToUtf16(text, units, out _, out int written) != OperationStatus.Done) throw new InvalidOperationException("The units of a text are more than its bytes.");
            _isAscii = written == text.Length && Ascii.IsValid(text);
            return units[..written];
        }

        /// <summary>
        /// The byte of the text last read at which its unit <paramref name="unit"/> begins, or the character that it is the second half of (a pattern of
        /// .NET's may match one half); asked for upwards, or from the start again.
        /// </summary>
        public int ByteOf(ReadOnlySpan<char> units, int unit)
        {
            if (_isAscii) return unit;
            if (unit > 0 && unit < units.Length && char.IsLowSurrogate(units[unit]) && char.IsHighSurrogate(units[unit - 1])) unit--;
            if (unit < _known.Unit) _known = default;
            // (Within the bytes, whatever they were replaced by.)
            _known = (unit, Math.Min(_bytes, _known.Byte + Encoding.UTF8.GetByteCount(units[_known.Unit..unit])));
            return _known.Byte;
        }

        /// <summary>The bytes of the text last read.</summary>
        public ReadOnlySpan<byte> Text => new(_text, _bytes);

        public void Dispose() => (_units as IDisposable)?.Dispose();
    }
}
