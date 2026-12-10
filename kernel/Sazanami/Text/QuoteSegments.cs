using System.Text;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Sazanami.Text;

/// <summary>How CSV records are delimited.</summary>
/// <param name="Quote">The quote byte (null: no quoting); every quote byte toggles "inside quotes".</param>
/// <param name="LineEnd">The line end byte, or null for LF, CR or CRLF (one line end).</param>
/// <param name="CommentPrefix">The bytes starting a comment line (at a record start, outside quotes; any length), or null.</param>
internal readonly record struct RecordRules(byte? Quote, byte? LineEnd, byte[]? CommentPrefix)
{
    /// <summary>'"' quotes, LF / CR / CRLF line ends, no comments (<c>new RecordRules()</c> would quote nothing).</summary>
    public static RecordRules Default => new((byte)'"', null, null);

    /// <summary>The rules on UTF-8 bytes (and pages whose bytes below 0x80 are ASCII).</summary>
    public RecordRules<byte> Bytes => new(Quote, LineEnd, CommentPrefix, (byte)'\n', (byte)'\r');

    /// <summary>
    /// The rules on UTF-16 code units read in place: in the machine's order, or <paramref name="swapped"/> (text of the
    /// other byte order, each code unit seen with its bytes reversed: a unit of value 0x0022 is still only ever '"').
    /// </summary>
    public RecordRules<ushort> Utf16(bool swapped)
    {
        ushort[]? prefix = CommentPrefix is { } bytes ? [.. Encoding.UTF8.GetString(bytes).Select(c => Unit(c, swapped))] : null;
        return new(Quote is { } q ? Unit((char)q, swapped) : null, LineEnd is { } e ? Unit((char)e, swapped) : null, prefix,
            Unit('\n', swapped), Unit('\r', swapped));

        static ushort Unit(char c, bool swapped) => swapped ? System.Buffers.Binary.BinaryPrimitives.ReverseEndianness(c) : c;
    }
}

/// <summary>
/// <see cref="RecordRules"/> on the code units of the text cut: bytes (UTF-8) or UTF-16 code units, as they lie in memory.
/// </summary>
/// <param name="Quote">The quote's code unit (null: no quoting).</param>
/// <param name="LineEnd">The line end's code unit, or null for LF, CR or CRLF.</param>
/// <param name="CommentPrefix">The code units starting a comment line, or null.</param>
/// <param name="Lf">The code unit of a line feed.</param>
/// <param name="Cr">The code unit of a carriage return.</param>
internal readonly record struct RecordRules<T>(T? Quote, T? LineEnd, T[]? CommentPrefix, T Lf, T Cr) where T : unmanaged, IEquatable<T>;

/// <summary>
/// Where CSV records start, so an input can be cut into units decoded side by side exactly as a sequential reader reads
/// it. A record starts at the first code unit and right after every line end outside quotes (a blank line is a record);
/// every quote toggles "inside quotes" — the engine's line splitter's rule (a quote in an unquoted field toggles too,
/// and the tokenizer refuses that field, so a cut stays right up to the first malformed byte). Without comment lines the
/// cut is parallel: each segment's quote parity is counted side by side (the one pass over the input), the states
/// follow by prefix XOR, then each segment scans from its state to its first record start (a short scan). With a comment
/// prefix (a comment line's quotes do not count) the same pass finds where the prefix starts a line: the cut is in order
/// only up to the last of them, parallel after it (<see cref="CommentCut{T}"/>). The text's code units are bytes (UTF-8)
/// or UTF-16 code units (cut in place, then decoded unit by unit): positions and sizes count code units.
/// </summary>
internal static class QuoteSegments
{
    /// <summary>Whether <paramref name="data"/> holds an odd count of quote bytes (the state flips across it).</summary>
    public static bool QuoteParity(ReadOnlySpan<byte> data, RecordRules rules) => QuoteParity(data, rules.Bytes);

    /// <summary>Whether <paramref name="data"/> holds an odd count of quotes (the state flips across it).</summary>
    public static bool QuoteParity<T>(ReadOnlySpan<T> data, RecordRules<T> rules) where T : unmanaged, IEquatable<T> =>
        rules.Quote is { } q && (data.Count(q) & 1) == 1;

    /// <inheritdoc cref="FirstRecordStart{T}"/>
    public static int FirstRecordStart(ReadOnlySpan<byte> data, int from, int to, bool inside, RecordRules rules) =>
        FirstRecordStart(data, from, to, inside, rules.Bytes);

    /// <summary>
    /// The first record start after <paramref name="from"/> for the state <paramref name="inside"/> there, relative to it;
    /// -1 when no line end lies in [from, to). A CR at to - 1 peeks at <c>data[to]</c> for an LF. No comment prefix.
    /// </summary>
    public static int FirstRecordStart<T>(ReadOnlySpan<T> data, int from, int to, bool inside, RecordRules<T> rules) where T : unmanaged, IEquatable<T>
    {
        T q = rules.Quote ?? default;
        bool quoting = rules.Quote is not null;
        for (int at = from; at < to;)
        {
            // Inside quotes only the closing quote matters (line ends there are data).
            int k = inside ? data[at..to].IndexOf(q) : Find(data[at..to], quoting, q, rules);
            if (k < 0) return -1;
            at += k;
            T b = data[at++];
            if (quoting && b.Equals(q)) inside = !inside;
            else return End(data, at, b, rules) - from;
        }
        return -1;
    }

    /// <summary>The next code unit that matters: a quote or a line end.</summary>
    private static int Find<T>(ReadOnlySpan<T> span, bool quoting, T q, RecordRules<T> rules) where T : unmanaged, IEquatable<T> => (quoting, rules.LineEnd) switch
    {
        (true, null) => span.IndexOfAny(q, rules.Lf, rules.Cr),
        (true, { } e) => span.IndexOfAny(q, e),
        (false, null) => span.IndexOfAny(rules.Lf, rules.Cr),
        (false, { } e) => span.IndexOf(e),
    };

    /// <summary>Where the record after a line end <paramref name="b"/> (just before <paramref name="at"/>) starts: after an LF following a CR.</summary>
    private static int End<T>(ReadOnlySpan<T> data, int at, T b, RecordRules<T> rules) where T : unmanaged, IEquatable<T> =>
        rules.LineEnd is null && b.Equals(rules.Cr) && at < data.Length && data[at].Equals(rules.Lf) ? at + 1 : at;

    /// <summary>
    /// Unit starts over <c>data[first..length]</c> cut about every <paramref name="segment"/> bytes: starts[0] =
    /// <paramref name="first"/> (a record start, in the state <paramref name="inQuotes"/>: true only when a caller cut
    /// mid-field on purpose), then each segment's first record start, the last = <paramref name="length"/>. Starts never
    /// decrease; equal neighbours make an empty unit (a quoted field longer than a segment). No comment prefix.
    /// </summary>
    public static unsafe long[] Cut(byte* data, long length, long first, bool inQuotes, int segment, RecordRules rules, int maxDegreeOfParallelism) =>
        Cut(data, length, first, inQuotes, segment, rules.Bytes, maxDegreeOfParallelism);

    /// <summary><see cref="Cut(byte*, long, long, bool, int, RecordRules, int)"/> over code units of any width (positions count them).</summary>
    public static unsafe long[] Cut<T>(T* data, long length, long first, bool inQuotes, int segment, RecordRules<T> rules, int maxDegreeOfParallelism)
        where T : unmanaged, IEquatable<T>
    {
        if (rules.CommentPrefix is not null) throw new ArgumentException("A comment prefix needs the in-order cut.", nameof(rules));
        return Cut(data, length, first, inQuotes, segment, rules, maxDegreeOfParallelism, null);
    }

    /// <inheritdoc cref="CommentCut{T}"/>
    public static unsafe long[] CommentCut(byte* data, long length, long first, int segment, int unitBytes, RecordRules rules, int maxDegreeOfParallelism) =>
        CommentCut(data, length, first, segment, unitBytes, rules.Bytes, maxDegreeOfParallelism);

    /// <summary>
    /// <see cref="Cut(byte*, long, long, bool, int, RecordRules, int)"/> with comment lines: one parallel
    /// pass counts each segment's quotes and finds the last place the prefix starts a line (right after a line end,
    /// or at <paramref name="first"/>). None: the parity cut over those counts. Else the cut is in order (comment lines
    /// as <see cref="Scan(ReadOnlySpan{byte}, bool, int, RecordRules, out List{int})"/> reads them) up to the first record
    /// start after that line, parallel from there (no comment line can start later). <paramref name="first"/> is a record
    /// start outside quotes. Sizes and positions count code units.
    /// </summary>
    public static unsafe long[] CommentCut<T>(T* data, long length, long first, int segment, int unitBytes, RecordRules<T> rules, int maxDegreeOfParallelism)
        where T : unmanaged, IEquatable<T>
    {
        T[] prefix = rules.CommentPrefix ?? throw new ArgumentException("No comment prefix.", nameof(rules));
        RecordRules<T> plain = rules with { CommentPrefix = null };
        int segments = (int)Math.Max(1, (length - first + segment - 1) / segment);
        var odd = new bool[segments];
        var candidates = new long[segments];
        // The prefix after each line end (made once: the prefix may be long).
        T[][] patterns = [.. (rules.LineEnd is { } e ? (T[])[e] : [rules.Lf, rules.Cr]).Select(end => (T[])[end, .. prefix])];
        WorkGroup.For(0, segments, maxDegreeOfParallelism, s =>
        {
            long from = first + (long)s * segment, to = Math.Min(length, from + segment);
            if (rules.Quote is { } q) odd[s] = (new ReadOnlySpan<T>(data + from, (int)(to - from)).Count(q) & 1) == 1;
            candidates[s] = LastLineStart(data, length, first, from, to, prefix, patterns);
        });
        long last = candidates.Max();
        if (last < 0) return Cut(data, length, first, false, segment, plain, maxDegreeOfParallelism, odd);
        // In order to the first record start after the last candidate's line (quotes in a comment line do not count).
        List<long> starts = [first];
        long resume = InOrderUntil(data, length, first, LineAfter(data, length, last, rules), unitBytes, rules, starts);
        if (resume >= length)
        {
            if (starts[^1] != length) starts.Add(length);
            return [.. starts];
        }
        // The parallel cut from there on pass 1's grid: only the segment the resume point lies in is counted again.
        int s0 = (int)((resume - first) / segment);
        bool[] after = odd[s0..];
        if (rules.Quote is { } quote)
        {
            long to = Math.Min(length, first + (long)(s0 + 1) * segment);
            after[0] = (new ReadOnlySpan<T>(data + resume, (int)(to - resume)).Count(quote) & 1) == 1;
        }
        long[] rest = Cut(data, length, resume, false, segment, plain, maxDegreeOfParallelism, after, first + (long)s0 * segment);
        if (starts[^1] == resume) starts.RemoveAt(starts.Count - 1);
        return [.. starts, .. rest];
    }

    // The last position in [from, to) where the prefix starts a line (after a line end, or at first); -1 when none.
    private static unsafe long LastLineStart<T>(T* data, long length, long first, long from, long to, ReadOnlySpan<T> prefix, T[][] patterns)
        where T : unmanaged, IEquatable<T>
    {
        // The code unit before the segment and the prefix's code units past its end take part.
        long lo = from > first ? from - 1 : from, hi = Math.Min(length, to + prefix.Length);
        var span = new ReadOnlySpan<T>(data + lo, (int)(hi - lo));
        long best = -1;
        foreach (T[] pattern in patterns)
        {
            int k = span.LastIndexOf(pattern);
            // A match whose prefix starts at or past `to` belongs to the next segment: look before it.
            while (k >= 0 && lo + k + 1 >= to) k = span[..(k + prefix.Length)].LastIndexOf(pattern);
            if (k >= 0) best = Math.Max(best, lo + k + 1);
        }
        if (best < 0 && from == first && span.StartsWith(prefix)) best = first;
        return best;
    }

    // The position after the line end that ends the line at `at` (quotes ignored; CRLF as one), or length.
    private static unsafe long LineAfter<T>(T* data, long length, long at, RecordRules<T> rules) where T : unmanaged, IEquatable<T>
    {
        for (long pos = at; pos < length;)
        {
            var span = new ReadOnlySpan<T>(data + pos, (int)Math.Min(length - pos, 1 << 30));
            int k = rules.LineEnd is { } e ? span.IndexOf(e) : span.IndexOfAny(rules.Lf, rules.Cr);
            if (k < 0)
            {
                pos += span.Length;
                continue;
            }
            long end = pos + k + 1;
            if (rules.LineEnd is null && data[pos + k].Equals(rules.Cr) && end < length && data[end].Equals(rules.Lf)) end++;
            return end;
        }
        return length;
    }

    // In order from `first` (a record start outside quotes), record by record, to the first record start at or after
    // `until`; unit starts about every unitBytes code units go to `starts`. Returns that record start (or length).
    private static unsafe long InOrderUntil<T>(T* data, long length, long first, long until, int unitBytes, RecordRules<T> rules, List<long> starts)
        where T : unmanaged, IEquatable<T>
    {
        T[] prefix = rules.CommentPrefix!;
        RecordRules<T> plain = rules with { CommentPrefix = null };
        long pos = first, previous = first;
        while (pos < until && pos < length)
        {
            var span = new ReadOnlySpan<T>(data + pos, (int)Math.Min(length - pos, 1 << 30));
            long next;
            if (span.StartsWith(prefix)) next = LineAfter(data, length, pos, rules);
            else
            {
                int k = FirstRecordStart(span, 0, span.Length, false, plain);
                next = k < 0 ? pos + span.Length : pos + k;
            }
            pos = next;
            if (pos - previous >= unitBytes && pos < length)
            {
                starts.Add(pos);
                previous = pos;
            }
        }
        return Math.Min(pos, length);
    }

    // The parallel cut over a grid of segments from `origin` (≤ first, within one segment of it): segment 0 is
    // [first, origin + segment), segment s [origin + s·segment, +segment). Parities counted already may be given.
    private static unsafe long[] Cut<T>(T* data, long length, long first, bool inQuotes, int segment, RecordRules<T> rules, int maxDegreeOfParallelism,
        bool[]? parities, long origin = -1) where T : unmanaged, IEquatable<T>
    {
        if (origin < 0) origin = first;
        int segments = (int)Math.Max(1, (length - origin + segment - 1) / segment);
        bool[] odd = parities ?? new bool[segments];
        var starts = new long[segments + 1];
        starts[0] = first;
        starts[segments] = length;
        // One pass over the input: each segment's quote parity (counted already when given).
        if (rules.Quote is { } q && parities is null)
            WorkGroup.For(0, segments, maxDegreeOfParallelism, s => odd[s] = (Segment(data, length, first, origin, segment, s, out int size)[..size].Count(q) & 1) == 1);
        // The state at each segment by prefix XOR, then from it a short scan to the first record start.
        var inside = new bool[segments];
        bool state = inQuotes;
        for (int s = 0; s < segments; s++)
        {
            inside[s] = state;
            state ^= odd[s];
        }
        WorkGroup.For(1, segments, maxDegreeOfParallelism, s =>
        {
            ReadOnlySpan<T> span = Segment(data, length, first, origin, segment, s, out int size);
            int relative = FirstRecordStart(span, 0, size, inside[s], rules);
            starts[s] = relative < 0 ? -1 : origin + (long)s * segment + relative;
        });
        // A segment without a record start takes the next one's: its code units belong to the unit before.
        for (int s = segments - 1; s > 0; s--)
            if (starts[s] < 0) starts[s] = starts[s + 1];
        return starts;

        // A segment and one code unit past it (a CRLF across the boundary).
        static ReadOnlySpan<T> Segment(T* data, long length, long first, long origin, int segment, int s, out int size)
        {
            long from = s == 0 ? first : origin + (long)s * segment, to = Math.Min(length, origin + (long)(s + 1) * segment);
            size = (int)(to - from);
            return new ReadOnlySpan<T>(data + from, size + (to < length ? 1 : 0));
        }
    }

    /// <inheritdoc cref="LastRecordStart{T}"/>
    public static int LastRecordStart(ReadOnlySpan<byte> data, bool inQuotes, bool final, RecordRules rules) =>
        LastRecordStart(data, inQuotes, final, rules.Bytes);

    /// <summary>
    /// The last record start in <paramref name="data"/> (input read as a stream), its start a record start in the state
    /// <paramref name="inQuotes"/>: 0 when no line ends there outside quotes. A CR last is a line end only when
    /// <paramref name="final"/> (an LF may follow). No comment prefix.
    /// </summary>
    public static int LastRecordStart<T>(ReadOnlySpan<T> data, bool inQuotes, bool final, RecordRules<T> rules) where T : unmanaged, IEquatable<T>
    {
        if (rules.CommentPrefix is not null) throw new ArgumentException("A comment prefix needs the in-order cut.", nameof(rules));
        T q = rules.Quote ?? default;
        bool quoting = rules.Quote is not null;
        bool inside = quoting && (inQuotes ^ (data.Count(q) & 1) == 1); // the state at the end, walked back
        for (int at = data.Length; at > 0;)
        {
            int k = (quoting, rules.LineEnd) switch
            {
                (true, null) => data[..at].LastIndexOfAny(q, rules.Lf, rules.Cr),
                (true, { } e) => data[..at].LastIndexOfAny(q, e),
                (false, null) => data[..at].LastIndexOfAny(rules.Lf, rules.Cr),
                (false, { } e) => data[..at].LastIndexOf(e),
            };
            if (k < 0) return 0;
            T b = data[k];
            if (quoting && b.Equals(q)) inside = !inside;
            else if (!inside && !(b.Equals(rules.Cr) && rules.LineEnd is null && k == data.Length - 1 && !final)) return k + 1;
            at = k;
        }
        return 0;
    }

    /// <inheritdoc cref="InOrder{T}"/>
    public static unsafe long[] InOrder(byte* data, long length, long first, int unitBytes, RecordRules rules) =>
        InOrder(data, length, first, unitBytes, rules.Bytes);

    /// <summary>
    /// The in-order cut, for any rules (comment lines included): from <paramref name="first"/> (a record start outside
    /// quotes) unit starts about every <paramref name="unitBytes"/> code units, then <paramref name="length"/>.
    /// </summary>
    public static unsafe long[] InOrder<T>(T* data, long length, long first, int unitBytes, RecordRules<T> rules) where T : unmanaged, IEquatable<T>
    {
        List<long> starts = [first];
        long at = first;
        while (at < length)
        {
            // Windows of up to 1 Gi code units: each starts at a record start, so the scan starts clean.
            int window = (int)Math.Min(length - at, 1 << 30);
            bool final = at + window == length;
            var span = new ReadOnlySpan<T>(data + at, window);
            int last = Scan(span, final, unitBytes, rules, out List<int> found);
            foreach (int f in found) starts.Add(at + f);
            if (final || last == 0) break; // the end, or one record longer than a window: the rest is one unit
            at += last;
            if (starts[^1] != at) starts.Add(at);
        }
        if (starts[^1] != length) starts.Add(length);
        return [.. starts];
    }

    /// <inheritdoc cref="Scan{T}"/>
    public static int Scan(ReadOnlySpan<byte> data, bool final, int unitBytes, RecordRules rules, out List<int> starts) =>
        Scan(data, final, unitBytes, rules.Bytes, out starts);

    /// <summary>
    /// Scans <paramref name="data"/> from a clean record start: the record starts at least <paramref name="unitBytes"/>
    /// after the previous one found go to <paramref name="starts"/>; returns the last record start (0 when none), a CR
    /// last counting only when <paramref name="final"/>, a comment prefix cut by the end only when final.
    /// </summary>
    public static int Scan<T>(ReadOnlySpan<T> data, bool final, int unitBytes, RecordRules<T> rules, out List<int> starts) where T : unmanaged, IEquatable<T>
    {
        List<int> found = starts = [];
        T q = rules.Quote ?? default;
        bool quoting = rules.Quote is not null;
        ReadOnlySpan<T> prefix = rules.CommentPrefix;
        int at = 0, last = 0, previous = 0;
        bool inside = false;
        while (at < data.Length)
        {
            // At a record start: a comment line runs to its line end, quotes and all.
            if (!inside && prefix.Length > 0 && (at == 0 || at == last))
            {
                if (data.Length - at < prefix.Length && !final && prefix.StartsWith(data[at..])) return last;
                if (data[at..].StartsWith(prefix))
                {
                    int e = rules.LineEnd is { } end ? data[at..].IndexOf(end) : data[at..].IndexOfAny(rules.Lf, rules.Cr);
                    if (e < 0) return last;
                    at += e;
                    T lb = data[at++];
                    if (!Ended(data, ref at, lb, final, rules)) return last;
                    Start(at, data.Length, unitBytes, found, ref last, ref previous);
                    continue;
                }
            }
            int k = inside ? data[at..].IndexOf(q) : Find(data[at..], quoting, q, rules);
            if (k < 0) break;
            at += k;
            T b = data[at++];
            if (quoting && b.Equals(q)) inside = !inside;
            else
            {
                if (!Ended(data, ref at, b, final, rules)) return last;
                Start(at, data.Length, unitBytes, found, ref last, ref previous);
            }
        }
        return last;

        static void Start(int position, int length, int unitBytes, List<int> found, ref int last, ref int previous)
        {
            last = position;
            if (position - previous >= unitBytes && position < length)
            {
                found.Add(position);
                previous = position;
            }
        }
    }

    /// <summary>After line end <paramref name="b"/>: false when a CR is last and more may come (an LF would pair with it).</summary>
    private static bool Ended<T>(ReadOnlySpan<T> data, ref int at, T b, bool final, RecordRules<T> rules) where T : unmanaged, IEquatable<T>
    {
        if (rules.LineEnd is not null || !b.Equals(rules.Cr)) return true;
        if (at == data.Length) return final;
        if (data[at].Equals(rules.Lf)) at++;
        return true;
    }
}

/// <summary>
/// <see cref="QuoteSegments.Cut{T}(T*, long, long, bool, int, RecordRules{T}, int)"/> found on demand: the
/// same unit starts (units of the same segments, a segment without a record start taking the next one's), each found
/// when it is asked for, so that the pass over the input runs while units are decoded instead of before. The unit
/// count is known at once (one unit per segment). A segment's quote parity is counted once, by the first caller that
/// needs it (a caller counts its own segments first, then any earlier one nobody has taken, then waits for those
/// being counted); the state at a segment follows by prefix XOR. Thread-safe. No comment prefix. Positions and sizes
/// count code units (bytes, or UTF-16 code units).
/// </summary>
/// <remarks>The caller keeps the data cut readable while starts are asked for.</remarks>
internal sealed unsafe class LazyCut<T> where T : unmanaged, IEquatable<T>
{
    private const int Unknown = 0, Even = 1, Odd = 2, Counting = 3;
    private const long NotFound = -1, NotLooked = -2;

    private readonly T* _data;
    private readonly long _length, _first;
    private readonly int _segment;
    private readonly RecordRules<T> _rules;
    private readonly int[] _parity;    // per segment: Unknown, Even, Odd or Counting
    private readonly bool[] _inside;   // per segment: inside quotes at its start (known below _known)
    private readonly long[] _found;    // per segment: its first record start, NotFound, or NotLooked
    private int _known = 1;            // segments whose state at their start is known
    private readonly object _lock = new();

    /// <param name="data">The input.</param>
    /// <param name="length">Its length (code units).</param>
    /// <param name="first">The first unit's start (a record start outside quotes).</param>
    /// <param name="segment">The segment size (about a unit, in code units).</param>
    /// <param name="rules">The record rules (no comment prefix).</param>
    public LazyCut(T* data, long length, long first, int segment, RecordRules<T> rules)
    {
        if (rules.CommentPrefix is not null) throw new ArgumentException("A comment prefix needs the in-order cut.", nameof(rules));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(segment);
        _data = data;
        _length = length;
        _first = first;
        _segment = segment;
        _rules = rules;
        Count = (int)Math.Max(1, (length - first + segment - 1) / segment);
        _parity = new int[Count];
        _inside = new bool[Count];
        _found = new long[Count];
        Array.Fill(_found, NotLooked);
    }

    /// <summary>The number of units (some may be empty).</summary>
    public int Count { get; }

    /// <summary>Unit <paramref name="unit"/>'s start (0 … <see cref="Count"/>: the first, … , the length).</summary>
    public long Start(int unit)
    {
        if (unit <= 0) return _first;
        for (int s = unit; s < Count; s++)
        {
            long found = Found(s);
            if (found >= 0) return found;
        }
        return _length;
    }

    // Segment s's first record start (absolute), or NotFound.
    private long Found(int s)
    {
        long found = Volatile.Read(ref _found[s]);
        if (found != NotLooked) return found;
        ReadOnlySpan<T> span = Segment(s, out int size);
        int relative = QuoteSegments.FirstRecordStart(span, 0, size, Inside(s), _rules);
        found = relative < 0 ? NotFound : _first + (long)s * _segment + relative;
        Volatile.Write(ref _found[s], found);
        return found;
    }

    // Whether segment s starts inside quotes.
    private bool Inside(int s)
    {
        if (_rules.Quote is null) return false;
        if (s < Volatile.Read(ref _known)) return _inside[s];
        // The parities of the segments before s: this caller's own first (the segment just before), then any nobody
        // has taken (downwards), then the ones others are counting.
        for (int k = s - 1; k >= 0 && k >= Volatile.Read(ref _known) - 1; k--) CountQuotes(k);
        for (int k = s - 1; k >= 0; k--)
        {
            var wait = new SpinWait();
            while (Volatile.Read(ref _parity[k]) is Unknown or Counting)
            {
                if (Volatile.Read(ref _parity[k]) == Unknown) CountQuotes(k);
                else wait.SpinOnce(sleep1Threshold: -1); // a segment counts in microseconds: never sleep a millisecond
            }
            if (k < Volatile.Read(ref _known)) break;
        }
        lock (_lock)
        {
            int known = _known;
            for (; known <= s; known++) _inside[known] = _inside[known - 1] ^ (_parity[known - 1] == Odd);
            Volatile.Write(ref _known, Math.Max(_known, known));
            return _inside[s];
        }
    }

    // Counts segment k's quotes unless someone took it.
    private void CountQuotes(int k)
    {
        if (Interlocked.CompareExchange(ref _parity[k], Counting, Unknown) != Unknown) return;
        ReadOnlySpan<T> span = Segment(k, out int size);
        Volatile.Write(ref _parity[k], (span[..size].Count(_rules.Quote!.Value) & 1) == 1 ? Odd : Even);
    }

    // A segment and one code unit past it (a CRLF across the boundary).
    private ReadOnlySpan<T> Segment(int s, out int size)
    {
        long from = _first + (long)s * _segment, to = Math.Min(_length, from + _segment);
        size = (int)(to - from);
        return new ReadOnlySpan<T>(_data + from, size + (to < _length ? 1 : 0));
    }
}
