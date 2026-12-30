using System.Buffers.Text;
using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Temporal values written as ISO 8601 text, as JSON writers write them (dataframe engines, Spark, .NET), read from UTF-8 exactly
/// to the nanosecond: the caller decides what a unit coarser than the text means (a fraction it cannot hold is not
/// silently cut here). Years have four digits.
/// </summary>
internal static partial class IsoTemporal
{
    private const long NanosPerSecond = 1_000_000_000;
    private const long NanosPerDay = 86_400 * NanosPerSecond;

    /// <summary><c>yyyy-MM-dd</c> as days since 1970-01-01.</summary>
    public static bool TryParseDate(ReadOnlySpan<byte> text, out int days)
    {
        days = 0;
        if (text.Length != 10 || !Date(text, out long d)) return false;
        days = (int)d;
        return true;
    }

    /// <summary>
    /// A date and a time: <c>yyyy-MM-dd</c>, then <c>T</c> or a space and <c>HH:mm[:ss[.f]]</c> (up to nine fraction
    /// digits), then optionally <c>Z</c> or an offset (<c>±hh</c>, <c>±hhmm</c>, <c>±hh:mm</c>); a date alone is
    /// midnight. The value is nanoseconds since the epoch, of the instant (UTC) when an offset is given
    /// (<paramref name="zoned"/>), else of the wall-clock time read as UTC.
    /// </summary>
    public static bool TryParseDatetime(ReadOnlySpan<byte> text, out Int128 nanos, out bool zoned)
    {
        nanos = 0;
        zoned = false;
        if (text.Length < 10 || !Date(text[..10], out long days)) return false;
        if (text.Length == 10)
        {
            nanos = (Int128)days * NanosPerDay;
            return true;
        }
        if (text[10] is not ((byte)'T' or (byte)'t' or (byte)' ')) return false;
        ReadOnlySpan<byte> rest = text[11..];
        long offsetSeconds = 0;
        if (rest.Length > 0 && rest[^1] is (byte)'Z' or (byte)'z')
        {
            zoned = true;
            rest = rest[..^1];
        }
        else
        {
            int sign = rest.IndexOfAny((byte)'+', (byte)'-');
            if (sign >= 0)
            {
                if (!Offset(rest[sign..], out offsetSeconds)) return false;
                zoned = true;
                rest = rest[..sign];
            }
        }
        if (!TryParseTime(rest, out long ofDay)) return false;
        nanos = (Int128)days * NanosPerDay + ofDay - (Int128)offsetSeconds * NanosPerSecond;
        return true;
    }

    /// <summary><c>HH:mm</c> or <c>HH:mm:ss[.f]</c> (up to nine fraction digits) as nanoseconds since midnight.</summary>
    public static bool TryParseTime(ReadOnlySpan<byte> text, out long nanos)
    {
        nanos = 0;
        if (text.Length < 5 || text[2] != ':' || !Digits(text[..2], out int hour) || !Digits(text.Slice(3, 2), out int minute)) return false;
        int second = 0;
        long fraction = 0;
        if (text.Length > 5)
        {
            if (text.Length < 8 || text[5] != ':' || !Digits(text.Slice(6, 2), out second)) return false;
            if (text.Length > 8 && !Fraction(text[8..], out fraction)) return false;
        }
        if (hour > 23 || minute > 59 || second > 59) return false;
        nanos = ((hour * 60L + minute) * 60 + second) * NanosPerSecond + fraction;
        return true;
    }

    /// <summary>
    /// What a cast of text takes for a time without a zone (SEMANTICS.md, Casts), as nanoseconds since 1970: a date, or a date and a time without an offset,
    /// whose fraction has .NET's seven digits at most. All but its year may have one digit (<c>2026-6-3 9:05</c>).
    /// </summary>
    public static bool TryReadMoment(ReadOnlySpan<byte> text, out Int128 nanos) => TryReadDatetime(text, out nanos, out bool zoned) && !zoned && HasTicks(text);

    /// <summary>What a cast of text takes for a time of day, as nanoseconds since midnight: hours, minutes and seconds of one digit or two, a fraction of seven at most.</summary>
    public static bool TryReadClock(ReadOnlySpan<byte> text, out long nanos) => TryReadTime(text, out nanos) && HasTicks(text);

    /// <summary>
    /// What a cast of text takes for an instant, as nanoseconds since 1970-01-01T00:00Z: a date, or a date and a time whose fraction has seven digits at most, and an
    /// offset (<c>Z</c>, <c>±hh</c>, <c>±hhmm</c>, <c>±hh:mm</c>); without one it is what the clocks of <paramref name="zone"/> show.
    /// All but its year and its offset may have one digit.
    /// </summary>
    public static bool TryReadInstant(ReadOnlySpan<byte> text, TimeZoneOffsets zone, out Int128 nanos)
    {
        if (!TryReadDatetime(text, out nanos, out bool zoned)) return false;
        int point = text.IndexOf((byte)'.');
        if (point >= 0 && text[(point + 1)..].IndexOfAnyExceptInRange((byte)'0', (byte)'9') is var digits && (digits < 0 ? text.Length - point - 1 : digits) > 7) return false;
        if (zoned) return true;
        long seconds = (long)((nanos - (nanos < 0 ? NanosPerSecond - 1 : 0)) / NanosPerSecond);
        nanos += (Int128)(zone.UtcOf(seconds) - seconds) * NanosPerSecond;
        return true;
    }

    /// <summary>A date alone as <see cref="TryParseDate"/> reads it, its month and day of one digit or two (<c>2026-6-3</c>).</summary>
    [SkipLocalsInit]
    public static bool TryReadDate(ReadOnlySpan<byte> text, out int days) =>
        TryParseDate(text, out days) || TryParseDate(WithTwoDigits(text, YearLength, stackalloc byte[LongestWidened + MostWidened]), out days);

    /// <summary>A time of day as <see cref="TryParseTime"/> reads it, its hours, minutes and seconds of one digit or two (<c>9:5</c>).</summary>
    [SkipLocalsInit]
    public static bool TryReadTime(ReadOnlySpan<byte> text, out long nanos) =>
        TryParseTime(text, out nanos) || TryParseTime(WithTwoDigits(text, 0, stackalloc byte[LongestWidened + MostWidened]), out nanos);

    /// <summary>A date and a time as <see cref="TryParseDatetime"/> reads it, all but its year and its offset of one digit or two.</summary>
    [SkipLocalsInit]
    public static bool TryReadDatetime(ReadOnlySpan<byte> text, out Int128 nanos, out bool zoned) =>
        TryParseDatetime(text, out nanos, out zoned) || TryParseDatetime(WithTwoDigits(text, YearLength, stackalloc byte[LongestWidened + MostWidened]), out nanos, out zoned);

    // More than the longest text of a date, a time and an offset; and the month, day, hour, minute and second that may get a digit.
    private const int LongestWidened = 40, MostWidened = 5;

    // "yyyy-"
    private const int YearLength = 5;

    // A date, or a date and a time (behind `year` bytes), or a time of day (`year` is 0), with a 0 before each month, day, hour, minute and second of one digit.
    // Whether it is one the parser says.
    private static ReadOnlySpan<byte> WithTwoDigits(ReadOnlySpan<byte> text, int year, Span<byte> room)
    {
        if (text.Length <= year || text.Length > LongestWidened) return text;
        text[..year].CopyTo(room);
        int length = year;
        ReadOnlySpan<byte> rest = text[year..];
        bool more = true;
        for (int part = year == 0 ? 2 : 0; more && part < MostWidened && !rest.IsEmpty; part++)
        {
            int digits = rest.IndexOfAnyExceptInRange((byte)'0', (byte)'9');
            if (digits < 0) digits = rest.Length;
            if (digits == 1) room[length++] = (byte)'0';
            // (Behind a time's last part are its fraction and its offset, which stay as they are.)
            more = part < 2 || digits < rest.Length && rest[digits] == ':';
            int taken = Math.Min(digits + 1, rest.Length); // and what parts it from the next
            rest[..taken].CopyTo(room[length..]);
            length += taken;
            rest = rest[taken..];
        }
        rest.CopyTo(room[length..]);
        return room[..(length + rest.Length)];
    }

    private static bool HasTicks(ReadOnlySpan<byte> time)
    {
        int point = time.LastIndexOf((byte)'.');
        return point < 0 || time.Length - point - 1 <= 7;
    }

    /// <summary>
    /// A duration as .NET writes a <see cref="TimeSpan"/> (its "c" format, <c>[-][d.]hh:mm:ss[.fffffff]</c>: a ':' at
    /// least), as nanoseconds; the readers take it beside ISO 8601 (<see cref="TryParseDuration"/>).
    /// </summary>
    public static bool TryParseClockDuration(ReadOnlySpan<byte> text, out Int128 nanos)
    {
        nanos = 0;
        if (text.IndexOf((byte)':') < 0 || !Utf8Parser.TryParse(text, out TimeSpan span, out int used, 'c') || used != text.Length) return false;
        nanos = (Int128)span.Ticks * 100;
        return true;
    }

    /// <summary>
    /// An ISO 8601 duration, <c>[-]P[nW][nD][T[nH][nM][n[.f]S]]</c> with at least one part (up to 19 digits each, so
    /// the widest <c>long</c> of seconds reads back; the fraction on the seconds only, up to nine digits), as
    /// nanoseconds; weeks are 7 days, days 24 hours (as dataframe engines write durations).
    /// </summary>
    public static bool TryParseDuration(ReadOnlySpan<byte> text, out Int128 nanos)
    {
        nanos = 0;
        bool negative = text.Length > 0 && text[0] == '-';
        if (negative) text = text[1..];
        if (text.Length < 2 || text[0] is not ((byte)'P' or (byte)'p')) return false;
        text = text[1..];
        Int128 total = 0;
        bool inTime = false, any = false;
        int order = 0; // the parts come in order: W D | H M S
        while (!text.IsEmpty)
        {
            if (text[0] is (byte)'T' or (byte)'t')
            {
                if (inTime) return false;
                inTime = true;
                text = text[1..];
                if (text.IsEmpty) return false;
                continue;
            }
            int digits = 0;
            while (digits < text.Length && (uint)(text[digits] - '0') <= 9) digits++;
            if (digits == 0 || digits > 19) return false;
            ulong value = ulong.Parse(text[..digits], provider: System.Globalization.CultureInfo.InvariantCulture);
            text = text[digits..];
            long fraction = 0;
            if (!text.IsEmpty && text[0] == '.')
            {
                int end = 1;
                while (end < text.Length && (uint)(text[end] - '0') <= 9) end++;
                if (!Fraction(text[..end], out fraction)) return false;
                text = text[end..];
                if (text.IsEmpty || text[0] is not ((byte)'S' or (byte)'s') || !inTime) return false;
            }
            if (text.IsEmpty) return false;
            (int rank, long unit) = (inTime, text[0] | 0x20) switch
            {
                (false, 'w') => (1, 7 * NanosPerDay),
                (false, 'd') => (2, NanosPerDay),
                (true, 'h') => (3, 3600 * NanosPerSecond),
                (true, 'm') => (4, 60 * NanosPerSecond),
                (true, 's') => (5, NanosPerSecond),
                _ => (0, 0L),
            };
            if (rank <= order) return false;
            order = rank;
            total += (Int128)value * unit + fraction;
            any = true;
            text = text[1..];
        }
        if (!any) return false;
        nanos = negative ? -total : total;
        return true;
    }

    // yyyy-MM-dd (exactly ten bytes) as days since the epoch.
    private static bool Date(ReadOnlySpan<byte> text, out long days)
    {
        days = 0;
        if (text.Length != 10 || text[4] != '-' || text[7] != '-'
            || !Digits(text[..4], out int year) || !Digits(text.Slice(5, 2), out int month) || !Digits(text.Slice(8, 2), out int day)) return false;
        if (month is < 1 or > 12 || day < 1 || day > DateTime.DaysInMonth(Math.Max(year, 1), month) || year == 0) return false;
        days = DaysFromCivil(year, month, day);
        return true;
    }

    // ±hh, ±hhmm or ±hh:mm as seconds east of UTC.
    private static bool Offset(ReadOnlySpan<byte> text, out long seconds)
    {
        seconds = 0;
        int sign = text[0] == '-' ? -1 : 1;
        text = text[1..];
        int hours, minutes = 0;
        switch (text.Length)
        {
            case 2 when Digits(text, out hours): break;
            case 4 when Digits(text[..2], out hours) && Digits(text[2..], out minutes): break;
            case 5 when text[2] == ':' && Digits(text[..2], out hours) && Digits(text[3..], out minutes): break;
            default: return false;
        }
        if (hours > 23 || minutes > 59) return false;
        seconds = sign * (hours * 3600L + minutes * 60L);
        return true;
    }

    // ".f" with one to nine digits as nanoseconds.
    private static bool Fraction(ReadOnlySpan<byte> text, out long nanos)
    {
        nanos = 0;
        if (text.Length < 2 || text.Length > 10 || text[0] != '.') return false;
        for (int i = 1; i < 10; i++)
        {
            int d = 0;
            if (i < text.Length)
            {
                d = text[i] - '0';
                if ((uint)d > 9) return false;
            }
            nanos = nanos * 10 + d;
        }
        return true;
    }

    private static bool Digits(ReadOnlySpan<byte> text, out int value)
    {
        value = 0;
        foreach (byte b in text)
        {
            int d = b - '0';
            if ((uint)d > 9) return false;
            value = value * 10 + d;
        }
        return !text.IsEmpty;
    }
}
