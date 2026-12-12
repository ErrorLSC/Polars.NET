using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using System.Text;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Date and timestamp text as Spark's casts read it (<c>SparkDateTimeUtils.stringToDate</c>,
/// <c>stringToTimestamp</c>, <c>stringToTimestampWithoutTimeZone</c>, Spark 4.2), which Spark's JSON reader also
/// uses when no format is given, and Delta for partition values and statistics. Checked against Spark's casts of a
/// generated corpus (see the tests).
/// <list type="bullet">
/// <item>Surrounding whitespace and control characters are ignored.</item>
/// <item>A date: <c>[±]yyyy[-m[m][-d[d]]]</c> (4 to 7 year digits); what follows a space or <c>T</c> after the day is
/// ignored.</item>
/// <item>A timestamp: a date (4 to 6 year digits), then a space or <c>T</c> and <c>h[h][:m[m][:s[s][.fraction]]]</c>
/// (fraction digits past the microsecond cut off, none at all allowed), then a zone, only after the seconds: <c>Z</c>,
/// <c>±h[h]</c>, <c>±hh[:]mm</c>, <c>±hh[:]mm[:]ss</c> (also <c>±h:mm</c> and <c>±hh:m</c>), <c>UTC</c>, <c>GMT</c> or
/// <c>UT</c> with or without such an offset, Java's short ids (<c>PST</c>, <c>EST</c>, ...) or a region
/// (<c>Asia/Tokyo</c>).</item>
/// <item>Without a zone a timestamp is read in the session time zone (UTC unless one is given), as Spark reads it
/// in <c>spark.sql.session.timeZone</c>.</item>
/// <item>Impossible dates and times (February 30, 24:00, second 60) do not parse.</item>
/// </list>
/// Two differences from Spark, both refusals: a time without a date (Spark takes today's date, which no reader can
/// reproduce), and a region zone (the text's own or the session's) before <see cref="FirstRegionYear"/> (.NET drops
/// the seconds of historical offsets, such as local mean time; a value off by seconds could rule out a file that holds
/// it). A reader that must take every value (a scan) asks for those offsets as .NET has them: less than a minute off,
/// but for a wall time in the last seconds of an overlap, which the cut offset no longer gives back.
/// </summary>
internal static class SparkDates
{
    private const long MicrosPerSecond = 1_000_000;
    private const long SecondsPerDay = 86_400;

    /// <summary>The first year a region zone is read in (from then on .NET's offsets are Java's).</summary>
    public const int FirstRegionYear = 1973;

    /// <summary>Java's <c>ZoneId.SHORT_IDS</c>.</summary>
    private static readonly FrozenDictionary<string, string> ShortIds = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["ACT"] = "Australia/Darwin", ["AET"] = "Australia/Sydney", ["AGT"] = "America/Argentina/Buenos_Aires",
        ["ART"] = "Africa/Cairo", ["AST"] = "America/Anchorage", ["BET"] = "America/Sao_Paulo", ["BST"] = "Asia/Dhaka",
        ["CAT"] = "Africa/Harare", ["CNT"] = "America/St_Johns", ["CST"] = "America/Chicago", ["CTT"] = "Asia/Shanghai",
        ["EAT"] = "Africa/Addis_Ababa", ["ECT"] = "Europe/Paris", ["IET"] = "America/Indiana/Indianapolis",
        ["IST"] = "Asia/Kolkata", ["JST"] = "Asia/Tokyo", ["MIT"] = "Pacific/Apia", ["NET"] = "Asia/Yerevan",
        ["NST"] = "Pacific/Auckland", ["PLT"] = "Asia/Karachi", ["PNT"] = "America/Phoenix", ["PRT"] = "America/Puerto_Rico",
        ["PST"] = "America/Los_Angeles", ["SST"] = "Pacific/Guadalcanal", ["VST"] = "Asia/Ho_Chi_Minh",
        ["EST"] = "-05:00", ["MST"] = "-07:00", ["HST"] = "-10:00",
    }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>A date as days since 1970-01-01 (Spark's <c>stringToDate</c>).</summary>
    public static bool TryParseDate(ReadOnlySpan<char> text, out int days)
    {
        days = 0;
        text = Trim(text);
        if (text.IsEmpty) return false;
        long year = 1, month = 1, day = 1;
        int i = 0, digits = 0, j = 0;
        long value = 0;
        int sign = 1;
        if (text[0] is '+' or '-')
        {
            sign = text[0] == '-' ? -1 : 1;
            j = 1;
        }
        for (; j < text.Length && text[j] is not (' ' or 'T'); j++)
        {
            char c = text[j];
            if (i < 2 && c == '-')
            {
                if (!DateDigits(i, digits)) return false;
                Set(i, value);
                value = 0;
                digits = 0;
                i++;
            }
            else if (char.IsAsciiDigit(c))
            {
                value = value * 10 + (c - '0');
                digits++;
            }
            else return false;
        }
        if (!DateDigits(i, digits)) return false;
        if (i < 2 && j < text.Length) return false; // yyyy and yyyy-m[m] take the whole text
        Set(i, value);
        if (!TryDays(sign * year, month, day, out long d) || d is < int.MinValue or > int.MaxValue) return false;
        days = (int)d;
        return true;

        void Set(int segment, long v)
        {
            if (segment == 0) year = v;
            else if (segment == 1) month = v;
            else day = v;
        }

        static bool DateDigits(int segment, int digits) =>
            segment == 0 ? digits is >= 4 and <= 7 : digits is > 0 and <= 2;
    }

    /// <summary>An instant in microseconds since the epoch (Spark's <c>stringToTimestamp</c>, the session time zone UTC).</summary>
    public static bool TryParseTimestamp(ReadOnlySpan<char> text, out long micros) =>
        TryParseTimestamp(text, TimeZoneInfo.Utc, historicOffsets: false, out micros);

    /// <summary>
    /// An instant in microseconds since the epoch (Spark's <c>stringToTimestamp</c>): text without a zone is a wall
    /// time in <paramref name="sessionZone"/>, text with one is read in its own.
    /// </summary>
    /// <param name="text">The text.</param>
    /// <param name="sessionZone">The session time zone (Spark's <c>spark.sql.session.timeZone</c>).</param>
    /// <param name="historicOffsets">
    /// Read a region zone also before <see cref="FirstRegionYear"/>, with .NET's offsets (cut to the minute where Java's
    /// have seconds); false refuses those values.
    /// </param>
    /// <param name="micros">The instant.</param>
    public static bool TryParseTimestamp(ReadOnlySpan<char> text, TimeZoneInfo sessionZone, bool historicOffsets, out long micros)
    {
        micros = 0;
        if (!TryParts(text, out Parts parts) || parts.JustTime) return false;
        if (!TryDays(parts.Year, parts.Month, parts.Day, out long days)) return false;
        long offsetSeconds;
        if (parts.ZoneLength == 0)
        {
            if (!TryOffsetIn(sessionZone, parts, historicOffsets, out offsetSeconds)) return false;
        }
        else
        {
            if (!TryZone(text.Slice(parts.ZoneStart, parts.ZoneLength), out int fixedSeconds, out TimeZoneInfo? region)) return false;
            offsetSeconds = fixedSeconds;
            if (region is not null && !TryOffsetIn(region, parts, historicOffsets, out offsetSeconds)) return false;
        }
        return TryMicros(days * SecondsPerDay + parts.SecondOfDay - offsetSeconds, parts.Fraction, out micros);
    }

    /// <summary>
    /// A wall time in microseconds since 1970-01-01T00:00 (Spark's <c>stringToTimestampWithoutTimeZone</c>): a zone is
    /// checked and left out when <paramref name="allowZone"/> (a cast), refused otherwise (JSON).
    /// </summary>
    public static bool TryParseTimestampNtz(ReadOnlySpan<char> text, bool allowZone, out long micros)
    {
        micros = 0;
        if (!TryParts(text, out Parts parts) || parts.JustTime) return false;
        if (parts.ZoneLength > 0 && (!allowZone || !TryZone(text.Slice(parts.ZoneStart, parts.ZoneLength), out _, out _))) return false;
        if (!TryDays(parts.Year, parts.Month, parts.Day, out long days)) return false;
        return TryMicros(days * SecondsPerDay + parts.SecondOfDay, parts.Fraction, out micros);
    }

    /// <summary>A date as Spark's cast writes it: <c>yyyy-MM-dd</c> (a sign before a year past 9999 or before 1).</summary>
    [SkipLocalsInit] // written before it is read
    public static string FormatDate(int days)
    {
        Span<byte> text = stackalloc byte[24];
        return Encoding.ASCII.GetString(text[..IsoTemporal.FormatDate(days, text)]);
    }

    /// <summary>
    /// A timestamp (microseconds, UTC) or wall time as Spark's cast writes it, the session time zone UTC:
    /// <c>yyyy-MM-dd HH:mm:ss</c> and the fraction without its trailing zeros.
    /// </summary>
    [SkipLocalsInit] // written before it is read
    public static string FormatTimestamp(long micros)
    {
        long seconds = Math.DivRem(micros, MicrosPerSecond, out long fraction);
        if (fraction < 0)
        {
            seconds--;
            fraction += MicrosPerSecond;
        }
        long days = IsoTemporal.FloorDays(seconds, out int secondOfDay);
        Span<byte> text = stackalloc byte[48];
        int at = IsoTemporal.FormatDate(days, text);
        text[at++] = (byte)' ';
        at += IsoTemporal.FormatClock(secondOfDay, text[at..]);
        if (fraction != 0)
        {
            text[at++] = (byte)'.';
            int digits = 6;
            while (fraction % 10 == 0)
            {
                fraction /= 10;
                digits--;
            }
            at += IsoTemporal.FormatDigits(fraction, digits, text[at..]);
        }
        return Encoding.ASCII.GetString(text[..at]);
    }

    /// <summary>
    /// A timestamp (microseconds, UTC) as Delta writes a partition value (<c>write.utcTimestampPartitionValues</c>,
    /// delta-spark 3.3 on): <c>yyyy-MM-ddTHH:mm:ss.ffffffZ</c>, all six fraction digits (a sign before a year past
    /// 9999 or before 1, as <see cref="FormatDate"/>).
    /// </summary>
    public static string FormatUtcPartition(long micros) => Partition(micros, (byte)'T', zulu: true);

    /// <summary>
    /// A wall time (microseconds) as Delta writes a <c>timestamp_ntz</c> partition value under IcebergCompat:
    /// <c>yyyy-MM-dd HH:mm:ss.ffffff</c>, all six fraction digits (a sign before a year past 9999 or before 1).
    /// </summary>
    public static string FormatNtzPartition(long micros) => Partition(micros, (byte)' ', zulu: false);

    [SkipLocalsInit] // written before it is read
    private static string Partition(long micros, byte separator, bool zulu)
    {
        long seconds = Math.DivRem(micros, MicrosPerSecond, out long fraction);
        if (fraction < 0)
        {
            seconds--;
            fraction += MicrosPerSecond;
        }
        long days = IsoTemporal.FloorDays(seconds, out int secondOfDay);
        Span<byte> text = stackalloc byte[48];
        int at = IsoTemporal.FormatDate(days, text);
        text[at++] = separator;
        at += IsoTemporal.FormatClock(secondOfDay, text[at..]);
        text[at++] = (byte)'.';
        at += IsoTemporal.FormatDigits(fraction, 6, text[at..]);
        if (zulu) text[at++] = (byte)'Z';
        return Encoding.ASCII.GetString(text[..at]);
    }

    // ---------------------------------------------------------------------------------------------------------------

    /// <summary>The fields of a timestamp; the zone as a range of the (untrimmed) text, trimmed.</summary>
    private readonly record struct Parts(long Year, int Month, int Day, int SecondOfDay, long Fraction, bool JustTime, int ZoneStart, int ZoneLength);

    /// <summary>Spark's <c>parseTimestampString</c>, segment by segment: year, month, day, hour, minute, second, fraction, zone.</summary>
    [SkipLocalsInit] // every segment is set before it is read
    private static bool TryParts(ReadOnlySpan<char> text, out Parts parts)
    {
        parts = default;
        int lead = 0;
        while (lead < text.Length && IsTrimmed(text[lead])) lead++;
        int end = text.Length;
        while (end > lead && IsTrimmed(text[end - 1])) end--;
        if (lead == end) return false;

        Span<long> segments = stackalloc long[9];
        segments[0] = segments[1] = segments[2] = 1;
        segments[3..].Clear();
        int i = 0, digits = 0, fractionDigits = 0, zoneStart = -1;
        long value = 0;
        bool justTime = false, signed = false;
        int yearSign = 1;
        int j = lead;
        if (text[j] is '+' or '-')
        {
            signed = true;
            yearSign = text[j] == '-' ? -1 : 1;
            j++;
        }
        for (; j < end; j++)
        {
            char c = text[j];
            if (char.IsAsciiDigit(c))
            {
                if (i == 6) fractionDigits++;
                if (i != 6 || digits < 6) value = value * 10 + (c - '0'); // digits past the microsecond are cut off
                digits++;
                continue;
            }
            if (j == 0 && c == 'T')
            {
                justTime = true;
                i += 3;
            }
            else if (i < 2)
            {
                if (c == '-')
                {
                    if (!Next(segments, ref i, ref value, ref digits)) return false;
                }
                else if (i == 0 && c == ':' && !signed)
                {
                    justTime = true;
                    if (!Valid(3, digits)) return false;
                    segments[3] = value;
                    value = 0;
                    digits = 0;
                    i = 4;
                }
                else return false;
            }
            else if (i == 2)
            {
                if (c is not (' ' or 'T') || !Next(segments, ref i, ref value, ref digits)) return false;
            }
            else if (i is 3 or 4)
            {
                if (c != ':' || !Next(segments, ref i, ref value, ref digits)) return false;
            }
            else if (i is 5 or 6)
            {
                if (c == '.' && i == 5)
                {
                    if (!Next(segments, ref i, ref value, ref digits)) return false;
                }
                else
                {
                    // Anything else after the seconds or the fraction begins the zone, which runs to the end.
                    if (!Next(segments, ref i, ref value, ref digits)) return false;
                    zoneStart = j;
                    j = end - 1;
                }
                if (i == 6 && c != '.') i++;
            }
            else return false;
        }
        if (!Valid(i, digits)) return false;
        segments[i] = value;
        long fraction = segments[6];
        for (; fractionDigits < 6; fractionDigits++) fraction *= 10;

        long hour = segments[3], minute = segments[4], second = segments[5];
        if (hour > 23 || minute > 59 || second > 59 || segments[1] > 12 || segments[2] > 31) return false;
        int zoneLength = 0;
        if (zoneStart >= 0)
        {
            while (zoneStart < end && text[zoneStart] <= ' ') zoneStart++; // Java's String.trim
            int zoneEnd = end;
            while (zoneEnd > zoneStart && text[zoneEnd - 1] <= ' ') zoneEnd--;
            zoneLength = zoneEnd - zoneStart;
            if (zoneLength == 0) return false; // ZoneId.of("") fails
        }
        parts = new Parts(yearSign * segments[0], (int)segments[1], (int)segments[2], (int)((hour * 60 + minute) * 60 + second), fraction,
            justTime, zoneStart, zoneLength);
        return true;

        static bool Next(Span<long> segments, ref int i, ref long value, ref int digits)
        {
            if (!Valid(i, digits)) return false;
            segments[i] = value;
            value = 0;
            digits = 0;
            i++;
            return true;
        }

        // Spark's isValidDigits: 4 to 6 year digits, any number of fraction digits, up to 2 for the zone's own, else 1 or 2.
        static bool Valid(int segment, int digits) => segment switch
        {
            0 => digits is >= 4 and <= 6,
            6 => true,
            7 => digits <= 2,
            _ => digits is > 0 and <= 2,
        };
    }

    /// <summary>Spark trims bytes that are whitespace or ISO control characters (none of a multi-byte character).</summary>
    private static bool IsTrimmed(char c) => c <= ' ' || c == '\u007F';

    private static ReadOnlySpan<char> Trim(ReadOnlySpan<char> text)
    {
        int start = 0, end = text.Length;
        while (start < end && IsTrimmed(text[start])) start++;
        while (end > start && IsTrimmed(text[end - 1])) end--;
        return text[start..end];
    }

    /// <summary>Days since 1970-01-01 of a valid proleptic Gregorian date.</summary>
    private static bool TryDays(long year, long month, long day, out long days)
    {
        days = 0;
        if (month is < 1 or > 12 || day is < 1 or > 31) return false;
        days = IsoTemporal.DaysFromCivil(year, (int)month, (int)day);
        (long y, int m, int d) = IsoTemporal.CivilFromDays(days);
        return y == year && m == month && d == day; // February 30 comes back as March 2
    }

    /// <summary>Microseconds of seconds since the epoch and a fraction, refused when they leave the range of a long.</summary>
    private static bool TryMicros(long seconds, long fraction, out long micros)
    {
        micros = 0;
        Int128 sum = (Int128)seconds * MicrosPerSecond + fraction;
        if (sum > long.MaxValue || sum < long.MinValue) return false;
        micros = (long)sum;
        return true;
    }

    /// <summary>
    /// The offset of <paramref name="zone"/> at the wall time of <paramref name="parts"/>, in seconds east of UTC; false
    /// for a region zone outside the years read in (see <see cref="TryParseTimestamp(ReadOnlySpan{char}, TimeZoneInfo, bool, out long)"/>).
    /// </summary>
    private static bool TryOffsetIn(TimeZoneInfo zone, in Parts parts, bool historicOffsets, out long seconds)
    {
        seconds = 0;
        // A zone without rules (UTC, Etc/GMT+5) has one offset in every year, in .NET as in Java.
        if (ReferenceEquals(zone, TimeZoneInfo.Utc) || !zone.SupportsDaylightSavingTime && zone.GetAdjustmentRules().Length == 0)
        {
            seconds = (long)zone.BaseUtcOffset.TotalSeconds;
            return true;
        }
        if (parts.Year is < 1 or > 9999 || !historicOffsets && parts.Year < FirstRegionYear) return false;
        DateTime wall = new DateTime((int)parts.Year, parts.Month, parts.Day, 0, 0, 0, DateTimeKind.Utc)
            .AddTicks(parts.SecondOfDay * TimeSpan.TicksPerSecond + parts.Fraction * 10);
        // Java's ZonedDateTime.ofLocal: of the offsets in force two days either side, those that give the wall time back.
        // Both (the clocks went back): the earlier one. Neither (the clocks skipped it): the wall time moves on by the
        // gap, which is reading it with the earlier one. (.NET's IsInvalidTime misses changes of the base offset, such
        // as the day Samoa skipped.) The wall time is held as if UTC; shifts stop at DateTime's ends (years 1 and 9999).
        TimeSpan before = zone.GetUtcOffset(Shift(wall, TimeSpan.FromDays(-2))), after = zone.GetUtcOffset(Shift(wall, TimeSpan.FromDays(2)));
        TimeSpan offset = before == after || Gives(zone, wall, before) || !Gives(zone, wall, after) ? before : after;
        seconds = (long)offset.TotalSeconds;
        return true;

        static bool Gives(TimeZoneInfo zone, DateTime wallAsUtc, TimeSpan offset) => zone.GetUtcOffset(Shift(wallAsUtc, -offset)) == offset;

        static DateTime Shift(DateTime t, TimeSpan by) =>
            new(Math.Clamp(t.Ticks + by.Ticks, DateTime.MinValue.Ticks, DateTime.MaxValue.Ticks), DateTimeKind.Utc);
    }

    /// <summary>
    /// Spark's <c>getZoneId</c>: <c>±h:</c> and a final <c>±hh:m</c> padded, then Java's <c>ZoneId.of</c> with its short
    /// ids: a fixed offset (<paramref name="fixedSeconds"/>) or a region.
    /// </summary>
    [SkipLocalsInit] // the normalized id is written before it is read
    private static bool TryZone(ReadOnlySpan<char> zone, out int fixedSeconds, out TimeZoneInfo? region)
    {
        fixedSeconds = 0;
        region = null;
        if (zone is "Z") return true;
        if (zone.Length > 60) return false; // longer than any zone id
        Span<char> buffer = stackalloc char[64];
        int length = Normalize(zone, buffer);
        ReadOnlySpan<char> id = buffer[..length];
        if (id.Length == 3 && ShortIds.TryGetValue(id.ToString(), out string? mapped)) id = mapped;
        if (id.Length <= 1 || id[0] is '+' or '-') return TryOffset(id, out fixedSeconds);
        if (id.StartsWith("UTC") || id.StartsWith("GMT")) return WithPrefix(id, 3, out fixedSeconds, out region);
        if (id.StartsWith("UT")) return WithPrefix(id, 2, out fixedSeconds, out region);
        return TryRegion(id, out region);

        static bool WithPrefix(ReadOnlySpan<char> id, int prefix, out int seconds, out TimeZoneInfo? region)
        {
            seconds = 0;
            region = null;
            if (id.Length == prefix) return true;
            if (id[prefix] is not ('+' or '-')) return TryRegion(id, out region);
            return TryOffset(id[prefix..], out seconds);
        }
    }

    /// <summary>Spark's two fixes of offsets Java does not take: the first <c>±h:</c> becomes <c>±0h:</c>, a final <c>±hh:m</c> becomes <c>±hh:0m</c>.</summary>
    private static int Normalize(ReadOnlySpan<char> zone, Span<char> into)
    {
        int length = 0;
        bool padded = false;
        for (int k = 0; k < zone.Length; k++)
        {
            into[length++] = zone[k];
            if (!padded && zone[k] is '+' or '-' && k + 2 < zone.Length && char.IsAsciiDigit(zone[k + 1]) && zone[k + 2] == ':')
            {
                into[length++] = '0';
                padded = true;
            }
        }
        ReadOnlySpan<char> written = into[..length];
        if (length >= 5 && written[^5] is '+' or '-' && char.IsAsciiDigit(written[^4]) && char.IsAsciiDigit(written[^3]) && written[^2] == ':'
            && char.IsAsciiDigit(written[^1]))
        {
            into[length] = into[length - 1];
            into[length - 1] = '0';
            length++;
        }
        return length;
    }

    /// <summary>Java's <c>ZoneOffset.of</c>: <c>Z</c>, <c>±h</c>, <c>±hh</c>, <c>±hhmm</c>, <c>±hh:mm</c>, <c>±hhmmss</c>, <c>±hh:mm:ss</c>, at most 18 hours.</summary>
    private static bool TryOffset(ReadOnlySpan<char> id, out int seconds)
    {
        seconds = 0;
        if (id is "Z") return true;
        if (id.Length < 2 || id[0] is not ('+' or '-')) return false;
        int hours, minutes = 0, secs = 0;
        bool ok = id.Length switch
        {
            2 => Digits(id[1..2], out hours),
            3 => Digits(id[1..3], out hours),
            5 => Digits(id[1..3], out hours) && Digits(id[3..5], out minutes),
            6 => Digits(id[1..3], out hours) && id[3] == ':' && Digits(id[4..6], out minutes),
            7 => Digits(id[1..3], out hours) && Digits(id[3..5], out minutes) && Digits(id[5..7], out secs),
            9 => Digits(id[1..3], out hours) && id[3] == ':' && Digits(id[4..6], out minutes) && id[6] == ':' && Digits(id[7..9], out secs),
            _ => Fail(out hours),
        };
        if (!ok || hours > 18 || minutes > 59 || secs > 59 || (hours == 18 && (minutes > 0 || secs > 0))) return false;
        seconds = (id[0] == '-' ? -1 : 1) * ((hours * 60 + minutes) * 60 + secs);
        return true;

        static bool Digits(ReadOnlySpan<char> s, out int value)
        {
            value = 0;
            foreach (char c in s)
            {
                if (!char.IsAsciiDigit(c)) return false;
                value = value * 10 + (c - '0');
            }
            return true;
        }

        static bool Fail(out int value)
        {
            value = 0;
            return false;
        }
    }

    /// <summary>A region id as Java checks one (<c>[A-Za-z][A-Za-z0-9~/._+-]+</c>), found in the system's time zones.</summary>
    private static bool TryRegion(ReadOnlySpan<char> id, out TimeZoneInfo? region)
    {
        region = null;
        if (id.Length < 2 || !char.IsAsciiLetter(id[0])) return false;
        foreach (char c in id[1..])
        {
            if (!(char.IsAsciiLetterOrDigit(c) || c is '~' or '/' or '.' or '_' or '+' or '-')) return false;
        }
        string name = id.ToString();
        // Java's ids are case-sensitive; .NET finds "utc" as "UTC".
        return TimeZoneInfo.TryFindSystemTimeZoneById(name, out region) && string.Equals(region.Id, name, StringComparison.Ordinal);
    }
}
