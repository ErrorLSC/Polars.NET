using System.Globalization;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// Date and timestamp text as Spark's casts read it (<c>DateTimeUtils.stringToDate</c> / <c>stringToTimestamp</c>,
/// probed against Spark 4.2): <c>[±]yyyy[-m[m][-d[d]]]</c> (4 to 7 year digits), for a timestamp then
/// <c>' '</c> or <c>'T'</c> and <c>h[h][:m[m][:s[s][.fraction]]]</c> (digits past the microsecond cut off), then a
/// zone: <c>Z</c>, <c>UTC</c>, <c>GMT</c>, <c>UT</c> (optionally with an offset), <c>±hh[[:]mm]</c>, or a region
/// such as <c>Asia/Tokyo</c>, after optional spaces. A date ignores what follows its day; impossible dates and times
/// (February 30, 24:00) do not parse.
/// </summary>
internal static class SparkDates
{
    private const long MicrosPerSecond = 1_000_000, MicrosPerDay = 86_400 * MicrosPerSecond;

    public static bool TryParseDate(string text, out int days)
    {
        days = 0;
        if (!TryDatePart(text, out long year, out int month, out int day, out int end, dateOnly: true)) return false;
        if (end < text.Length && text[end] is not (' ' or 'T')) return false;
        long d = DaysFromCivil(year, month, day);
        if (d is < int.MinValue or > int.MaxValue) return false;
        days = (int)d;
        return true;
    }

    public static bool TryParseTimestamp(string text, bool local, out long micros)
    {
        micros = 0;
        if (!TryDatePart(text, out long year, out int month, out int day, out int at, dateOnly: false)) return false;
        long ofDay = 0;
        int i = at;
        if (i < text.Length && text[i] is ' ' or 'T' && i + 1 < text.Length && char.IsAsciiDigit(text[i + 1]))
        {
            i++;
            if (!Number(text, ref i, 1, 2, out int hour) || hour > 23) return false;
            int minute = 0, second = 0;
            long fraction = 0;
            if (i < text.Length && text[i] == ':')
            {
                i++;
                if (!Number(text, ref i, 1, 2, out minute) || minute > 59) return false;
                if (i < text.Length && text[i] == ':')
                {
                    i++;
                    if (!Number(text, ref i, 1, 2, out second) || second > 59) return false;
                    if (i < text.Length && text[i] == '.')
                    {
                        i++;
                        int start = i;
                        while (i < text.Length && char.IsAsciiDigit(text[i])) i++;
                        if (i == start || i - start > 9) return false;
                        string digits = text[start..i].PadRight(6, '0')[..6];
                        fraction = long.Parse(digits, CultureInfo.InvariantCulture);
                    }
                }
            }
            ofDay = ((hour * 60L + minute) * 60 + second) * MicrosPerSecond + fraction;
        }
        TimeSpan? offset = null;
        while (i < text.Length && text[i] == ' ') i++;
        if (i < text.Length)
        {
            if (!TryZone(text[i..], year, month, day, ofDay, out TimeSpan zone)) return false;
            offset = zone;
        }
        long days = DaysFromCivil(year, month, day);
        if (days > long.MaxValue / MicrosPerDay - 1 || days < long.MinValue / MicrosPerDay + 1) return false;
        micros = days * MicrosPerDay + ofDay;
        if (!local && offset is { } o) micros -= (long)o.TotalMicroseconds;
        return true;
    }

    private static bool TryDatePart(string text, out long year, out int month, out int day, out int end, bool dateOnly)
    {
        year = 0;
        month = day = 1;
        end = 0;
        int i = 0;
        bool negative = false;
        if (i < text.Length && text[i] is '+' or '-')
        {
            negative = text[i] == '-';
            i++;
        }
        int start = i;
        while (i < text.Length && char.IsAsciiDigit(text[i])) i++;
        if (i - start is < 4 or > 7) return false;
        year = long.Parse(text.AsSpan(start, i - start), CultureInfo.InvariantCulture) * (negative ? -1 : 1);
        if (i < text.Length && text[i] == '-')
        {
            i++;
            if (!Number(text, ref i, 1, 2, out month)) return false;
            if (i < text.Length && text[i] == '-')
            {
                i++;
                if (!Number(text, ref i, 1, 2, out day)) return false;
            }
        }
        if (month is < 1 or > 12 || day < 1 || day > DaysIn(year, month)) return false;
        end = i;
        return true;
    }

    private static bool Number(string text, ref int i, int min, int max, out int value)
    {
        int start = i;
        value = 0;
        while (i < text.Length && i - start < max && char.IsAsciiDigit(text[i])) value = value * 10 + (text[i++] - '0');
        if (i - start < min) return false;
        return i >= text.Length || !char.IsAsciiDigit(text[i]); // no more digits than allowed
    }

    private static bool TryZone(string zone, long year, int month, int day, long ofDay, out TimeSpan offset)
    {
        offset = TimeSpan.Zero;
        foreach (string prefix in (string[])["UTC", "GMT", "UT", "Z"])
        {
            if (!zone.StartsWith(prefix, StringComparison.Ordinal)) continue;
            string rest = zone[prefix.Length..];
            return rest.Length == 0 || prefix != "Z" && TryOffset(rest, out offset);
        }
        if (zone[0] is '+' or '-') return TryOffset(zone, out offset);
        // A region: its offset at that wall time.
        if (!TimeZoneInfo.TryFindSystemTimeZoneById(zone, out TimeZoneInfo? region) || year is < 1 or > 9999) return false;
        var wall = new DateTime((int)year, month, day, 0, 0, 0, DateTimeKind.Unspecified).AddTicks(ofDay * 10);
        offset = region.GetUtcOffset(wall);
        return true;
    }

    /// <summary>±h[h], ±hhmm, ±hhmmss, ±h[h]:mm, ±h[h]:mm:ss.</summary>
    private static bool TryOffset(string text, out TimeSpan offset)
    {
        offset = TimeSpan.Zero;
        if (text.Length < 2 || text[0] is not ('+' or '-')) return false;
        string[] parts = text[1..].Split(':');
        if (parts.Any(static p => p.Length == 0 || !p.AsSpan().ContainsOnlyDigits())) return false;
        string[] fields = parts.Length switch
        {
            1 => parts[0].Length switch
            {
                1 or 2 => [parts[0]],
                4 => [parts[0][..2], parts[0][2..]],
                6 => [parts[0][..2], parts[0][2..4], parts[0][4..]],
                _ => [],
            },
            2 or 3 when parts[0].Length <= 2 && parts.Skip(1).All(static p => p.Length == 2) => parts,
            _ => [],
        };
        if (fields.Length == 0) return false;
        int hours = int.Parse(fields[0], CultureInfo.InvariantCulture);
        int minutes = fields.Length > 1 ? int.Parse(fields[1], CultureInfo.InvariantCulture) : 0;
        int seconds = fields.Length > 2 ? int.Parse(fields[2], CultureInfo.InvariantCulture) : 0;
        if (hours > 18 || minutes > 59 || seconds > 59) return false;
        offset = new TimeSpan(hours, minutes, seconds) * (text[0] == '-' ? -1 : 1);
        return true;
    }

    private static int DaysIn(long year, int month) => month switch
    {
        2 => year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) ? 29 : 28,
        4 or 6 or 9 or 11 => 30,
        _ => 31,
    };

    /// <summary>Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's days_from_civil).</summary>
    internal static long DaysFromCivil(long year, int month, int day)
    {
        year -= month <= 2 ? 1 : 0;
        long era = (year >= 0 ? year : year - 399) / 400;
        long yoe = year - era * 400;
        long doy = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1;
        long doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        return era * 146_097 + doe - 719_468;
    }
}
