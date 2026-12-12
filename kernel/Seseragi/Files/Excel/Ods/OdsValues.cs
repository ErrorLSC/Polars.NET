using System.Buffers.Text;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Text.Xml;

namespace Kaminari.Seseragi.Files.Excel.Ods;

/// <summary>
/// The typed values of OpenDocument cells ([ODF 1.3] part 3, 19.389): <c>office:date-value</c> as an xsd:date or
/// xsd:dateTime and <c>office:time-value</c> as an xsd:duration, to microseconds (finer digits rounded to the
/// nearest). A time zone suffix on a date is ignored: the clock time is kept, as Excel keeps no zones.
/// </summary>
internal static class OdsValues
{
    private const long MicrosPerSecond = 1_000_000;
    private const long MicrosPerDay = 86_400 * MicrosPerSecond;

    /// <summary>
    /// <c>YYYY-MM-DD</c> with an optional <c>Thh:mm:ss[.f…]</c> and zone (<c>Z</c>, <c>±hh:mm</c>); years 1 to 9999.
    /// Gives Unix microseconds and whether a time of day was written.
    /// </summary>
    public static bool TryParseDate(ReadOnlySpan<byte> s, out long micros, out bool hasTime)
    {
        micros = 0;
        hasTime = false;
        s = XmlText.Trim(s);
        if (s.Length < 10 || s[4] != '-' || s[7] != '-') return false;
        if (!Digits(s[..4], out int year) || !Digits(s.Slice(5, 2), out int month) || !Digits(s.Slice(8, 2), out int day)) return false;
        if (year < 1 || month is < 1 or > 12 || day < 1 || day > DateTime.DaysInMonth(year, month)) return false;
        long days = IsoTemporal.DaysFromCivil(year, month, day);
        var rest = s[10..];
        long ofDay = 0;
        if (!rest.IsEmpty && rest[0] == 'T')
        {
            hasTime = true;
            rest = rest[1..];
            if (rest.Length < 8 || rest[2] != ':' || rest[5] != ':') return false;
            if (!Digits(rest[..2], out int h) || !Digits(rest.Slice(3, 2), out int m) || !Digits(rest.Slice(6, 2), out int sec)) return false;
            if (h > 24 || m > 59 || sec > 59 || h == 24 && (m != 0 || sec != 0)) return false;
            rest = rest[8..];
            long fraction = 0;
            if (!rest.IsEmpty && rest[0] == '.')
            {
                int n = 1;
                while (n < rest.Length && (uint)(rest[n] - '0') <= 9) n++;
                if (n == 1) return false;
                fraction = FractionMicros(rest[1..n]);
                rest = rest[n..];
            }
            ofDay = (h * 3600L + m * 60 + sec) * MicrosPerSecond + fraction;
        }
        if (!rest.IsEmpty && !IsZone(rest)) return false;
        micros = days * MicrosPerDay + ofDay;
        return true;

        static bool IsZone(ReadOnlySpan<byte> z) =>
            z.SequenceEqual("Z"u8) || z.Length == 6 && z[0] is (byte)'+' or (byte)'-' && z[3] == ':'
                && Digits(z.Slice(1, 2), out _) && Digits(z.Slice(4, 2), out _);
    }

    /// <summary>
    /// An xsd:duration <c>[-]P[nD][T[nH][nM][n[.f…]S]]</c> in microseconds. Years and months (of no fixed length) are
    /// refused unless zero.
    /// </summary>
    public static bool TryParseDuration(ReadOnlySpan<byte> s, out long micros)
    {
        micros = 0;
        s = XmlText.Trim(s);
        bool negative = !s.IsEmpty && s[0] == '-';
        if (negative) s = s[1..];
        if (s.IsEmpty || s[0] != 'P') return false;
        s = s[1..];
        bool inTime = false, any = false;
        Int128 total = 0;
        while (!s.IsEmpty)
        {
            if (s[0] == 'T')
            {
                if (inTime) return false;
                inTime = true;
                s = s[1..];
                continue;
            }
            int digits = 0;
            while (digits < s.Length && (uint)(s[digits] - '0') <= 9) digits++;
            if (digits is 0 or > 18 || !Utf8Parser.TryParse(s[..digits], out long value, out _)) return false;
            s = s[digits..];
            long fraction = 0;
            if (!s.IsEmpty && s[0] == '.')
            {
                int end = 1;
                while (end < s.Length && (uint)(s[end] - '0') <= 9) end++;
                if (end == 1) return false;
                fraction = FractionMicros(s[1..end]);
                s = s[end..];
                if (s.IsEmpty || s[0] != 'S') return false; // a fraction on the seconds only
            }
            if (s.IsEmpty) return false;
            long perUnit = (inTime, s[0]) switch
            {
                (false, (byte)'Y') or (false, (byte)'M') when value == 0 => 0,
                (false, (byte)'D') => MicrosPerDay,
                (true, (byte)'H') => 3600 * MicrosPerSecond,
                (true, (byte)'M') => 60 * MicrosPerSecond,
                (true, (byte)'S') => MicrosPerSecond,
                _ => -1,
            };
            if (perUnit < 0) return false;
            total += (Int128)value * perUnit + fraction;
            if (total > long.MaxValue / 2) return false;
            any = true;
            s = s[1..];
        }
        if (!any) return false;
        micros = negative ? -(long)total : (long)total;
        return true;
    }

    private static long FractionMicros(ReadOnlySpan<byte> digits)
    {
        long value = 0;
        for (int i = 0; i < 6; i++) value = value * 10 + (i < digits.Length ? digits[i] - '0' : 0);
        if (digits.Length > 6 && digits[6] >= '5') value++; // nearest microsecond
        return value;
    }

    private static bool Digits(ReadOnlySpan<byte> s, out int value)
    {
        value = 0;
        foreach (byte b in s)
        {
            uint d = (uint)(b - '0');
            if (d > 9) return false;
            value = value * 10 + (int)d;
        }
        return !s.IsEmpty;
    }
}
