using System.Globalization;
using System.Runtime.CompilerServices;
using Apache.Arrow.Types;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Temporal values written as ISO 8601 text, as the reference dataframe engine writes them to JSON (chrono's formats):
/// dates as <c>yyyy-MM-dd</c> (years outside 0000–9999 signed, at least four digits), times of day as
/// <c>HH:mm:ss</c>, fractions of a second as the shortest of 3, 6 or 9 digits that holds them (none when zero), UTC
/// offsets as <c>±HH:MM</c> (rounded to the minute), durations as ISO 8601 seconds (<c>PT1.5S</c>). The pieces (a clock,
/// digits, a compact offset) serve writers of other layouts (CSV).
/// </summary>
internal static partial class IsoTemporal
{
    /// <summary>The <see cref="DateOnly.DayNumber"/> of 1970-01-01, the day dates count from (Arrow's date32, Iceberg's, Delta's, Parquet's).</summary>
    public const int UnixEpochDayNumber = 719_162;

    /// <summary>The longest text of a date (a sign and 18 digits of year).</summary>
    public const int MaxDateBytes = 26;

    /// <summary>The longest text of a duration (<see cref="FormatDuration"/>): a sign, "PT", 19 digits, a fraction of 9 and "S".</summary>
    public const int MaxDurationBytes = 33;

    /// <summary>The year, month and day of <paramref name="days"/> since 1970-01-01 (proleptic Gregorian, any year).</summary>
    public static (long Year, int Month, int Day) CivilFromDays(long days)
    {
        if ((int)days == days && CivilDay.Holds((int)days))
        {
            CivilDay known = new((int)days);
            return (known.Year, known.Month, known.Day);
        }
        // Howard Hinnant's civil_from_days.
        long z = days + 719_468;
        long era = (z >= 0 ? z : z - 146_096) / 146_097;
        long doe = z - era * 146_097;
        long yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        long doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        long mp = (5 * doy + 2) / 153;
        int day = (int)(doy - (153 * mp + 2) / 5 + 1);
        int month = (int)(mp < 10 ? mp + 3 : mp - 9);
        return (yoe + era * 400 + (month <= 2 ? 1 : 0), month, day);
    }

    /// <summary>The days since 1970-01-01 of a proleptic Gregorian date.</summary>
    public static long DaysFromCivil(long year, int month, int day)
    {
        year -= month <= 2 ? 1 : 0;
        long era = (year >= 0 ? year : year - 399) / 400;
        long yearOfEra = year - era * 400;
        long dayOfYear = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1;
        return era * 146_097 + yearOfEra * 365 + yearOfEra / 4 - yearOfEra / 100 + dayOfYear - 719_468;
    }

    /// <summary>
    /// The whole seconds since the epoch (floored: before it too) of <paramref name="value"/> in a unit
    /// <paramref name="perSecond"/> of which make a second (1, 1 000, 1 000 000 or 1 000 000 000), and in
    /// <paramref name="rest"/> the units past them (0 to <paramref name="perSecond"/> − 1). The divisor is a constant per unit.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static long FloorSeconds(long value, long perSecond, out long rest)
    {
        long seconds = perSecond switch
        {
            1_000_000 => Math.DivRem(value, 1_000_000L, out rest),
            1_000 => Math.DivRem(value, 1_000L, out rest),
            1_000_000_000 => Math.DivRem(value, 1_000_000_000L, out rest),
            _ => Math.DivRem(value, 1L, out rest),
        };
        if (rest < 0)
        {
            seconds--;
            rest += perSecond;
        }
        return seconds;
    }

    /// <summary>The days since 1970-01-01 of <paramref name="seconds"/> since the epoch (floored), and the second of that day.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static long FloorDays(long seconds, out int secondOfDay)
    {
        long days = Math.DivRem(seconds, 86_400L, out long rest);
        if (rest < 0)
        {
            days--;
            rest += 86_400;
        }
        secondOfDay = (int)rest;
        return days;
    }

    /// <summary>The days since 1970-01-01 of <paramref name="millis"/> since the epoch (floored: a Date64 value).</summary>
    public static long DaysOfMillis(long millis) => Math.DivRem(millis, 86_400_000L, out long rest) - (rest < 0 ? 1 : 0);

    /// <summary>The days since 1970-01-01 of <paramref name="value"/> in a unit since the epoch (floored): one division, by a constant of its unit.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static long DaysOf(long value, TimeUnit unit)
    {
        long days = unit switch
        {
            TimeUnit.Microsecond => Math.DivRem(value, 86_400_000_000L, out value),
            TimeUnit.Millisecond => Math.DivRem(value, 86_400_000L, out value),
            TimeUnit.Nanosecond => Math.DivRem(value, 86_400_000_000_000L, out value),
            _ => Math.DivRem(value, 86_400L, out value),
        };
        return days + (value >> 63);
    }

    /// <summary>Writes <paramref name="days"/> since 1970-01-01 as <c>yyyy-MM-dd</c>; returns the bytes written.</summary>
    public static int FormatDate(long days, Span<byte> destination)
    {
        var (year, month, day) = CivilFromDays(days);
        int at;
        if (year is >= 0 and <= 9999) at = FormatDigits(year, 4, destination);
        else
        {
            destination[0] = year < 0 ? (byte)'-' : (byte)'+';
            ulong magnitude = year < 0 ? (ulong)-(year + 1) + 1 : (ulong)year;
            at = 1 + FormatDigits(magnitude, Math.Max(4, CountDigits(magnitude)), destination[1..]);
        }
        destination[at] = (byte)'-';
        Two(month, destination[(at + 1)..]);
        destination[at + 3] = (byte)'-';
        Two(day, destination[(at + 4)..]);
        return at + 6;
    }

    /// <summary>Writes a time of day (<c>HH:mm:ss</c> and a fraction); returns the bytes written.</summary>
    public static int FormatTime(int secondOfDay, int nanos, Span<byte> destination) =>
        FormatClock(secondOfDay, destination) + FormatFraction(nanos, destination[8..]);

    /// <summary>Writes <c>HH:mm:ss</c> of a second of the day; returns the bytes written (8).</summary>
    public static int FormatClock(int secondOfDay, Span<byte> destination)
    {
        Two(secondOfDay / 3600, destination);
        destination[2] = (byte)':';
        Two(secondOfDay / 60 % 60, destination[3..]);
        destination[5] = (byte)':';
        Two(secondOfDay % 60, destination[6..]);
        return 8;
    }

    /// <summary>Writes <c>.fff</c>, <c>.ffffff</c> or <c>.fffffffff</c>, the shortest that holds the nanoseconds (none when zero).</summary>
    public static int FormatFraction(int nanos, Span<byte> destination)
    {
        if (nanos == 0) return 0;
        destination[0] = (byte)'.';
        if (nanos % 1_000_000 == 0) return 1 + FormatDigits(nanos / 1_000_000, 3, destination[1..]);
        if (nanos % 1_000 == 0) return 1 + FormatDigits(nanos / 1_000, 6, destination[1..]);
        return 1 + FormatDigits(nanos, 9, destination[1..]);
    }

    /// <summary>
    /// Writes a UTC offset rounded to the nearest minute, as <c>±HH:MM</c> (6 bytes), or <c>±HHMM</c> (5) when
    /// <paramref name="compact"/>; returns the bytes written. Local mean times have seconds: +09:18:59 is +09:19.
    /// </summary>
    public static int FormatOffset(int seconds, Span<byte> destination, bool compact = false)
    {
        destination[0] = seconds < 0 ? (byte)'-' : (byte)'+';
        int minutes = (Math.Abs(seconds) + 30) / 60;
        Two(minutes / 60, destination[1..]);
        if (compact)
        {
            Two(minutes % 60, destination[3..]);
            return 5;
        }
        destination[3] = (byte)':';
        Two(minutes % 60, destination[4..]);
        return 6;
    }

    /// <summary>
    /// Writes a duration of <paramref name="value"/> units of <paramref name="unitNanos"/> nanoseconds as ISO 8601
    /// seconds, <c>PT1.5S</c> or <c>-PT90S</c> (the fraction without trailing zeros), zero as <c>P0D</c>, as dataframe
    /// engines write durations; returns the bytes written (<see cref="MaxDurationBytes"/> at most).
    /// </summary>
    public static int FormatDuration(long value, long unitNanos, Span<byte> destination)
    {
        if (value == 0)
        {
            "P0D"u8.CopyTo(destination);
            return 3;
        }
        long perSecond = 1_000_000_000 / unitNanos;
        ulong magnitude = value < 0 ? (ulong)-(value + 1) + 1 : (ulong)value;
        ulong seconds = magnitude / (ulong)perSecond;
        long nanos = (long)(magnitude % (ulong)perSecond) * unitNanos;
        int at = 0;
        if (value < 0) destination[at++] = (byte)'-';
        destination[at++] = (byte)'P';
        destination[at++] = (byte)'T';
        seconds.TryFormat(destination[at..], out int written, default, CultureInfo.InvariantCulture);
        at += written;
        if (nanos != 0)
        {
            destination[at++] = (byte)'.';
            int digits = 9;
            while (nanos % 10 == 0)
            {
                nanos /= 10;
                digits--;
            }
            at += FormatDigits(nanos, digits, destination[at..]);
        }
        destination[at++] = (byte)'S';
        return at;
    }

    private static void Two(int value, Span<byte> destination)
    {
        destination[0] = (byte)('0' + value / 10);
        destination[1] = (byte)('0' + value % 10);
    }

    private static ReadOnlySpan<byte> Pairs => "00010203040506070809101112131415161718192021222324252627282930313233343536373839404142434445464748495051525354555657585960616263646566676869707172737475767778798081828384858687888990919293949596979899"u8;

    /// <summary>
    /// Writes <paramref name="value"/> (not negative) as exactly <paramref name="count"/> digits, zeros before it (the
    /// lowest digits when it has more), two at a time; returns <paramref name="count"/>.
    /// </summary>
    public static int FormatDigits(long value, int count, Span<byte> destination) => FormatDigits((ulong)value, count, destination);

    private static int FormatDigits(ulong value, int count, Span<byte> destination)
    {
        int i = count;
        while (i >= 2)
        {
            ulong q = value / 100;
            int pair = (int)(value - q * 100) * 2;
            value = q;
            i -= 2;
            destination[i] = Pairs[pair];
            destination[i + 1] = Pairs[pair + 1];
        }
        if (i == 1) destination[0] = (byte)('0' + (int)(value % 10));
        return count;
    }

    private static int CountDigits(ulong value)
    {
        int n = 1;
        while (value >= 10)
        {
            value /= 10;
            n++;
        }
        return n;
    }
}
