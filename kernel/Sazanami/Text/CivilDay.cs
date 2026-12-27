using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// A day of the proleptic Gregorian calendar taken apart in 32-bit arithmetic (Neri and Schneider's algorithm), for the days that
/// <see cref="Holds"/> takes: those from 0000-03-01 on, for almost three million years. For loops over dates; only the parts that are asked for are
/// worked out. <see cref="IsoTemporal.CivilFromDays"/> takes any day.
/// </summary>
internal readonly struct CivilDay
{
    /// <summary>The days from 0000-03-01 to 1970-01-01: a year that starts in March has its leap day at its end.</summary>
    internal const uint ToEpoch = 719_468;

    private readonly uint _year, _day; // the year that starts in March, and the day of it from 0

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public CivilDay(int day)
    {
        (uint century, uint rest) = Math.DivRem(4 * unchecked((uint)day + ToEpoch) + 3, 146_097);
        ulong product = 2_939_745UL * (rest | 3);
        _year = 100 * century + (uint)(product >> 32);
        _day = (uint)product / 2_939_745 / 4;
    }

    /// <summary>Whether four times the count of a day from 0000-03-01 has 32 bits.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool Holds(int day) => unchecked((uint)day + ToEpoch) <= uint.MaxValue / 4 - 1;

    // January and February end the year from March.
    private bool IsNext => _day >= 306;

    public int Year => (int)_year + (IsNext ? 1 : 0);

    /// <summary>1 to 12.</summary>
    public int Month => (int)(MonthAndDay >> 16) - (IsNext ? 12 : 0);

    /// <summary>The day of the month, from 1.</summary>
    public int Day => (int)((MonthAndDay & 0xFFFF) / 2141) + 1;

    /// <summary>The day of the year, from 1.</summary>
    public int OrdinalDay => IsNext ? (int)_day - 305 : (int)_day + 60 + (IsLeap(_year) ? 1 : 0);

    private uint MonthAndDay => 2141 * _day + 197_913;

    /// <summary>Whether a year from 0 has a February 29.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsLeap(uint year) => (year & (year % 25 == 0 ? 15u : 3u)) == 0;

    /// <summary>The day (from 1970-01-01) of a year from 1 to 9999, a month and a day of it; false where there is no such day.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryOf(int year, int month, int day, out int days)
    {
        uint y = (uint)year, m = (uint)month;
        // 31 days in January, March, May, July, and from August on in the even months.
        uint most = m == 2 ? (IsLeap(y) ? 29u : 28u) : 30 | (m ^ m >> 3) & 1;
        bool isNext = m <= 2;
        if (isNext)
        {
            y--;
            m += 12;
        }
        uint century = y / 100;
        days = (int)(y * 1461 / 4 - century + century / 4 + (979 * m - 2919) / 32 + (uint)day - 1 - ToEpoch);
        return (uint)year - 1 < 9999 && (uint)month - 1 < 12 && (uint)day - 1 < most;
    }

    /// <summary>
    /// The day (from 1970-01-01) so many months later (earlier, below 0), the same day of its month or the month's last; false where this
    /// arithmetic does not reach: before the year 1, or from the year 2 000 000 on.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryAddMonths(int months, out int day)
    {
        long count = Year * 12L + Month - 1 + months;
        if ((ulong)(count - 12) >= 12 * 2_000_000UL - 12)
        {
            day = 0;
            return false;
        }
        (uint year, uint month) = Math.DivRem((uint)count, 12);
        month++;
        uint last = month == 2 ? (IsLeap(year) ? 29u : 28u) : 30 | (month ^ month >> 3);
        uint dayOfMonth = Math.Min((uint)Day, last);
        if (month <= 2) (year, month) = (year - 1, month + 12);
        uint century = year / 100;
        day = (int)(1461 * year / 4 - century + century / 4 + (979 * month - 2919) / 32 + dayOfMonth - 1 - ToEpoch);
        return true;
    }
}
