using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

/// <summary>A part of a date or a time (proleptic Gregorian), counted as ISO 8601 does.</summary>
internal enum DatePart : byte
{
    /// <summary>1 to 12.</summary>
    Month,

    /// <summary>The day of the month, from 1.</summary>
    Day,

    /// <summary>The day of the year, from 1.</summary>
    OrdinalDay,

    /// <summary>1 for a Monday to 7 for a Sunday.</summary>
    Weekday,

    /// <summary>0 to 23; of a date, 0. This and the two behind it a time of day has too.</summary>
    Hour,
    Minute,

    /// <summary>The whole seconds of the minute.</summary>
    Second,

    /// <summary>What is behind the second, in whole milliseconds: 0 to 999. This and the two behind it are counted since the second.</summary>
    Millisecond,

    /// <summary>0 to 999999.</summary>
    Microsecond,

    /// <summary>0 to 999999999.</summary>
    Nanosecond,
}

/// <summary>Kernels over blocks of dates and times.</summary>
internal static unsafe class TemporalBlocks
{
    /// <summary>Whether <see cref="Years"/> takes values of <paramref name="type"/>: dates and times without a time zone, or in UTC.</summary>
    public static bool HasYears(IArrowType type) => type is Date32Type or TimestampType { Timezone: null or "" or "UTC" };

    /// <summary>Whether <see cref="Parts"/> takes the <paramref name="part"/> of values of <paramref name="type"/>: what <see cref="HasYears"/> takes has all of them, a time of day those of its clock.</summary>
    public static bool HasPart(IArrowType type, DatePart part) => HasYears(type) || type is TimeType && part >= DatePart.Hour;

    /// <summary>The year (proleptic Gregorian, 0 before 1) of each value of <paramref name="type"/>, as <see cref="int"/>.</summary>
    public static ColumnBlock Years(in ColumnBlock block, IArrowType type, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(block, StorageTypes.Of(type), scratch);
        int length = flat.Length;
        int* years = scratch.RentPointer<int>(length);
        if (type is Date32Type)
        {
            int* days = (int*)flat.Values;
            for (int i = 0; i < length; i++) years[i] = Year(days[i]);
        }
        else
        {
            long* values = (long*)flat.Values;
            TimeUnit unit = ((TimestampType)type).Unit;
            for (int i = 0; i < length; i++)
            {
                long days = IsoTemporal.DaysOf(values[i], unit);
                years[i] = (int)days == days ? Year((int)days) : unchecked((int)IsoTemporal.CivilFromDays(days).Year);
            }
        }
        return ColumnBlock.Flat(StorageType.Int32, years, flat.Valid, length);
    }

    /// <summary>The dates of a year, a month and a day each (Int32): null where there is no such day in the years 1 to 9999, .NET's.</summary>
    public static ColumnBlock OfParts(in ColumnBlock years, in ColumnBlock months, in ColumnBlock days, BlockScratch scratch)
    {
        int length = years.Length;
        if (months.Length != length || days.Length != length) throw new ArgumentException($"Blocks of {length}, {months.Length} and {days.Length} rows.");
        ColumnBlock y = BlockKernels.Flatten(years, StorageType.Int32, scratch), m = BlockKernels.Flatten(months, StorageType.Int32, scratch), d = BlockKernels.Flatten(days, StorageType.Int32, scratch);
        int* year = (int*)y.Values, month = (int*)m.Values, day = (int*)d.Values, dates = scratch.RentPointer<int>(length); // every row is written
        ulong* valid = scratch.RentPointer<ulong>(Masks.Words(length));
        new Span<ulong>(valid, Masks.Words(length)).Clear(); // set by OR
        for (int i = 0; i < length; i++)
        {
            bool exists = CivilDay.TryOf(year[i], month[i], day[i], out int date);
            dates[i] = exists ? date : 0;
            valid[i >> 6] |= (exists ? 1UL : 0) << (i & 63);
        }
        y.Valid = BlockKernels.ValidInBoth(y, m, scratch);
        y.Valid = BlockKernels.ValidInBoth(y, d, scratch);
        ColumnBlock made = ColumnBlock.Flat(StorageType.Int32, dates, valid, length);
        made.Valid = BlockKernels.ValidInBoth(made, y, scratch);
        return made;
    }

    /// <summary>The year of a day counted from 1970-01-01.</summary>
    internal static int Year(int day) => CivilDay.Holds(day) ? new CivilDay(day).Year : (int)IsoTemporal.CivilFromDays(day).Year;

    private const long SecondsPerDay = 86_400;

    /// <summary>
    /// A part of each value of <paramref name="type"/> (one that has it: <see cref="HasPart"/>), as integers of
    /// <paramref name="storage"/> (Int8, Int16 or Int32: every part fits the smallest but the day of the year and the parts of a second).
    /// </summary>
    public static ColumnBlock Parts(in ColumnBlock block, IArrowType type, DatePart part, StorageType storage, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(block, StorageTypes.Of(type), scratch);
        int length = flat.Length;
        int* parts = scratch.RentPointer<int>(length); // every row is written
        if (type is Date32Type)
        {
            int* days = (int*)flat.Values;
            if (part >= DatePart.Hour) new Span<int>(parts, length).Clear(); // a date is its midnight
            else if (part == DatePart.Month) EachDay<MonthPart>(days, parts, length);
            else if (part == DatePart.Day) EachDay<DayPart>(days, parts, length);
            else if (part == DatePart.OrdinalDay) EachDay<OrdinalDayPart>(days, parts, length);
            else EachDay<WeekdayPart>(days, parts, length);
        }
        else if (type is TimeType { Unit: var counted })
        {
            long perSecond = ArrowTypes.UnitsPerSecond(counted);
            bool isShort = type is Time32Type;
            if (part >= DatePart.Millisecond)
                for (int i = 0; i < length; i++) parts[i] = OfSecond((isShort ? ((int*)flat.Values)[i] : ((long*)flat.Values)[i]) % perSecond, perSecond, part);
            else for (int i = 0; i < length; i++) parts[i] = OfClock((int)((isShort ? ((int*)flat.Values)[i] : ((long*)flat.Values)[i]) / perSecond), part);
        }
        else
        {
            long* values = (long*)flat.Values;
            TimeUnit unit = ((TimestampType)type).Unit;
            long perSecond = ArrowTypes.UnitsPerSecond(unit);
            if (part == DatePart.Month) EachTime<MonthPart>(values, unit, parts, length);
            else if (part == DatePart.Day) EachTime<DayPart>(values, unit, parts, length);
            else if (part == DatePart.OrdinalDay) EachTime<OrdinalDayPart>(values, unit, parts, length);
            else if (part == DatePart.Weekday) EachTime<WeekdayPart>(values, unit, parts, length);
            else if (part >= DatePart.Millisecond)
                for (int i = 0; i < length; i++)
                {
                    _ = IsoTemporal.FloorSeconds(values[i], perSecond, out long rest);
                    parts[i] = OfSecond(rest, perSecond, part);
                }
            else for (int i = 0; i < length; i++)
            {
                _ = Days(values[i], perSecond, out int second);
                parts[i] = OfClock(second, part);
            }
        }
        switch (storage)
        {
            case StorageType.Int32:
                return ColumnBlock.Flat(storage, parts, flat.Valid, length);
            case StorageType.Int16:
                short* shorts = scratch.RentPointer<short>(length);
                for (int i = 0; i < length; i++) shorts[i] = (short)parts[i];
                return ColumnBlock.Flat(storage, shorts, flat.Valid, length);
            case StorageType.Int8:
                sbyte* bytes = scratch.RentPointer<sbyte>(length);
                for (int i = 0; i < length; i++) bytes[i] = (sbyte)parts[i];
                return ColumnBlock.Flat(storage, bytes, flat.Valid, length);
            default:
                throw new ArgumentException($"The parts of a date are not stored as {storage}.");
        }
    }

    /// <summary>The day (counted from 1970-01-01) a time is in, and the second of that day.</summary>
    private static long Days(long value, long perSecond, out int second) => IsoTemporal.FloorDays(IsoTemporal.FloorSeconds(value, perSecond, out _), out second);

    // The hour, the minute or the second of a second of the day.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int OfClock(int second, DatePart part) => part switch
    {
        DatePart.Hour => second / 3600,
        DatePart.Minute => second % 3600 / 60,
        _ => second % 60,
    };

    // What lies behind a second, counted in the unit of which it has so many.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int OfSecond(long rest, long perSecond, DatePart part) => (int)(rest * (1_000_000_000 / perSecond) / part switch
    {
        DatePart.Millisecond => 1_000_000,
        DatePart.Microsecond => 1000,
        _ => 1,
    });

    /// <summary>The counts that a <see cref="DateTime"/> (of a timestamp type) or a <see cref="TimeSpan"/> (of a duration type) has in the unit of <paramref name="type"/>; of nanoseconds those 64 bits hold.</summary>
    public static (long Least, long Most) DotNetRange(IArrowType type)
    {
        bool isTime = type is TimestampType;
        long perSecond = ArrowTypes.UnitsPerSecond(isTime ? ((TimestampType)type).Unit : ((DurationType)type).Unit);
        if (perSecond > TimeSpan.TicksPerSecond) return (long.MinValue, long.MaxValue);
        long each = TimeSpan.TicksPerSecond / perSecond;
        return isTime ? (-EpochUnits.UnixEpochTicks / each, (DateTime.MaxValue.Ticks - EpochUnits.UnixEpochTicks) / each) : (TimeSpan.MinValue.Ticks / each, TimeSpan.MaxValue.Ticks / each);
    }

    /// <summary>
    /// The sums of two blocks of counts in one unit (Int64), or what is left of the first (<paramref name="isLess"/>): a time and a length of time, or two such lengths.
    /// Null where that is not among <paramref name="least"/> to <paramref name="most"/>, and so where 64 bits do not hold it.
    /// </summary>
    public static ColumnBlock Moved(in ColumnBlock times, in ColumnBlock lengths, bool isLess, long least, long most, BlockScratch scratch)
    {
        if (times.Length != lengths.Length) throw new ArgumentException($"Blocks of {times.Length} and {lengths.Length} rows.");
        ColumnBlock a = BlockKernels.Flatten(times, StorageType.Int64, scratch), b = BlockKernels.Flatten(lengths, StorageType.Int64, scratch);
        int length = a.Length;
        long* moved = scratch.RentPointer<long>(length); // every row is written
        long* from = (long*)a.Values, by = (long*)b.Values;
        ulong* valid = BlockKernels.ValidInBoth(a, b, scratch);
        Vector<long> beyond = Vector<long>.Zero, low = new(least), high = new(most);
        int i = 0;
        for (; i <= length - Vector<long>.Count; i += Vector<long>.Count)
        {
            Vector<long> x = Vector.Load(from + i), y = Vector.Load(by + i), sum = isLess ? x - y : x + y;
            // (Below zero where the sign is not the one the result has.)
            Vector<long> wrapped = isLess ? (x ^ y) & (x ^ sum) : (x ^ sum) & (y ^ sum);
            beyond |= Vector.LessThan(wrapped, Vector<long>.Zero) | Vector.LessThan(sum, low) | Vector.GreaterThan(sum, high);
            sum.Store(moved + i);
        }
        bool fits = beyond == Vector<long>.Zero;
        for (; i < length; i++) fits &= TryMove(from[i], by[i], out moved[i]);
        ColumnBlock result = ColumnBlock.Flat(StorageType.Int64, moved, valid, length);
        if (fits) return result;
        // Some row's is none, or what lies under a null.
        ulong* failed = null;
        for (i = 0; i < length; i++)
            if (!TryMove(from[i], by[i], out _)) Fail(ref failed, moved, valid, i, length, scratch);
        return failed == null ? result : DecimalBlocks.Without(result, failed, scratch);

        bool TryMove(long time, long length, out long sum)
        {
            sum = unchecked(isLess ? time - length : time + length);
            return (isLess ? (time ^ length) & (time ^ sum) : (time ^ sum) & (length ^ sum)) >= 0 && sum >= least && sum <= most;
        }
    }

    /// <summary>The times of day of times of <paramref name="type"/> (one that <see cref="HasYears"/> takes), in nanoseconds since midnight.</summary>
    public static ColumnBlock TimesOfDay(in ColumnBlock block, TimestampType type, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(block, StorageType.Int64, scratch);
        int length = flat.Length;
        long* times = scratch.RentPointer<long>(length); // every row is written
        long* values = (long*)flat.Values;
        long perSecond = ArrowTypes.UnitsPerSecond(type.Unit), perDay = perSecond * SecondsPerDay, nanos = 1_000_000_000 / perSecond;
        for (int i = 0; i < length; i++)
        {
            long ofDay = values[i] % perDay;
            times[i] = (ofDay < 0 ? ofDay + perDay : ofDay) * nanos;
        }
        return ColumnBlock.Flat(StorageType.Int64, times, flat.Valid, length);
    }

    /// <summary>
    /// Instants (microseconds since 1970-01-01T00:00Z) as what the clocks of <paramref name="zone"/> show (<paramref name="toWall"/>), or such times as their
    /// instants (<see cref="TimeZoneOffsets.UtcOf"/>).
    /// </summary>
    public static ColumnBlock InZone(in ColumnBlock block, TimeZoneOffsets zone, bool toWall, BlockScratch scratch)
    {
        const long PerSecond = 1_000_000, TwoDays = 2 * SecondsPerDay;
        ColumnBlock flat = BlockKernels.Flatten(block, StorageType.Int64, scratch);
        int length = flat.Length;
        long* times = scratch.RentPointer<long>(length); // every row is written
        long* values = (long*)flat.Values;
        // The offset looked up last, and the instants it holds for: most rows lie among those of the row before.
        long from = 0, until = 0, offset = 0;
        for (int i = 0; i < length; i++)
        {
            if (!IsValid(flat, i))
            {
                times[i] = 0;
                continue;
            }
            long seconds = IsoTemporal.FloorSeconds(values[i], PerSecond, out _);
            if (toWall)
            {
                if (seconds < from || seconds >= until) offset = zone.OffsetAt(seconds, out from, out until);
                times[i] = values[i] + offset * PerSecond;
                continue;
            }
            // (Farther than two days from where the offset changes no other one is near.)
            long utc = seconds - offset;
            if (utc < from || utc >= until || utc - from < TwoDays && from != long.MinValue || until - utc < TwoDays && until != long.MaxValue)
            {
                utc = zone.UtcOf(seconds);
                zone.OffsetAt(utc, out from, out until);
                offset = zone.OffsetAt(utc);
            }
            times[i] = values[i] + (utc - seconds) * PerSecond;
        }
        return ColumnBlock.Flat(StorageType.Int64, times, flat.Valid, length);
    }

    private static bool IsValid(in ColumnBlock block, int row) => block.Valid == null || (block.Valid[row >> 6] >> (row & 63) & 1) != 0;

    // Of a day that CivilDay does not hold.
    private static int OfDay(long day, DatePart part)
    {
        if (part == DatePart.Weekday) return Weekday(day);
        var (year, month, dayOfMonth) = IsoTemporal.CivilFromDays(day);
        return part switch
        {
            DatePart.Month => month,
            DatePart.Day => dayOfMonth,
            _ => (int)(day - IsoTemporal.DaysFromCivil(year, 1, 1)) + 1,
        };
    }

    // 1970-01-01 was a Thursday.
    private static int Weekday(long day) => (int)(((day + 3) % 7 + 7) % 7) + 1;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void EachDay<TPart>(int* days, int* parts, int length) where TPart : struct, IDayPart
    {
        for (int i = 0; i < length; i++)
        {
            int day = days[i];
            parts[i] = CivilDay.Holds(day) ? TPart.Of(day) : OfDay(day, TPart.Part);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void EachTime<TPart>(long* values, TimeUnit unit, int* parts, int length) where TPart : struct, IDayPart
    {
        for (int i = 0; i < length; i++)
        {
            long day = IsoTemporal.DaysOf(values[i], unit);
            parts[i] = (int)day == day && CivilDay.Holds((int)day) ? TPart.Of((int)day) : OfDay(day, TPart.Part);
        }
    }

    /// <summary>A part of a day, told by a type: a loop of its own for each.</summary>
    private interface IDayPart
    {
        static abstract DatePart Part { get; }

        /// <summary>Of a day that <see cref="CivilDay"/> holds.</summary>
        static abstract int Of(int day);
    }

    private readonly struct MonthPart : IDayPart
    {
        public static DatePart Part => DatePart.Month;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Of(int day) => new CivilDay(day).Month;
    }

    private readonly struct DayPart : IDayPart
    {
        public static DatePart Part => DatePart.Day;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Of(int day) => new CivilDay(day).Day;
    }

    private readonly struct OrdinalDayPart : IDayPart
    {
        public static DatePart Part => DatePart.OrdinalDay;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Of(int day) => new CivilDay(day).OrdinalDay;
    }

    private readonly struct WeekdayPart : IDayPart
    {
        public static DatePart Part => DatePart.Weekday;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Of(int day) => (int)(unchecked((uint)day + CivilDay.ToEpoch + 2) % 7) + 1; // 0000-03-01 was a Wednesday
    }

    /// <summary>
    /// The dates (days from 1970-01-01) of times of <paramref name="type"/>, one that <see cref="HasYears"/> takes;
    /// <paramref name="failed"/>: the rows whose day 32 bits do not count (null: none; times in seconds or milliseconds reach them), which hold 0.
    /// </summary>
    public static ColumnBlock Dates(in ColumnBlock block, TimestampType type, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        ColumnBlock flat = BlockKernels.Flatten(block, StorageType.Int64, scratch);
        int length = flat.Length;
        int* dates = scratch.RentPointer<int>(length); // every row is written
        long* values = (long*)flat.Values;
        long perSecond = ArrowTypes.UnitsPerSecond(type.Unit);
        for (int i = 0; i < length; i++)
        {
            long day = Days(values[i], perSecond, out _);
            dates[i] = (int)day;
            if (dates[i] != day) Fail(ref failed, dates, flat.Valid, i, length, scratch);
        }
        return ColumnBlock.Flat(StorageType.Int32, dates, flat.Valid, length);
    }

    /// <summary>The midnights of dates as times in <paramref name="unit"/>; <paramref name="failed"/>: the rows whose time 64 bits do not hold (null: none), which hold 0.</summary>
    public static ColumnBlock Midnights(in ColumnBlock block, TimeUnit unit, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        ColumnBlock flat = BlockKernels.Flatten(block, StorageType.Int32, scratch);
        int length = flat.Length;
        long* times = scratch.RentPointer<long>(length); // every row is written
        int* days = (int*)flat.Values;
        long perDay = ArrowTypes.UnitsPerSecond(unit) * SecondsPerDay, most = long.MaxValue / perDay;
        for (int i = 0; i < length; i++)
        {
            long day = days[i];
            if (Math.Abs(day) <= most) times[i] = day * perDay;
            else Fail(ref failed, times, flat.Valid, i, length, scratch);
        }
        return ColumnBlock.Flat(StorageType.Int64, times, flat.Valid, length);
    }

    // A row without a value of its type: 0 there, and its bit among the failed rows when it is no null.
    private static void Fail<T>(ref ulong* failed, T* values, ulong* valid, int row, int length, BlockScratch scratch) where T : unmanaged
    {
        values[row] = default;
        if (valid != null && (valid[row >> 6] >> (row & 63) & 1) == 0) return;
        if (failed == null)
        {
            failed = scratch.RentPointer<ulong>(Masks.Words(length));
            new Span<ulong>(failed, Masks.Words(length)).Clear();
        }
        failed[row >> 6] |= 1UL << (row & 63);
    }

    /// <summary>
    /// Times counted in <paramref name="from"/> as counted in <paramref name="to"/>: in a coarser unit the count at or
    /// before the time (towards the past, also before 1970); <paramref name="failed"/>: the rows whose count in a finer
    /// unit 64 bits do not hold (null: none), which hold 0.
    /// </summary>
    public static ColumnBlock InUnit(in ColumnBlock block, TimeUnit from, TimeUnit to, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        ColumnBlock flat = BlockKernels.Flatten(block, StorageType.Int64, scratch);
        int length = flat.Length;
        long* times = scratch.RentPointer<long>(length); // every row is written
        long* values = (long*)flat.Values;
        long before = ArrowTypes.UnitsPerSecond(from), after = ArrowTypes.UnitsPerSecond(to);
        if (after <= before)
        {
            long by = before / after;
            for (int i = 0; i < length; i++)
            {
                long whole = Math.DivRem(values[i], by, out long rest);
                times[i] = rest < 0 ? whole - 1 : whole;
            }
            return ColumnBlock.Flat(StorageType.Int64, times, flat.Valid, length);
        }
        long each = after / before, most = long.MaxValue / each;
        for (int i = 0; i < length; i++)
        {
            long value = values[i];
            if (value <= most && value >= -most) times[i] = value * each;
            else Fail(ref failed, times, flat.Valid, i, length, scratch);
        }
        return ColumnBlock.Flat(StorageType.Int64, times, flat.Valid, length);
    }

    /// <summary>
    /// Dates so many months later (earlier, below 0): the same day of the month, or the month's last where it has no
    /// such day (January 31 and a month: the last of February). Null where the date so far off is one 32 bits do not count.
    /// </summary>
    public static ColumnBlock OffsetMonths(in ColumnBlock dates, in ColumnBlock months, BlockScratch scratch)
    {
        if (dates.Length != months.Length) throw new ArgumentException($"Blocks of {dates.Length} and {months.Length} rows.");
        ColumnBlock a = BlockKernels.Flatten(dates, StorageType.Int32, scratch), b = BlockKernels.Flatten(months, StorageType.Int32, scratch);
        int length = a.Length;
        int* moved = scratch.RentPointer<int>(length); // every row is written
        int* days = (int*)a.Values, by = (int*)b.Values;
        ulong* beyond = null;
        for (int i = 0; i < length; i++)
        {
            if (CivilDay.Holds(days[i]) && new CivilDay(days[i]).TryAddMonths(by[i], out moved[i])) continue;
            var (year, month, day) = IsoTemporal.CivilFromDays(days[i]);
            long count = year * 12 + (month - 1) + by[i];
            long toYear = Math.DivRem(count, 12, out long toMonth);
            if (toMonth < 0) (toYear, toMonth) = (toYear - 1, toMonth + 12);
            long to = IsoTemporal.DaysFromCivil(toYear, (int)toMonth + 1, Math.Min(day, TemporalPatterns.DaysInMonth(toYear, (int)toMonth + 1)));
            moved[i] = (int)to;
            if (moved[i] != to) Fail(ref beyond, moved, null, i, length, scratch);
        }
        ColumnBlock result = ColumnBlock.Flat(StorageType.Int32, moved, BlockKernels.ValidInBoth(a, b, scratch), length);
        return beyond == null ? result : DecimalBlocks.Without(result, beyond, scratch);
    }
}
