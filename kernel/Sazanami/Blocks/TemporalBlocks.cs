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

    /// <summary>0 to 23; of a date, 0.</summary>
    Hour,
    Minute,

    /// <summary>The whole seconds of the minute.</summary>
    Second,
}

/// <summary>Kernels over blocks of dates and times.</summary>
internal static unsafe class TemporalBlocks
{
    /// <summary>Whether <see cref="Years"/> takes values of <paramref name="type"/>: dates and times without a time zone, or in UTC.</summary>
    public static bool HasYears(IArrowType type) => type is Date32Type or TimestampType { Timezone: null or "" or "UTC" };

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
            long perSecond = ((TimestampType)type).Unit switch { TimeUnit.Second => 1, TimeUnit.Millisecond => 1_000, TimeUnit.Microsecond => 1_000_000, _ => 1_000_000_000 };
            for (int i = 0; i < length; i++)
            {
                long days = Math.DivRem(IsoTemporal.FloorSeconds(values[i], perSecond, out _), 86_400, out long rest) - (rest < 0 ? 1 : 0);
                years[i] = (int)days == days ? Year((int)days) : unchecked((int)IsoTemporal.CivilFromDays(days).Year);
            }
        }
        return ColumnBlock.Flat(StorageType.Int32, years, flat.Valid, length);
    }

    /// <summary>The year of a day counted from 1970-01-01.</summary>
    internal static int Year(int day)
    {
        // Neri and Schneider's algorithm, for the days whose count from 0000-03-01 times 4 has 32 bits.
        uint days = unchecked((uint)day + 719_468);
        if (days > uint.MaxValue / 4 - 1) return (int)IsoTemporal.CivilFromDays(day).Year;
        (uint century, uint rest) = Math.DivRem(4 * days + 3, 146_097);
        ulong product = 2_939_745UL * (rest | 3);
        bool isNext = (uint)product / 2_939_745 / 4 >= 306; // January and February end the year from March
        return (int)(100 * century + (uint)(product >> 32)) + (isNext ? 1 : 0);
    }

    private const long SecondsPerDay = 86_400;

    /// <summary>
    /// A part of each value of <paramref name="type"/> (one that <see cref="HasYears"/> takes), as integers of
    /// <paramref name="storage"/> (Int8, Int16 or Int32: every part fits the smallest but the day of the year).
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
            else for (int i = 0; i < length; i++) parts[i] = OfDay(days[i], part);
        }
        else
        {
            long* values = (long*)flat.Values;
            long perSecond = ArrowTypes.UnitsPerSecond(((TimestampType)type).Unit);
            for (int i = 0; i < length; i++)
            {
                long days = Days(values[i], perSecond, out int second);
                parts[i] = part switch
                {
                    DatePart.Hour => second / 3600,
                    DatePart.Minute => second % 3600 / 60,
                    DatePart.Second => second % 60,
                    _ => OfDay(days, part),
                };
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
    private static long Days(long value, long perSecond, out int second)
    {
        long days = Math.DivRem(IsoTemporal.FloorSeconds(value, perSecond, out _), SecondsPerDay, out long rest);
        if (rest < 0) (days, rest) = (days - 1, rest + SecondsPerDay);
        second = (int)rest;
        return days;
    }

    private static int OfDay(long day, DatePart part)
    {
        // 1970-01-01 was a Thursday.
        if (part == DatePart.Weekday) return (int)(((day + 3) % 7 + 7) % 7) + 1;
        var (year, month, dayOfMonth) = IsoTemporal.CivilFromDays(day);
        return part switch
        {
            DatePart.Month => month,
            DatePart.Day => dayOfMonth,
            _ => (int)(day - IsoTemporal.DaysFromCivil(year, 1, 1)) + 1,
        };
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
            var (year, month, day) = IsoTemporal.CivilFromDays(days[i]);
            long count = year * 12 + (month - 1) + by[i];
            long toYear = Math.DivRem(count, 12, out long toMonth);
            if (toMonth < 0) (toYear, toMonth) = (toYear - 1, toMonth + 12);
            int last = (int)toMonth switch
            {
                1 => toYear % 4 == 0 && (toYear % 100 != 0 || toYear % 400 == 0) ? 29 : 28,
                3 or 5 or 8 or 10 => 30,
                _ => 31,
            };
            long to = IsoTemporal.DaysFromCivil(toYear, (int)toMonth + 1, Math.Min(day, last));
            moved[i] = (int)to;
            if (moved[i] != to) Fail(ref beyond, moved, null, i, length, scratch);
        }
        ColumnBlock result = ColumnBlock.Flat(StorageType.Int32, moved, BlockKernels.ValidInBoth(a, b, scratch), length);
        return beyond == null ? result : DecimalBlocks.Without(result, beyond, scratch);
    }
}
