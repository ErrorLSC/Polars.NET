using Apache.Arrow.Types;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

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
}
