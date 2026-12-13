using System.Numerics;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Data.Building;

/// <summary>Converts a .NET value to the fixed-width value Arrow stores.</summary>
internal interface IArrowValueConverter<TIn, TOut>
{
    static abstract TOut Convert(TIn value);
}

internal readonly struct Same<T> : IArrowValueConverter<T, T>
{
    public static T Convert(T value) => value;
}

internal readonly struct UInt128Bits : IArrowValueConverter<UInt128, Int128>
{
    public static Int128 Convert(UInt128 value) => (Int128)value; // the same bits (unchecked)
}

/// <summary>A <see cref="BigInteger"/> as a signed 128-bit integer, refused when it does not fit.</summary>
internal readonly struct BigIntegerToInt128 : IArrowValueConverter<BigInteger, Int128>
{
    private static readonly BigInteger Min = Int128.MinValue, Max = Int128.MaxValue;

    public static Int128 Convert(BigInteger value) => value >= Min && value <= Max
        ? (Int128)value
        : throw new OverflowException($"The integer {value} does not fit a signed 128-bit integer, which BigInteger values are stored as (read it as text, e.g. CAST(... AS VARCHAR) in the query).");
}

internal readonly struct EnumToUnderlying<TEnum, TUnderlying> : IArrowValueConverter<TEnum, TUnderlying>
    where TEnum : struct, Enum where TUnderlying : unmanaged
{
    public static TUnderlying Convert(TEnum value) => Unsafe.As<TEnum, TUnderlying>(ref value);
}

/// <summary>Wall clock ticks since the Unix epoch, in microseconds (toward zero, as the engine converts them).</summary>
internal readonly struct DateTimeToMicros : IArrowValueConverter<DateTime, long>
{
    public static long Convert(DateTime value) => (value.Ticks - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMicrosecond;
}

internal readonly struct DateTimeOffsetToMicros : IArrowValueConverter<DateTimeOffset, long>
{
    public static long Convert(DateTimeOffset value) => (value.UtcTicks - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMicrosecond;
}

internal readonly struct TimeSpanToMicros : IArrowValueConverter<TimeSpan, long>
{
    public static long Convert(TimeSpan value) => value.Ticks / TimeSpan.TicksPerMicrosecond;
}

internal readonly struct TimeOnlyToNanos : IArrowValueConverter<TimeOnly, long>
{
    public static long Convert(TimeOnly value) => value.Ticks * 100;
}

internal readonly struct DateOnlyToDays : IArrowValueConverter<DateOnly, int>
{

    public static int Convert(DateOnly value) => value.DayNumber - IsoTemporal.UnixEpochDayNumber;
}

/// <summary>A decimal as decimal(38, 18): its value times 10^18, refused when that is not a whole number below 10^38.</summary>
internal readonly struct DecimalToScaled : IArrowValueConverter<decimal, Int128>
{
    private const int Scale = 18;
    private static readonly UInt128 Limit = UInt128.Parse("100000000000000000000000000000000000000"); // 10^38

    public static Int128 Convert(decimal value)
    {
        Span<int> bits = stackalloc int[4];
        decimal.GetBits(value, bits);
        UInt128 mantissa = ((UInt128)(uint)bits[2] << 64) | ((ulong)(uint)bits[1] << 32) | (uint)bits[0];
        int scale = (bits[3] >> 16) & 0xFF;
        if (scale <= Scale)
        {
            UInt128 factor = (UInt128)Kernels.PowersOfTen.Int128s[Scale - scale];
            if (mantissa > (Limit - 1) / factor) throw Unfit(value);
            mantissa *= factor;
        }
        else
        {
            UInt128 divisor = (UInt128)Kernels.PowersOfTen.Int128s[scale - Scale];
            if (mantissa % divisor != 0) throw Unfit(value);
            mantissa /= divisor;
        }
        Int128 scaled = (Int128)mantissa;
        return bits[3] < 0 ? -scaled : scaled;
    }


    private static OverflowException Unfit(decimal value) =>
        new($"The decimal {value} does not fit decimal(38, 18) exactly: at most 20 integer and 18 fractional digits (round it, e.g. Math.Round(value, 18)).");
}
