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

/// <summary>Wall clock ticks since the Unix epoch, in microseconds (floored, see <see cref="EpochUnits"/>).</summary>
internal readonly struct DateTimeToMicros : IArrowValueConverter<DateTime, long>
{
    public static long Convert(DateTime value) => EpochUnits.MicrosOfTicks(value.Ticks);
}

internal readonly struct DateTimeOffsetToMicros : IArrowValueConverter<DateTimeOffset, long>
{
    public static long Convert(DateTimeOffset value) => EpochUnits.MicrosOfTicks(value.UtcTicks);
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
    private static readonly UInt128 Limit = DecimalScaling.Limit(38);

    public static Int128 Convert(decimal value) =>
        DecimalScaling.TryScale(value, Scale, Limit, out Int128 scaled) ? scaled : throw Unfit(value);

    private static OverflowException Unfit(decimal value) =>
        new($"The decimal {value} does not fit decimal(38, 18) exactly: at most 20 integer and 18 fractional digits (round it, e.g. Math.Round(value, 18)).");
}

/// <summary>.NET decimals as the unscaled integers of a decimal(p, s) column.</summary>
internal static class DecimalScaling
{
    /// <summary>10^<paramref name="precision"/>, which the unscaled values of that precision stay below.</summary>
    public static UInt128 Limit(int precision) => (UInt128)Kernels.PowersOfTen.Int128s[precision];

    /// <summary><paramref name="value"/> times 10^<paramref name="scale"/>; false when that is not a whole number below <paramref name="limit"/>.</summary>
    public static bool TryScale(decimal value, int scale, UInt128 limit, out Int128 scaled)
    {
        scaled = default;
        Span<int> bits = stackalloc int[4];
        decimal.GetBits(value, bits);
        UInt128 mantissa = ((UInt128)(uint)bits[2] << 64) | ((ulong)(uint)bits[1] << 32) | (uint)bits[0];
        int own = (bits[3] >> 16) & 0xFF;
        if (own <= scale)
        {
            UInt128 factor = (UInt128)Kernels.PowersOfTen.Int128s[scale - own];
            if (mantissa > (limit - 1) / factor) return false;
            mantissa *= factor;
        }
        else
        {
            (mantissa, UInt128 rest) = UInt128.DivRem(mantissa, (UInt128)Kernels.PowersOfTen.Int128s[own - scale]);
            if (rest != 0 || mantissa >= limit) return false;
        }
        scaled = bits[3] < 0 ? -(Int128)mantissa : (Int128)mantissa;
        return true;
    }

    /// <summary>The same, refused where the whole part does not fit.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static decimal Unscale(Int128 unscaled, int scale)
    {
        bool isNegative = unscaled < 0;
        UInt128 magnitude = isNegative ? unchecked((UInt128)(-unscaled)) : unchecked((UInt128)unscaled);
        if (magnitude <= ulong.MaxValue && (uint)scale <= 28)
        {
            ulong low = (ulong)magnitude;
            return new decimal((int)low, (int)(low >> 32), 0, isNegative, (byte)scale);
        }
        // Beyond 96 bits at the column's scale (a decimal(38, 18) of twenty integer digits), the fraction keeps the
        // digits that fit, rounded as .NET rounds a decimal result.
        return TryUnscale(unscaled, scale, out decimal fitted) ? fitted : throw TooLarge();
    }

    /// <summary>
    /// Whether a decimal column is one of .NET's decimals as rows in memory have it: 18 places because a <see cref="decimal"/> does not say how many it has. Any other type says the
    /// places that were declared, or worked out.
    /// </summary>
    public static bool IsOfNet(int precision, int scale) => precision == 38 && scale == 18;

    /// <summary>
    /// A value of a column of .NET's decimals (<see cref="IsOfNet"/>) without the zeros at its end: 77.28, not 77.280000000000000000. How many the decimal had when it was written is not known.
    /// </summary>
    /// <remarks>
    /// A number is a multiple of 10^k where its product with the inverse of 5^k (modulo 2^128, or 2^64), turned right by k bits, is no more than the largest multiple's; the
    /// product then is the quotient (Lemire, Kaser, Kurz: Faster remainder by direct computation). No division is made.
    /// </remarks>
    public static decimal UnscaleOfNet(Int128 unscaled)
    {
        const int Places = 18;
        // (An odd number ends in no zero.)
        if (((ulong)unscaled & 1) != 0) return Unscale(unscaled, Places);
        if (unscaled == 0) return 0;
        bool isNegative = unscaled < 0;
        UInt128 all = isNegative ? unchecked((UInt128)(-unscaled)) : (UInt128)unscaled;
        int scale = Places;
        // Eight at first, which nearly every value written by hand has, and which leave 64 bits of all below 184 thousand million.
        if (all > ulong.MaxValue && Take(ref all, new(0xf36b7213ee9f5a78, 0xc767074b22e90e21), 8)) scale -= 8;
        if (all > ulong.MaxValue)
        {
            if (scale >= 8 && Take(ref all, new(0xf36b7213ee9f5a78, 0xc767074b22e90e21), 8)) scale -= 8;
            if (scale >= 4 && Take(ref all, new(0x495182a9930be0de, 0xd288ce703afb7e91), 4)) scale -= 4;
            if (scale >= 2 && Take(ref all, new(0x28f5c28f5c28f5c2, 0x8f5c28f5c28f5c29), 2)) scale -= 2;
            if (scale >= 1 && Take(ref all, new(0xcccccccccccccccc, 0xcccccccccccccccd), 1)) scale -= 1;
            return Unscale(isNegative ? -(Int128)all : (Int128)all, scale);
        }
        ulong low = (ulong)all;
        if (scale >= 8 && TakeLow(ref low, 0xc767074b22e90e21, 8)) scale -= 8;
        if (scale >= 8 && TakeLow(ref low, 0xc767074b22e90e21, 8)) scale -= 8;
        if (scale >= 4 && TakeLow(ref low, 0xd288ce703afb7e91, 4)) scale -= 4;
        if (scale >= 2 && TakeLow(ref low, 0x8f5c28f5c28f5c29, 2)) scale -= 2;
        if (scale >= 1 && TakeLow(ref low, 0xcccccccccccccccd, 1)) scale -= 1;
        return new((int)low, (int)(low >> 32), 0, isNegative, (byte)scale);

        static bool Take(ref UInt128 value, UInt128 inverse, int zeros)
        {
            UInt128 quotient = UInt128.RotateRight(unchecked(value * inverse), zeros);
            if (quotient > zeros switch
            {
                8 => new(0x2af31dc461, 0x1873bf3f70834acd),
                4 => new(0x68db8bac710cb, 0x295e9e1b089a0275),
                2 => new(0x28f5c28f5c28f5c, 0x28f5c28f5c28f5c2),
                _ => new UInt128(0x1999999999999999, 0x9999999999999999),
            }) return false;
            value = quotient;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static bool TakeLow(ref ulong value, ulong inverse, int zeros)
        {
            ulong quotient = BitOperations.RotateRight(unchecked(value * inverse), zeros);
            if (quotient > zeros switch { 8 => ulong.MaxValue / 100_000_000, 4 => ulong.MaxValue / 10_000, 2 => ulong.MaxValue / 100, _ => ulong.MaxValue / 10 }) return false;
            value = quotient;
            return true;
        }
    }

    private static OverflowException TooLarge() => new("A decimal exceeds the 96-bit capacity of .NET's decimal.");

    private static readonly UInt128 DecimalMantissaLimit = ((UInt128)1 << 96) - 1;

    /// <summary>
    /// The .NET decimal of <paramref name="unscaled"/> × 10^-<paramref name="scale"/>: where its digits are more than a
    /// decimal's 96 bits hold, the fraction keeps as many as fit, rounded half to even as .NET's decimal arithmetic rounds
    /// a result (once, from all the dropped digits). False when the whole part does not fit, or the scale is beyond 28.
    /// </summary>
    public static bool TryUnscale(Int128 unscaled, int scale, out decimal value)
    {
        value = default;
        bool negative = unscaled < 0;
        UInt128 magnitude = negative ? unchecked((UInt128)(-unscaled)) : (UInt128)unscaled;
        for (int dropped = 0; dropped <= scale; dropped++)
        {
            UInt128 kept = magnitude;
            if (dropped > 0)
            {
                UInt128 unit = (UInt128)Kernels.PowersOfTen.Int128s[dropped];
                (kept, UInt128 rest) = UInt128.DivRem(magnitude, unit);
                UInt128 half = unit / 2;
                if (rest > half || rest == half && (kept & 1) == 1) kept++;
            }
            if (kept > DecimalMantissaLimit || scale - dropped > 28) continue;
            value = new decimal((int)(uint)kept, (int)(uint)(kept >> 32), (int)(uint)(kept >> 64), negative, (byte)(scale - dropped));
            return true;
        }
        return false;
    }
}
