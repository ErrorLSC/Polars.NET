using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Instants (<see cref="DateTime"/>, <see cref="DateTimeOffset"/>) as counts of a unit since the Unix epoch, and back.
/// An instant between two units belongs to the earlier one (floor), as .NET's own fields and text read it:
/// 1969-12-31T23:59:59.9999999 is microsecond 999_999 of 23:59:59, not 1970-01-01T00:00:00. Durations
/// (<see cref="TimeSpan"/>) are cut toward zero instead, as a TimeSpan's components are; they do not come here.
/// </summary>
internal static class EpochUnits
{
    /// <summary>The ticks of 1970-01-01T00:00:00.</summary>
    public const long UnixEpochTicks = 621_355_968_000_000_000;

    /// <summary><paramref name="value"/> / <paramref name="divisor"/> rounded down; the divisor is positive.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static long FloorDivide(long value, long divisor)
    {
        long quotient = Math.DivRem(value, divisor, out long rest);
        return quotient + (rest >> 63); // one less where the rest is negative
    }

    /// <summary>The microseconds since the epoch of ticks since 0001-01-01.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static long MicrosOfTicks(long ticks) => FloorDivide(ticks - UnixEpochTicks, TimeSpan.TicksPerMicrosecond);

    /// <summary>
    /// <paramref name="ticks"/> (since 0001-01-01) moved down to a whole unit of <paramref name="ticksPerUnit"/> since the
    /// epoch: what a writer that cuts toward zero (Apache.Arrow's <c>TimestampArray.Builder.Append(DateTimeOffset)</c>)
    /// is handed so that it stores the floor.
    /// </summary>
    public static long FloorTicks(long ticks, long ticksPerUnit)
        => UnixEpochTicks + FloorDivide(ticks - UnixEpochTicks, ticksPerUnit) * ticksPerUnit;

    /// <summary>The ticks in one <paramref name="unit"/>.</summary>
    public static long TicksPerUnit(Apache.Arrow.Types.TimeUnit unit) => unit switch
    {
        Apache.Arrow.Types.TimeUnit.Second => TimeSpan.TicksPerSecond,
        Apache.Arrow.Types.TimeUnit.Millisecond => TimeSpan.TicksPerMillisecond,
        Apache.Arrow.Types.TimeUnit.Microsecond => TimeSpan.TicksPerMicrosecond,
        _ => 1,
    };

    /// <summary>The ticks since the epoch of nanoseconds since the epoch.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static long TicksOfNanos(long nanos) => FloorDivide(nanos, TimeSpan.NanosecondsPerTick);

    /// <summary>The ticks since the epoch of nanoseconds since the epoch.</summary>
    public static Int128 TicksOfNanos(Int128 nanos)
    {
        (Int128 quotient, Int128 rest) = Int128.DivRem(nanos, TimeSpan.NanosecondsPerTick);
        return rest < 0 ? quotient - 1 : quotient;
    }
}
