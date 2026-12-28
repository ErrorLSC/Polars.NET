using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Expressions;

/// <summary>
/// Division of 64-bit numbers by one that is the same for all of them: a multiplication and a shift each, where the processor's division takes ten times as long
/// (a quotient towards zero, as <c>/</c> gives it; Granlund and Montgomery's method, the numbers found as Warren's <i>Hacker's Delight</i> has it).
/// </summary>
internal readonly struct ConstantDivisor
{
    private readonly long _divisor, _factor;
    private readonly long _more; // times the number, added to the upper half: what the factor's sign took off
    private readonly int _shift;

    /// <param name="divisor">The divisor: not 0, 1 or -1.</param>
    public ConstantDivisor(long divisor)
    {
        if (divisor is >= -1 and <= 1) throw new ArgumentOutOfRangeException(nameof(divisor));
        const ulong Half = 1UL << 63;
        ulong size = divisor < 0 ? 0UL - (ulong)divisor : (ulong)divisor, t = Half + ((ulong)divisor >> 63), most = t - 1 - t % size;
        ulong q1 = Half / most, r1 = Half - q1 * most, q2 = Half / size, r2 = Half - q2 * size, delta;
        int p = 63;
        do
        {
            p++;
            (q1, r1) = (2 * q1, 2 * r1);
            if (r1 >= most) (q1, r1) = (q1 + 1, r1 - most);
            (q2, r2) = (2 * q2, 2 * r2);
            if (r2 >= size) (q2, r2) = (q2 + 1, r2 - size);
            delta = size - r2;
        }
        while (q1 < delta || q1 == delta && r1 == 0);
        long factor = (long)(q2 + 1);
        (_divisor, _factor, _shift) = (divisor, divisor < 0 ? -factor : factor, p - 64);
        _more = divisor > 0 && _factor < 0 ? 1 : divisor < 0 && _factor > 0 ? -1 : 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long Divide(long value)
    {
        long quotient = Math.BigMul(value, _factor, out long _) + value * _more >> _shift;
        return quotient + (long)((ulong)quotient >> 63);
    }

    /// <summary>The whole number at or below the quotient, by a divisor above 0.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long Floor(long value)
    {
        long sign = value >> 63, size = value ^ sign; // (at or above 0: its quotient needs no correction)
        return (Math.BigMul(size, _factor, out long _) + size * _more >> _shift) ^ sign;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long Remainder(long value) => value - Divide(value) * _divisor;
}
