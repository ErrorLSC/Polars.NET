using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// Floating values rounded to decimal places as .NET 11's <c>Math.Round</c> and <c>MathF.Round</c> do: the exact value is rounded
/// (2.675, a double below that, to 2.67), and the result is the nearest floating value.
/// </summary>
/// <remarks>
/// The value times 10^places is taken as a product and its error (Dekker), exact together. Below 2^52 the product's fraction is a
/// multiple of its last bit, of which the error is half at most: the error decides only where the fraction is a half (or, of a value
/// cut, 0). What is left is a whole number that a double holds, as it does the power of ten: their quotient is rounded once. For a
/// float it is rounded again, which changes nothing: no quotient of such numbers is that near to the middle of two floats.
/// Larger values are .NET's own to round.
/// </remarks>
internal static class RoundToPlaces
{
    /// <summary>The most places of a double: 10^15 is a whole number of doubles, and as many as .NET takes.</summary>
    public const int MostOfDouble = 15;

    /// <summary>The most places of a float.</summary>
    public const int MostOfSingle = 6;

    /// <summary>2^27 + 1: a double's difference from its product with it is its upper half.</summary>
    private const double Splitter = 134_217_729;

    /// <summary>10^places, its two halves, and the values whose product with it is below 2^52.</summary>
    private readonly struct Unit
    {
        public readonly Vector256<double> Whole, High, Low;
        public readonly double Below;

        public Unit(int places)
        {
            double unit = (double)PowersOfTen.Int128s[places], spread = unit * Splitter, high = spread - (spread - unit);
            (Whole, High, Low, Below) = (Vector256.Create(unit), Vector256.Create(high), Vector256.Create(unit - high), (1L << 52) / unit);
        }
    }

    /// <summary>Rounds <paramref name="values"/> to <paramref name="places"/> (1 to <see cref="MostOfDouble"/>): to the nearest, halves to even or away from zero, or toward zero.</summary>
    public static void Round(ReadOnlySpan<double> values, int places, MidpointRounding mode, Span<double> target)
    {
        Check(places, MostOfDouble, mode, values.Length, target.Length);
        Unit unit = new(places);
        ref double from = ref MemoryMarshal.GetReference(values), to = ref MemoryMarshal.GetReference(target);
        Vector256<double> below = Vector256.Create(unit.Below);
        int i = 0;
        for (; i <= values.Length - 4; i += 4)
        {
            Vector256<double> four = Vector256.LoadUnsafe(ref from, (nuint)i);
            Four(four, unit, mode).StoreUnsafe(ref to, (nuint)i);
            if (!Vector256.LessThanAll(Vector256.Abs(four), below)) Large(values, i, i + 4, unit.Below, places, mode, target); // NaN too
        }
        for (; i < values.Length; i++) target[i] = Math.Round(values[i], places, mode);
    }

    /// <summary>The same for floats, of up to <see cref="MostOfSingle"/> places.</summary>
    public static void Round(ReadOnlySpan<float> values, int places, MidpointRounding mode, Span<float> target)
    {
        Check(places, MostOfSingle, mode, values.Length, target.Length);
        Unit unit = new(places);
        ref float from = ref MemoryMarshal.GetReference(values), to = ref MemoryMarshal.GetReference(target);
        Vector256<float> below = Vector256.Create((float)unit.Below);
        int i = 0;
        for (; i <= values.Length - 8; i += 8)
        {
            Vector256<float> eight = Vector256.LoadUnsafe(ref from, (nuint)i);
            var (first, second) = Vector256.Widen(eight);
            Vector256.Narrow(Four(first, unit, mode), Four(second, unit, mode)).StoreUnsafe(ref to, (nuint)i);
            if (!Vector256.LessThanAll(Vector256.Abs(eight), below)) Large(values, i, i + 8, unit.Below, places, mode, target);
        }
        for (; i < values.Length; i++) target[i] = MathF.Round(values[i], places, mode);
    }

    private static void Check(int places, int most, MidpointRounding mode, int length, int room)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(places, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(places, most);
        ArgumentOutOfRangeException.ThrowIfLessThan(room, length);
        if (mode is not (MidpointRounding.ToEven or MidpointRounding.AwayFromZero or MidpointRounding.ToZero)) throw new ArgumentOutOfRangeException(nameof(mode));
    }

    private static void Large(ReadOnlySpan<double> values, int start, int end, double below, int places, MidpointRounding mode, Span<double> target)
    {
        for (int i = start; i < end; i++) if (!(Math.Abs(values[i]) < below)) target[i] = Math.Round(values[i], places, mode);
    }

    private static void Large(ReadOnlySpan<float> values, int start, int end, double below, int places, MidpointRounding mode, Span<float> target)
    {
        for (int i = start; i < end; i++) if (!(MathF.Abs(values[i]) < (float)below)) target[i] = MathF.Round(values[i], places, mode);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Vector256<double> Four(Vector256<double> values, in Unit unit, MidpointRounding mode)
    {
        Vector256<double> zero = Vector256<double>.Zero, one = Vector256.Create(1.0), half = Vector256.Create(0.5);
        Vector256<double> sign = values & Vector256.Create(-0.0), value = Vector256.Abs(values);
        // product + error is the exact one. (Not to be written as fused operations: each of these is rounded for itself.)
        Vector256<double> product = value * unit.Whole, spread = value * Vector256.Create(Splitter), high = spread - (spread - value), low = value - high;
        Vector256<double> error = ((high * unit.High - product) + high * unit.Low + low * unit.High) + low * unit.Low;
        Vector256<double> floor = Vector256.Floor(product), part = product - floor, step;
        if (mode == MidpointRounding.ToZero) step = Vector256.Equals(part, zero) & Vector256.LessThan(error, zero) & Vector256.Create(-1.0);
        else
        {
            Vector256<double> middle = Vector256.Equals(part, half), exact = middle & Vector256.Equals(error, zero);
            if (mode == MidpointRounding.ToEven) exact &= ~Vector256.Equals(Vector256.Floor(floor * half), floor * half); // the even one is below
            step = (Vector256.GreaterThan(part, half) | middle & Vector256.GreaterThan(error, zero) | exact) & one;
        }
        return (floor + step) / unit.Whole | sign;
    }
}
