using System.Numerics;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;

namespace Kaminari.Sazanami.Kernels;

/// <summary>
/// The smallest and largest of a run of numbers, for statistics: portable vectors (<see cref="Vector128{T}"/>, the
/// order of <typeparamref name="T"/>: signed or unsigned integers, IEEE floats), the tail and machines without vector
/// support value by value. Floating values skip NaN (counted); -0 is below +0 (Java's <c>Float.compare</c> order, as
/// Iceberg's metrics bound zeros), so a zero bound has the sign of the zeros among the values.
/// </summary>
internal static class MinMax
{
    /// <summary>The bounds of <paramref name="values"/> (at least one).</summary>
    public static void Integers<T>(ReadOnlySpan<T> values, out T min, out T max) where T : unmanaged, IBinaryInteger<T>
    {
        if (values.IsEmpty) throw new ArgumentException("No values.", nameof(values));
        int i;
        if (Vector128.IsHardwareAccelerated && Vector128<T>.IsSupported && values.Length >= 2 * Vector128<T>.Count)
        {
            ref T first = ref MemoryMarshal.GetReference(values);
            Vector128<T> lo = Vector128.LoadUnsafe(ref first), hi = lo;
            int n = Vector128<T>.Count;
            for (i = n; i <= values.Length - n; i += n)
            {
                Vector128<T> v = Vector128.LoadUnsafe(ref first, (nuint)i);
                lo = Vector128.Min(lo, v);
                hi = Vector128.Max(hi, v);
            }
            min = lo.GetElement(0);
            max = hi.GetElement(0);
            for (int k = 1; k < n; k++)
            {
                min = T.Min(min, lo.GetElement(k));
                max = T.Max(max, hi.GetElement(k));
            }
        }
        else
        {
            min = max = values[0];
            i = 1;
        }
        for (; i < values.Length; i++)
        {
            T v = values[i];
            if (v < min) min = v;
            else if (v > max) max = v;
        }
    }

    /// <summary>
    /// The bounds of the values of <paramref name="values"/> that are not NaN, -0 below +0; false when there are none.
    /// NaNs are counted in <paramref name="nans"/>.
    /// </summary>
    public static bool Floating<T>(ReadOnlySpan<T> values, out T min, out T max, out long nans) where T : unmanaged, IFloatingPointIeee754<T>
    {
        min = max = T.Zero;
        nans = 0;
        bool found = false;
        int i = 0;
        if (Vector128.IsHardwareAccelerated && Vector128<T>.IsSupported && values.Length >= 2 * Vector128<T>.Count)
        {
            ref T first = ref MemoryMarshal.GetReference(values);
            int n = Vector128<T>.Count;
            Vector128<T> lo = default, hi = default;
            for (; i <= values.Length - n; i += n)
            {
                Vector128<T> v = Vector128.LoadUnsafe(ref first, (nuint)i);
                if (Vector128.EqualsAll(v, v)) // no NaN
                {
                    if (!found)
                    {
                        (lo, hi, found) = (v, v, true);
                        continue;
                    }
                    lo = Vector128.Min(lo, v);
                    hi = Vector128.Max(hi, v);
                    continue;
                }
                for (int k = 0; k < n; k++) Scalar(v.GetElement(k), ref lo, ref hi, ref found, ref nans);
            }
            if (found)
            {
                min = lo.GetElement(0);
                max = hi.GetElement(0);
                for (int k = 1; k < n; k++)
                {
                    min = Smaller(min, lo.GetElement(k));
                    max = Larger(max, hi.GetElement(k));
                }
            }
        }
        for (; i < values.Length; i++)
        {
            T v = values[i];
            if (T.IsNaN(v)) nans++;
            else if (!found) (min, max, found) = (v, v, true);
            else
            {
                min = Smaller(min, v);
                max = Larger(max, v);
            }
        }
        // The comparisons above take -0 and +0 as equal: a zero bound takes its sign from the zeros there are.
        if (found && (T.IsZero(min) || T.IsZero(max)))
        {
            ZeroSigns(values, out bool negative, out bool positive);
            if (T.IsZero(min)) min = negative ? T.NegativeZero : T.Zero;
            if (T.IsZero(max)) max = positive ? T.Zero : T.NegativeZero;
        }
        return found;

        // A value of a vector holding a NaN: folded into lane 0 of the running bounds.
        static void Scalar(T v, ref Vector128<T> lo, ref Vector128<T> hi, ref bool found, ref long nans)
        {
            if (T.IsNaN(v))
            {
                nans++;
                return;
            }
            if (!found)
            {
                (lo, hi, found) = (Vector128.Create(v), Vector128.Create(v), true);
                return;
            }
            lo = lo.WithElement(0, Smaller(lo.GetElement(0), v));
            hi = hi.WithElement(0, Larger(hi.GetElement(0), v));
        }

        static T Smaller(T a, T b) => b < a ? b : a;
        static T Larger(T a, T b) => b > a ? b : a;
    }

    /// <summary>Whether <paramref name="values"/> hold a -0 and whether a +0 (by their bits).</summary>
    private static void ZeroSigns<T>(ReadOnlySpan<T> values, out bool negative, out bool positive) where T : unmanaged, IFloatingPointIeee754<T>
    {
        if (typeof(T) == typeof(double)) Bits(MemoryMarshal.Cast<T, ulong>(values), 1UL << 63, out negative, out positive);
        else if (typeof(T) == typeof(float)) Bits(MemoryMarshal.Cast<T, uint>(values), 1U << 31, out negative, out positive);
        else
        {
            (negative, positive) = (false, false);
            foreach (T v in values)
            {
                if (!T.IsZero(v)) continue;
                if (T.IsNegative(v)) negative = true;
                else positive = true;
            }
        }

        static void Bits<TBits>(ReadOnlySpan<TBits> bits, TBits sign, out bool negative, out bool positive) where TBits : unmanaged, IBinaryInteger<TBits>
        {
            negative = positive = false;
            int i = 0;
            if (Vector128.IsHardwareAccelerated && Vector128<TBits>.IsSupported && bits.Length >= Vector128<TBits>.Count)
            {
                ref TBits first = ref MemoryMarshal.GetReference(bits);
                int n = Vector128<TBits>.Count;
                Vector128<TBits> signs = Vector128.Create(sign), negatives = Vector128<TBits>.Zero, positives = Vector128<TBits>.Zero;
                for (; i <= bits.Length - n; i += n)
                {
                    Vector128<TBits> v = Vector128.LoadUnsafe(ref first, (nuint)i);
                    negatives |= Vector128.Equals(v, signs);
                    positives |= Vector128.Equals(v, Vector128<TBits>.Zero);
                }
                negative = negatives != Vector128<TBits>.Zero;
                positive = positives != Vector128<TBits>.Zero;
            }
            for (; i < bits.Length; i++)
            {
                if (bits[i] == sign) negative = true;
                else if (bits[i] == TBits.Zero) positive = true;
            }
        }
    }
}
