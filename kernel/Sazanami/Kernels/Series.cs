using System.Numerics;

namespace Kaminari.Sazanami.Kernels;

/// <summary>Whole numbers a step apart.</summary>
internal static class Series
{
    /// <summary>Fills <paramref name="numbers"/> with <paramref name="first"/>, <paramref name="first"/> + <paramref name="step"/>, …</summary>
    /// <remarks>What is added behind the last number may wrap: it is not written.</remarks>
    public static void Fill<T>(Span<T> numbers, T first, T step) where T : unmanaged, IBinaryInteger<T>
    {
        int at = 0;
        if (numbers.Length >= 2 * Vector<T>.Count)
        {
            for (; at < Vector<T>.Count; at++, first = unchecked(first + step)) numbers[at] = first;
            Vector<T> next = new(numbers), by = new(unchecked(step * T.CreateTruncating(Vector<T>.Count)));
            for (next += by; at <= numbers.Length - Vector<T>.Count; at += Vector<T>.Count, next += by) next.CopyTo(numbers[at..]);
            first = next[0];
        }
        for (; at < numbers.Length; at++, first = unchecked(first + step)) numbers[at] = first;
    }

    /// <summary>
    /// How many of the numbers <paramref name="first"/>, <paramref name="first"/> + <paramref name="step"/>, … come before
    /// <paramref name="stop"/>, or with <paramref name="includesStop"/> up to it; -1 for a step of 0, -2 for more than an Int64 counts.
    /// </summary>
    public static long Count(long first, long stop, long step, bool includesStop)
    {
        if (step == 0) return -1;
        if (step > 0 ? stop < first : stop > first) return 0;
        // (The distance to go and the step's size: at most 2^64 - 1 and 2^63.)
        ulong distance = step > 0 ? (ulong)stop - (ulong)first : (ulong)first - (ulong)stop, by = step > 0 ? (ulong)step : 0 - (ulong)step;
        if (!includesStop)
        {
            if (distance == 0) return 0;
            distance--;
        }
        ulong steps = by == 1 ? distance : distance / by;
        return steps >= long.MaxValue ? -2 : (long)steps + 1;
    }
}
