using System.Numerics;
using Kaminari.Sazanami.Blocks;

namespace Sazanami.Tests;

/// <summary><see cref="PlaceSelect"/> beside the values in order: few and many, in runs of any lengths, with repeated ones, NaN and both zeros.</summary>
public sealed unsafe class PlaceSelectTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ThePlacesOfNumbers_AreThoseOfTheValuesInOrder(int threads)
    {
        Of(threads, static r => r.NextInt64(long.MinValue, long.MaxValue), long.MinValue, long.MaxValue);
        Of(threads, static r => r.Next(-20, 20) * 1000L, 7, long.MaxValue);
        Of(threads, static r => (int)Math.Exp(r.NextDouble() * 20), int.MinValue, int.MaxValue);
        Of(threads, static r => (uint)r.Next(100), uint.MaxValue, 0u);
        Of(threads, static r => (ulong)r.NextInt64(), ulong.MaxValue, 0ul);
        Of(threads, static r => (short)r.Next(-300, 300), short.MaxValue, short.MinValue);
        Of(threads, static r => (ushort)r.Next(3), ushort.MaxValue, (ushort)9);
        Of(threads, static r => (sbyte)r.Next(-128, 128), sbyte.MaxValue, sbyte.MinValue);
        Of(threads, static r => (byte)r.Next(256), byte.MaxValue, byte.MinValue);
        Of(threads, static r => (Int128)r.NextInt64() * r.Next(-9, 9), Int128.MaxValue, Int128.MinValue);
        Of(threads, static r => r.NextDouble() - 0.5, double.NaN, -0.0, 0.0, double.PositiveInfinity, double.NegativeInfinity, -double.NaN, double.Epsilon, -double.Epsilon);
        Of(threads, static r => Math.Round(r.NextDouble() * 4 - 2), -0.0, double.NaN);
        Of(threads, static r => r.NextSingle() - 0.5f, float.NaN, -0f, 0f, float.PositiveInfinity, float.NegativeInfinity);
        Of(threads, static r => (Half)(r.NextSingle() - 0.5f), Half.NaN, Half.NegativeZero, Half.Zero, Half.NegativeInfinity);
    }

    private static void Of<T>(int threads, Func<Random, T> some, params T[] others) where T : unmanaged, INumber<T>
    {
        Random random = new(3);
        foreach (int count in (int[])[1, 2, 100, PlaceSelect.Sorted, PlaceSelect.Sorted + 1, 30_000, 600_000])
        {
            // Those named as rarely as one in a thousand, or in every third place.
            int one = random.Next(2) == 0 ? 3 : 1000, sorted = random.Next(3);
            T[] values = [.. Enumerable.Range(0, count).Select(_ => random.Next(one) == 0 ? others[random.Next(others.Length)] : some(random))];
            T[] inOrder = [.. values];
            Array.Sort(inOrder, Compare);
            if (sorted == 0) inOrder.CopyTo(values, 0);
            fixed (T* all = values)
            {
                List<ValueRun<T>> runs = [new(all, 0)];
                for (int at = 0; at < count;)
                {
                    int length = Math.Min(count - at, random.Next(2) == 0 ? random.Next(3) : random.Next(count));
                    runs.Add(new(all + at, length));
                    at += length;
                }
                foreach (int place in (int[])[0, count - 1, count / 2, (count - 1) / 2, count / 20, (int)(count * 0.95), random.Next(count), random.Next(count)])
                {
                    bool next = place + 1 < count;
                    var (at, behind) = PlaceSelect.Find<T>([.. runs], place, next, threads);
                    if (Compare(at, inOrder[place]) != 0 || next && Compare(behind, inOrder[place + 1]) != 0)
                        Assert.Fail($"{typeof(T).Name}, {place} of {count}: {at} and {behind}, not {inOrder[place]} and {(next ? inOrder[place + 1] : default)}");
                }
            }
        }

        // NaN the largest, -0 before 0.
        static int Compare(T a, T b) => T.IsNaN(a) || T.IsNaN(b) ? T.IsNaN(a).CompareTo(T.IsNaN(b)) : a.CompareTo(b) is not 0 and var order ? order : T.IsZero(a) ? T.IsNegative(b).CompareTo(T.IsNegative(a)) : 0;
    }
}
