using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary>Whole numbers a step apart: filled, and counted.</summary>
public sealed class SeriesTests
{
    [Fact]
    public void Fill_WritesEveryNumber_OfAnyLength()
    {
        for (int length = 0; length < 140; length++)
        {
            Check<sbyte>(length, -100, 1);
            Check<short>(length, 7, -3);
            Check(length, int.MaxValue, -1_000_003);
            Check(length, long.MinValue, long.MaxValue / 70);
            Check(length, ulong.MaxValue, ulong.MaxValue); // down by 1, which wraps
        }

        static void Check<T>(int length, T first, T step) where T : unmanaged, System.Numerics.IBinaryInteger<T>
        {
            T[] numbers = new T[length + 1];
            numbers[length] = T.One;
            Series.Fill(numbers.AsSpan(0, length), first, step);
            for (int i = 0; i < length; i++, first = unchecked(first + step)) Assert.Equal(first, numbers[i]);
            Assert.Equal(T.One, numbers[length]);
        }
    }

    [Fact]
    public void Count_IsThatOfTheNumbersOneByOne()
    {
        for (long first = -4; first <= 4; first++)
        {
            for (long stop = -4; stop <= 4; stop++)
            {
                for (long step = -5; step <= 5; step++)
                {
                    long before = 0, upTo = 0;
                    if (step == 0) (before, upTo) = (-1, -1);
                    else
                    {
                        for (long n = first; step > 0 ? n <= stop : n >= stop; n += step, upTo++) before += n == stop ? 0 : 1;
                    }
                    Assert.Equal(before, Series.Count(first, stop, step, false));
                    Assert.Equal(upTo, Series.Count(first, stop, step, true));
                }
            }
        }
    }

    [Theory]
    [InlineData(long.MinValue, long.MaxValue, 1, true, -2)]
    [InlineData(long.MaxValue, long.MinValue, -1, false, -2)]
    [InlineData(0, long.MaxValue, 1, false, long.MaxValue)]
    [InlineData(0, long.MaxValue, 1, true, -2)]
    [InlineData(long.MinValue, long.MaxValue, 2, true, -2)]
    [InlineData(long.MinValue, long.MaxValue, 3, true, 6148914691236517206)]
    [InlineData(long.MaxValue, long.MinValue, long.MinValue, true, 2)]
    [InlineData(long.MinValue, long.MaxValue, long.MaxValue, true, 3)]
    public void Count_ReachesTheEndsOfInt64(long first, long stop, long step, bool includesStop, long expected) => Assert.Equal(expected, Series.Count(first, stop, step, includesStop));
}
