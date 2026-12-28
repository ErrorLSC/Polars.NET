using Kaminari.Sazanami.Expressions;

namespace Sazanami.Tests;

/// <summary><see cref="ConstantDivisor"/> beside the processor's division, at the ends of the numbers, around the multiples of the divisor, and anywhere.</summary>
public sealed class ConstantDivisorTests
{
    [Fact]
    public void Quotients_AndRemainders_AreTheProcessors()
    {
        Random random = new(5);
        List<long> divisors = [2, -2, 3, -3, 5, 7, -7, 10, 24, 60, 100, 1000, 3600, 86_400, 1_000_000, -1_000_000, 86_400_000_000, long.MaxValue, long.MinValue, long.MinValue + 1, int.MaxValue, int.MinValue, 1L << 32, 1L << 62, -(1L << 62)];
        for (int i = 0; i < 3000; i++) divisors.Add(random.NextInt64(long.MinValue, long.MaxValue) >> random.Next(63));
        foreach (long divisor in divisors.Where(static d => d is < -1 or > 1))
        {
            ConstantDivisor by = new(divisor);
            List<long> values = [0, 1, -1, long.MaxValue, long.MinValue, long.MinValue + 1, divisor, -divisor, divisor - 1, divisor + 1];
            for (int i = 0; i < 60; i++)
            {
                long some = random.NextInt64(long.MinValue, long.MaxValue) >> random.Next(63), near = unchecked(some / divisor * divisor);
                values.AddRange([some, near, unchecked(near - 1), unchecked(near + 1)]);
            }
            foreach (long value in values)
            {
                if (divisor > 0 && by.Floor(value) != value / divisor - (value % divisor < 0 ? 1 : 0)) Assert.Fail($"{value} by {divisor}, down: {by.Floor(value)}");
                if (by.Divide(value) != value / divisor || by.Remainder(value) != value % divisor) Assert.Fail($"{value} by {divisor}: {by.Divide(value)} and {by.Remainder(value)}, not {value / divisor} and {value % divisor}");
            }
        }
    }
}
