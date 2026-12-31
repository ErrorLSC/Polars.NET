using Kaminari.Sazanami.Data.Building;

namespace Sazanami.Tests;

/// <summary><see cref="DecimalScaling.UnscaleOfNet"/>: the value of a decimal(38, 18), with no zero at its end.</summary>
public sealed class DecimalScalingTests
{
    [Fact]
    public void UnscaleOfNet_IsTheValueWithoutZeros()
    {
        Random random = new(7);
        for (int zeros = 0; zeros <= 24; zeros++)
        {
            Int128 power = Int128.Parse("1" + new string('0', zeros));
            // Of 1 to 96 bits and more, on both sides of 64: not a multiple of 10, then turned into one of so many.
            for (int bits = 1; bits < 94; bits += 3)
            {
                Int128 digits = (((Int128)random.NextInt64() << 63) | random.NextInt64()) & ((Int128.One << bits) - 1);
                if (digits % 10 == 0) digits++;
                if (digits > Int128.MaxValue / power) break;
                Check(digits * power, Math.Max(18 - zeros, 0));
                Check(-digits * power, Math.Max(18 - zeros, 0));
            }
        }
        Check(0, 0);

        static void Check(Int128 unscaled, int places)
        {
            if (!DecimalScaling.TryUnscale(unscaled, 18, out decimal whole)) return;
            decimal read = DecimalScaling.UnscaleOfNet(unscaled);
            Assert.Equal(whole, read);
            // (Of more digits than a decimal holds some are rounded away, and what is left may end in zeros.)
            if (whole.Scale == 18) Assert.Equal(places, read.Scale);
        }
    }
}
