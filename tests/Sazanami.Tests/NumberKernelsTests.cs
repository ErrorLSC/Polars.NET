using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary>Kernels of numbers with an algorithm of their own, against what they are by definition.</summary>
public sealed class NumberKernelsTests
{
    /// <summary>Γ(x + 1) = x Γ(x) over every range the function is computed by another way in, from (n - 1)! on, and its logarithm beside it.</summary>
    [Fact]
    public void TheGammaFunction_GoesOnByItsRule()
    {
        double factorial = 1;
        for (int n = 1; n <= 170; n++)
        {
            Close(factorial, GammaFunction.Gamma(n), 1e-13);
            factorial *= n;
        }
        for (double x = -170.3; x < 170; x += 0.37)
        {
            Close(x * GammaFunction.Gamma(x), GammaFunction.Gamma(x + 1), 5e-13);
            double size = Math.Abs(GammaFunction.Gamma(x));
            if (double.IsNormal(size)) Assert.Equal(Math.Log(size), GammaFunction.LogGamma(x), 1e-12 * Math.Max(1, Math.Abs(Math.Log(size))));
        }

        static void Close(double expected, double actual, double apart)
        {
            if (Math.Abs(expected - actual) > apart * Math.Abs(expected) + double.Epsilon * 8) Assert.Fail($"{actual:R} is not {expected:R}.");
        }
    }

    /// <summary>Pascal's triangle up to the row whose middle has more than 38 digits.</summary>
    [Fact]
    public void Combinations_AreThoseOfPascalsTriangle()
    {
        UInt128 limit = (UInt128)PowersOfTen.Int128s[38];
        UInt128[] row = [1]; // (Two below the limit are together beyond an Int128.)
        for (int n = 0; n <= 131; n++)
        {
            for (int k = 0; k <= n; k++)
            {
                bool holds = WholeNumbers.TryCombinations(n, k, out Int128 ways);
                if (holds != row[k] < limit || holds && (UInt128)ways != row[k]) Assert.Fail($"{k} of {n}: {ways}, not {row[k]}.");
            }
            // (One beyond the limit is kept as the limit: it is refused from there on.)
            row = [1, .. Enumerable.Range(1, n).Select(k => row[k - 1] >= limit || row[k] >= limit ? limit : row[k - 1] + row[k]), 1];
        }
    }
}
