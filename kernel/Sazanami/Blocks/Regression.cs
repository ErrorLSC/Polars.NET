using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What is read from a <see cref="Regression"/>.</summary>
internal enum RegressionMeasure : byte
{
    /// <summary>The mean of the products of the distances of both from their means.</summary>
    Covariance,

    /// <summary>The same, divided by one pair less than there are; null over one.</summary>
    SampleCovariance,

    /// <summary>The covariance by both standard deviations, from -1 to 1; NaN where either number is the same in every pair.</summary>
    Correlation,

    /// <summary>The slope of the line of least squares, y by x; NaN where x is the same in every pair.</summary>
    Slope,

    /// <summary>What y is on that line at x = 0; null where x is the same in every pair.</summary>
    Intercept,

    /// <summary>The share of y's variance that line explains, from 0 to 1: 1 where y is the same in every pair, null where x is.</summary>
    Determination,

    MeanX,

    MeanY,

    /// <summary>The squares of the distances of x from its mean, added up.</summary>
    SquaresX,

    /// <summary>The same of y.</summary>
    SquaresY,

    /// <summary>The products of the distances of both from their means, added up.</summary>
    Products,
}

/// <summary>What covariances, correlations and a line through pairs of numbers (y, x) are made of: how many there are, their means, and their distances from those.</summary>
internal struct Regression : IMoments<Regression>
{
    public double Pairs;
    public double MeanY;
    public double MeanX;
    public double SquaresY;
    public double SquaresX;
    public double Products;

    /// <summary>One more pair (Welford).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(double y, double x)
    {
        double count = Pairs + 1, apartY = y - MeanY, apartX = x - MeanX;
        MeanY += apartY / count;
        MeanX += apartX / count;
        double left = x - MeanX;
        SquaresY += Math.Abs(apartY * (y - MeanY)); // below 0 only where a distance is beyond a double
        SquaresX += Math.Abs(apartX * left);
        Products += apartY * left;
        Pairs = count;
    }

    /// <summary>Takes in other pairs (Chan, Golub and LeVeque).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Merge(in Regression other)
    {
        if (other.Pairs == 0) return;
        if (Pairs == 0)
        {
            this = other;
            return;
        }
        double count = Pairs + other.Pairs, apartY = other.MeanY - MeanY, apartX = other.MeanX - MeanX, weight = Pairs * other.Pairs / count;
        SquaresY += other.SquaresY + apartY * apartY * weight;
        SquaresX += other.SquaresX + apartX * apartX * weight;
        Products += other.Products + apartY * apartX * weight;
        MeanY += apartY * (other.Pairs / count);
        MeanX += apartX * (other.Pairs / count);
        Pairs = count;
    }

    /// <summary>What is asked of the pairs; false where there is none (no pairs, or too few or too equal ones for it).</summary>
    public readonly bool Read(RegressionMeasure measure, out double value)
    {
        value = measure switch
        {
            RegressionMeasure.Covariance => Products / Pairs,
            RegressionMeasure.SampleCovariance => Products / (Pairs - 1),
            // (Rounding may take pairs on a line just beyond 1.)
            RegressionMeasure.Correlation => Math.Clamp(Products / (Math.Sqrt(SquaresY) * Math.Sqrt(SquaresX)), -1, 1),
            RegressionMeasure.Slope => Products / SquaresX,
            RegressionMeasure.Intercept => MeanY - Products / SquaresX * MeanX,
            RegressionMeasure.Determination => SquaresY == 0 ? 1 : Math.Min(1, Products / SquaresX * (Products / SquaresY)),
            RegressionMeasure.MeanX => MeanX,
            RegressionMeasure.MeanY => MeanY,
            RegressionMeasure.SquaresX => SquaresX,
            RegressionMeasure.SquaresY => SquaresY,
            RegressionMeasure.Products => Products,
            _ => throw new ArgumentOutOfRangeException(nameof(measure)),
        };
        return measure switch
        {
            RegressionMeasure.SampleCovariance => Pairs > 1,
            RegressionMeasure.Intercept or RegressionMeasure.Determination => Pairs > 0 && SquaresX != 0,
            _ => Pairs > 0,
        };
    }
}

/// <summary>What some numbers are told by, which the same of other numbers can be put to.</summary>
internal interface IMoments<TSelf> where TSelf : unmanaged, IMoments<TSelf>
{
    /// <summary>Takes in those of other numbers.</summary>
    void Merge(in TSelf other);
}
