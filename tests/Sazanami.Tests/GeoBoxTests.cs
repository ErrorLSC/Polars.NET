using Kaminari.Sazanami.Geo;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="GeoBox.Intersects"/> against brute force: random boxes of whole-number bounds in [-10, 10] (X wrapping
/// when its least bound is the greater, Z and M present or not) tested by sampling every half step of [-11, 11];
/// NaN bounds overlap everything.
/// </summary>
public class GeoBoxTests
{
    private static bool InX(GeoBox b, double x) => b.XMin > b.XMax ? x >= b.XMin || x <= b.XMax : x >= b.XMin && x <= b.XMax;

    private static bool Overlap(double aMin, double aMax, double bMin, double bMax)
    {
        for (double v = -11; v <= 11; v += 0.5)
        {
            if (v >= aMin && v <= aMax && v >= bMin && v <= bMax) return true;
        }
        return false;
    }

    private static bool Model(GeoBox a, GeoBox b)
    {
        bool x = false;
        for (double v = -11; v <= 11 && !x; v += 0.5) x = InX(a, v) && InX(b, v);
        return x && Overlap(a.YMin, a.YMax, b.YMin, b.YMax)
               && (a.ZMin is null || b.ZMin is null || Overlap(a.ZMin.Value, a.ZMax!.Value, b.ZMin.Value, b.ZMax!.Value))
               && (a.MMin is null || b.MMin is null || Overlap(a.MMin.Value, a.MMax!.Value, b.MMin.Value, b.MMax!.Value));
    }

    private static GeoBox Random(Random random)
    {
        (double, double) Ordered()
        {
            int p = random.Next(-10, 11), q = random.Next(-10, 11);
            return (Math.Min(p, q), Math.Max(p, q));
        }
        double x1 = random.Next(-10, 11), x2 = random.Next(-10, 11); // either order: wraps when x1 > x2
        var (y1, y2) = Ordered();
        var (z1, z2) = Ordered();
        var (m1, m2) = Ordered();
        bool z = random.Next(3) == 0, m = random.Next(3) == 0;
        return new GeoBox(x1, x2, y1, y2, z ? z1 : null, z ? z2 : null, m ? m1 : null, m ? m2 : null);
    }

    [Fact]
    public void Intersects_AgreesWithBruteForce()
    {
        var random = new Random(20261129);
        int hits = 0, wraps = 0;
        for (int i = 0; i < 20_000; i++)
        {
            GeoBox a = Random(random), b = Random(random);
            bool expected = Model(a, b);
            Assert.True(expected == a.Intersects(b), $"{a} ∩ {b}: expected {expected}");
            Assert.Equal(expected, b.Intersects(a));
            hits += expected ? 1 : 0;
            wraps += a.XMin > a.XMax && b.XMin > b.XMax ? 1 : 0;
            Assert.Equal(a.XMin > a.XMax, a.WrapsX);
        }
        Assert.InRange(hits, 2_000, 18_000); // both outcomes well covered
        Assert.True(wraps > 1_000);
    }

    [Fact]
    public void AntimeridianBoxes()
    {
        var pacific = new GeoBox(170, -170, -10, 10);
        Assert.True(pacific.WrapsX);
        Assert.True(pacific.Intersects(new GeoBox(175, 179, 0, 1)));
        Assert.True(pacific.Intersects(new GeoBox(-179, -175, 0, 1)));
        Assert.True(pacific.Intersects(new GeoBox(-180, 180, 0, 1)));
        Assert.False(pacific.Intersects(new GeoBox(-169, 169, 0, 1)));
        Assert.True(pacific.Intersects(new GeoBox(-169, 170, 0, 1))); // touches at 170
        Assert.False(pacific.Intersects(new GeoBox(175, 179, 11, 12)));
        Assert.True(pacific.Intersects(new GeoBox(100, 90, 5, 6))); // both wrap
        Assert.False(new GeoBox(139, 141, 35, 36).WrapsX);
        var meridian = new GeoBox(5, 5, 0, 1); // one X: no wrap
        Assert.False(meridian.WrapsX);
        Assert.False(meridian.Intersects(new GeoBox(6, 7, 0, 1)));
    }

    [Fact]
    public void NaNBounds_OverlapEverything()
    {
        var tokyo = new GeoBox(139, 141, 35, 36, 0, 10, 5, 6);
        Assert.False(tokyo.Intersects(new GeoBox(double.NaN, double.NaN, 0, 1))); // Y disjoint still decides
        Assert.True(tokyo.Intersects(new GeoBox(double.NaN, 150, 35, 36)));
        Assert.False(tokyo.Intersects(new GeoBox(double.NaN, 0, 35, 36))); // the other bound still tells
        Assert.False(tokyo.Intersects(new GeoBox(0, 1, double.NaN, double.NaN))); // X disjoint decides
        Assert.True(tokyo.Intersects(new GeoBox(139, 140, 35, 36, double.NaN, double.NaN)));
        Assert.False(tokyo.Intersects(new GeoBox(139, 140, 35, 36, 11, 12)));
        Assert.False(tokyo.Intersects(new GeoBox(139, 140, 35, 36, null, null, 7, 8)));
        Assert.True(tokyo.Intersects(new GeoBox(139, 140, 35, 36, null, null, 6, 8)));
    }
}
