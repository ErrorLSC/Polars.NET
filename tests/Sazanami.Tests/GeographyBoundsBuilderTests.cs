using Kaminari.Sazanami.Geo;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="GeographyBoundsBuilder"/> on shapes whose boxes SedonaDB 0.5 gives (probed one by one): arcs bulging
/// toward a pole, across the antimeridian, over a pole; rings of either orientation, around a pole, with a hole;
/// unions in order; Z; empty geometries; coordinates out of range.
/// </summary>
public class GeographyBoundsBuilderTests
{
    private static byte[] Point(double x, double y) => [1, 1, 0, 0, 0, .. BitConverter.GetBytes(x), .. BitConverter.GetBytes(y)];

    private static byte[] Line(params (double X, double Y)[] points) =>
        [1, 2, 0, 0, 0, .. BitConverter.GetBytes(points.Length), .. points.SelectMany(static p => (byte[])[.. BitConverter.GetBytes(p.X), .. BitConverter.GetBytes(p.Y)])];

    private static byte[] Polygon(params (double X, double Y)[][] rings) =>
        [1, 3, 0, 0, 0, .. BitConverter.GetBytes(rings.Length), .. rings.SelectMany(static r => (byte[])[.. BitConverter.GetBytes(r.Length), .. r.SelectMany(static p => (byte[])[.. BitConverter.GetBytes(p.X), .. BitConverter.GetBytes(p.Y)])])];

    private static (double X, double Y)[] Around(double y, bool east) =>
        east ? [(0, y), (90, y), (180, y), (-90, y), (0, y)] : [(0, y), (-90, y), (180, y), (90, y), (0, y)];

    private static void AssertBox(GeoBox? box, double xmin, double xmax, double ymin, double ymax)
    {
        Assert.NotNull(box);
        GeoBox b = box.Value;
        double[] got = [b.XMin, b.XMax, b.YMin, b.YMax], want = [xmin, xmax, ymin, ymax];
        for (int i = 0; i < 4; i++) Assert.True(Math.Abs(got[i] - want[i]) < 1e-9, $"{string.Join(", ", got)} vs {string.Join(", ", want)}");
    }

    private static GeoBox? Of(params byte[][] geographies)
    {
        var bounds = new GeographyBoundsBuilder();
        foreach (byte[] g in geographies) bounds.Add(g);
        return bounds.Box;
    }

    [Fact]
    public void Arcs_AreGreatCircles()
    {
        AssertBox(Of(Point(10, 20)), 10, 10, 20, 20);
        AssertBox(Of(Line((-60, 45), (60, 45))), -60, 60, 45, 63.434948822922074);   // bulges north
        AssertBox(Of(Line((-60, -45), (60, -45))), -60, 60, -63.434948822922074, -45);
        AssertBox(Of(Line((170, 10), (-170, 20))), 170, -170, 10, 20);               // across the antimeridian
        AssertBox(Of(Line((0, 0), (0, 80))), 0, 0, 0, 80);
        AssertBox(Of(Line((0, 80), (180, 80))), -180, 180, 80, 90);                   // over the pole
        // Antipodal ends: the arc is any half great circle, so the whole sphere (as S2 / SedonaDB bound it).
        AssertBox(Of(Line((0, 0), (180, 0))), -180, 180, -90, 90);
        AssertBox(Of(Line((10, 20), (-170, -20))), -180, 180, -90, 90);
        AssertBox(Of(Line((0, 90), (0, -90))), -180, 180, -90, 90);
        AssertBox(Of(Line((0, 0), (0, 0), (5, 5))), 0, 5, 0, 5);                     // a repeated vertex
        // An edge ending at a pole meets every longitude there; points at a pole keep theirs.
        AssertBox(Of(Line((0, 0), (0, 90))), -180, 180, 0, 90);
        AssertBox(Of(Line((30, -10), (30, -90))), -180, 180, -90, -10);
        AssertBox(Of([1, 4, 0, 0, 0, 2, 0, 0, 0, .. Point(5, 90), .. Point(6, 0)]), 5, 6, 0, 90); // MULTIPOINT ((5 90), (6 0))
    }

    [Fact]
    public void Rings_TakeTheSmallerSide()
    {
        (double, double)[] square = [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)];
        AssertBox(Of(Polygon(square)), 0, 10, 0, 10.037423045910776);
        AssertBox(Of(Polygon([.. square.Reverse()])), 0, 10, 0, 10.037423045910776); // either orientation
        AssertBox(Of(Polygon(Around(80, east: true))), -180, 180, 80, 90);
        AssertBox(Of(Polygon(Around(80, east: false))), -180, 180, 80, 90);
        AssertBox(Of(Polygon(Around(-80, east: false))), -180, 180, -90, -80);
        AssertBox(Of(Polygon(Around(60, east: true), Around(80, east: false))), -180, 180, 60, 90); // a hole around the pole: S2 still reaches it
        // A ring left open is closed: its last edge (here the one bulging north) bounds it too.
        AssertBox(Of(Polygon([(10, 10), (10, 0), (0, 0), (0, 10)])), 0, 10, 0, 10.037423045910776);
        // Vertices at a pole (Antarctica's ring runs along -90): edges reaching it span every longitude.
        AssertBox(Of(Polygon([(-180, -90), (-180, -60), (0, -60), (180, -60), (180, -90), (-180, -90)])), -180, 180, -90, -60);
        AssertBox(Of(Polygon([(0, 60), (90, 60), (0, 90), (0, 60)])), -180, 180, 60, 90);
        AssertBox(Of(Polygon([(-170, -90), (-170, -70), (10, -70), (10, -90), (-170, -90)])), -180, 180, -90, -70);
        AssertBox(Of(Polygon([(0, -90), (120, -70), (-120, -70), (0, -90)])), -180, 180, -90, -70);
    }

    [Fact]
    public void Geometries_AreUnitedInOrder()
    {
        AssertBox(Of(Line((170, 10), (-170, 20)), Line((0, 0), (0, 80))), 170, 0, 0, 80);
        AssertBox(Of(Point(0, 0), Point(100, 0), Point(-100, 0)), -100, 100, 0, 0);
        AssertBox(Of(Point(-170, 0), Point(170, 0), Point(0, 0)), 170, 0, 0, 0);
    }

    [Fact]
    public void ZEmptyAndOutOfRange()
    {
        var bounds = new GeographyBoundsBuilder();
        bounds.Add([1, 0xE9, 3, 0, 0, .. BitConverter.GetBytes(1.0), .. BitConverter.GetBytes(2.0), .. BitConverter.GetBytes(3.0)]); // POINT Z (1 2 3)
        bounds.Add([1, 0xEA, 3, 0, 0, 2, 0, 0, 0, .. BitConverter.GetBytes(0.0), .. BitConverter.GetBytes(0.0), .. BitConverter.GetBytes(-5.0),
            .. BitConverter.GetBytes(10.0), .. BitConverter.GetBytes(10.0), .. BitConverter.GetBytes(7.0)]); // LINESTRING Z (0 0 -5, 10 10 7)
        Assert.Equal(-5.0, bounds.Box!.Value.ZMin);
        Assert.Equal(7.0, bounds.Box!.Value.ZMax);
        Assert.Equal([1001, 1002], bounds.Types.Select(static t => t.Code));

        var empty = new GeographyBoundsBuilder();
        empty.Add(Point(double.NaN, double.NaN)); // POINT EMPTY
        Assert.Null(empty.Box);
        Assert.False(empty.IsEmpty);
        Assert.Equal([1], empty.Types.Select(static t => t.Code));

        AssertBox(Of(Point(199, -10)), -161, -161, -10, -10);           // the longitude round the circle
        AssertBox(Of(Point(10, -100)), 10, 10, -90, -90);               // the latitude held at the pole, a point keeps its longitude
        AssertBox(Of(Line((170, 0), (190, 0))), 170, -170, 0, 0);
        Assert.Throws<InvalidDataException>(() => Of([1, 2, 3]));
    }
}
