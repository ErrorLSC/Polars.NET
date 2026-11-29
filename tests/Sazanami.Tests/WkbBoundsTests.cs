using System.Buffers.Binary;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Geo;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="WkbBounds"/> and <see cref="GeoBoundsBuilder"/> against a model: random geometries of every linear kind
/// and dimension (parts nested, each in its own byte order, NaN and empty coordinates among them) encoded as ISO
/// WKB; the bounds are each dimension's least and greatest value over every coordinate, NaN skipped, and the types
/// the top-level kinds. Damaged bytes (every cut, bad orders and types, counts beyond the data, curves, deep nesting,
/// trailing bytes) throw <see cref="InvalidDataException"/> and nothing else.
/// </summary>
public class WkbBoundsTests
{
    /// <summary>A geometry: coordinates of a point or line string, rings of a polygon or triangle, parts of the rest.</summary>
    private sealed record Geometry(WkbShape Shape, bool Z, bool M, double[][] Points, double[][][] Rings, Geometry[] Parts)
    {
        public int Code => new WkbType(Shape, Z, M).Code;

        public IEnumerable<double[]> AllPoints() => Points.Concat(Rings.SelectMany(static r => r)).Concat(Parts.SelectMany(static p => p.AllPoints()));
    }

    private static double Coordinate(Random random) => random.Next(20) switch
    {
        0 => double.NaN,
        1 => -0.0,
        _ => Math.Round(random.NextDouble() * 400 - 200, 3),
    };

    private static double[] Point(Random random, bool z, bool m, bool empty) =>
        [.. Enumerable.Range(0, 2 + (z ? 1 : 0) + (m ? 1 : 0)).Select(_ => empty ? double.NaN : Coordinate(random))];

    private static double[][] Points(Random random, bool z, bool m, int max) =>
        [.. Enumerable.Range(0, random.Next(max + 1)).Select(_ => Point(random, z, m, empty: false))];

    private static Geometry Make(Random random, WkbShape shape, bool z, bool m, int depth) => shape switch
    {
        WkbShape.Point => new(shape, z, m, [Point(random, z, m, empty: random.Next(6) == 0)], [], []),
        WkbShape.LineString => new(shape, z, m, Points(random, z, m, 5), [], []),
        WkbShape.Polygon or WkbShape.Triangle => new(shape, z, m, [], [.. Enumerable.Range(0, random.Next(3)).Select(_ => Points(random, z, m, 5))], []),
        WkbShape.MultiPoint => Parts(random, shape, z, m, WkbShape.Point, depth),
        WkbShape.MultiLineString => Parts(random, shape, z, m, WkbShape.LineString, depth),
        WkbShape.MultiPolygon or WkbShape.PolyhedralSurface => Parts(random, shape, z, m, WkbShape.Polygon, depth),
        WkbShape.Tin => Parts(random, shape, z, m, WkbShape.Triangle, depth),
        _ => Parts(random, shape, z, m, null, depth), // a collection of anything
    };

    private static readonly WkbShape[] Linear =
    [
        WkbShape.Point, WkbShape.LineString, WkbShape.Polygon, WkbShape.MultiPoint, WkbShape.MultiLineString, WkbShape.MultiPolygon,
        WkbShape.GeometryCollection, WkbShape.PolyhedralSurface, WkbShape.Tin, WkbShape.Triangle,
    ];

    private static Geometry Parts(Random random, WkbShape shape, bool z, bool m, WkbShape? of, int depth) =>
        new(shape, z, m, [], [], [.. Enumerable.Range(0, depth > 2 ? 0 : random.Next(4)).Select(_ =>
            Make(random, of ?? Linear[random.Next(Linear.Length)], z, m, depth + 1))]);

    private static Geometry Random(Random random) => Make(random, Linear[random.Next(Linear.Length)], random.Next(2) == 0, random.Next(2) == 0, 0);

    private static byte[] Encode(Geometry g, Random random)
    {
        var bytes = new List<byte>();
        Write(g);
        return [.. bytes];

        void Write(Geometry g)
        {
            bool little = random.Next(2) == 0;
            bytes.Add(little ? (byte)1 : (byte)0);
            UInt32((uint)g.Code, little);
            switch (g.Shape)
            {
                case WkbShape.Point:
                    Coordinates(g.Points[0], little);
                    break;
                case WkbShape.LineString:
                    PointList(g.Points, little);
                    break;
                case WkbShape.Polygon or WkbShape.Triangle:
                    UInt32((uint)g.Rings.Length, little);
                    foreach (double[][] ring in g.Rings) PointList(ring, little);
                    break;
                default:
                    UInt32((uint)g.Parts.Length, little);
                    foreach (Geometry part in g.Parts) Write(part);
                    break;
            }
        }

        void PointList(double[][] points, bool little)
        {
            UInt32((uint)points.Length, little);
            foreach (double[] p in points) Coordinates(p, little);
        }

        void Coordinates(double[] p, bool little)
        {
            Span<byte> d = stackalloc byte[8];
            foreach (double v in p)
            {
                if (little) BinaryPrimitives.WriteDoubleLittleEndian(d, v);
                else BinaryPrimitives.WriteDoubleBigEndian(d, v);
                bytes.AddRange(d);
            }
        }

        void UInt32(uint v, bool little)
        {
            Span<byte> d = stackalloc byte[4];
            if (little) BinaryPrimitives.WriteUInt32LittleEndian(d, v);
            else BinaryPrimitives.WriteUInt32BigEndian(d, v);
            bytes.AddRange(d);
        }
    }

    /// <summary>The model: each dimension's least and greatest value (NaN skipped), the box only with X and Y.</summary>
    private static GeoBox? ModelBox(IEnumerable<Geometry> geometries)
    {
        var values = new List<double>[4];
        for (int d = 0; d < 4; d++) values[d] = [];
        foreach (Geometry g in geometries)
        {
            foreach (double[] p in g.AllPoints())
            {
                values[0].Add(p[0]);
                values[1].Add(p[1]);
                if (g.Z) values[2].Add(p[2]);
                if (g.M) values[3].Add(p[g.Z ? 3 : 2]);
            }
        }
        (double, double)? Range(List<double> v) => v.Where(static x => !double.IsNaN(x)).ToList() is { Count: > 0 } real ? (real.Min(), real.Max()) : null;
        if (Range(values[0]) is not var (x0, x1) || Range(values[1]) is not var (y0, y1)) return null;
        var z = Range(values[2]);
        var m = Range(values[3]);
        return new GeoBox(x0, x1, y0, y1, z?.Item1, z?.Item2, m?.Item1, m?.Item2);
    }

    [Fact]
    public void Bounds_AgreeWithTheModel()
    {
        var random = new Random(20261129);
        for (int round = 0; round < 3000; round++)
        {
            Geometry[] geometries = [.. Enumerable.Range(0, random.Next(1, 5)).Select(_ => Random(random))];
            var bounds = new GeoBoundsBuilder();
            foreach (Geometry g in geometries) bounds.Add(Encode(g, random));
            Assert.Equal(ModelBox(geometries), bounds.Box);
            Assert.Equal(geometries.Select(static g => g.Code).Distinct().Order(), bounds.Types.Select(static t => t.Code));
            Assert.False(bounds.IsEmpty);
            Assert.Equal(ModelBox([geometries[0]]), WkbBounds.Box(Encode(geometries[0], random)));
        }
    }

    [Fact]
    public void Accumulators_Merge()
    {
        var random = new Random(7);
        for (int round = 0; round < 500; round++)
        {
            Geometry[] geometries = [.. Enumerable.Range(0, random.Next(0, 6)).Select(_ => Random(random))];
            int split = random.Next(geometries.Length + 1);
            GeoBoundsBuilder whole = new(), left = new(), right = new();
            for (int i = 0; i < geometries.Length; i++)
            {
                byte[] wkb = Encode(geometries[i], random);
                whole.Add(wkb);
                if (i < split) left.Add(wkb);
                else right.Add(wkb);
            }
            left.Add(in right);
            Assert.Equal(whole.Box, left.Box);
            Assert.Equal(whole.Types, left.Types);
            Assert.Equal(geometries.Length == 0, left.IsEmpty);
        }
    }

    [Fact]
    public void EmptyGeometries_CountTheirTypes_ButNoBox()
    {
        var bounds = new GeoBoundsBuilder();
        bounds.Add(Encode(new Geometry(WkbShape.Point, false, false, [[double.NaN, double.NaN]], [], []), new Random(1)));
        bounds.Add(Encode(new Geometry(WkbShape.LineString, true, true, [], [], []), new Random(1)));
        Assert.Null(bounds.Box);
        Assert.Equal([new WkbType(WkbShape.Point), new WkbType(WkbShape.LineString, true, true)], bounds.Types);
        // POINT (1 NaN): an X, no Y, no box; then a Y from another geometry makes one.
        bounds.Add(Encode(new Geometry(WkbShape.Point, false, false, [[1, double.NaN]], [], []), new Random(1)));
        Assert.Null(bounds.Box);
        bounds.Add(Encode(new Geometry(WkbShape.Point, false, true, [[double.NaN, 2, 9]], [], []), new Random(1)));
        Assert.Equal(new GeoBox(1, 1, 2, 2, null, null, 9, 9), bounds.Box);
        Assert.True(new GeoBoundsBuilder().IsEmpty);
        Assert.Null(new GeoBoundsBuilder().Box);
        Assert.Empty(new GeoBoundsBuilder().Types);
    }

    public static TheoryData<string, byte[]> Damaged => new()
    {
        { "order", [2, 1, 0, 0, 0] },
        { "type 0", [1, 0, 0, 0, 0] },
        { "type 18", [1, 18, 0, 0, 0] },
        { "type 4001", [1, 0xA1, 0x0F, 0, 0, .. new byte[16]] },
        { "type 3018", [1, 0xCA, 0x0B, 0, 0, .. new byte[32]] },
        { "EWKB", [1, 1, 0, 0, 0x20, 1, 0, 0, 0, .. new byte[16]] },
        { "curve", [1, 8, 0, 0, 0, 0, 0, 0, 0] },
        { "count", [1, 2, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF] },
        { "parts", [1, 4, 0, 0, 0, 2, 0, 0, 0, 1, 1, 0, 0, 0, .. new byte[16]] },
        { "parts count", [1, 4, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF] },
        { "rings count", [0, 0, 0, 0, 3, 0x80, 0, 0, 0] },
        { "trailing", [1, 1, 0, 0, 0, .. new byte[16], 0] },
        { "empty", [] },
    };

    [Theory]
    [MemberData(nameof(Damaged))]
    public void DamagedBytes_AreRefused(string what, byte[] wkb)
    {
        var error = Assert.Throws<InvalidDataException>(() => WkbBounds.Box(wkb));
        Assert.StartsWith("The well-known binary geometry", error.Message);
        Assert.NotEmpty(what);
    }

    [Fact]
    public void EveryCut_IsRefused()
    {
        var random = new Random(11);
        for (int round = 0; round < 200; round++)
        {
            byte[] wkb = Encode(Random(random), random);
            for (int cut = 0; cut < wkb.Length; cut++) Assert.Throws<InvalidDataException>(() => WkbBounds.Box(wkb.AsSpan(0, cut)));
            WkbBounds.Box(wkb);
        }
    }

    [Fact]
    public void DeepCollections_AreRefused()
    {
        // GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (… POINT EMPTY)) nested past the limit, and just within it.
        byte[] Nested(int depth)
        {
            List<byte> bytes = [];
            for (int i = 0; i < depth; i++) bytes.AddRange([1, 7, 0, 0, 0, 1, 0, 0, 0]);
            bytes.AddRange([1, 1, 0, 0, 0, .. BitConverter.GetBytes(double.NaN), .. BitConverter.GetBytes(double.NaN)]);
            return [.. bytes];
        }
        Assert.Null(WkbBounds.Box(Nested(WkbReader.MaxDepth)));
        Assert.Throws<InvalidDataException>(() => WkbBounds.Box(Nested(WkbReader.MaxDepth + 1)));
    }

    [Fact]
    public void Columns_OfEveryBinaryLayout_SkipNulls_AndNameTheBadRow()
    {
        var random = new Random(3);
        Geometry[] geometries = [.. Enumerable.Range(0, 40).Select(_ => Random(random))];
        byte[]?[] values = [.. geometries.Select((g, i) => i % 5 == 0 ? null : Encode(g, random))];
        GeoBox? expected = ModelBox(geometries.Where((_, i) => i % 5 != 0));

        var binary = new BinaryArray.Builder();
        var large = new LargeBinaryArray.Builder();
        var view = new BinaryViewArray.Builder();
        foreach (byte[]? v in values)
        {
            if (v is null)
            {
                binary.AppendNull();
                large.AppendNull();
                view.AppendNull();
            }
            else
            {
                binary.Append(v.AsSpan());
                large.Append(v.AsSpan());
                view.Append(v.AsSpan());
            }
        }
        IArrowArray[] columns = [binary.Build(PooledArrowAllocator.Instance), large.Build(PooledArrowAllocator.Instance), view.Build(PooledArrowAllocator.Instance)];
        foreach (IArrowArray column in columns)
        {
            using (column)
            {
                Assert.Equal(expected, WkbBounds.Of(column).Box);
                Assert.Equal(geometries.Where((_, i) => i % 5 != 0).Select(static g => g.Code).Distinct().Order(), WkbBounds.Of(column).Types.Select(static t => t.Code));
            }
        }

        using BinaryArray bad = new BinaryArray.Builder().Append(values[1].AsSpan()).Append([1, 9, 9, 9, 9]).Build(PooledArrowAllocator.Instance);
        Assert.StartsWith("Row 1: ", Assert.Throws<InvalidDataException>(() => WkbBounds.Of(bad)).Message);
        using StringArray text = new StringArray.Builder().Append("POINT (1 2)").Build(PooledArrowAllocator.Instance);
        Assert.Throws<ArgumentException>(() => WkbBounds.Of(text));
    }

    [Fact]
    public void Types_RoundTripTheirCodes()
    {
        for (int code = -1; code < 4100; code++)
        {
            bool valid = code >= 0 && code % 1000 is >= 1 and <= 17 && code / 1000 <= 3;
            Assert.Equal(valid, WkbType.TryFromCode(code, out WkbType type));
            if (valid) Assert.Equal(code, type.Code);
        }
        Assert.Equal("POINT", new WkbType(WkbShape.Point).ToString());
        Assert.Equal("POLYGON ZM", new WkbType(WkbShape.Polygon, true, true).ToString());
        Assert.Equal("MULTILINESTRING M", new WkbType(WkbShape.MultiLineString, false, true).ToString());
        Assert.Equal("LINESTRING Z", new WkbType(WkbShape.LineString, true).ToString());
    }
}
