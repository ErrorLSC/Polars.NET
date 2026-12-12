using System.Buffers.Binary;
using System.Globalization;
using Apache.Arrow;

namespace Kaminari.Sazanami.Geo;

/// <summary>The geometry kinds of ISO well-known binary, by their type code (without the dimension thousands).</summary>
public enum WkbShape
{
    /// <summary>A point.</summary>
    Point = 1,
    /// <summary>A line string.</summary>
    LineString = 2,
    /// <summary>A polygon of rings.</summary>
    Polygon = 3,
    /// <summary>Points.</summary>
    MultiPoint = 4,
    /// <summary>Line strings.</summary>
    MultiLineString = 5,
    /// <summary>Polygons.</summary>
    MultiPolygon = 6,
    /// <summary>Geometries of any kinds.</summary>
    GeometryCollection = 7,
    /// <summary>Circular arcs (ISO SQL/MM).</summary>
    CircularString = 8,
    /// <summary>Line strings and circular strings joined.</summary>
    CompoundCurve = 9,
    /// <summary>A polygon of curved rings.</summary>
    CurvePolygon = 10,
    /// <summary>Curves.</summary>
    MultiCurve = 11,
    /// <summary>Surfaces.</summary>
    MultiSurface = 12,
    /// <summary>An abstract curve.</summary>
    Curve = 13,
    /// <summary>An abstract surface.</summary>
    Surface = 14,
    /// <summary>Polygons sharing edges.</summary>
    PolyhedralSurface = 15,
    /// <summary>Triangles (a triangulated irregular network).</summary>
    Tin = 16,
    /// <summary>A triangle.</summary>
    Triangle = 17,
}

/// <summary>
/// A geometry type of ISO well-known binary: its kind and dimensions, coded as the kind plus 1000 for Z, 2000 for M,
/// 3000 for both (the codes Parquet's <c>geospatial_types</c> and GeoParquet list).
/// </summary>
/// <param name="Shape">The kind.</param>
/// <param name="HasZ">Whether coordinates have a Z value.</param>
/// <param name="HasM">Whether coordinates have an M value.</param>
public readonly record struct WkbType(WkbShape Shape, bool HasZ = false, bool HasM = false)
{
    /// <summary>The ISO type code.</summary>
    public int Code => (int)Shape + (HasZ ? HasM ? 3000 : 1000 : HasM ? 2000 : 0);

    /// <summary>The type of an ISO code, or false when it is none (a kind outside 1–17, dimensions outside 0–3).</summary>
    public static bool TryFromCode(int code, out WkbType type)
    {
        int shape = code % 1000, dimensions = code / 1000;
        if (code < 0 || shape is < 1 or > 17 || dimensions > 3)
        {
            type = default;
            return false;
        }
        type = new WkbType((WkbShape)shape, dimensions is 1 or 3, dimensions is 2 or 3);
        return true;
    }

    /// <summary>The WKT name, as <c>POINT</c>, <c>LINESTRING Z</c>, <c>POLYGON ZM</c>.</summary>
    public override string ToString() =>
        Shape.ToString().ToUpperInvariant() + (HasZ ? HasM ? " ZM" : " Z" : HasM ? " M" : "");
}

/// <summary>
/// The bounds of geometries as Parquet's geospatial statistics define them: per coordinate dimension, the least and
/// greatest value, NaN skipped (an empty point is all NaN); a dimension without a value is left out, and without X or
/// Y there is no box. The types are the kinds of the geometries added (not of their parts), each once. Geometries are
/// added one by one (<see cref="Add(ReadOnlySpan{byte})"/>) or a column at a time (<see cref="WkbBounds.Of"/>), and
/// accumulators merge (<see cref="Add(in GeoBoundsBuilder)"/>).
/// </summary>
public struct GeoBoundsBuilder : IWkbSink
{
    private double _xMin, _xMax, _yMin, _yMax, _zMin, _zMax, _mMin, _mMax;
    private UInt128 _types; // bit (code % 1000 - 1) * 4 + dimensions
    private bool _started;

    /// <summary>The box of what was added, or null when no geometry had both an X and a Y value.</summary>
    public readonly GeoBox? Box
    {
        get
        {
            if (!_started || !(_xMin <= _xMax) || !(_yMin <= _yMax)) return null;
            return new GeoBox(_xMin, _xMax, _yMin, _yMax,
                _zMin <= _zMax ? _zMin : null, _zMin <= _zMax ? _zMax : null,
                _mMin <= _mMax ? _mMin : null, _mMin <= _mMax ? _mMax : null);
        }
    }

    /// <summary>The types of the geometries added, each once, by code.</summary>
    public readonly WkbType[] Types
    {
        get
        {
            List<WkbType> types = [];
            for (int dimensions = 0; dimensions < 4; dimensions++)
            {
                for (int shape = 1; shape <= 17; shape++)
                {
                    if ((_types & (UInt128.One << Bit(shape, dimensions))) != 0)
                        types.Add(new WkbType((WkbShape)shape, dimensions is 1 or 3, dimensions is 2 or 3));
                }
            }
            return [.. types];
        }
    }

    /// <summary>Whether a geometry was added.</summary>
    public readonly bool IsEmpty => _types == 0;

    /// <summary>Adds one geometry in ISO well-known binary.</summary>
    /// <exception cref="InvalidDataException">The bytes are not one well-formed geometry (or hold a curved one, whose bounds are not its vertices').</exception>
    public void Add(ReadOnlySpan<byte> wkb)
    {
        Start();
        var reader = new WkbReader(wkb);
        int code = reader.Geometry(ref this, depth: 0);
        if (reader.Position != wkb.Length)
            throw new InvalidDataException(string.Create(CultureInfo.InvariantCulture, $"The well-known binary geometry ends at byte {reader.Position} of {wkb.Length}: the bytes after it are not part of it."));
        _types |= UInt128.One << Bit(code % 1000, code / 1000);
    }

    /// <summary>Records a type code (a geography's bounds take the geometry's points their own way).</summary>
    internal void AddType(int code)
    {
        Start();
        _types |= UInt128.One << Bit(code % 1000, code / 1000);
    }

    void IWkbSink.BeginPath(bool ring) { }

    void IWkbSink.EndPath() { }

    void IWkbSink.Point(double x, double y, double z, double m)
    {
        X(x);
        Y(y);
        Z(z);
        M(m);
    }

    /// <summary>Adds what another accumulator holds.</summary>
    public void Add(in GeoBoundsBuilder other)
    {
        if (!other._started) return;
        Start();
        _xMin = Math.Min(_xMin, other._xMin);
        _xMax = Math.Max(_xMax, other._xMax);
        _yMin = Math.Min(_yMin, other._yMin);
        _yMax = Math.Max(_yMax, other._yMax);
        _zMin = Math.Min(_zMin, other._zMin);
        _zMax = Math.Max(_zMax, other._zMax);
        _mMin = Math.Min(_mMin, other._mMin);
        _mMax = Math.Max(_mMax, other._mMax);
        _types |= other._types;
    }

    internal void Start()
    {
        if (_started) return;
        _xMin = _yMin = _zMin = _mMin = double.PositiveInfinity;
        _xMax = _yMax = _zMax = _mMax = double.NegativeInfinity;
        _started = true;
    }

    private static int Bit(int shape, int dimensions) => (shape - 1) * 4 + dimensions;

    // NaN fails every comparison: it never moves a bound.
    internal void X(double v)
    {
        if (v < _xMin) _xMin = v;
        if (v > _xMax) _xMax = v;
    }

    internal void Y(double v)
    {
        if (v < _yMin) _yMin = v;
        if (v > _yMax) _yMax = v;
    }

    internal void Z(double v)
    {
        if (v < _zMin) _zMin = v;
        if (v > _zMax) _zMax = v;
    }

    internal void M(double v)
    {
        if (v < _mMin) _mMin = v;
        if (v > _mMax) _mMax = v;
    }
}

/// <summary>Bounds of well-known binary geometries (see <see cref="GeoBoundsBuilder"/>).</summary>
public static class WkbBounds
{
    /// <summary>The bounds of a column of geometries (binary, large binary or binary view; nulls skipped).</summary>
    /// <exception cref="ArgumentException">The column is not binary.</exception>
    /// <exception cref="InvalidDataException">A value is not a well-formed geometry (the message names its row).</exception>
    public static GeoBoundsBuilder Of(IArrowArray geometries)
    {
        var bounds = new GeoBoundsBuilder();
        switch (geometries.Data.DataType.TypeId, geometries) // by type: a string array is a binary array too
        {
            case (Apache.Arrow.Types.ArrowTypeId.Binary, BinaryArray binary):
                for (int i = 0; i < binary.Length; i++)
                {
                    if (!binary.IsNull(i)) Add(ref bounds, binary.GetBytes(i, out _), i);
                }
                break;
            case (Apache.Arrow.Types.ArrowTypeId.LargeBinary, LargeBinaryArray large):
                for (int i = 0; i < large.Length; i++)
                {
                    if (!large.IsNull(i)) Add(ref bounds, large.GetBytes(i), i);
                }
                break;
            case (Apache.Arrow.Types.ArrowTypeId.BinaryView, BinaryViewArray view):
                for (int i = 0; i < view.Length; i++)
                {
                    if (!view.IsNull(i)) Add(ref bounds, view.GetBytes(i), i);
                }
                break;
            default:
                throw new ArgumentException($"Geometries are binaries, not {geometries.Data.DataType.Name}.", nameof(geometries));
        }
        return bounds;

        static void Add(ref GeoBoundsBuilder bounds, ReadOnlySpan<byte> wkb, int row)
        {
            try
            {
                bounds.Add(wkb);
            }
            catch (InvalidDataException e)
            {
                throw new InvalidDataException(string.Create(CultureInfo.InvariantCulture, $"Row {row}: {e.Message}"), e);
            }
        }
    }

    /// <summary>The box of one geometry, or null when it has no X or no Y value (an empty geometry).</summary>
    /// <exception cref="InvalidDataException">The bytes are not one well-formed geometry.</exception>
    public static GeoBox? Box(ReadOnlySpan<byte> wkb)
    {
        var bounds = new GeoBoundsBuilder();
        bounds.Add(wkb);
        return bounds.Box;
    }
}

/// <summary>What <see cref="WkbReader"/> reads a geometry into: its paths (a point, a line string, a ring) and their vertices.</summary>
internal interface IWkbSink
{
    void BeginPath(bool ring);

    /// <summary>A vertex; <paramref name="z"/> and <paramref name="m"/> are NaN where the geometry has no such dimension.</summary>
    void Point(double x, double y, double z, double m);

    void EndPath();
}

/// <summary>Reads ISO well-known binary, every count and length checked against the bytes there are.</summary>
internal ref struct WkbReader(ReadOnlySpan<byte> wkb)
{
    /// <summary>Collections nested deeper than this are refused (no real geometry comes near).</summary>
    internal const int MaxDepth = 64;

    private readonly ReadOnlySpan<byte> _wkb = wkb;

    public int Position { readonly get; private set; }

    /// <summary>Reads one geometry into <paramref name="sink"/> (its vertices, path by path); its ISO type code.</summary>
    public int Geometry<TSink>(ref TSink sink, int depth) where TSink : struct, IWkbSink
    {
        if (depth > MaxDepth) throw Damaged($"nests geometries more than {MaxDepth} deep");
        int start = Position;
        bool little = Need(1)[0] switch
        {
            0 => false,
            1 => true,
            var b => throw Damaged($"has byte order {b} at byte {start} (0 or 1 expected)"),
        };
        Position++;
        uint raw = UInt32(little);
        if (raw > 3017 || raw % 1000 is 0 or > 17)
            throw Damaged(raw >= 0x1000_0000
                ? $"has type 0x{raw:X8} at byte {start + 1}: extended (EWKB) flags are not ISO well-known binary"
                : $"has type {raw} at byte {start + 1}, which ISO well-known binary does not define");
        int code = (int)raw;
        int dimensions = code / 1000;
        bool z = dimensions is 1 or 3, m = dimensions is 2 or 3;
        switch ((WkbShape)(code % 1000))
        {
            case WkbShape.Point:
                Path(ref sink, 1, little, z, m, ring: false);
                break;
            case WkbShape.LineString:
                Path(ref sink, Count(little, PointSize(z, m)), little, z, m, ring: false);
                break;
            case WkbShape.Polygon or WkbShape.Triangle:
                int rings = Count(little, 4);
                for (int r = 0; r < rings; r++) Path(ref sink, Count(little, PointSize(z, m)), little, z, m, ring: true);
                break;
            case WkbShape.MultiPoint or WkbShape.MultiLineString or WkbShape.MultiPolygon or WkbShape.GeometryCollection
                or WkbShape.PolyhedralSurface or WkbShape.Tin:
                int parts = Count(little, 5); // each part has at least its byte order and type
                for (int p = 0; p < parts; p++) Geometry(ref sink, depth + 1);
                break;
            default:
                throw Damaged($"is a {(WkbShape)(code % 1000)}: curved geometries are not bounded by their vertices");
        }
        return code;
    }

    private static int PointSize(bool z, bool m) => 8 * (2 + (z ? 1 : 0) + (m ? 1 : 0));

    /// <summary>A point, a line string or a ring: its vertices in order (Z and M NaN where the geometry has none).</summary>
    private void Path<TSink>(ref TSink sink, int count, bool little, bool z, bool m, bool ring) where TSink : struct, IWkbSink
    {
        int size = PointSize(z, m);
        ReadOnlySpan<byte> coordinates = Need((long)count * size);
        Position += count * size;
        sink.BeginPath(ring);
        for (int i = 0; i < coordinates.Length; i += size)
        {
            ReadOnlySpan<byte> point = coordinates.Slice(i, size);
            int next = 16;
            double zv = double.NaN, mv = double.NaN;
            if (z)
            {
                zv = Double(point[next..], little);
                next += 8;
            }
            if (m) mv = Double(point[next..], little);
            sink.Point(Double(point, little), Double(point[8..], little), zv, mv);
        }
        sink.EndPath();
    }

    private static double Double(ReadOnlySpan<byte> at, bool little) =>
        little ? BinaryPrimitives.ReadDoubleLittleEndian(at) : BinaryPrimitives.ReadDoubleBigEndian(at);

    /// <summary>A count of items of at least <paramref name="minSize"/> bytes each, checked against the bytes left.</summary>
    private int Count(bool little, int minSize)
    {
        int at = Position;
        uint count = UInt32(little);
        if (count * minSize > _wkb.Length - Position)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"counts {count} items at byte {at}, more than the {_wkb.Length - Position} bytes left hold"));
        return (int)count;
    }

    private uint UInt32(bool little)
    {
        ReadOnlySpan<byte> bytes = Need(4);
        Position += 4;
        return little ? BinaryPrimitives.ReadUInt32LittleEndian(bytes) : BinaryPrimitives.ReadUInt32BigEndian(bytes);
    }

    private readonly ReadOnlySpan<byte> Need(long length)
    {
        if (length > _wkb.Length - Position)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"is cut short: {length} bytes needed at byte {Position}, {_wkb.Length - Position} left"));
        return _wkb.Slice(Position, (int)length);
    }

    private readonly InvalidDataException Damaged(string what) => new($"The well-known binary geometry {what}.");
}
