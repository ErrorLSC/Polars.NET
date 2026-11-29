using System.Globalization;

namespace Kaminari.Sazanami.Geo;

/// <summary>
/// Accumulates the bounds of GEOGRAPHY values with spherical edges, as S2 (and so SedonaDB / s2geography) bounds
/// them: each edge a great-circle arc (its latitude reaching past its ends where the arc bulges toward a pole, its
/// longitudes the shorter way round; an arc over a pole spans every longitude), each ring's interior the smaller of
/// its two sides (a polygon around a pole reaches it and spans every longitude), longitudes united the way S2 unites
/// intervals on the circle (geometry by geometry, in order), so the box may wrap around the antimeridian (xmin &gt;
/// xmax). Z and M are bounded as values. Coordinates are longitude and latitude in degrees (out of range: the
/// longitude taken round the circle, the latitude held at a pole, as S2 normalizes them).
/// </summary>
public struct GeographyBoundsBuilder : IWkbSink
{
    private const double Degree = Math.PI / 180;
    private const double DblEpsilon = 2.220446049250313e-16; // C's DBL_EPSILON (not double.Epsilon, the least subnormal)

    private GeoBoundsBuilder _values;  // the types, and Z and M
    private LongitudeInterval _lng;    // what was added
    private double _latLo, _latHi;
    private bool _any;

    // The geometry being read: its box (its paths' boxes united in order, as S2 unites its shapes' bounds), and the
    // box of the path being read (a point, a line string, a ring: one S2 rectangle bounder each).
    private LongitudeInterval _gLng, _pLng;
    private double _gLatLo, _gLatHi, _pLatLo, _pLatHi;
    private bool _gAny, _pAny;
    private bool _ring;
    private int _vertices;
    private double _firstX, _firstY, _prevX, _prevY;
    private Vector _first, _prev; // the vertices as unit vectors, each made once
    private double _winding; // degrees of longitude a ring turns around the polar axis
    private double _fan;     // the signed area between the ring and the north pole (steradians)

    /// <summary>The box of what was added (longitudes may wrap: xmin &gt; xmax), or null when nothing had a vertex.</summary>
    public readonly GeoBox? Box
    {
        get
        {
            if (!_any) return null;
            GeoBox? values = _values.Box;
            return new GeoBox(_lng.Lo, _lng.Hi, _latLo, _latHi, values?.ZMin, values?.ZMax, values?.MMin, values?.MMax);
        }
    }

    /// <summary>The types of the geographies added, each once, by code.</summary>
    public readonly WkbType[] Types => _values.Types;

    /// <summary>Whether a geography was added.</summary>
    public readonly bool IsEmpty => _values.IsEmpty;

    /// <summary>Adds one geography in ISO well-known binary.</summary>
    /// <exception cref="InvalidDataException">The bytes are not one well-formed geometry (or hold a curved one).</exception>
    public void Add(ReadOnlySpan<byte> wkb)
    {
        (_gLng, _gLatLo, _gLatHi, _gAny) = (LongitudeInterval.Empty, double.PositiveInfinity, double.NegativeInfinity, false);
        _values.Start();
        var reader = new WkbReader(wkb);
        int code = reader.Geometry(ref this, depth: 0);
        if (reader.Position != wkb.Length)
            throw new InvalidDataException(string.Create(CultureInfo.InvariantCulture, $"The well-known binary geometry ends at byte {reader.Position} of {wkb.Length}: the bytes after it are not part of it."));
        _values.AddType(code);
        if (!_gAny) return;
        _lng = _any ? _lng.Union(_gLng) : _gLng;
        (_latLo, _latHi) = _any ? (Math.Min(_latLo, _gLatLo), Math.Max(_latHi, _gLatHi)) : (_gLatLo, _gLatHi);
        _any = true;
    }

    void IWkbSink.BeginPath(bool ring)
    {
        (_pLng, _pLatLo, _pLatHi, _pAny) = (LongitudeInterval.Empty, double.PositiveInfinity, double.NegativeInfinity, false);
        _ring = ring;
        _vertices = 0;
        _winding = _fan = 0;
    }

    void IWkbSink.Point(double x, double y, double z, double m)
    {
        _values.X(0); // a box for Z and M to be read from
        _values.Y(0);
        _values.Z(z);
        _values.M(m);
        if (double.IsNaN(x) || double.IsNaN(y)) return; // no place on the sphere: no edge to or from it
        // Out of range as S2 normalizes a latitude and longitude (SedonaDB too): the longitude round the circle, the
        // latitude held at a pole.
        if (x is < -180 or > 180) x = Math.IEEERemainder(x, 360);
        y = Math.Clamp(y, -90, 90);
        Vector v = Vector.Of(x, y);
        if (_vertices++ == 0)
        {
            (_firstX, _firstY, _first) = (x, y, v);
            Extend(LongitudeInterval.Point(x), y, y);
        }
        else
        {
            Edge(_prevX, _prevY, _prev, x, y, v);
        }
        (_prevX, _prevY, _prev) = (x, y, v);
    }

    void IWkbSink.EndPath()
    {
        if (_ring && _vertices >= 4) Interior();
        if (!_pAny) return;
        if (_vertices > 1)
        {
            // An edge reaching a pole meets every longitude there (S2's polar closure; a point at a pole keeps its own).
            if (_pLatHi >= 90) (_pLatHi, _pLng) = (90, LongitudeInterval.Full);
            if (_pLatLo <= -90) (_pLatLo, _pLng) = (-90, LongitudeInterval.Full);
        }
        _gLng = _gAny ? _gLng.Union(_pLng) : _pLng;
        _gLatLo = Math.Min(_gLatLo, _pLatLo);
        _gLatHi = Math.Max(_gLatHi, _pLatHi);
        _gAny = true;
    }

    /// <summary>A ring read: its interior (the smaller side) reaching a pole extends its box to it.</summary>
    private void Interior()
    {
        if (_prevX != _firstX || _prevY != _firstY) Edge(_prevX, _prevY, _prev, _firstX, _firstY, _first); // an unclosed ring, closed
        // The interior is the smaller side: does it hold a pole? A ring that turns once around the polar axis has a
        // pole on each side, the north one on the side whose area the fan from the north pole measures; one that does
        // not has both poles on one side, the fan then measuring the other.
        double area = Math.Abs(_fan);
        if (Math.Abs(_winding) > 180)
        {
            if (area < 2 * Math.PI) Extend(LongitudeInterval.Full, _pLatLo, 90);
            else Extend(LongitudeInterval.Full, -90, _pLatHi);
        }
        else if (area > 2 * Math.PI)
        {
            Extend(LongitudeInterval.Full, -90, 90);
        }
    }

    /// <summary>The bounds of the great-circle arc from (ax, ay) to (bx, by), as S2's rectangle bounder takes an edge.</summary>
    private void Edge(double ax, double ay, Vector a, double bx, double by, Vector b)
    {
        if (_ring)
        {
            double d = bx - ax;
            _winding += d > 180 ? d - 360 : d < -180 ? d + 360 : d;
            // Van Oosterom and Strackee: the signed solid angle of the triangle (north pole, a, b).
            double numerator = a.X * b.Y - a.Y * b.X, denominator = 1 + a.Z + b.Z + a.Dot(b);
            if (numerator != 0 || denominator != 0) _fan += 2 * Math.Atan2(numerator, denominator);
        }
        Vector n = (a - b).Cross(a + b); // 2 (a × b), computed robustly
        double norm = n.Norm;
        if (norm < 1.91346e-15)
        {
            // The same point twice, or antipodal points (the arc between them is any half great circle).
            if (a.Dot(b) < 0) Extend(LongitudeInterval.Full, -90, 90);
            else Extend(LongitudeInterval.FromPointPair(ax, bx), Math.Min(ay, by), Math.Max(ay, by));
            return;
        }
        LongitudeInterval lng = LongitudeInterval.FromPointPair(ax, bx);
        if (lng.Length >= 180 - 2 * DblEpsilon / Degree) lng = LongitudeInterval.Full; // half way round: the arc goes over a pole
        double lo = Math.Min(ay, by), hi = Math.Max(ay, by);
        // Where the arc bulges past its ends toward a pole: the great circle's highest point lies between a and b.
        Vector m = n.Cross(new Vector(0, 0, 1));
        double ma = m.Dot(a), mb = m.Dot(b), error = 6.06638e-16 * norm + 6.83174e-31;
        if (ma * mb < 0 || Math.Abs(ma) <= error || Math.Abs(mb) <= error)
        {
            double top = Math.Min(Math.Atan2(Math.Sqrt(n.X * n.X + n.Y * n.Y), Math.Abs(n.Z)) + 3 * DblEpsilon, Math.PI / 2) / Degree;
            if (ma <= error && mb >= -error) hi = Math.Max(hi, top);
            if (mb <= error && ma >= -error) lo = Math.Min(lo, -top);
        }
        Extend(lng, lo, hi);
    }

    private void Extend(LongitudeInterval lng, double lo, double hi)
    {
        _pLng = _pAny ? _pLng.Union(lng) : lng;
        _pLatLo = Math.Min(_pLatLo, lo);
        _pLatHi = Math.Max(_pLatHi, hi);
        _pAny = true;
    }

    private readonly record struct Vector(double X, double Y, double Z)
    {
        public static Vector Of(double lng, double lat)
        {
            var (sinPhi, cosPhi) = Math.SinCos(lat * Degree);
            var (sinTheta, cosTheta) = Math.SinCos(lng * Degree);
            return new(cosPhi * cosTheta, cosPhi * sinTheta, sinPhi);
        }

        public static Vector operator -(Vector a, Vector b) => new(a.X - b.X, a.Y - b.Y, a.Z - b.Z);

        public static Vector operator +(Vector a, Vector b) => new(a.X + b.X, a.Y + b.Y, a.Z + b.Z);

        public Vector Cross(Vector o) => new(Y * o.Z - Z * o.Y, Z * o.X - X * o.Z, X * o.Y - Y * o.X);

        public double Dot(Vector o) => X * o.X + Y * o.Y + Z * o.Z;

        public double Norm => Math.Sqrt(Dot(this));
    }
}

/// <summary>
/// A closed interval of longitudes in degrees on the circle (S2's S1Interval): [lo, hi] going east, inverted (lo &gt;
/// hi) when it crosses the antimeridian; -180 is taken as 180, except in the full interval [-180, 180].
/// </summary>
internal readonly record struct LongitudeInterval(double Lo, double Hi)
{
    public static LongitudeInterval Empty => new(180, -180);

    public static LongitudeInterval Full => new(-180, 180);

    public bool IsFull => Lo == -180 && Hi == 180;

    public bool IsEmpty => Lo == 180 && Hi == -180;

    public bool IsInverted => Lo > Hi;

    /// <summary>How far it reaches east, in degrees (negative when empty).</summary>
    public double Length
    {
        get
        {
            double length = Hi - Lo;
            if (length >= 0) return length;
            length += 360;
            return length > 0 ? length : -1;
        }
    }

    public static LongitudeInterval Point(double x)
    {
        if (x == -180) x = 180;
        return new(x, x);
    }

    /// <summary>The shorter interval holding both (east from the first when they are half way round).</summary>
    public static LongitudeInterval FromPointPair(double a, double b)
    {
        if (a == -180) a = 180;
        if (b == -180) b = 180;
        return PositiveDistance(a, b) <= 180 ? new(a, b) : new(b, a);
    }

    /// <summary>The distance east from a to b, in [0, 360).</summary>
    private static double PositiveDistance(double a, double b)
    {
        double d = b - a;
        return d >= 0 ? d : b + 180 - (a - 180);
    }

    private bool FastContains(double p) => IsInverted ? (p >= Lo || p <= Hi) && !IsEmpty : p >= Lo && p <= Hi;

    private bool Contains(LongitudeInterval y) => IsInverted
        ? y.IsInverted ? y.Lo >= Lo && y.Hi <= Hi : (y.Lo >= Lo || y.Hi <= Hi) && !IsEmpty
        : y.IsInverted ? IsFull || y.IsEmpty : y.Lo >= Lo && y.Hi <= Hi;

    /// <summary>The smallest interval holding both, as S2 makes it (the shorter gap between them bridged).</summary>
    public LongitudeInterval Union(LongitudeInterval y)
    {
        if (y.IsEmpty) return this;
        if (FastContains(y.Lo))
        {
            if (FastContains(y.Hi)) return Contains(y) ? this : Full; // y covers what this lacks
            return new(Lo, y.Hi);
        }
        if (FastContains(y.Hi)) return new(y.Lo, Hi);
        if (IsEmpty || y.FastContains(Lo)) return y;
        double dlo = PositiveDistance(y.Hi, Lo), dhi = PositiveDistance(Hi, y.Lo);
        return dlo < dhi ? new(y.Lo, Hi) : new(Lo, y.Hi);
    }
}
