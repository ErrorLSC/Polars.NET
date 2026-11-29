namespace Kaminari.Sazanami.Geo;

/// <summary>
/// A bounding box of geometries: the least and greatest X and Y, and of Z and M when the geometries have them (each
/// pair null when not). For X alone the least may be greater than the greatest: the box then wraps around the
/// antimeridian and holds every X at or above <see cref="XMin"/> or at or below <see cref="XMax"/> (as Parquet's
/// <c>BoundingBox</c> of a GEOGRAPHY may).
/// </summary>
/// <param name="XMin">The least X (westernmost longitude).</param>
/// <param name="XMax">The greatest X (easternmost longitude); less than <paramref name="XMin"/> when the box wraps.</param>
/// <param name="YMin">The least Y (southernmost latitude).</param>
/// <param name="YMax">The greatest Y (northernmost latitude).</param>
/// <param name="ZMin">The least Z, or null when no geometry has a Z value.</param>
/// <param name="ZMax">The greatest Z, or null.</param>
/// <param name="MMin">The least M, or null when no geometry has an M value.</param>
/// <param name="MMax">The greatest M, or null.</param>
public readonly record struct GeoBox(double XMin, double XMax, double YMin, double YMax,
    double? ZMin = null, double? ZMax = null, double? MMin = null, double? MMax = null)
{
    /// <summary>Whether the box wraps around the antimeridian (<see cref="XMin"/> greater than <see cref="XMax"/>).</summary>
    public bool WrapsX => XMin > XMax;

    /// <summary>
    /// Whether the boxes share a point: their X ranges (either may wrap), Y ranges and, where both have them, Z and M
    /// ranges overlap (edges included). A bound that is NaN says nothing: it overlaps everything.
    /// </summary>
    public bool Intersects(GeoBox other) =>
        XOverlaps(other) && Overlaps(YMin, YMax, other.YMin, other.YMax)
        && (ZMin is not { } zMin || ZMax is not { } zMax || other.ZMin is not { } oZMin || other.ZMax is not { } oZMax || Overlaps(zMin, zMax, oZMin, oZMax))
        && (MMin is not { } mMin || MMax is not { } mMax || other.MMin is not { } oMMin || other.MMax is not { } oMMax || Overlaps(mMin, mMax, oMMin, oMMax));

    private bool XOverlaps(GeoBox other) => (WrapsX, other.WrapsX) switch
    {
        (false, false) => Overlaps(XMin, XMax, other.XMin, other.XMax),
        (true, true) => true, // both hold the antimeridian
        (true, false) => !(other.XMax < XMin) || !(other.XMin > XMax), // other reaches [XMin, +∞) or (-∞, XMax]
        (false, true) => !(XMax < other.XMin) || !(XMin > other.XMax),
    };

    // Written as negations so that a NaN bound overlaps.
    private static bool Overlaps(double aMin, double aMax, double bMin, double bMax) => !(aMax < bMin) && !(bMax < aMin);
}
