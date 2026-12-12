using System.Buffers.Binary;
using System.Globalization;
using Kaminari.Sazanami.Data.Mapping;

namespace Kaminari.Sazanami.Geo;

/// <summary>
/// One geometry in ISO well-known binary as a member of a row (a GEOMETRY or GEOGRAPHY column, or any column of
/// well-known binaries): rows read with <c>ReadRows</c> point into their batch (nothing copied, nothing allocated per
/// row) and are readable until the reader moves past that batch, after which reading throws
/// <see cref="ObjectDisposedException"/>; <see cref="Copy"/> keeps a value; rows read with <c>ReadList</c> stay
/// readable (each batch's values copied once). <c>default</c> holds no geometry.
/// </summary>
/// <remarks>The CRS and edges belong to the column, not to the value (<see cref="GeometryAttribute"/>, <see cref="GeographyAttribute"/>).</remarks>
public readonly struct Wkb : IEquatable<Wkb>
{
    // A batch's values and the row (borrowed or kept), or the bytes themselves (a copy).
    private readonly object? _owner;
    private readonly int _row;

    /// <summary>A copy of the well-known binary of one geometry (one array), checked whole.</summary>
    /// <exception cref="InvalidDataException">The bytes are not one well-formed ISO well-known binary geometry.</exception>
    public Wkb(ReadOnlySpan<byte> wkb)
    {
        new GeoBoundsBuilder().Add(wkb); // checks it whole
        _owner = wkb.ToArray();
    }

    /// <summary>Row <paramref name="row"/> of a batch's values (read from a file, not checked: reading them checks them).</summary>
    internal Wkb(BorrowedValues values, int row) => (_owner, _row) = (values, row);

    /// <summary>Whether this holds a geometry (false for <c>default</c>).</summary>
    public bool HasValue => _owner is not null;

    /// <summary>The well-known binary (empty for <c>default</c>).</summary>
    /// <exception cref="ObjectDisposedException">The value pointed into a batch the reader has freed.</exception>
    public ReadOnlySpan<byte> Bytes => _owner switch
    {
        BorrowedValues values => values.Value(_row),
        byte[] bytes => bytes,
        _ => [],
    };

    /// <summary>The geometry's type, from its header.</summary>
    /// <exception cref="InvalidDataException">The header is not an ISO well-known binary one (or this holds no geometry).</exception>
    public WkbType Type
    {
        get
        {
            ReadOnlySpan<byte> b = Bytes;
            if (b.Length < 5 || b[0] > 1) throw new InvalidDataException("The bytes do not start a well-known binary geometry (a byte order of 0 or 1, then a type).");
            uint code = b[0] == 1 ? BinaryPrimitives.ReadUInt32LittleEndian(b[1..]) : BinaryPrimitives.ReadUInt32BigEndian(b[1..]);
            return code <= int.MaxValue && WkbType.TryFromCode((int)code, out WkbType type)
                ? type
                : throw new InvalidDataException(string.Create(CultureInfo.InvariantCulture, $"The well-known binary type {code} is not one ISO defines."));
        }
    }

    /// <summary>The box of the geometry's vertices, or null when it has none (an empty geometry).</summary>
    /// <exception cref="InvalidDataException">The bytes are not one well-formed geometry (or this holds no geometry).</exception>
    public GeoBox? Bounds => WkbBounds.Box(Bytes);

    /// <summary>A copy that stays readable whatever happens to the batch this one came from (one array).</summary>
    public Wkb Copy() => _owner is BorrowedValues ? new Wkb(Bytes.ToArray()) : this;

    private Wkb(byte[] bytes) => _owner = bytes;

    /// <summary>The type and size, or a note of what is wrong.</summary>
    public override string ToString()
    {
        if (!HasValue) return "(no geometry)";
        try
        {
            return string.Create(CultureInfo.InvariantCulture, $"{Type} ({Bytes.Length} bytes of well-known binary)");
        }
        catch (Exception e) when (e is InvalidDataException or ObjectDisposedException)
        {
            return $"(no well-known binary geometry: {e.Message})";
        }
    }

    /// <summary>Whether both hold the same bytes.</summary>
    public bool Equals(Wkb other) => HasValue == other.HasValue && Bytes.SequenceEqual(other.Bytes);

    public override bool Equals(object? obj) => obj is Wkb other && Equals(other);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.AddBytes(Bytes);
        return hash.ToHashCode();
    }

    public static bool operator ==(Wkb left, Wkb right) => left.Equals(right);

    public static bool operator !=(Wkb left, Wkb right) => !left.Equals(right);
}

/// <summary>
/// Writes a <see cref="Wkb"/> member as a GEOMETRY column of the CRS given (without the attribute: OGC:CRS84,
/// longitude and latitude on WGS 84).
/// </summary>
/// <param name="crs">
/// The CRS as Parquet writes it: <c>srid:N</c>, an authority code such as <c>EPSG:4326</c> or <c>OGC:CRS84</c>, or a
/// PROJJSON object (inline JSON); null: OGC:CRS84.
/// </param>
[AttributeUsage(AttributeTargets.Property)]
public sealed class GeometryAttribute(string? crs = null) : Attribute
{
    /// <inheritdoc cref="GeometryAttribute(string?)" path="/param[@name='crs']"/>
    public string? Crs { get; } = crs;
}

/// <summary>
/// Writes a <see cref="Wkb"/> member as a GEOGRAPHY column: the CRS given (geographic; without one OGC:CRS84) and
/// edges interpolated by <see cref="Edges"/> (<c>spherical</c> by default; <c>vincenty</c>, <c>thomas</c>,
/// <c>andoyer</c>, <c>karney</c>).
/// </summary>
/// <param name="crs">The CRS as Parquet writes it (see <see cref="GeometryAttribute"/>); null: OGC:CRS84.</param>
[AttributeUsage(AttributeTargets.Property)]
public sealed class GeographyAttribute(string? crs = null) : Attribute
{
    /// <inheritdoc cref="GeographyAttribute(string?)" path="/param[@name='crs']"/>
    public string? Crs { get; } = crs;

    /// <summary>How edges between vertices are interpolated.</summary>
    public string Edges { get; init; } = "spherical";
}
