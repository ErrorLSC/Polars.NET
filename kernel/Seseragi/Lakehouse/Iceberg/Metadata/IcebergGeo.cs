using Kaminari.Sazanami.Geo;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>
/// Geometry and geography columns between Iceberg and GeoArrow (<c>geoarrow.wkb</c>): the CRS (Iceberg's default
/// <c>OGC:CRS84</c> when a type names none; <c>srid:N</c> an SRID; any other text as it is) and a geography's edges
/// (its algorithm, <c>spherical</c> by default); a geometry's edges are planar. A <c>projjson:</c> CRS names a table
/// property, which a data file does not carry: such columns are not written.
/// </summary>
internal static class IcebergGeo
{
    /// <summary>The CRS a type that names none has.</summary>
    public const string DefaultCrs = "OGC:CRS84";

    /// <summary>The algorithm a geography that names none has.</summary>
    public const string DefaultAlgorithm = "spherical";

    /// <summary>The <c>geoarrow.wkb</c> extension metadata of a geometry or geography type.</summary>
    public static string ExtensionMetadata(IcebergPrimitive type)
    {
        string crs = type.Crs ?? DefaultCrs;
        GeoCrs geo = crs.StartsWith("srid:", StringComparison.OrdinalIgnoreCase) ? new GeoCrs(crs["srid:".Length..], GeoCrs.SridType)
            : crs == DefaultCrs ? GeoCrs.Crs84
            : new GeoCrs(crs);
        return GeoArrowWkb.Metadata(geo, type.Kind == PrimitiveKind.Geography ? type.Algorithm ?? DefaultAlgorithm : null);
    }

    /// <summary>
    /// The Iceberg type of a <c>geoarrow.wkb</c> column: a geography when its metadata names edges (their algorithm), a
    /// geometry else; its CRS null when the metadata names none.
    /// </summary>
    /// <exception cref="IcebergException">The metadata is not GeoArrow's, its CRS is a PROJJSON object (Iceberg names a
    /// CRS, never holds one), or its edges are none of Iceberg's algorithms.</exception>
    public static IcebergPrimitive OfExtension(string? metadata, string column)
    {
        GeoCrs? crs;
        string? edges;
        try
        {
            (crs, edges) = GeoArrowWkb.Parse(metadata);
        }
        catch (FormatException e)
        {
            throw new IcebergException($"The column '{column}' is a geoarrow.wkb column whose metadata cannot be read: {e.Message}", e);
        }
        string? text = crs switch
        {
            null => null,
            { IsJson: true } => throw new IcebergException($"The column '{column}' names its CRS by a PROJJSON object, which an Iceberg type does not hold: "
                                                          + "name the CRS by a code (OGC:CRS84, EPSG:4326, srid:4326)."),
            // An SRID (GeoArrow's crs_type srid holds the number; a value that spells srid: already is taken as it is).
            { CrsType: GeoCrs.SridType } => crs.Value.StartsWith("srid:", StringComparison.OrdinalIgnoreCase) ? crs.Value : "srid:" + crs.Value,
            _ => crs.Value,
        };
        if (edges is null) return new IcebergPrimitive(PrimitiveKind.Geometry, Crs: text);
        string algorithm = edges.ToLowerInvariant();
        if (algorithm is not ("spherical" or "vincenty" or "thomas" or "andoyer" or "karney"))
            throw new IcebergException($"The column '{column}' has edges '{edges}', which is none of Iceberg's geography algorithms (spherical, vincenty, thomas, andoyer, karney).");
        return new IcebergPrimitive(PrimitiveKind.Geography, Crs: text, Algorithm: algorithm);
    }

    /// <summary>A type with Iceberg's defaults written out (as Java writes a new column's type: <c>geometry(OGC:CRS84)</c>, <c>geography(OGC:CRS84, spherical)</c>), at any depth.</summary>
    public static IcebergType WithDefaults(IcebergType type) => type switch
    {
        IcebergPrimitive { Kind: PrimitiveKind.Geometry } p => p with { Crs = p.Crs ?? DefaultCrs },
        IcebergPrimitive { Kind: PrimitiveKind.Geography } p => p with { Crs = p.Crs ?? DefaultCrs, Algorithm = p.Algorithm ?? DefaultAlgorithm },
        IcebergStruct s => new IcebergStruct([.. s.Fields.Select(static f => f with { Type = WithDefaults(f.Type) })]),
        IcebergList l => l with { Element = WithDefaults(l.Element) },
        IcebergMap m => m with { Key = WithDefaults(m.Key), Value = WithDefaults(m.Value) },
        _ => type,
    };

    /// <summary>
    /// Whether values of a geometry or geography column (<paramref name="data"/>, its CRS null when it names none) are
    /// the table's column's: the same kind, edges and CRS (a CRS not named is taken as the table's).
    /// </summary>
    public static bool Fits(IcebergPrimitive data, IcebergPrimitive table) =>
        data.Kind == table.Kind
        && (data.Crs is null || string.Equals(data.Crs, table.Crs ?? DefaultCrs, StringComparison.OrdinalIgnoreCase))
        && (data.Kind != PrimitiveKind.Geography || (data.Algorithm ?? DefaultAlgorithm) == (table.Algorithm ?? DefaultAlgorithm));

    /// <summary>Refuses a type holding a CRS a data file cannot carry (<c>projjson:</c>, which names a table property).</summary>
    /// <exception cref="IcebergException">Such a CRS.</exception>
    public static void CheckWritable(IcebergType type, string column)
    {
        switch (type)
        {
            case IcebergPrimitive { Kind: PrimitiveKind.Geometry or PrimitiveKind.Geography, Crs: { } crs } p when crs.StartsWith("projjson:", StringComparison.OrdinalIgnoreCase):
                throw new IcebergException($"The column '{column}' is of type {p}, whose CRS is a PROJJSON definition in a table property; this writer "
                                           + "does not write such columns.");
            case IcebergStruct s:
                foreach (IcebergField f in s.Fields) CheckWritable(f.Type, $"{column}.{f.Name}");
                break;
            case IcebergList l:
                CheckWritable(l.Element, column + ".element");
                break;
            case IcebergMap m:
                CheckWritable(m.Key, column + ".key");
                CheckWritable(m.Value, column + ".value");
                break;
        }
    }
}
