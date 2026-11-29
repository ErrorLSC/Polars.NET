using System.Text.Json;
using Kaminari.Sazanami.Geo;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Kaminari.Seseragi.Files.Parquet.Schema;

/// <summary>
/// What a file's key-value metadata says of its geospatial columns, for <see cref="ArrowMapping"/> to tag them
/// <c>geoarrow.wkb</c>: the PROJJSON values its GEOMETRY / GEOGRAPHY columns name (<c>projjson:key</c>), and the
/// columns its GeoParquet 1.x <c>geo</c> key lists in WKB, by top-level position (renaming keeps positions). Null
/// for a file that has neither, as most have.
/// </summary>
internal sealed class GeoColumns
{
    /// <summary>The key of GeoParquet's file metadata.</summary>
    public const string GeoParquetKey = "geo";

    private const string SridPrefix = "srid:", ProjJsonPrefix = "projjson:";

    private readonly Dictionary<string, string> _projJson;
    private readonly string?[] _geoParquet;

    private GeoColumns(Dictionary<string, string> projJson, string?[] geoParquet, string identity)
    {
        _projJson = projJson;
        _geoParquet = geoParquet;
        Identity = identity;
    }

    /// <summary>What decides the tags, as text: files with equal identities tag their columns alike.</summary>
    public string Identity { get; }

    /// <summary>Whether a footer may have anything for this: a GEOMETRY / GEOGRAPHY column naming a PROJJSON key, or a <c>geo</c> key.</summary>
    public static bool Relevant(SchemaElement[] elements, KeyValue[]? keyValues)
    {
        if (keyValues is not null && Array.Exists(keyValues, static kv => kv.Key == GeoParquetKey)) return true;
        foreach (SchemaElement e in elements)
        {
            if (e.LogicalType is { Kind: LogicalTypeKind.Geometry or LogicalTypeKind.Geography, Crs: { } crs }
                && crs.StartsWith(ProjJsonPrefix, StringComparison.Ordinal)) return true;
        }
        return false;
    }

    /// <summary>The geospatial metadata of a footer, or null when it has none (see <see cref="Relevant"/>).</summary>
    public static GeoColumns? Of(SchemaElement[] elements, KeyValue[]? keyValues)
    {
        if (!Relevant(elements, keyValues)) return null;
        Dictionary<string, string> projJson = new(StringComparer.Ordinal);
        foreach (SchemaElement e in elements)
        {
            if (e.LogicalType is { Kind: LogicalTypeKind.Geometry or LogicalTypeKind.Geography, Crs: { } crs }
                && crs.StartsWith(ProjJsonPrefix, StringComparison.Ordinal)
                && Last(keyValues, crs[ProjJsonPrefix.Length..]) is { } value)
                projJson[crs[ProjJsonPrefix.Length..]] = value;
        }
        string? geo = Last(keyValues, GeoParquetKey);
        string?[] columns = geo is null ? [] : GeoParquetColumns(elements, geo);
        if (projJson.Count == 0 && Array.TrueForAll(columns, static c => c is null)) return null;
        string identity = string.Join('\u0001', [.. projJson.OrderBy(static p => p.Key, StringComparer.Ordinal).Select(static p => $"{p.Key}\u0002{p.Value}"),
            .. columns.Select(static c => c ?? "")]);
        return new GeoColumns(projJson, columns, identity);
    }

    /// <summary>
    /// The <c>geoarrow.wkb</c> metadata of a GEOMETRY or GEOGRAPHY element, or null for any other. The CRS maps as
    /// Arrow C++ maps it: none is OGC:CRS84; <c>srid:N</c> an SRID (the prefix in any case: Spark writes
    /// <c>SRID:0</c>); <c>projjson:key</c> the PROJJSON value of that key (the text itself when the file has no such
    /// key); a JSON object written inline that object; any other text a string. A geography's edges are its
    /// algorithm (spherical when it names none).
    /// </summary>
    public static string? Native(SchemaElement e, GeoColumns? geo)
    {
        if (e.LogicalType is not { Kind: LogicalTypeKind.Geometry or LogicalTypeKind.Geography } logical) return null;
        string? crs = logical.Crs;
        GeoCrs mapped = crs switch
        {
            null or "" => GeoCrs.Crs84,
            _ when crs.StartsWith(SridPrefix, StringComparison.OrdinalIgnoreCase) => new(crs[SridPrefix.Length..], GeoCrs.SridType),
            _ when crs.StartsWith(ProjJsonPrefix, StringComparison.Ordinal) && geo is not null
                   && geo._projJson.TryGetValue(crs[ProjJsonPrefix.Length..], out string? json) && GeoArrowWkb.IsJson(json) =>
                new(json, GeoCrs.ProjJsonType, IsJson: true),
            _ when crs.TrimStart().StartsWith('{') && GeoArrowWkb.IsJson(crs) => new(crs, IsJson: true),
            _ => new(crs),
        };
        string? edges = logical.Kind == LogicalTypeKind.Geography ? Edges(logical.Algorithm ?? EdgeInterpolationAlgorithm.Spherical) : null;
        return GeoArrowWkb.Metadata(mapped, edges);
    }

    /// <summary>The <c>geoarrow.wkb</c> metadata GeoParquet gives top-level column <paramref name="column"/>, or null.</summary>
    public string? GeoParquet(int column) => (uint)column < (uint)_geoParquet.Length ? _geoParquet[column] : null;

    private static string Edges(EdgeInterpolationAlgorithm algorithm) => algorithm switch
    {
        EdgeInterpolationAlgorithm.Spherical => "spherical",
        EdgeInterpolationAlgorithm.Vincenty => "vincenty",
        EdgeInterpolationAlgorithm.Thomas => "thomas",
        EdgeInterpolationAlgorithm.Andoyer => "andoyer",
        EdgeInterpolationAlgorithm.Karney => "karney",
        _ => "spherical",
    };

    private static string? Last(KeyValue[]? keyValues, string key)
    {
        if (keyValues is null) return null;
        for (int i = keyValues.Length - 1; i >= 0; i--)
        {
            if (keyValues[i].Key == key) return keyValues[i].Value;
        }
        return null;
    }

    /// <summary>
    /// The metadata of each top-level column GeoParquet (1.0 / 1.1) lists in WKB: its <c>crs</c> (absent: OGC:CRS84;
    /// null: not known; a PROJJSON object) and <c>edges</c> (<c>spherical</c>, else planar). Other encodings (1.1's
    /// native GeoArrow layouts) are not tagged, nor is anything of metadata that is not valid JSON.
    /// </summary>
    private static string?[] GeoParquetColumns(SchemaElement[] elements, string json)
    {
        string[] names = TopLevelNames(elements);
        var tags = new string?[names.Length];
        try
        {
            using var document = JsonDocument.Parse(json);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty("columns"u8, out JsonElement columns) || columns.ValueKind != JsonValueKind.Object)
                return tags;
            foreach (JsonProperty column in columns.EnumerateObject())
            {
                int at = Array.IndexOf(names, column.Name);
                if (at < 0 || column.Value.ValueKind != JsonValueKind.Object) continue;
                JsonElement spec = column.Value;
                if (!spec.TryGetProperty("encoding"u8, out JsonElement encoding) || encoding.ValueKind != JsonValueKind.String
                    || !string.Equals(encoding.GetString(), "WKB", StringComparison.OrdinalIgnoreCase)) continue;
                GeoCrs? crs = !spec.TryGetProperty("crs"u8, out JsonElement c) ? GeoCrs.Crs84 : c.ValueKind switch
                {
                    JsonValueKind.Null => null,
                    JsonValueKind.Object => new GeoCrs(c.GetRawText(), GeoCrs.ProjJsonType, IsJson: true),
                    JsonValueKind.String => new GeoCrs(c.GetString()!),
                    _ => GeoCrs.Crs84,
                };
                string? edges = spec.TryGetProperty("edges"u8, out JsonElement e) && e.ValueKind == JsonValueKind.String
                                && e.GetString() == "spherical" ? "spherical" : null;
                tags[at] = GeoArrowWkb.Metadata(crs, edges);
            }
        }
        catch (JsonException)
        {
            // GeoParquet metadata a writer damaged: the columns stay plain binaries
        }
        return tags;
    }

    /// <summary>The names of the root's children, in order (the elements are depth first).</summary>
    private static string[] TopLevelNames(SchemaElement[] elements)
    {
        if (elements.Length == 0) return [];
        int count = elements[0].NumChildren ?? 0;
        var names = new List<string>(count);
        int at = 1;
        for (int i = 0; i < count && at < elements.Length; i++)
        {
            names.Add(elements[at].Name);
            at = Skip(elements, at);
        }
        return [.. names];

        static int Skip(SchemaElement[] elements, int at)
        {
            int pending = 1;
            while (pending > 0 && at < elements.Length)
            {
                pending += (elements[at].NumChildren ?? 0) - 1;
                at++;
            }
            return at;
        }
    }
}
