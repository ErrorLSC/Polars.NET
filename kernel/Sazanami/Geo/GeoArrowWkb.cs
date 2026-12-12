using System.Buffers;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Kaminari.Sazanami.Json;

namespace Kaminari.Sazanami.Geo;

/// <summary>
/// A coordinate reference system as GeoArrow extension metadata carries it: a string (an authority code such as
/// <c>OGC:CRS84</c>, an SRID, WKT2, …) or a PROJJSON object, with the optional <c>crs_type</c> that says which.
/// </summary>
/// <param name="Value">The CRS text: the string itself, or the JSON text of an object when <paramref name="IsJson"/>.</param>
/// <param name="CrsType">The GeoArrow <c>crs_type</c> (<see cref="ProjJsonType"/>, <see cref="AuthorityCodeType"/>,
/// <see cref="SridType"/>, <see cref="Wkt2Type"/>), or null when not stated.</param>
/// <param name="IsJson">Whether <paramref name="Value"/> is JSON text, written into the metadata as a value of its own
/// (text that is not valid JSON is written as a string instead).</param>
public sealed record GeoCrs(string Value, string? CrsType = null, bool IsJson = false)
{
    /// <summary>The <c>crs_type</c> of a PROJJSON object.</summary>
    public const string ProjJsonType = "projjson";

    /// <summary>The <c>crs_type</c> of an authority code such as <c>EPSG:4326</c>.</summary>
    public const string AuthorityCodeType = "authority_code";

    /// <summary>The <c>crs_type</c> of a spatial reference identifier.</summary>
    public const string SridType = "srid";

    /// <summary>The <c>crs_type</c> of WKT2 text.</summary>
    public const string Wkt2Type = "wkt2:2019";

    /// <summary>OGC:CRS84 (longitude, latitude on WGS 84), the CRS of a column that names none.</summary>
    public static GeoCrs Crs84 { get; } = new("OGC:CRS84", AuthorityCodeType);
}

/// <summary>
/// The GeoArrow <c>geoarrow.wkb</c> extension: a binary column of well-known binary geometries, its metadata a JSON
/// object with an optional <c>crs</c> (absent: not known), <c>crs_type</c> and <c>edges</c> (absent: planar; for
/// example <c>spherical</c>).
/// </summary>
public static class GeoArrowWkb
{
    /// <summary>The extension name.</summary>
    public const string ExtensionName = "geoarrow.wkb";

    /// <summary>The field-metadata key of an extension name.</summary>
    public const string NameKey = "ARROW:extension:name";

    /// <summary>The field-metadata key of an extension's metadata.</summary>
    public const string MetadataKey = "ARROW:extension:metadata";

    private static readonly JsonWriterOptions WriterOptions = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    /// <summary>
    /// The CRS of a Parquet GEOMETRY / GEOGRAPHY <c>crs</c>, as Arrow C++ maps it: none is OGC:CRS84; <c>srid:N</c>
    /// an SRID (the prefix in any case: Spark writes <c>SRID:0</c>); a JSON object written inline that object
    /// (PROJJSON); any other text a string (an authority code such as <c>EPSG:4326</c>). A <c>projjson:key</c> names
    /// a key of the file's metadata, which only the file resolves: it is returned as text.
    /// </summary>
    public static GeoCrs FromParquet(string? crs) => crs switch
    {
        null or "" => GeoCrs.Crs84,
        _ when crs.StartsWith("srid:", StringComparison.OrdinalIgnoreCase) => new(crs["srid:".Length..], GeoCrs.SridType),
        _ when crs.TrimStart().StartsWith('{') && IsJson(crs) => new(crs, IsJson: true),
        _ => new(crs),
    };

    /// <summary>The extension metadata (compact JSON) of a CRS (null: not known) and edges (null: planar).</summary>
    public static string Metadata(GeoCrs? crs, string? edges)
    {
        var buffer = new ArrayBufferWriter<byte>(64);
        using (var writer = new Utf8JsonWriter(buffer, WriterOptions))
        {
            writer.WriteStartObject();
            if (crs is not null)
            {
                writer.WritePropertyName("crs"u8);
                if (crs.IsJson && IsJson(crs.Value)) writer.WriteRawValue(crs.Value, skipInputValidation: true);
                else writer.WriteStringValue(crs.Value);
                if (crs.CrsType is { } type) writer.WriteString("crs_type"u8, type);
            }
            if (edges is not null) writer.WriteString("edges"u8, edges);
            writer.WriteEndObject();
        }
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>
    /// The CRS and edges of extension metadata (null or empty: neither). A <c>crs</c> object is JSON text
    /// (<see cref="GeoCrs.IsJson"/>); <c>edges</c> other than <c>planar</c> are returned as they are.
    /// </summary>
    /// <exception cref="FormatException">The metadata is not a JSON object, or its members are not of their types.</exception>
    public static (GeoCrs? Crs, string? Edges) Parse(string? metadata)
    {
        if (string.IsNullOrWhiteSpace(metadata)) return (null, null);
        try
        {
            return JsonFields.ReadText(metadata, static json =>
            {
                Span<JsonSlot> f = stackalloc JsonSlot[3];
                if (!JsonFields.TryObject(json, MetadataFields, f, MaxJsonDepth)) throw new FormatException("The geoarrow.wkb metadata is not a JSON object.");
                string? type = !f[0].IsPresent ? null
                    : f[0].Type == JsonTokenType.String ? JsonFields.String(json, f[0], "crs_type") : throw new FormatException("The geoarrow.wkb crs_type is not a string.");
                GeoCrs? crs = f[1].Type switch
                {
                    JsonTokenType.None or JsonTokenType.Null => null,
                    JsonTokenType.String => new GeoCrs(JsonFields.String(json, f[1], "crs")!, type),
                    JsonTokenType.StartObject => new GeoCrs(Encoding.UTF8.GetString(JsonFields.Text(json, f[1])), type, IsJson: true),
                    _ => throw new FormatException("The geoarrow.wkb crs is neither a string nor an object."),
                };
                string? edges = !f[2].HasValue ? null
                    : f[2].Type == JsonTokenType.String ? JsonFields.String(json, f[2], "edges") : throw new FormatException("The geoarrow.wkb edges is not a string.");
                return (crs, edges is "planar" ? null : edges);
            });
        }
        catch (JsonSyntaxException e)
        {
            throw new FormatException($"The geoarrow.wkb metadata is not JSON: {e.Message}", e);
        }
    }

    private static readonly byte[][] MetadataFields = JsonFields.Names("crs_type", "crs", "edges");

    /// <summary>The deepest JSON read (a JSON document reader's limit, as other readers of the metadata take it).</summary>
    private const int MaxJsonDepth = 64;

    /// <summary>Whether <paramref name="text"/> is one complete JSON value (nested at most 64 levels).</summary>
    public static bool IsJson(string text)
    {
        try
        {
            JsonFields.ReadText(text, static json => JsonFields.Root(json, MaxJsonDepth));
            return true;
        }
        catch (JsonSyntaxException)
        {
            return false;
        }
    }
}
