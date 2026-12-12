using System.Text.Json.Nodes;
using Kaminari.Sazanami.Geo;

namespace Sazanami.Tests;

/// <summary><see cref="GeoArrowWkb.Metadata"/>: the members GeoArrow defines, JSON CRS values written as values.</summary>
public class GeoArrowWkbTests
{
    private static void AssertJson(string expected, string actual) =>
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(expected), JsonNode.Parse(actual)), $"expected {expected}, got {actual}");

    [Fact]
    public void Members_AreWrittenWhenGiven()
    {
        AssertJson("{}", GeoArrowWkb.Metadata(null, null));
        AssertJson("""{"edges":"spherical"}""", GeoArrowWkb.Metadata(null, "spherical"));
        AssertJson("""{"crs":"OGC:CRS84","crs_type":"authority_code"}""", GeoArrowWkb.Metadata(GeoCrs.Crs84, null));
        AssertJson("""{"crs":"5070","crs_type":"srid","edges":"karney"}""", GeoArrowWkb.Metadata(new GeoCrs("5070", GeoCrs.SridType), "karney"));
        AssertJson("""{"crs":"日本測地系 \"JGD2011\""}""", GeoArrowWkb.Metadata(new GeoCrs("日本測地系 \"JGD2011\""), null));
    }

    [Fact]
    public void Metadata_ParsesBack()
    {
        Assert.Equal((null, null), GeoArrowWkb.Parse(null));
        Assert.Equal((null, null), GeoArrowWkb.Parse(" "));
        Assert.Equal((null, null), GeoArrowWkb.Parse("""{"crs":null,"edges":"planar"}"""));
        Assert.Equal((new GeoCrs("5070", GeoCrs.SridType), "karney"), GeoArrowWkb.Parse("""{"crs":"5070","crs_type":"srid","edges":"karney"}"""));
        var (crs, edges) = GeoArrowWkb.Parse("""{"crs":{"id":{"code":6668}},"crs_type":"projjson"}""");
        Assert.Equal(new GeoCrs("""{"id":{"code":6668}}""", GeoCrs.ProjJsonType, IsJson: true), crs);
        Assert.Null(edges);
        Assert.Throws<FormatException>(() => GeoArrowWkb.Parse("{bad"));
        Assert.Throws<FormatException>(() => GeoArrowWkb.Parse("[1]"));
        Assert.Throws<FormatException>(() => GeoArrowWkb.Parse("""{"crs":5}"""));
        Assert.Throws<FormatException>(() => GeoArrowWkb.Parse("""{"crs_type":1}"""));
        Assert.Throws<FormatException>(() => GeoArrowWkb.Parse("""{"edges":true}"""));
        Assert.Throws<FormatException>(() => GeoArrowWkb.Parse("""{"crs":"a"} x"""));          // text after the object
        Assert.Throws<FormatException>(() => GeoArrowWkb.Parse("""{"crs":"\uD800"}"""));       // a lone surrogate (was an InvalidOperationException)
        Assert.Throws<FormatException>(() => GeoArrowWkb.Parse("""{"crs_type":null}"""));
        Assert.Equal((new GeoCrs("b"), null), GeoArrowWkb.Parse("""{"crs":"a","crs":"b","edges":null}""")); // the last of a member given twice
    }

    [Fact]
    public void JsonCrs_IsAValue_UnlessItIsNotJson()
    {
        AssertJson("""{"crs":{"type":"GeographicCRS","id":{"code":6668}},"crs_type":"projjson"}""",
            GeoArrowWkb.Metadata(new GeoCrs("""{"type":"GeographicCRS","id":{"code":6668}}""", GeoCrs.ProjJsonType, IsJson: true), null));
        AssertJson("""{"crs":"{not json"}""", GeoArrowWkb.Metadata(new GeoCrs("{not json", IsJson: true), null));
        Assert.True(GeoArrowWkb.IsJson("""{"a":[1,2]}"""));
        Assert.False(GeoArrowWkb.IsJson("""{"a":1} trailing"""));
        Assert.True(GeoArrowWkb.IsJson(new string('[', 64) + new string(']', 64)));
        Assert.False(GeoArrowWkb.IsJson(new string('[', 65) + new string(']', 65))); // deeper than a JSON document reader reads
        Assert.False(GeoArrowWkb.IsJson(""));
    }
}
