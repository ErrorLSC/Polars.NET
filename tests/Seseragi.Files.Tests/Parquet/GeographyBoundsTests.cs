using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Geo;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="GeographyBoundsBuilder"/> against SedonaDB 0.5 (s2geography): the bounding box and types of every row
/// group of its GEOGRAPHY files (one geometry per row group, and groups of ten near one longitude), recomputed from the
/// values, equal what SedonaDB wrote (within 1e-9 degrees: S2 pads its bounds by a few ulps).
/// </summary>
public sealed class GeographyBoundsTests
{
    private static string Fixture(string name) => ParquetFixtures.FullPath(Path.Combine("geo", name));

    public static TheoryData<string> Files => ["sedona_geography_rows", "sedona_geography_groups"];

    [Theory]
    [MemberData(nameof(Files))]
    public void Boxes_AreThoseSedonaDbWrites(string name)
    {
        using JsonDocument oracle = JsonDocument.Parse(File.ReadAllBytes(Fixture(name + ".json")));
        JsonElement[] groups = [.. oracle.RootElement.GetProperty("groups").EnumerateArray()];
        using var file = ParquetFile.Open(Fixture(name + ".parquet"));
        Assert.Equal(groups.Length, file.Metadata.RowGroups.Count);
        List<string> wrong = [];
        for (int g = 0; g < groups.Length; g++)
        {
            var bounds = new GeographyBoundsBuilder();
            using (var reader = file.OpenReader(new ParquetReadOptions { RowGroups = [g] }))
            {
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    using (batch)
                    {
                        var values = (BinaryViewArray)batch.Column(0);
                        for (int i = 0; i < values.Length; i++)
                        {
                            if (!values.IsNull(i)) bounds.Add(values.GetBytes(i));
                        }
                    }
                }
            }
            JsonElement box = groups[g].GetProperty("bbox");
            int[] types = groups[g].GetProperty("types").ValueKind == JsonValueKind.Null ? [] : [.. groups[g].GetProperty("types").EnumerateArray().Select(static t => t.GetInt32())];
            string mine = Describe(bounds.Box), theirs = box.ValueKind == JsonValueKind.Null ? "none" : string.Join(", ", box.EnumerateArray().Select(static v => v.ValueKind == JsonValueKind.Null ? "-" : v.GetDouble().ToString("R")));
            if (!Close(bounds.Box, box) || !bounds.Types.Select(static t => t.Code).Order().SequenceEqual(types.Order()))
                wrong.Add($"group {g} ({oracle.RootElement.GetProperty("wkt")[g * (name.EndsWith("rows") ? 1 : 10)]}…): ours {mine} [{string.Join(",", bounds.Types.Select(static t => t.Code))}], SedonaDB {theirs} [{string.Join(",", types)}]");
        }
        Assert.True(wrong.Count == 0, $"{wrong.Count} of {groups.Length} groups differ:\n" + string.Join('\n', wrong.Take(15)));
    }

    [Theory]
    [MemberData(nameof(Files))]
    public void TheWriter_WritesTheBoxesSedonaDbWrites(string name)
    {
        // SedonaDB's values written again by our writer (GEOGRAPHY, spherical edges), its row groups kept.
        using JsonDocument oracle = JsonDocument.Parse(File.ReadAllBytes(Fixture(name + ".json")));
        JsonElement[] groups = [.. oracle.RootElement.GetProperty("groups").EnumerateArray()];
        using var source = ParquetFile.Open(Fixture(name + ".parquet"));
        var schema = new Apache.Arrow.Schema([new Field("g", BinaryViewType.Default, true, new Dictionary<string, string>
        {
            [GeoArrowWkb.NameKey] = GeoArrowWkb.ExtensionName, [GeoArrowWkb.MetadataKey] = """{"edges":"spherical"}""",
        })], null);
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, new ParquetWriteOptions { RowGroupRows = groups[0].GetProperty("rows").GetInt32() }))
        {
            using var reader = source.OpenReader();
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch) writer.Write(new RecordBatch(schema, [batch.Column(0)], batch.Length));
            }
            writer.Complete();
        }
        using var file = ParquetFile.Open(stream.ToArray());
        Assert.Equal(groups.Length, file.Metadata.RowGroups.Count);
        List<string> wrong = [];
        for (int g = 0; g < groups.Length; g++)
        {
            ParquetGeospatialStatistics written = file.Metadata.RowGroups[g].Columns[0].Geospatial!;
            int[] types = groups[g].GetProperty("types").ValueKind == JsonValueKind.Null ? [] : [.. groups[g].GetProperty("types").EnumerateArray().Select(static t => t.GetInt32())];
            if (!Close(written.BoundingBox, groups[g].GetProperty("bbox")) || !written.Types.Select(static t => t.Code).Order().SequenceEqual(types.Order()))
                wrong.Add($"group {g}: ours {Describe(written.BoundingBox)}, SedonaDB {groups[g].GetProperty("bbox")}");
        }
        Assert.True(wrong.Count == 0, $"{wrong.Count} of {groups.Length} groups differ:\n" + string.Join('\n', wrong.Take(15)));
    }

    private static string Describe(GeoBox? box) => box is { } b ? $"{b.XMin:R}, {b.XMax:R}, {b.YMin:R}, {b.YMax:R}, {b.ZMin?.ToString("R") ?? "-"}, {b.ZMax?.ToString("R") ?? "-"}" : "none";

    private static bool Close(GeoBox? box, JsonElement expected)
    {
        if (expected.ValueKind == JsonValueKind.Null) return box is null;
        if (box is not { } b) return false;
        double?[] want = [.. expected.EnumerateArray().Select(static v => v.ValueKind == JsonValueKind.Null ? (double?)null : v.GetDouble())];
        double?[] got = [b.XMin, b.XMax, b.YMin, b.YMax, b.ZMin, b.ZMax];
        for (int i = 0; i < 6; i++)
        {
            if (want[i] is null != got[i] is null) return false;
            if (want[i] is { } w && Math.Abs(w - got[i]!.Value) > 1e-9) return false;
        }
        return true;
    }
}
