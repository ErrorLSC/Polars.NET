using System.IO.Compression;
using System.Text.Json;
using Apache.Arrow;
using Kaminari.Seseragi.Files.Orc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The column statistics of ORC files (the footer's and each stripe's) read as ORC Java reads the messages
/// (<c>TestData/orc/statistics.jsonl.gz</c>, written by <c>StatsDump.java</c> with orc-core 2.3.0), and telling the
/// truth about the values the stripes hold.
/// </summary>
public class OrcStatisticsTests
{
    private static readonly string Data = Path.Combine(AppContext.BaseDirectory, "TestData", "orc");

    /// <summary>ORC Java's readings, by file (those it read).</summary>
    private static Dictionary<string, JsonElement> Java()
    {
        using var lines = new StreamReader(new GZipStream(File.OpenRead(Path.Combine(Data, "statistics.jsonl.gz")), CompressionMode.Decompress));
        Dictionary<string, JsonElement> files = [];
        while (lines.ReadLine() is { } line)
        {
            JsonElement file = JsonDocument.Parse(line).RootElement;
            if (!file.TryGetProperty("error", out _)) files[file.GetProperty("name").GetString()!] = file;
        }
        return files;
    }

    /// <summary>The files ORC Java reads (those this reader refuses by design aside: empty, format version 1.9999).</summary>
    public static TheoryData<string> Files() =>
        [.. Java().Keys.Where(name => name is not ("apache/zero.orc" or "apache/decimal64_v2.orc")).Order(StringComparer.Ordinal)];

    /// <summary>A column's statistics as <c>StatsDump.java</c> writes them: the fields set, in its order.</summary>
    private static string Json(OrcColumnStatistics s)
    {
        List<string> fields = [];
        if (s.Values is { } values) fields.Add($"\"values\":{values}");
        if (s.HasNull is { } hasNull) fields.Add($"\"hasNull\":{(hasNull ? "true" : "false")}");
        if (s.IntMin is { } intMin) fields.Add($"\"intMin\":{intMin}");
        if (s.IntMax is { } intMax) fields.Add($"\"intMax\":{intMax}");
        if (s.DoubleMin is { } doubleMin) fields.Add($"\"doubleMinBits\":{BitConverter.DoubleToInt64Bits(doubleMin)}");
        if (s.DoubleMax is { } doubleMax) fields.Add($"\"doubleMaxBits\":{BitConverter.DoubleToInt64Bits(doubleMax)}");
        if (s.StringMin is { } stringMin) fields.Add($"\"stringMin\":\"{Convert.ToHexStringLower(stringMin)}\"");
        if (s.StringMax is { } stringMax) fields.Add($"\"stringMax\":\"{Convert.ToHexStringLower(stringMax)}\"");
        if (s.StringLower is { } lower) fields.Add($"\"stringLower\":\"{Convert.ToHexStringLower(lower)}\"");
        if (s.StringUpper is { } upper) fields.Add($"\"stringUpper\":\"{Convert.ToHexStringLower(upper)}\"");
        if (s.Buckets is { } buckets) fields.Add($"\"buckets\":[{string.Join(",", buckets)}]");
        if (s.DecimalMin is { } decimalMin) fields.Add($"\"decimalMin\":{JsonSerializer.Serialize(decimalMin, StatisticsJson.Default.String)}");
        if (s.DecimalMax is { } decimalMax) fields.Add($"\"decimalMax\":{JsonSerializer.Serialize(decimalMax, StatisticsJson.Default.String)}");
        if (s.DateMin is { } dateMin) fields.Add($"\"dateMin\":{dateMin}");
        if (s.DateMax is { } dateMax) fields.Add($"\"dateMax\":{dateMax}");
        if (s.TimestampMin is { } tsMin) fields.Add($"\"timestampMin\":{tsMin}");
        if (s.TimestampMax is { } tsMax) fields.Add($"\"timestampMax\":{tsMax}");
        if (s.TimestampMinUtc is { } tsMinUtc) fields.Add($"\"timestampMinUtc\":{tsMinUtc}");
        if (s.TimestampMaxUtc is { } tsMaxUtc) fields.Add($"\"timestampMaxUtc\":{tsMaxUtc}");
        if (s.TimestampMinNanos is { } minNanos) fields.Add($"\"timestampMinNanos\":{minNanos}");
        if (s.TimestampMaxNanos is { } maxNanos) fields.Add($"\"timestampMaxNanos\":{maxNanos}");
        return "{" + string.Join(",", fields) + "}";
    }

    private static string Json(OrcColumnStatistics[] columns) => "[" + string.Join(",", columns.Select(Json)) + "]";

    /// <summary>The same JSON as text, whitespace and number spelling aside (System.Text.Json writes it back alike).</summary>
    private static string Canonical(JsonElement element) => JsonSerializer.Serialize(element, StatisticsJson.Default.JsonElement);

    [Theory]
    [MemberData(nameof(Files))]
    public async Task Statistics_read_as_ORC_Java_reads_them(string name)
    {
        JsonElement java = Java()[name];
        using OrcFile file = OrcFile.Open(Path.Combine(Data, name));
        Assert.Equal(Canonical(java.GetProperty("file")), Canonical(JsonDocument.Parse(Json(file.FileStatistics)).RootElement));
        OrcColumnStatistics[][] stripes = await file.ReadStripeStatisticsAsync(useAsync: true, default);
        Assert.Equal(java.GetProperty("stripes").GetArrayLength(), stripes.Length);
        string expected = Canonical(java.GetProperty("stripes"));
        Assert.Equal(expected, Canonical(JsonDocument.Parse("[" + string.Join(",", stripes.Select(Json)) + "]").RootElement));
        // Read once, then kept.
        Assert.Same(stripes, await file.ReadStripeStatisticsAsync(useAsync: false, default));
    }

    public static TheoryData<string> Datasets() => ["wide_a.orc", "wide_b.orc", "wide_c.orc", "other.orc"];

    [Theory]
    [MemberData(nameof(Datasets))]
    public async Task Stripe_statistics_tell_the_values_each_stripe_holds(string name)
    {
        using OrcFile file = OrcFile.Open(Path.Combine(Data, "datasets", name));
        OrcColumnStatistics[][] stripes = await file.ReadStripeStatisticsAsync(useAsync: false, default);
        Assert.Equal(file.StripeCount, stripes.Length);
        var types = new Dictionary<string, Apache.Arrow.Types.IArrowType> { ["ts"] = new Apache.Arrow.Types.TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, (string?)null) };
        using OrcReader reader = file.OpenReader(new OrcReadOptions { Types = types });
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        Assert.Equal(file.StripeCount, batches.Count); // no stripe is empty
        int checkedColumns = 0;
        for (int s = 0; s < batches.Count; s++)
        {
            RecordBatch batch = batches[s];
            for (int c = 0; c < batch.ColumnCount; c++)
            {
                // Top-level columns are ids 1..n up to the first with children: these files put their nested ones last.
                IArrowArray column = batch.Column(c);
                if (column is ListArray or StructArray) break;
                OrcColumnStatistics stats = stripes[s][c + 1];
                Assert.Equal((ulong)(column.Length - column.NullCount), stats.Values);
                Assert.Equal(column.NullCount > 0, stats.HasNull);
                switch (column)
                {
                    case Int64Array longs when longs.NullCount < longs.Length:
                        Assert.Equal(Values(longs).Min(), stats.IntMin);
                        Assert.Equal(Values(longs).Max(), stats.IntMax);
                        checkedColumns++;
                        break;
                    case Int32Array ints when ints.NullCount < ints.Length:
                        Assert.Equal(ints.Where(v => v is not null).Min(v => (long)v!.Value), stats.IntMin);
                        Assert.Equal(ints.Where(v => v is not null).Max(v => (long)v!.Value), stats.IntMax);
                        checkedColumns++;
                        break;
                    case Date32Array dates when dates.NullCount < dates.Length:
                        Assert.Equal(Enumerable.Range(0, dates.Length).Where(i => dates.IsValid(i)).Min(i => dates.Values[i]), stats.DateMin);
                        Assert.Equal(Enumerable.Range(0, dates.Length).Where(i => dates.IsValid(i)).Max(i => dates.Values[i]), stats.DateMax);
                        checkedColumns++;
                        break;
                    case DoubleArray doubles when doubles.NullCount < doubles.Length:
                        Assert.All(doubles.Where(v => v is not null && !double.IsNaN(v.Value)), v => Assert.InRange(v!.Value, stats.DoubleMin!.Value, stats.DoubleMax!.Value));
                        checkedColumns++;
                        break;
                    case StringArray strings when strings.NullCount < strings.Length:
                        List<string> present = [.. Enumerable.Range(0, strings.Length).Where(strings.IsValid).Select(i => strings.GetString(i))];
                        Assert.Equal(present.Min(StringComparer.Ordinal), System.Text.Encoding.UTF8.GetString(stats.StringMin!));
                        Assert.Equal(present.Max(StringComparer.Ordinal), System.Text.Encoding.UTF8.GetString(stats.StringMax!));
                        checkedColumns++;
                        break;
                }
            }
            batch.Dispose();
        }
        Assert.True(checkedColumns > 0);

        static IEnumerable<long> Values(Int64Array array) => Enumerable.Range(0, array.Length).Where(array.IsValid).Select(i => array.Values[i]);
    }
}

[System.Text.Json.Serialization.JsonSerializable(typeof(string))]
[System.Text.Json.Serialization.JsonSerializable(typeof(JsonElement))]
internal sealed partial class StatisticsJson : System.Text.Json.Serialization.JsonSerializerContext;
