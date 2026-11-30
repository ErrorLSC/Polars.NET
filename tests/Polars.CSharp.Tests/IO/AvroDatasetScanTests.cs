using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>ScanAvro and ReadAvro over datasets: directories, globs, Hive partitions, the path column, the row index, filters.</summary>
public sealed class AvroDatasetScanTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("polars-avro-scan-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private sealed record Reading(long Id, string Site, double? Value);

    /// <summary>Rows 0..n-1 written as Avro files under site=north|south directories (two files each).</summary>
    private string Hive(int n)
    {
        string root = Path.Combine(_root, "hive");
        for (int part = 0; part < 4; part++)
        {
            string site = part % 2 == 0 ? "north" : "south";
            string dir = Path.Combine(root, $"site={site}");
            Directory.CreateDirectory(dir);
            using DataFrame df = DataFrame.From<Reading>([.. Enumerable.Range(0, n).Where(i => i % 4 == part).Select(i => new Reading(i, site, i % 5 == 0 ? null : i / 2.0))]);
            using DataFrame body = df.Drop("Site");
            body.WriteAvro(Path.Combine(dir, $"part-{part}.avro"));
        }
        return root;
    }

    [Fact]
    public void ADirectoryOfHivePartitions_ReadsAsOneTable_FiltersOverPartitionsAndRows()
    {
        string root = Hive(200);
        using LazyFrame lf = LazyFrame.ScanAvro(root, hivePartitioning: true, includePathColumn: "file");
        using DataFrame all = lf.Collect();
        Assert.Equal(200, all.Height);
        Assert.Equal(["Id", "Value", "site", "file"], all.Columns);
        using DataFrame north = lf.Filter(Col("site") == "north" & Col("Id") < 50).Sort("Id").Collect();
        Assert.Equal([.. Enumerable.Range(0, 50).Where(i => i % 2 == 0).Select(i => (long)i)], north["Id"].ToArray<long>());
        Assert.All(north["file"].ToArray<string>(), f => Assert.Contains("site=north", f));

        using DataFrame eager = DataFrame.ReadAvro(Path.Combine(root, "*", "*.avro"), hivePartitioning: true, columns: ["Id"], rowIndexName: "n", rowIndexOffset: 10);
        Assert.Equal(["n", "Id"], eager.Columns); // the columns asked (a partition column is one of them when named)
        Assert.Equal([.. Enumerable.Range(10, 200).Select(i => (uint)i)], eager["n"].ToArray<uint>());
    }

    private sealed record Small(int Id, string S);

    [Fact]
    public void AGivenSchema_Globbing_AndHivePartitionTypes_AreTheReadsOwn()
    {
        // A literal '[' in a file name: read as a name with glob off; as a pattern (matching nothing) with it on.
        string named = Path.Combine(_root, "a[1].avro");
        using (DataFrame df = DataFrame.From<Small>([new(1, "x"), new(2, "y")])) df.WriteAvro(named);
        using (DataFrame plain = DataFrame.ReadAvro(named, glob: false)) Assert.Equal(2, plain.Height);
        Assert.ThrowsAny<Exception>(() => DataFrame.ReadAvro(named, glob: true));

        // The schema given: the file's int column read as the given long (a lossless widening), no header needed.
        using (DataFrame wide = DataFrame.ReadAvro(named, glob: false, schema: PolarsSchema.From<Wide>()))
            Assert.Equal(DataTypeKind.Int64, wide.Schema["Id"].Kind);

        // Hive dates: parsed as dates by default, as strings when asked not to or when the partition schema says so.
        string day = Path.Combine(_root, "days", "day=2026-03-01");
        Directory.CreateDirectory(day);
        using (DataFrame df = DataFrame.From<Small>([new(1, "x")])) df.WriteAvro(Path.Combine(day, "f.avro"));
        string root = Path.Combine(_root, "days");
        using (DataFrame dates = DataFrame.ReadAvro(root, hivePartitioning: true)) Assert.Equal(DataTypeKind.Date, dates.Schema["day"].Kind);
        using (DataFrame text = DataFrame.ReadAvro(root, hivePartitioning: true, tryParseHiveDates: false)) Assert.Equal(DataTypeKind.String, text.Schema["day"].Kind);
        using (DataFrame given = DataFrame.ReadAvro(root, hivePartitioning: true, hivePartitionSchema: PolarsSchema.From<DayText>()))
            Assert.Equal(DataTypeKind.String, given.Schema["day"].Kind);
    }

    private sealed record Wide(long Id, string S);

    private sealed record DayText(string day);

    [Fact]
    public void ASingleFile_ReadsAsBefore_ProjectionsLimitsAndTheRowIndex()
    {
        string path = Path.Combine(_root, "one.avro");
        using (DataFrame df = DataFrame.From<Reading>([.. Enumerable.Range(0, 1000).Select(i => new Reading(i, $"s{i % 3}", i / 4.0))])) df.WriteAvro(path);
        using DataFrame head = DataFrame.ReadAvro(path, nRows: 7, projection: [2, 0]);
        Assert.Equal(["Id", "Value"], head.Columns); // file order, as before
        Assert.Equal(7, head.Height);
        using LazyFrame lf = LazyFrame.ScanAvro(path, rowIndexName: "row");
        using DataFrame filtered = lf.Filter(Col("Value") > 240.0).Collect();
        Assert.Equal([.. Enumerable.Range(961, 39).Select(i => (uint)i)], filtered["row"].ToArray<uint>());
        Assert.Throws<FileNotFoundException>(() => LazyFrame.ScanAvro(Path.Combine(_root, "missing.avro")));
    }
}
