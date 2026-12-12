using System.Text.Json.Nodes;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Iceberg tables at a path written through the public API, read back by our reader: save modes, the rows matched to
/// the table's columns, partitions, and what is refused and why. (Against Spark and pyiceberg: the integration tests.)
/// </summary>
public class IcebergWriteTests
{
    private sealed record Row(long id, string s, double? d);
    private sealed record Narrow(int id, string s);
    private sealed record Wide(long id, string s, double? d, bool? extra);
    private sealed record Floats(long id, double? x);
    private sealed record Unsigned(ulong id);
    private sealed record Timed(long id, TimeOnly? t);

    private static long[] Ids(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted["id"].ToArray<long>();
    }

    [Fact]
    public void A_write_creates_the_table_and_later_ones_append()
    {
        using var dir = new TempDirectory("iceberg-write-");
        string table = Path.Combine(dir.Path, "t");

        using (DataFrame first = DataFrame.From<Row>([new(1, "a", 1.5), new(2, null, null)])) first.WriteIceberg(table);
        using (DataFrame more = DataFrame.From<Row>([new(3, "c", -2)])) more.WriteIceberg(table);
        using (LazyFrame lazy = DataFrame.From<Row>([new(4, "d", 0)]).Lazy()) lazy.SinkIceberg(table, IcebergSaveMode.Append);

        Assert.Equal([1L, 2L, 3L, 4L], Ids(table));
        IcebergTableDetail detail = Iceberg.Detail(table);
        Assert.Equal((2, 3, 4L, 3L), (detail.FormatVersion, detail.SnapshotCount, detail.NumRecords, detail.NumFiles));
        Assert.Equal("zstd", detail.Properties["write.parquet.compression-codec"]);
        // The first write made the table with its rows (one metadata file), each later one added one.
        Assert.Equal("3", File.ReadAllText(Path.Combine(table, "metadata", "version-hint.text")));
    }

    [Fact]
    public void A_table_under_a_directory_with_escapes_in_its_name_is_read()
    {
        // Locations are plain text: a %41 or # in a directory's name is that text, not an escape or a fragment.
        using var dir = new TempDirectory("iceberg-odd-");
        string table = Path.Combine(dir.Path, "t%41 #x");
        using (DataFrame first = DataFrame.From<Row>([new(1, "a", 1.5)])) first.WriteIceberg(table);
        using (DataFrame more = DataFrame.From<Row>([new(2, "b", null)])) more.WriteIceberg(table);
        Assert.Equal([1L, 2L], Ids(table));
        Assert.Equal([1L, 2L], Ids("file://" + table)); // a file: URI names the same directory, by its plain text
        Assert.Equal(2L, Iceberg.Detail(table).NumRecords);

        // As Spark (Hadoop) names them: file:/dir/…, plain too.
        string metadata = Path.Combine(table, "metadata", $"v{File.ReadAllText(Path.Combine(table, "metadata", "version-hint.text")).Trim()}.metadata.json");
        JsonNode root = JsonNode.Parse(File.ReadAllText(metadata))!;
        foreach (JsonNode snapshot in root["snapshots"]!.AsArray())
        {
            string list = snapshot!["manifest-list"]!.GetValue<string>();
            Assert.Contains("t%41 #x", list);
            snapshot["manifest-list"] = "file:" + list;
        }
        File.WriteAllText(metadata, root.ToJsonString());
        Assert.Equal([1L, 2L], Ids(table));
    }

    /// <summary>
    /// A Parquet codec or level this writer does not write is refused before anything of the table is made, by a write and
    /// by a create alike (a level that is no number was ignored before; zstd 0, zstd's own "default", failed deep inside).
    /// </summary>
    [Theory]
    [InlineData("lzo", null, "write.parquet.compression-codec is 'lzo'")]
    [InlineData("zstd", "fast", "write.parquet.compression-level is 'fast', which is not a whole number")]
    [InlineData("zstd", "23", "write.parquet.compression-level is 23, which is not a zstd level: this writer writes zstd at levels 1 to 22")]
    [InlineData("gzip", "0", "write.parquet.compression-level is 0, which is not a gzip level: this writer writes gzip at levels 1 to 9")]
    [InlineData("brotli", "12", "write.parquet.compression-level is 12, which is not a brotli level: this writer writes brotli at levels 0 to 11")]
    public void A_parquet_codec_or_level_this_writer_does_not_write_is_refused_before_the_table_is_made(string codec, string level, string message)
    {
        using var dir = new TempDirectory("iceberg-parquet-level-");
        string table = Path.Combine(dir.Path, "t");
        var properties = new Dictionary<string, string> { ["write.parquet.compression-codec"] = codec };
        if (level is not null) properties["write.parquet.compression-level"] = level;
        using DataFrame rows = DataFrame.From<Row>([new(1, "a", 1.5)]);
        Assert.Contains(message, Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, properties: properties)).Message);
        Assert.False(Directory.Exists(table) && Directory.EnumerateFileSystemEntries(table).Any(), "nothing of the table stays");
        Assert.Contains(message, Assert.Throws<IcebergException>(() => Iceberg.CreateTable(table, PolarsSchema.From<Row>(), properties: properties)).Message);
        Assert.False(Directory.Exists(table) && Directory.EnumerateFileSystemEntries(table).Any(), "nothing of the table stays");
    }

    /// <summary>The level Java writes for "the codec's default" (gzip -1; zstd 0) and levels in range write and read back.</summary>
    [Theory]
    [InlineData("zstd", "0")]
    [InlineData("zstd", "19")]
    [InlineData("gzip", "-1")]
    [InlineData("gzip", "9")]
    [InlineData("brotli", "0")]
    [InlineData("snappy", "7")] // snappy has no levels: the property is ignored, as Java's writer ignores it
    public void The_parquet_levels_of_each_codec_write(string codec, string level)
    {
        using var dir = new TempDirectory("iceberg-parquet-level-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1.5), new(2, "b", null)]))
            rows.WriteIceberg(table, properties: new Dictionary<string, string> { ["write.parquet.compression-codec"] = codec, ["write.parquet.compression-level"] = level });
        Assert.Equal([1L, 2L], Ids(table));
    }

    [Fact]
    public void ErrorIfExists_and_Ignore_leave_a_table_that_is_there_as_it_is()
    {
        using var dir = new TempDirectory("iceberg-write-");
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Row>([new(1, "a", 1.5)]);
        rows.WriteIceberg(table, IcebergSaveMode.ErrorIfExists); // creates it

        Assert.Contains("exists at", Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, IcebergSaveMode.ErrorIfExists)).Message);
        rows.WriteIceberg(table, IcebergSaveMode.Ignore);

        Assert.Equal([1L], Ids(table));
        Assert.Equal(1, Iceberg.Detail(table).SnapshotCount);
    }

    [Fact]
    public void Rows_are_matched_to_the_columns_by_name_and_widened_without_loss()
    {
        using var dir = new TempDirectory("iceberg-write-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>());

        // Another order, a narrower integer, a column left out: written as the table's columns.
        using (DataFrame narrow = DataFrame.From<Narrow>([new(7, "x")])) narrow.Select(Col("s"), Col("id")).WriteIceberg(table);

        using DataFrame read = DataFrame.ReadIceberg(table);
        Assert.Equal(["id", "s", "d"], read.Columns);
        Assert.Equal((7L, "x", (double?)null), (read["id"].ToArray<long>()[0], read["s"].ToArray<string>()[0], read["d"].ToArray<double?>()[0]));
    }

    [Fact]
    public void Rows_that_do_not_fit_the_table_are_refused_with_the_reason()
    {
        using var dir = new TempDirectory("iceberg-write-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Narrow>());

        using DataFrame wide = DataFrame.From<Wide>([new(1, "a", 1, true)]);
        Assert.Contains("a column 'd' the table", Assert.Throws<IcebergException>(() => wide.WriteIceberg(table)).Message);
        using DataFrame longer = DataFrame.From<Narrow>([new(1, "a")]).Select(Col("id").Cast(DataType.Int64), Col("s"));
        Assert.Contains("holds long values; the table's column is int", Assert.Throws<IcebergException>(() => longer.WriteIceberg(table)).Message);
        using DataFrame unsigned = DataFrame.From<Unsigned>([new(1)]);
        Assert.Contains("unsigned 64-bit", Assert.Throws<IcebergException>(() => unsigned.WriteIceberg(Path.Combine(dir.Path, "u"))).Message);
        using DataFrame nanos = DataFrame.From<Narrow>([new(1, "a")]).Select(Col("id"), Lit(new DateTime(2026, 1, 1)).Cast(DataType.Datetime(TimeUnit.Nanoseconds)).Alias("t"));
        // Nanoseconds are format version 3's (a new table is of version 2 unless asked).
        Assert.Contains("is of type timestamp_ns, which tables of format version 3 have", Assert.Throws<IcebergException>(() => nanos.WriteIceberg(Path.Combine(dir.Path, "n"))).Message);
        Assert.False(Directory.Exists(Path.Combine(dir.Path, "u")) && Directory.EnumerateFiles(Path.Combine(dir.Path, "u"), "*", SearchOption.AllDirectories).Any());
        // Nothing of the refused writes is in the table.
        Assert.Empty(Ids(table));
    }

    [Fact]
    public void A_definition_given_for_a_table_that_is_there_must_be_its_own()
    {
        using var dir = new TempDirectory("iceberg-write-");
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Row>([new(1, "a", 1.5)]);
        rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Bucket("id", 4)]);

        rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Bucket("id", 4)]);
        Assert.Contains("is partitioned by [bucket[4] id_bucket]",
            Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Bucket("id", 8)])).Message);
        Assert.Contains("set when a table is created",
            Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, properties: new Dictionary<string, string> { ["a"] = "b" })).Message);
        Assert.Equal([1L, 1L], Ids(table));
    }

    [Fact]
    public void A_where_without_Overwrite_and_tables_of_other_versions_or_places_are_refused()
    {
        using var dir = new TempDirectory("iceberg-write-");
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Row>([new(1, "a", 1.5)]);
        rows.WriteIceberg(table);

        Assert.Contains("with the save mode Overwrite, not Append", Assert.Throws<ArgumentException>(() => rows.WriteIceberg(table, overwriteWhere: Col("id") > 0)).Message);
        Assert.Throws<ArgumentException>(() => rows.WriteIceberg(table, IcebergSaveMode.OverwritePartitions, overwriteWhere: Col("id") > 0));
        Assert.Contains("is a metadata file", Assert.Throws<IcebergException>(() => rows.WriteIceberg(Path.Combine(table, "metadata", "v1.metadata.json"))).Message);

        // A format version 1 table (a copy of the corpus's metadata): refused, with the way to upgrade.
        string v1 = Path.Combine(dir.Path, "v1");
        Directory.CreateDirectory(Path.Combine(v1, "metadata"));
        string text = File.ReadAllText(Path.Combine(IcebergCorpus.Root, "warehouse", "db", "types_v1", "metadata", "v1.metadata.json"));
        File.WriteAllText(Path.Combine(v1, "metadata", "v1.metadata.json"), text.Replace(IcebergCorpus.TableLocation("types_v1"), v1));
        var e = Assert.Throws<IcebergException>(() => rows.WriteIceberg(v1));
        Assert.Contains("format version 1", e.Message);
        Assert.Contains("format-version to 2", e.Message);

        // A table whose metadata names another location: refused.
        string moved = Path.Combine(dir.Path, "moved");
        Directory.CreateDirectory(Path.Combine(moved, "metadata"));
        File.Copy(Path.Combine(table, "metadata", "v1.metadata.json"), Path.Combine(moved, "metadata", "v1.metadata.json"));
        Assert.Contains("names its location", Assert.Throws<IcebergException>(() => rows.WriteIceberg(moved)).Message);
    }

    [Fact]
    public void Partitioned_rows_go_to_their_partitions_and_read_back()
    {
        using var dir = new TempDirectory("iceberg-write-");
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Floats>([new(1, 0.0), new(2, -0.0), new(3, double.NaN), new(4, null), new(5, 0.0), new(6, double.NaN)]);

        rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("x"), IcebergPartitionField.Bucket("id", 2)]);

        // -0.0 and 0.0 are partitions apart (the spec compares them by their bits), one NaN, one null.
        string[] partitions = [.. Directory.GetDirectories(Path.Combine(table, "data")).Select(Path.GetFileName)!];
        Assert.Equal(["x=-0.0", "x=0.0", "x=NaN", "x=null"], partitions.Order(StringComparer.Ordinal));
        Assert.Equal([1L, 2L, 3L, 4L, 5L, 6L], Ids(table));
        using LazyFrame lf = LazyFrame.ScanIceberg(table);
        using DataFrame positive = lf.Filter(Col("x").IsNan()).Collect();
        Assert.Equal(2, positive.Height);
        Assert.Equal(["identity(x)", "bucket[2](id)"], Iceberg.Detail(table).PartitionBy.Select(p => p.ToString()));
    }

    [Fact]
    public void Times_are_written_in_microseconds_and_a_time_with_nanoseconds_is_refused()
    {
        using var dir = new TempDirectory("iceberg-write-");
        string table = Path.Combine(dir.Path, "t");
        TimeOnly exact = new TimeOnly(1, 2, 3).Add(TimeSpan.FromTicks(1_234_560));
        using (DataFrame rows = DataFrame.From<Timed>([new(1, exact), new(2, null)])) rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Bucket("t", 4)]);

        Assert.Contains("\"name\":\"t\",\"required\":false,\"type\":\"time\"", File.ReadAllText(Iceberg.Detail(table).MetadataLocation!));
        using (DataFrame read = DataFrame.ReadIceberg(table))
        using (DataFrame sorted = read.Sort(Col("id")))
            Assert.Equal([exact, null], sorted["t"].ToArray<TimeOnly?>());
        // 100 ns past a microsecond: refused, nothing written.
        using DataFrame inexact = DataFrame.From<Timed>([new(3, exact.Add(TimeSpan.FromTicks(1)))]);
        Assert.Contains("holds the time 01:02:03.123456100, which microseconds cannot hold exactly",
            Assert.Throws<NotSupportedException>(() => inexact.WriteIceberg(table)).Message);
        Assert.Equal([1L, 2L], Ids(table));
        Assert.Equal(1, Iceberg.Detail(table).SnapshotCount);
    }
}
