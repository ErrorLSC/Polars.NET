using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>Iceberg writes to tables whose data files are Avro (write.format.default=avro): appends, overwrites, deletes.</summary>
public sealed class IcebergAvroWriteTests
{
    private sealed record Reading(long id, string site, double? value, DateTimeOffset at);

    private static Reading Row(long i) => new(i, i % 2 == 0 ? "north" : "south", i % 5 == 0 ? null : i / 4.0,
        new DateTimeOffset(2026, 3, 1, 0, 0, 0, TimeSpan.Zero).AddHours(i));

    private static long[] Ids(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted["id"].ToArray<long>();
    }

    /// <summary>The current snapshot's data files: their formats and paths.</summary>
    private static List<ContentFile> DataFiles(string table)
    {
        TableMetadata m = MetadataFiles.Load(new LocalFileSystem(table)).Metadata;
        TableScan scan = TableScan.Plan(new LocalFileSystem(table), m);
        return [.. scan.Tasks.Select(t => t.File)];
    }

    private sealed record Named(long 番号, string note);

    [Fact]
    public void An_Avro_data_files_schema_header_keeps_its_text_as_Java_writes_it()
    {
        // Java's SchemaParser (Jackson) writes non-ASCII names as UTF-8, not as \uXXXX escapes.
        using var dir = new TempDirectory("iceberg-avro-write-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Named>([new(1, "x")]))
            rows.WriteIceberg(table, properties: new Dictionary<string, string> { ["write.format.default"] = "avro" });
        using var reader = AvroReader.Open(Assert.Single(DataFiles(table)).FilePath.Replace("file:", ""));
        string json = System.Text.Encoding.UTF8.GetString(reader.Metadata["iceberg.schema"]);
        Assert.Contains("\"name\":\"番号\"", json);
        Assert.DoesNotContain("\\u", json);
        Assert.Equal("番号", MetadataParser.ParseSchema(reader.Metadata["iceberg.schema"]).Fields[0].Name);
    }

    [Fact]
    public void ATableOfAvroDataFiles_IsWrittenAndRewrittenInAvro()
    {
        using var dir = new TempDirectory("iceberg-avro-write-");
        string table = Path.Combine(dir.Path, "t");
        var properties = new Dictionary<string, string> { ["write.format.default"] = "avro", ["write.avro.compression-codec"] = "zstd" };
        using (DataFrame first = DataFrame.From<Reading>([.. Enumerable.Range(0, 100).Select(i => Row(i))]))
            first.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("site")], properties: properties);
        using (DataFrame more = DataFrame.From<Reading>([.. Enumerable.Range(100, 50).Select(i => Row(i))])) more.WriteIceberg(table);
        Assert.Equal([.. Enumerable.Range(0, 150).Select(i => (long)i)], Ids(table));

        List<ContentFile> files = DataFiles(table);
        Assert.All(files, f => Assert.Equal("AVRO", f.FileFormat));
        Assert.All(files, f => Assert.EndsWith(".avro", f.FilePath));
        Assert.All(files, f => Assert.Empty(f.ColumnSizes)); // no column metrics, as Java writes Avro files
        Assert.Equal(150, files.Sum(f => f.RecordCount));
        // Each file: zstd blocks, the table's schema in the header, Java's writer schema.
        foreach (ContentFile file in files)
        {
            using var reader = AvroReader.Open(file.FilePath.Replace("file:", ""));
            Assert.Equal("zstandard", reader.Codec);
            Assert.True(reader.Metadata.ContainsKey("iceberg.schema"));
            Assert.Equal("table", ((AvroRecordSchema)reader.WriterSchema).Name);
        }

        // Copy-on-write: the files rewritten are Avro too.
        Iceberg.Delete(table, Col("id") % 3 == 0);
        using (DataFrame north = DataFrame.From<Reading>([Row(1000)])) north.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("site") == "north");
        long[] expected = [.. Enumerable.Range(0, 150).Where(i => i % 3 != 0 && i % 2 == 1).Select(i => (long)i), 1000];
        Assert.Equal(expected, Ids(table));
        Assert.All(DataFiles(table), f => Assert.Equal("AVRO", f.FileFormat));
        using DataFrame filtered = LazyFrame.ScanIceberg(table).Filter(Col("value") > 30.0).Collect();
        Assert.Equal(expected.Count(i => i % 5 != 0 && i / 4.0 > 30.0), filtered.Height);
    }

    [Theory]
    [InlineData("lance", "lzo", null, "writes Parquet, Avro and ORC data files")]
    [InlineData("avro", "lzo", null, "write.avro.compression-codec is 'lzo'")]
    [InlineData("avro", "gzip", "10", "write.avro.compression-level is 10, which is not a gzip level: this writer writes gzip at levels 0 to 9")]
    [InlineData("avro", "zstd", "-3", "write.avro.compression-level is -3, which is not a zstd level: this writer writes zstd at levels 1 to 22")]
    [InlineData("avro", "zstd", "fast", "write.avro.compression-level is 'fast', which is not a whole number")]
    public void AFormatCodecOrLevelThisWriterDoesNotWrite_IsRefusedBeforeTheTableIsMade(string format, string codec, string level, string message)
    {
        using var dir = new TempDirectory("iceberg-orc-write-");
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Reading>([Row(1)]);
        var properties = new Dictionary<string, string> { ["write.format.default"] = format, ["write.avro.compression-codec"] = codec };
        if (level is not null) properties["write.avro.compression-level"] = level;
        var error = Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, properties: properties));
        Assert.Contains(message, error.Message);
        Assert.False(Directory.Exists(table) && Directory.EnumerateFileSystemEntries(table).Any(), "nothing of the table stays");
        error = Assert.Throws<IcebergException>(() => Iceberg.CreateTable(table, PolarsSchema.From<Reading>(), properties: properties));
        Assert.Contains(message, error.Message);
        Assert.False(Directory.Exists(table) && Directory.EnumerateFileSystemEntries(table).Any(), "nothing of the table stays");
    }

    /// <summary>The level Java writes for "the codec's default" (gzip -1, the JDK's; zstd 0, zstd's own) writes that codec at its default.</summary>
    [Theory]
    [InlineData("gzip", "-1", "deflate")]
    [InlineData("zstd", "0", "zstandard")]
    [InlineData("gzip", "9", "deflate")]
    public void TheDefaultLevelsJavaWrites_AreTheCodecsDefault(string codec, string level, string written)
    {
        using var dir = new TempDirectory("iceberg-avro-level-");
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Reading>([Row(1), Row(2)]);
        rows.WriteIceberg(table, properties: new Dictionary<string, string>
        {
            ["write.format.default"] = "avro", ["write.avro.compression-codec"] = codec, ["write.avro.compression-level"] = level,
        });
        using DataFrame read = DataFrame.ReadIceberg(table);
        Assert.Equal(2, read.Height);
        foreach (ContentFile file in DataFiles(table))
        {
            using var reader = AvroReader.Open(file.FilePath.Replace("file:", ""));
            Assert.Equal(written, reader.Codec);
        }
    }

    private sealed record Inner(int x, string y);

    private sealed record AllTypes(long id, bool? b, int? i, float? f, double? d, decimal? dec, string s, byte[] bin, DateOnly? day, DateTime? naive,
        DateTimeOffset? instant, TimeOnly? t, Inner inner, List<int?> nums, Dictionary<string, long?> tags);

    [Fact]
    public void EveryTypeWrittenToAvroDataFiles_ReadsBackAsWritten()
    {
        using var dir = new TempDirectory("iceberg-avro-types-");
        string table = Path.Combine(dir.Path, "t");
        AllTypes[] rows =
        [
            new(1, true, -7, 1.5f, -2.25, 1234.5678m, "héllo ✓", [0, 255, 16], new DateOnly(2026, 2, 28), new DateTime(2026, 2, 28, 23, 59, 59).AddTicks(1_234_560),
                new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero), new TimeOnly(13, 14, 15, 123, 456), new Inner(1, "a"), [1, null, 3], new() { ["k"] = 1, ["n"] = null }),
            new(2, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
            new(3, false, int.MaxValue, float.NaN, double.NegativeInfinity, -0.0001m, "", [], new DateOnly(1970, 1, 1), new DateTime(1969, 12, 31, 23, 59, 59),
                new DateTimeOffset(1900, 1, 1, 0, 0, 0, TimeSpan.Zero), TimeOnly.MinValue, new Inner(2, null), [], []),
        ];
        using (DataFrame df = DataFrame.From<AllTypes>(rows))
        {
            df.WriteIceberg(table, properties: new Dictionary<string, string> { ["write.format.default"] = "avro" });
            using DataFrame read = DataFrame.ReadIceberg(table);
            using DataFrame sorted = read.Sort(Col("id"));
            Assert.All(DataFiles(table), f => Assert.Equal("AVRO", f.FileFormat));
            foreach (ContentFile file in DataFiles(table))
            {
                using var reader = AvroReader.Open(file.FilePath.Replace("file:", ""));
                Assert.Equal("deflate", reader.Codec); // write.avro.compression-codec's default, gzip
            }
            Assert.Equal(df.Columns, sorted.Columns);
            foreach (string column in df.Columns)
            {
                using DataFrame a = df.Select(Col(column)), b = sorted.Select(Col(column));
                Assert.True(a.Equals(b), $"{column}: written {a}, read {b}");
            }
        }
    }

    /// <summary>
    /// Avro data files have no column metrics: a delete or an overwrite whose predicate holds for some rows of a file
    /// reads the file and rewrites it (no file is dropped or kept whole by metrics it has not).
    /// </summary>
    [Theory]
    [InlineData("id < 50")]
    [InlineData("value is null")]
    [InlineData("value is not null")]
    [InlineData("10 < value < 20")]
    public void PredicatesThatHoldForSomeRowsOfAFile_DeleteExactlyThoseRows(string what)
    {
        using var dir = new TempDirectory("iceberg-avro-delete-");
        string table = Path.Combine(dir.Path, "t");
        Reading[] all = [.. Enumerable.Range(0, 200).Select(i => Row(i))];
        using (DataFrame df = DataFrame.From<Reading>(all))
            df.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("site")], properties: new Dictionary<string, string> { ["write.format.default"] = "avro" });
        (Expr predicate, Func<Reading, bool> holds) = what switch
        {
            "id < 50" => (Col("id") < 50, (Func<Reading, bool>)(r => r.id < 50)),
            "value is null" => (Col("value").IsNull(), r => r.value is null),
            "value is not null" => (Col("value").IsNotNull(), r => r.value is not null),
            _ => (Col("value") > 10.0 & Col("value") < 20.0, r => r.value is > 10.0 and < 20.0),
        };
        Iceberg.Delete(table, predicate);
        Assert.Equal([.. all.Where(r => !holds(r)).Select(r => r.id)], Ids(table));

        string other = Path.Combine(dir.Path, "o");
        using (DataFrame df = DataFrame.From<Reading>(all))
            df.WriteIceberg(other, partitionBy: [IcebergPartitionField.Identity("site")], properties: new Dictionary<string, string> { ["write.format.default"] = "avro" });
        // A replacing row the predicate holds for (it must match overwriteWhere too).
        Reading replacement = all.First(holds) with { id = -5 };
        using (DataFrame one = DataFrame.From<Reading>([replacement])) one.WriteIceberg(other, IcebergSaveMode.Overwrite, overwriteWhere: predicate);
        Assert.Equal([-5, .. all.Where(r => !holds(r)).Select(r => r.id)], Ids(other));
    }
}
