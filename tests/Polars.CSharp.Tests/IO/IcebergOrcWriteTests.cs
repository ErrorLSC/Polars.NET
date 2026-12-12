using System.Buffers.Binary;
using System.Text;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Iceberg writes to tables whose data files are ORC (write.format.default=orc): appends, overwrites, deletes,
/// merge-on-read delete files, compaction; the files' types and the manifests' metrics as Iceberg's Java library
/// writes them (checked against Spark's own files by scripts outside the repository).
/// </summary>
public sealed class IcebergOrcWriteTests
{
    private sealed record Reading(long id, string site, double? value, DateTimeOffset at);

    private static Reading Row(long i) => new(i, i % 2 == 0 ? "north" : "south", i % 5 == 0 ? null : i / 4.0,
        new DateTimeOffset(2026, 3, 1, 0, 0, 0, TimeSpan.Zero).AddHours(i));

    private static readonly Dictionary<string, string> Orc = new() { ["write.format.default"] = "orc" };

    private static long[] Ids(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted["id"].ToArray<long>();
    }

    /// <summary>The current snapshot's data files.</summary>
    private static List<ContentFile> DataFiles(string table)
    {
        TableMetadata m = MetadataFiles.Load(new LocalFileSystem(table)).Metadata;
        TableScan scan = TableScan.Plan(new LocalFileSystem(table), m);
        return [.. scan.Tasks.Select(t => t.File)];
    }

    /// <summary>The current snapshot's delete files.</summary>
    private static List<ContentFile> DeleteFiles(string table)
    {
        TableMetadata m = MetadataFiles.Load(new LocalFileSystem(table)).Metadata;
        TableScan scan = TableScan.Plan(new LocalFileSystem(table), m);
        return [.. scan.Tasks.SelectMany(t => t.PositionDeletes).DistinctBy(d => d.FilePath)];
    }

    private static OrcFile Open(ContentFile file) => OrcFile.Open(file.FilePath.Replace("file:", ""));

    private static int FieldId(TableMetadata m, string name) => m.CurrentSchema.Fields.Single(f => f.Name == name).Id;

    [Fact]
    public void ATableOfOrcDataFiles_IsWrittenAndRewrittenInOrc()
    {
        using var dir = new TempDirectory("iceberg-orc-write-");
        string table = Path.Combine(dir.Path, "t");
        var properties = new Dictionary<string, string>(Orc) { ["write.orc.compression-codec"] = "zstd" };
        using (DataFrame first = DataFrame.From<Reading>([.. Enumerable.Range(0, 100).Select(i => Row(i))]))
            first.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("site")], properties: properties);
        using (DataFrame more = DataFrame.From<Reading>([.. Enumerable.Range(100, 50).Select(i => Row(i))])) more.WriteIceberg(table);
        Assert.Equal([.. Enumerable.Range(0, 150).Select(i => (long)i)], Ids(table));

        List<ContentFile> files = DataFiles(table);
        Assert.All(files, f => Assert.Equal("ORC", f.FileFormat));
        Assert.All(files, f => Assert.EndsWith(".orc", f.FilePath));
        Assert.Equal(150, files.Sum(f => f.RecordCount));
        foreach (ContentFile file in files)
        {
            using OrcFile orc = Open(file);
            Assert.Equal(OrcCompression.Zstd, orc.PostScript.Compression);
            Assert.Empty(orc.Footer.UserMetadata);
            // Each column with its Iceberg attributes.
            Assert.Equal(["id", "site", "value", "at"], orc.Footer.Types[0].FieldNames);
            Assert.Equal([("iceberg.id", "1"), ("iceberg.long-type", "LONG"), ("iceberg.required", "false")],
                orc.Footer.Types[1].Attributes.Select(a => (a.Key, a.Value)));
            Assert.Equal(OrcTypeKind.TimestampInstant, orc.Footer.Types[4].Kind);
            Assert.Contains(new KeyValuePair<string, string>("iceberg.timestamp-unit", "MICROS"), orc.Footer.Types[4].Attributes);
            Assert.Equal(file.FileSizeInBytes, new FileInfo(file.FilePath.Replace("file:", "")).Length);
            // Metrics: every column's size, counts and bounds.
            Assert.Equal([1, 2, 3, 4], file.ColumnSizes.Select(s => s.Id).Order());
            Assert.Equal([1, 2, 3, 4], file.LowerBounds.Select(s => s.Id).Order());
            Assert.Equal(file.RecordCount, file.ValueCounts.Single(v => v.Id == 1).Value);
        }

        // Copy-on-write: the files rewritten are ORC too; an overwrite and compaction as well.
        Iceberg.Delete(table, Col("id") % 3 == 0);
        using (DataFrame north = DataFrame.From<Reading>([Row(1000)])) north.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("site") == "north");
        long[] expected = [.. Enumerable.Range(0, 150).Where(i => i % 3 != 0 && i % 2 == 1).Select(i => (long)i), 1000];
        Assert.Equal(expected, Ids(table));
        Assert.All(DataFiles(table), f => Assert.Equal("ORC", f.FileFormat));
        Iceberg.RewriteDataFiles(table);
        Assert.Equal(expected, Ids(table));
        Assert.All(DataFiles(table), f => Assert.Equal("ORC", f.FileFormat));
        using DataFrame filtered = LazyFrame.ScanIceberg(table).Filter(Col("value") > 30.0).Collect();
        Assert.Equal(expected.Count(i => i % 5 != 0 && i / 4.0 > 30.0), filtered.Height);
    }

    private sealed record Inner(int x, string y);

    private sealed record AllTypes(long id, bool? b, int? i, float? f, double? d, decimal? dec, string s, byte[] bin, DateOnly? day, DateTime? naive,
        DateTimeOffset? instant, TimeOnly? t, Inner inner, List<int?> nums, Dictionary<string, long?> tags);

    [Theory]
    [InlineData("12.5", 1250)]
    [InlineData("-12.5", -1250)]
    [InlineData("12", 1200)]
    [InlineData("1.25e1", 1250)] // an exponent read, not taken for digits
    [InlineData("12.500", 1250)]
    public void OrcDecimalStatistics_AreReadExactly(string text, long unscaled) =>
        Assert.Equal(unscaled, OrcDataFiles.Unscaled(text, new IcebergPrimitive(PrimitiveKind.Decimal, Precision: 10, Scale: 2)));

    [Theory]
    [InlineData("")]
    [InlineData("12.345")]
    [InlineData("123456789.5")]
    [InlineData("1x")]
    public void OrcDecimalStatistics_NotOfTheType_AreRefused(string text) =>
        Assert.Contains("is not a value of decimal(10, 2)",
            Assert.Throws<IcebergException>(() => OrcDataFiles.Unscaled(text, new IcebergPrimitive(PrimitiveKind.Decimal, Precision: 10, Scale: 2))).Message);

    [Fact]
    public void EveryTypeWrittenToOrcDataFiles_ReadsBackAsWritten()
    {
        using var dir = new TempDirectory("iceberg-orc-types-");
        string table = Path.Combine(dir.Path, "t");
        AllTypes[] rows =
        [
            new(1, true, -7, 1.5f, -2.25, 1234.5678m, "héllo ✓", [0, 255, 16], new DateOnly(2026, 2, 28), new DateTime(2026, 2, 28, 23, 59, 59).AddTicks(1_234_560),
                new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero), new TimeOnly(13, 14, 15, 123, 456), new Inner(1, "a"), [1, null, 3], new() { ["k"] = 1, ["n"] = null }),
            new(2, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
            new(3, false, int.MaxValue, float.NaN, double.NegativeInfinity, -0.0001m, "", [], new DateOnly(1500, 1, 1), new DateTime(1969, 12, 31, 23, 59, 58).AddTicks(9_999_990),
                new DateTimeOffset(1500, 1, 1, 0, 0, 0, TimeSpan.Zero), TimeOnly.MinValue, new Inner(2, null), [], []),
        ];
        using DataFrame df = DataFrame.From<AllTypes>(rows);
        df.WriteIceberg(table, properties: Orc);
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        ContentFile file = Assert.Single(DataFiles(table));
        Assert.Equal("ORC", file.FileFormat);
        using (OrcFile orc = Open(file)) Assert.Equal(OrcCompression.Zlib, orc.PostScript.Compression); // write.orc.compression-codec's default
        Assert.Equal(df.Columns, sorted.Columns);
        foreach (string column in df.Columns)
        {
            using DataFrame a = df.Select(Col(column)), b = sorted.Select(Col(column));
            Assert.True(a.Equals(b), $"{column}: written {a}, read {b}");
        }
    }

    [Fact]
    public void TheMetrics_AreThoseIcebergTakesFromOrcFiles()
    {
        using var dir = new TempDirectory("iceberg-orc-metrics-");
        string table = Path.Combine(dir.Path, "t");
        AllTypes[] rows =
        [
            new(1, true, -7, float.NaN, -2.25, 1234.5678m, "a string longer than sixteen characters", [0, 255], new DateOnly(2026, 2, 28), null,
                new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).AddTicks(-10), null, new Inner(1, "a"), [1, null, 3], new() { ["k"] = 1 }),
            new(2, true, null, 1.5f, null, null, null, null, null, null, null, null, null, null, null),
            new(3, false, 9, -0.0f, double.NaN, -0.0001m, "b", [], new DateOnly(1500, 1, 1), null,
                new DateTimeOffset(1900, 1, 1, 0, 0, 0, TimeSpan.Zero), null, new Inner(2, null), [], []),
        ];
        using (DataFrame df = DataFrame.From<AllTypes>(rows)) df.WriteIceberg(table, properties: Orc);
        TableMetadata m = MetadataFiles.Load(new LocalFileSystem(table)).Metadata;
        ContentFile file = Assert.Single(DataFiles(table));
        int Id(string name) => FieldId(m, name);
        long? Count((int Id, long Value)[] counts, string name) => counts.Any(c => c.Id == Id(name)) ? counts.Single(c => c.Id == Id(name)).Value : (long?)null;
        byte[] Bound((int Id, byte[] Value)[] bounds, int id) => bounds.Any(b => b.Id == id) ? bounds.Single(b => b.Id == id).Value : null;

        Assert.Equal(3, Count(file.ValueCounts, "id"));
        Assert.Equal(0, Count(file.NullValueCounts, "id"));
        Assert.Equal((3, 1), (Count(file.ValueCounts, "i"), Count(file.NullValueCounts, "i")));
        Assert.Equal(-7, BinaryPrimitives.ReadInt32LittleEndian(Bound(file.LowerBounds, Id("i"))));
        Assert.Equal(9, BinaryPrimitives.ReadInt32LittleEndian(Bound(file.UpperBounds, Id("i"))));
        // Booleans: false below true.
        Assert.Equal([0], Bound(file.LowerBounds, Id("b")));
        Assert.Equal([1], Bound(file.UpperBounds, Id("b")));
        // Floats bounded without NaN (ORC's statistics take the first value, NaN, as both), -0.0 below 0.0; NaN counted.
        Assert.Equal(-0.0f, BinaryPrimitives.ReadSingleLittleEndian(Bound(file.LowerBounds, Id("f"))));
        Assert.True(float.IsNegative(BinaryPrimitives.ReadSingleLittleEndian(Bound(file.LowerBounds, Id("f")))));
        Assert.Equal(1.5f, BinaryPrimitives.ReadSingleLittleEndian(Bound(file.UpperBounds, Id("f"))));
        Assert.Equal(1, Count(file.NanValueCounts, "f"));
        Assert.Equal(1, Count(file.NanValueCounts, "d"));
        Assert.Equal(-2.25, BinaryPrimitives.ReadDoubleLittleEndian(Bound(file.LowerBounds, Id("d"))));
        // Strings cut to 16 characters (the default truncate(16)), the upper bound raised.
        Assert.Equal("a string longer ", Encoding.UTF8.GetString(Bound(file.LowerBounds, Id("s"))!));
        Assert.Equal("b", Encoding.UTF8.GetString(Bound(file.UpperBounds, Id("s"))!));
        // Decimals at the column's scale; dates; timestamps to the microsecond (before 1970 too).
        int scale = ((IcebergPrimitive)m.CurrentSchema.Fields.Single(f => f.Name == "dec").Type).Scale;
        Assert.Equal(-(System.Numerics.BigInteger.Pow(10, scale) / 10_000), new System.Numerics.BigInteger(Bound(file.LowerBounds, Id("dec")), isBigEndian: true));
        Assert.Equal(12_345_678 * System.Numerics.BigInteger.Pow(10, scale - 4), new System.Numerics.BigInteger(Bound(file.UpperBounds, Id("dec")), isBigEndian: true));
        Assert.Equal(new DateOnly(1500, 1, 1).DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber,
            BinaryPrimitives.ReadInt32LittleEndian(Bound(file.LowerBounds, Id("day"))));
        Assert.Equal((new DateTimeOffset(1900, 1, 1, 0, 0, 0, TimeSpan.Zero) - DateTimeOffset.UnixEpoch).Ticks / 10,
            BinaryPrimitives.ReadInt64LittleEndian(Bound(file.LowerBounds, Id("instant"))));
        Assert.Equal((new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero) - DateTimeOffset.UnixEpoch).Ticks / 10 - 1,
            BinaryPrimitives.ReadInt64LittleEndian(Bound(file.UpperBounds, Id("instant"))));
        // Binaries: no bounds (ORC keeps none), but sizes and counts.
        Assert.Null(Bound(file.LowerBounds, Id("bin")));
        Assert.Equal(3, Count(file.ValueCounts, "bin"));
        // Structs, lists and maps: sizes and counts, no bounds; what is inside lists and maps: nothing but NaN counts.
        foreach (string container in (string[])["inner", "nums", "tags"])
        {
            Assert.Contains(file.ColumnSizes, s => s.Id == Id(container));
            Assert.Equal((3, 1), (Count(file.ValueCounts, container), Count(file.NullValueCounts, container)));
        }
        var nums = (IcebergList)m.CurrentSchema.Fields.Single(f => f.Name == "nums").Type;
        Assert.DoesNotContain(file.ColumnSizes, s => s.Id == nums.ElementId);
        Assert.DoesNotContain(file.ValueCounts, s => s.Id == nums.ElementId);
        var inner = (IcebergStruct)m.CurrentSchema.Fields.Single(f => f.Name == "inner").Type;
        // A struct's field under a null struct: its values only, no nulls (ORC counts no value there).
        Assert.Equal((2L, 0L), (file.ValueCounts.Single(s => s.Id == inner.Fields[0].Id).Value, file.NullValueCounts.Single(s => s.Id == inner.Fields[0].Id).Value));
        Assert.Null(file.SplitOffsets); // one stripe
    }

    private sealed record Modes(long id, string s, Inner inner, List<float?> fl, double? d);

    /// <summary>
    /// Which columns have metrics (as Spark's ORC files of the same rows have them): only those whose mode is not none
    /// have sizes and counts, structs too (by their own mode, else the default); NaN counts are not kept for floats in
    /// lists; past the first 100 columns (the inferred default) nothing, structs neither.
    /// </summary>
    [Fact]
    public void TheMetricsModes_DecideWhichColumnsHaveMetrics()
    {
        using var dir = new TempDirectory("iceberg-orc-modes-");
        Modes[] rows = [new(1, "a", new Inner(1, "x"), [float.NaN, 1f], double.NaN), new(2, "b", null, null, 2.0)];
        TableMetadata Written(string name, Dictionary<string, string> properties, Func<DataFrame, DataFrame> shape = null)
        {
            string table = Path.Combine(dir.Path, name);
            using DataFrame df = DataFrame.From<Modes>(rows);
            using DataFrame shaped = shape is null ? df.Clone() : shape(df);
            shaped.WriteIceberg(table, properties: new Dictionary<string, string>(Orc).Concat(properties).ToDictionary());
            return MetadataFiles.Load(new LocalFileSystem(table)).Metadata;
        }
        int[] Ids(TableMetadata m, params string[] names) => [.. names.Select(n => FieldId(m, n)).Order()];

        TableMetadata m = Written("none", new() { ["write.metadata.metrics.default"] = "none", ["write.metadata.metrics.column.s"] = "full",
            ["write.metadata.metrics.column.inner"] = "counts" });
        ContentFile file = Assert.Single(DataFiles(Path.Combine(dir.Path, "none")));
        Assert.Equal(Ids(m, "s", "inner"), file.ColumnSizes.Select(c => c.Id).Order());
        Assert.Equal(Ids(m, "s", "inner"), file.ValueCounts.Select(c => c.Id).Order());
        Assert.Empty(file.NanValueCounts);
        Assert.Equal(Ids(m, "s"), file.LowerBounds.Select(c => c.Id).Order());

        m = Written("default", []);
        file = Assert.Single(DataFiles(Path.Combine(dir.Path, "default")));
        var fl = (IcebergList)m.CurrentSchema.Fields.Single(f => f.Name == "fl").Type;
        Assert.Equal([(FieldId(m, "d"), 1L)], file.NanValueCounts); // not the list's floats
        Assert.DoesNotContain(file.ColumnSizes, c => c.Id == fl.ElementId);

        // 110 more columns before the struct: the first 100 columns have metrics, the rest (the struct too) none.
        m = Written("wide", [], df => df.Select([Col("id"), .. Enumerable.Range(0, 110).Select(i => Lit(i).Alias($"c{i}")), Col("inner")]));
        file = Assert.Single(DataFiles(Path.Combine(dir.Path, "wide")));
        Assert.Contains(file.ColumnSizes, c => c.Id == FieldId(m, "c98"));
        Assert.DoesNotContain(file.ColumnSizes, c => c.Id == FieldId(m, "c99"));
        Assert.DoesNotContain(file.ValueCounts, c => c.Id == FieldId(m, "inner"));
        Assert.Equal(100, file.ValueCounts.Length);
    }

    private sealed record Nanos(long id, DateTime ts);

    /// <summary>Nanosecond timestamps (format version 3): written with the unit NANOS, bounded to the nanosecond.</summary>
    [Fact]
    public void NanosecondTimestamps_AreBoundedToTheNanosecond()
    {
        using var dir = new TempDirectory("iceberg-orc-ns-");
        string table = Path.Combine(dir.Path, "t");
        long low = -86_400_000_000_123, high = 1_700_000_000_123_999_999; // nanoseconds from 1970 (999999 within the millisecond: ORC leaves it out)
        using (DataFrame df = DataFrame.From<Nanos>([new(1, DateTime.UnixEpoch), new(2, DateTime.UnixEpoch)]))
        using (DataFrame ns = df.WithColumns(When(Col("id") == 1L).Then(Lit(low)).Otherwise(Lit(high)).Cast(DataType.Datetime(TimeUnit.Nanoseconds)).Alias("ts")))
            ns.WriteIceberg(table, properties: new Dictionary<string, string>(Orc) { ["format-version"] = "3" });
        TableMetadata m = MetadataFiles.Load(new LocalFileSystem(table)).Metadata;
        Assert.Equal(PrimitiveKind.TimestampNs, ((IcebergPrimitive)m.CurrentSchema.Fields.Single(f => f.Name == "ts").Type).Kind);
        ContentFile file = Assert.Single(DataFiles(table));
        using (OrcFile orc = Open(file)) Assert.Contains(new KeyValuePair<string, string>("iceberg.timestamp-unit", "NANOS"), orc.Footer.Types[2].Attributes);
        int id = FieldId(m, "ts");
        Assert.Equal(low, BinaryPrimitives.ReadInt64LittleEndian(file.LowerBounds.Single(b => b.Id == id).Value));
        Assert.Equal(high, BinaryPrimitives.ReadInt64LittleEndian(file.UpperBounds.Single(b => b.Id == id).Value));
    }

    [Fact]
    public void AFileOfSeveralStripes_HasTheirOffsetsAsSplitOffsets()
    {
        using var dir = new TempDirectory("iceberg-orc-stripes-");
        string table = Path.Combine(dir.Path, "t");
        var properties = new Dictionary<string, string>(Orc) { ["write.orc.stripe-size-bytes"] = "65536", ["write.orc.compression-codec"] = "none" };
        using (DataFrame df = DataFrame.From<Reading>([.. Enumerable.Range(0, 60_000).Select(i => Row(i))])) df.WriteIceberg(table, properties: properties);
        ContentFile file = Assert.Single(DataFiles(table));
        using OrcFile orc = Open(file);
        Assert.True(orc.StripeCount > 1, $"{orc.StripeCount} stripes");
        Assert.Equal(orc.Footer.Stripes.Select(s => (long)s.Offset), file.SplitOffsets!);
        Assert.Equal(3, file.SplitOffsets![0]);
        Assert.Equal(60_000, Ids(table).Length);
    }

    [Fact]
    public void MergeOnReadDeletes_WriteOrcPositionDeleteFiles()
    {
        using var dir = new TempDirectory("iceberg-orc-mor-");
        string table = Path.Combine(dir.Path, "t");
        var properties = new Dictionary<string, string>(Orc) { ["write.delete.mode"] = "merge-on-read", ["format-version"] = "2" };
        using (DataFrame df = DataFrame.From<Reading>([.. Enumerable.Range(0, 100).Select(i => Row(i))]))
            df.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("site")], properties: properties);
        Iceberg.Delete(table, Col("id") == 2L | Col("id") == 40L | Col("id") == 41L);
        Assert.Equal([.. Enumerable.Range(0, 100).Where(i => i is not (2 or 40 or 41)).Select(i => (long)i)], Ids(table));
        List<ContentFile> deletes = DeleteFiles(table);
        Assert.Equal(2, deletes.Count); // one per data file (north: 2, 40; south: 41)
        foreach (ContentFile delete in deletes)
        {
            Assert.Equal(("ORC", FileContent.PositionDeletes), (delete.FileFormat, delete.Content));
            Assert.EndsWith("-deletes.orc", delete.FilePath);
            using OrcFile orc = Open(delete);
            Assert.Equal([new KeyValuePair<string, byte[]>("delete-type", "position"u8.ToArray())], orc.Footer.UserMetadata,
                new KeyValueComparer());
            Assert.Equal([("iceberg.id", "2147483546"), ("iceberg.required", "true")], orc.Footer.Types[1].Attributes.Select(a => (a.Key, a.Value)));
            // File-scoped: the bounds of both columns, the path whole; no counts.
            Assert.NotNull(PositionDeleteFiles.ReferencedFile(delete));
            Assert.Equal([PositionDeleteFiles.PosId, PositionDeleteFiles.FilePathId], delete.LowerBounds.Select(b => b.Id).Order());
            Assert.Empty(delete.ValueCounts);
            Assert.Equal(2, delete.ColumnSizes.Length);
            Assert.Equal([3L], delete.SplitOffsets!); // one stripe's offset, as Java's ORC delete files have it
        }
        // Partition-scoped delete files (several data files' rows) have no bounds.
        using (DataFrame more = DataFrame.From<Reading>([Row(200), Row(202)])) more.WriteIceberg(table);
        Iceberg.SetTableProperties(table, new Dictionary<string, string> { ["write.delete.granularity"] = "partition" });
        Iceberg.Delete(table, Col("id") == 4L | Col("id") == 200L);
        ContentFile scoped = Assert.Single(DeleteFiles(table), d => d.RecordCount >= 2 && PositionDeleteFiles.ReferencedFile(d) is null);
        Assert.Equal("ORC", scoped.FileFormat);
        Assert.Empty(scoped.LowerBounds);
        Assert.Equal([3L], scoped.SplitOffsets!);
        Iceberg.SetTableProperties(table, new Dictionary<string, string> { ["write.delete.granularity"] = "file" });
        // ORC data with Parquet delete files, and Parquet data with ORC ones.
        Iceberg.SetTableProperties(table, new Dictionary<string, string> { ["write.delete.format.default"] = "parquet" });
        Iceberg.Delete(table, Col("id") == 3L);
        Assert.Contains(DeleteFiles(table), d => d.FileFormat == "PARQUET");
        Iceberg.SetTableProperties(table, new Dictionary<string, string> { ["write.format.default"] = "parquet", ["write.delete.format.default"] = "orc" });
        using (DataFrame more = DataFrame.From<Reading>([Row(500), Row(501)])) more.WriteIceberg(table);
        Iceberg.Delete(table, Col("id") == 500L);
        Assert.Contains(DataFiles(table), f => f.FileFormat == "PARQUET");
        Assert.Equal([.. Enumerable.Range(0, 100).Where(i => i is not (2 or 3 or 4 or 40 or 41)).Select(i => (long)i), 202, 501], Ids(table));
    }

    /// <summary>The columns of an ORC file's first stripe with Bloom filters (BLOOM_FILTER_UTF8 streams), each marked in its encoding.</summary>
    private static int[] BloomColumns(ContentFile file)
    {
        using OrcFile orc = Open(file);
        using OrcStripe stripe = orc.ReadStripeAsync(0, static _ => true, false, default).AsTask().GetAwaiter().GetResult();
        int[] columns = [.. stripe.Footer.Streams.Where(static s => s.Kind == OrcStreamKind.BloomFilterUtf8).Select(static s => s.Column)];
        Assert.Equal(columns, Enumerable.Range(0, stripe.Footer.Encodings.Length).Where(c => stripe.Footer.Encodings[c].BloomEncoding == 1));
        return columns;
    }

    /// <summary>
    /// write.orc.bloom.filter.columns gives the named columns of the data files Bloom filters (names as ORC matches
    /// them: letter case ignored, unknown ones passed over); delete files take the same names (Iceberg has no delete
    /// twin), so they have filters only where a name matches theirs, as with "*".
    /// </summary>
    [Fact]
    public void BloomFilterColumns_GiveTheNamedColumnsFilters()
    {
        using var dir = new TempDirectory("iceberg-orc-bloom-");
        string table = Path.Combine(dir.Path, "t");
        var properties = new Dictionary<string, string>(Orc)
        {
            ["write.delete.mode"] = "merge-on-read",
            ["format-version"] = "2",
            ["write.orc.bloom.filter.columns"] = "ID, site,nosuch",
        };
        using (DataFrame df = DataFrame.From<Reading>([.. Enumerable.Range(0, 100).Select(i => Row(i))])) df.WriteIceberg(table, properties: properties);
        ContentFile data = Assert.Single(DataFiles(table));
        Assert.Equal([1, 2], BloomColumns(data));
        Iceberg.Delete(table, Col("id") == 7L);
        Assert.Empty(BloomColumns(Assert.Single(DeleteFiles(table))));

        Iceberg.SetTableProperties(table, new Dictionary<string, string> { ["write.orc.bloom.filter.columns"] = "*" });
        Iceberg.Delete(table, Col("id") == 8L);
        Assert.Contains(DeleteFiles(table), d => BloomColumns(d) is [0, 1, 2]); // root, file_path, pos
        Assert.Equal([.. Enumerable.Range(0, 100).Where(i => i is not (7 or 8)).Select(i => (long)i)], Ids(table));
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame filtered = read.Filter(Col("site") == "south" & Col("id") == 9L);
        Assert.Equal(1, filtered.Height);
    }

    [Theory]
    [InlineData(null, null, null, null, "", 0.05)]
    [InlineData(null, "id", null, "0.2", "id", 0.2)]          // ORC's own properties when Iceberg's are not set
    [InlineData("s", "id", "0.01", "0.2", "s", 0.01)]         // Iceberg's win
    [InlineData("*", null, " 1e-3 ", null, "*", 0.001)]
    public void BloomFilterProperties_FallBackToOrcsOwn(string columns, string orcColumns, string fpp, string orcFpp, string expected, double expectedFpp)
    {
        var p = new Dictionary<string, string>();
        if (columns is not null) p["write.orc.bloom.filter.columns"] = columns;
        if (orcColumns is not null) p["orc.bloom.filter.columns"] = orcColumns;
        if (fpp is not null) p["write.orc.bloom.filter.fpp"] = fpp;
        if (orcFpp is not null) p["orc.bloom.filter.fpp"] = orcFpp;
        OrcWriteOptions options = IcebergWriteSettings.OrcOptions(p);
        Assert.Equal((expected, expectedFpp), (options.BloomFilterColumns, options.BloomFilterFpp));
        Assert.Equal((expected, expectedFpp), (IcebergWriteSettings.OrcOptions(p, deletes: true).BloomFilterColumns, expectedFpp));
    }

    private sealed class KeyValueComparer : IEqualityComparer<KeyValuePair<string, byte[]>>
    {
        public bool Equals(KeyValuePair<string, byte[]> x, KeyValuePair<string, byte[]> y) => x.Key == y.Key && x.Value.AsSpan().SequenceEqual(y.Value);

        public int GetHashCode(KeyValuePair<string, byte[]> obj) => obj.Key.GetHashCode();
    }

    [Theory]
    [InlineData("write.orc.compression-codec", "lzo", "write.orc.compression-codec is lzo, which this writer does not write (no LZO compressor is available)")]
    [InlineData("write.orc.compression-codec", "brotli", "write.orc.compression-codec is 'brotli', which is no ORC codec: use zlib, snappy, zstd, lz4 or none")]
    [InlineData("write.orc.compression-strategy", "fastest", "write.orc.compression-strategy is 'fastest', which is no ORC compression strategy")]
    [InlineData("write.orc.stripe-size-bytes", "-1", "write.orc.stripe-size-bytes is '-1', which is not a positive number of bytes")]
    [InlineData("write.orc.stripe-size-bytes", "1073741825", "write.orc.stripe-size-bytes is 1073741825 bytes, more than this writer gathers in a stripe: give at most 1073741824")]
    [InlineData("orc.stripe.size", "3000000000", "orc.stripe.size is 3000000000 bytes, more than this writer gathers in a stripe")]
    [InlineData("write.delete.orc.compression-codec", "lzo", "write.delete.orc.compression-codec is lzo")]
    [InlineData("write.orc.bloom.filter.fpp", "1.0", "write.orc.bloom.filter.fpp is '1.0', which is no Bloom filter false positive probability: give a number above 0 and below 1")]
    [InlineData("orc.bloom.filter.fpp", "0", "orc.bloom.filter.fpp is '0', which is no Bloom filter false positive probability")]
    public void AnOrcSettingThisWriterDoesNotWrite_IsRefusedBeforeTheTableIsMade(string property, string value, string message)
    {
        using var dir = new TempDirectory("iceberg-orc-refused-");
        string table = Path.Combine(dir.Path, "t");
        using DataFrame rows = DataFrame.From<Reading>([Row(1)]);
        var properties = new Dictionary<string, string> { ["write.format.default"] = "orc", [property] = value };
        // The delete files ORC for their own settings; Parquet otherwise, so that only the data files' settings are checked.
        properties["write.delete.format.default"] = property.StartsWith("write.delete.", StringComparison.Ordinal) ? "orc" : "parquet";
        var error = Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, properties: properties));
        Assert.Contains(message, error.Message);
        Assert.False(Directory.Exists(table) && Directory.EnumerateFileSystemEntries(table).Any(), "nothing of the table stays");
        error = Assert.Throws<IcebergException>(() => Iceberg.CreateTable(table, PolarsSchema.From<Reading>(), properties: properties));
        Assert.Contains(message, error.Message);
    }

    private sealed record Moment(long id, DateTime naive);

    /// <summary>
    /// A timestamp of the last second before 1970 whose fraction reaches a millisecond is refused (every ORC reader
    /// reads it a second late), naming the column and the value; also when a rewrite moves it from a Parquet file.
    /// </summary>
    [Fact]
    public void ATimestampOrcReadersReadASecondLate_IsRefused()
    {
        using var dir = new TempDirectory("iceberg-orc-late-");
        string table = Path.Combine(dir.Path, "t");
        Moment late = new(2, new DateTime(1969, 12, 31, 23, 59, 59, 500));
        using (DataFrame rows = DataFrame.From<Moment>([new(1, new DateTime(1969, 12, 31, 23, 59, 58, 500)), late]))
        {
            var error = Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, properties: Orc));
            Assert.Contains("'naive'", error.Message);
            Assert.Contains("1969-12-31 23:59:59.5", error.Message);
            Assert.Contains("one second late", error.Message);
            Assert.Empty(Directory.Exists(Path.Combine(table, "data")) ? Directory.GetFiles(Path.Combine(table, "data"), "*", SearchOption.AllDirectories) : []);
        }

        // Partitioned (the keyed sink) too.
        using (DataFrame rows = DataFrame.From<Moment>([new(1, new DateTime(1969, 12, 31, 23, 59, 58, 500)), late]))
        {
            var error = Assert.Throws<IcebergException>(() => rows.WriteIceberg(Path.Combine(dir.Path, "k"), partitionBy: [IcebergPartitionField.Identity("id")], properties: Orc));
            Assert.Contains("'naive'", error.Message);
        }

        string parquet = Path.Combine(dir.Path, "p");
        using (DataFrame rows = DataFrame.From<Moment>([new(1, new DateTime(2000, 1, 1)), late])) rows.WriteIceberg(parquet);
        Iceberg.SetTableProperties(parquet, Orc);
        var rewrite = Assert.Throws<IcebergException>(() => Iceberg.Delete(parquet, Col("id") == 1L));
        Assert.Contains("one second late", rewrite.Message);
        Assert.Equal([1L, 2], Ids(parquet)); // nothing committed
    }

    private sealed record Part(long id, string part);

    /// <summary>
    /// Format version 3: rows rewritten into ORC files keep their lineage, in the files' <c>_row_id</c> and
    /// <c>_last_updated_sequence_number</c> columns (long, with their reserved ids), as Spark's ORC files hold them.
    /// </summary>
    [Fact]
    public void RowsRewrittenInAVersion3Table_KeepTheirLineageInTheOrcFiles()
    {
        using var dir = new TempDirectory("iceberg-orc-v3-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame df = DataFrame.From<Part>([new(1, "a"), new(2, "b"), new(3, "a")]))
            df.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")], properties: new Dictionary<string, string>(Orc) { ["format-version"] = "3" });
        string[] before = Lineage(table);
        Iceberg.Update(table, Col("id") == 3L, new Dictionary<string, Expr> { ["part"] = Lit("a") });
        string[] after = Lineage(table);
        // Row 1 rewritten as it was (its id and sequence), row 3 updated (its id, the update's sequence), row 2 untouched.
        Assert.Equal(before[0], after[0]);
        Assert.Equal(before[1], after[1]);
        Assert.Equal(before[2].Split(':')[1], after[2].Split(':')[1]);
        Assert.Equal("2", after[2].Split(':')[2]);
        ContentFile rewritten = DataFiles(table).Single(f => f.Partition is ["a"]);
        Assert.Equal("ORC", rewritten.FileFormat);
        using OrcFile orc = Open(rewritten);
        Assert.Equal(["id", "part", "_row_id", "_last_updated_sequence_number"], orc.Footer.Types[0].FieldNames);
        Assert.Equal([("iceberg.id", RowLineage.RowIdFieldId.ToString()), ("iceberg.long-type", "LONG"), ("iceberg.required", "false")],
            orc.Footer.Types[3].Attributes.Select(a => (a.Key, a.Value)));
        // The lineage columns' metrics, as Spark's ORC files of version 3 tables have them: sizes and counts, the row ids' bounds.
        int lastUpdated = RowLineage.LastUpdatedFieldId;
        Assert.Contains(rewritten.ColumnSizes, c => c.Id == RowLineage.RowIdFieldId);
        Assert.Contains(rewritten.ValueCounts, c => c.Id == lastUpdated);
        Assert.Contains(rewritten.LowerBounds, c => c.Id == RowLineage.RowIdFieldId);

        static string[] Lineage(string table)
        {
            using DataFrame read = DataFrame.ReadIceberg(table, includeRowLineage: true);
            using DataFrame sorted = read.Sort(Col("id"));
            long[] ids = sorted["id"].ToArray<long>();
            long?[] rowIds = sorted["_row_id"].ToArray<long?>(), sequences = sorted["_last_updated_sequence_number"].ToArray<long?>();
            return [.. ids.Select((id, i) => $"{id}:{rowIds[i]?.ToString() ?? "-"}:{sequences[i]?.ToString() ?? "-"}")];
        }
    }

    /// <summary>
    /// The oracle of the manifests' metrics (twin_metrics.py, outside the repository): with SESERAGI_ORC_TWIN set to its
    /// warehouse, each source table Spark wrote there (<c>db/&lt;case&gt;_src</c>) is written again by this writer as
    /// <c>db/&lt;case&gt;_ours</c> with the case's properties (twins.json); the script then compares their metrics with
    /// those of Spark's own ORC copy. Without the variable it does nothing.
    /// </summary>
    [Fact]
    public void TwinTables()
    {
        if (Environment.GetEnvironmentVariable("SESERAGI_ORC_TWIN") is not { Length: > 0 } warehouse) return;
        using var cases = System.Text.Json.JsonDocument.Parse(File.ReadAllBytes(Path.Combine(warehouse, "twins.json")));
        foreach (var c in cases.RootElement.EnumerateObject())
        {
            string ours = Path.Combine(warehouse, "db", c.Name + "_ours");
            if (Directory.Exists(ours)) Directory.Delete(ours, recursive: true);
            Dictionary<string, string> properties = c.Value.EnumerateObject().ToDictionary(static p => p.Name, static p => p.Value.GetString()!);
            using DataFrame rows = DataFrame.ReadIceberg(Path.Combine(warehouse, "db", c.Name + "_src"));
            rows.WriteIceberg(ours, properties: properties);
        }
    }
}
