using System.Text;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Z-order compaction of Iceberg tables at a path through the public API: every file chosen is rewritten, partition by
/// partition, its rows sorted along Iceberg's Z-order curve (checked here against a bit-by-bit model of Java's
/// <c>ZOrderByteUtils</c> bytes, as Spark lays rows out) into files of contiguous ranges that record no sort order;
/// identity partition columns passed over; the refusals. (Against Spark: the integration tests.)
/// </summary>
public class IcebergZOrderTests
{
    private sealed record Row(long id, int? a, string s, double? d, string part);

    private sealed record Typed(long id, bool? b, float? f, byte[] bin, DateOnly? day, DateTime? naive, DateTimeOffset? zoned);

    private sealed record Inner(int? y);

    private sealed record Odd(long id, decimal? x, Inner st, TimeOnly? t);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static List<ContentFile> DataFiles(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        string root = m.Location.TrimEnd('/') + "/";
        return [.. ManifestReader.ReadList(fs, m.CurrentSnapshot!.ManifestList![root.Length..])
            .SelectMany(f => ManifestReader.ReadEntries(fs, f with { Path = f.Path[root.Length..] }))
            .Where(static e => e.Status != EntryStatus.Deleted && e.Content == FileContent.Data).OrderBy(static f => f.FilePath, StringComparer.Ordinal)];
    }

    private static long[] Ids(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted["id"].ToArray<long>();
    }

    // ---- A model of Java's bytes (Iceberg 1.12 ZOrderByteUtils, as Spark calls it), bit by bit ----

    private const ulong Sign = 0x8000_0000_0000_0000UL;

    private static ulong Whole(long? v) => v is { } x ? (ulong)x ^ Sign : 0;

    private static ulong Floating(double? v)
    {
        if (v is not { } d) return 0;
        if (double.IsNaN(d)) return 0xFFF8_0000_0000_0000UL;
        long bits = BitConverter.DoubleToInt64Bits(d);
        return (ulong)(bits ^ ((bits >> 63) | long.MinValue));
    }

    // The UTF-8 bytes of whole characters that fit in eight, zero-padded.
    private static ulong Text(string v)
    {
        if (v is null) return 0;
        List<byte> bytes = [];
        foreach (Rune r in v.EnumerateRunes())
        {
            byte[] encoded = Encoding.UTF8.GetBytes(r.ToString());
            if (bytes.Count + encoded.Length > 8) break;
            bytes.AddRange(encoded);
        }
        return Bytes([.. bytes]);
    }

    private static ulong Bytes(byte[] v)
    {
        if (v is null) return 0;
        ulong image = 0;
        for (int i = 0; i < 8; i++) image = (image << 8) | (i < v.Length ? v[i] : 0UL);
        return image;
    }

    // The columns' 64 bits interleaved from the top, column 0 first at each level: the key as hex (ordinal = unsigned).
    private static string Key(params ulong[] images)
    {
        var key = new byte[8 * images.Length];
        for (int bit = 63, at = 0; bit >= 0; bit--)
        {
            foreach (ulong image in images)
            {
                if (((image >> bit) & 1) != 0) key[at / 8] |= (byte)(0x80 >> (at % 8));
                at++;
            }
        }
        return Convert.ToHexStringLower(key);
    }

    /// <summary>Each file's keys in the file's order: each file's keys never go down, and the files' ranges do not overlap.</summary>
    private static void LaidOutAlongTheCurve(List<ContentFile> files, Func<DataFrame, string[]> keys)
    {
        List<(string First, string Last)> ranges = [];
        foreach (ContentFile file in files)
        {
            Assert.Equal(0, file.SortOrderId);
            using DataFrame read = DataFrame.ReadParquet(file.FilePath);
            string[] k = keys(read);
            for (int i = 1; i < k.Length; i++)
                Assert.True(string.CompareOrdinal(k[i - 1], k[i]) <= 0, $"{Path.GetFileName(file.FilePath)}: row {i} key {k[i]} is below the row before's {k[i - 1]}");
            ranges.Add((k[0], k[^1]));
        }
        ranges.Sort(static (x, y) => string.CompareOrdinal(x.First, y.First));
        for (int i = 1; i < ranges.Count; i++)
            Assert.True(string.CompareOrdinal(ranges[i - 1].Last, ranges[i].First) <= 0, $"file ranges overlap: {ranges[i - 1]} and {ranges[i]}");
    }

    private static string[] KeysOfAS(DataFrame rows)
    {
        int?[] a = rows["a"].ToArray<int?>();
        string[] s = rows["s"].ToArray<string>();
        return [.. a.Select((v, i) => Key(Whole(v), Text(s[i])))];
    }

    private static Row RandomRow(Random random, long id, string part) => new(id,
        random.Next(10) == 0 ? null : random.Next(-1000, 1000),
        random.Next(10) == 0 ? null : string.Concat(Enumerable.Range(0, random.Next(0, 12)).Select(_ => "aé字z"[random.Next(4)])),
        random.Next(10) == 0 ? null : random.Next(6) switch { 0 => double.NaN, 1 => -0.0, _ => (random.NextDouble() - 0.5) * 1e6 },
        part);

    /// <summary>Six appends of 200 random rows (partition part: a, then b).</summary>
    private static string Table(TempDirectory dir, bool partitioned = false, Dictionary<string, string> properties = null)
    {
        string table = Path.Combine(dir.Path, "t");
        IcebergPartitionField[] partitionBy = partitioned ? [IcebergPartitionField.Identity("part")] : [];
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), partitionBy, properties: properties);
        var random = new Random(20261203);
        for (int f = 0; f < 6; f++)
        {
            using DataFrame rows = DataFrame.From<Row>([.. Enumerable.Range(0, 200).Select(i => RandomRow(random, f * 200 + i, i % 2 == 0 ? "a" : "b"))]);
            rows.WriteIceberg(table);
        }
        return table;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rows_are_laid_out_along_the_curve_in_files_of_contiguous_ranges(bool async)
    {
        using var dir = new TempDirectory("iceberg-zorder-");
        // A small target size: the rows are cut into several files.
        string table = Table(dir, properties: new() { ["write.target-file-size-bytes"] = "6000" });
        long[] before = Ids(table);
        int files0 = DataFiles(table).Count;

        if (async) await Iceberg.RewriteDataFilesAsync(table, zOrderColumns: ["a", "s"]);
        else Iceberg.RewriteDataFiles(table, zOrderColumns: ["a", "s"]);

        Assert.Equal(before, Ids(table));
        IReadOnlyDictionary<string, string> summary = Metadata(table).CurrentSnapshot!.Summary;
        Assert.Equal(("replace", $"{files0}", "1200"), (summary["operation"], summary["deleted-data-files"], summary["added-records"]));
        List<ContentFile> files = DataFiles(table);
        Assert.True(files.Count > 1, $"{files.Count} files");
        LaidOutAlongTheCurve(files, KeysOfAS);
    }

    [Fact]
    public void Every_file_is_rewritten_even_one_of_the_right_size_and_the_order_of_the_columns_matters()
    {
        using var dir = new TempDirectory("iceberg-zorder-");
        string table = Path.Combine(dir.Path, "t");
        var random = new Random(5);
        using (DataFrame rows = DataFrame.From<Row>([.. Enumerable.Range(0, 500).Select(i => RandomRow(random, i, "a"))]))
            rows.WriteIceberg(table);
        long snapshot = Metadata(table).CurrentSnapshotId!.Value;
        Iceberg.RewriteDataFiles(table);
        Assert.Equal(snapshot, Metadata(table).CurrentSnapshotId); // compaction: one file, nothing to do

        Iceberg.RewriteDataFiles(table, zOrderColumns: ["s", "a"]);

        Assert.NotEqual(snapshot, Metadata(table).CurrentSnapshotId);
        LaidOutAlongTheCurve(DataFiles(table), static rows =>
        {
            int?[] a = rows["a"].ToArray<int?>();
            string[] s = rows["s"].ToArray<string>();
            return [.. a.Select((v, i) => Key(Text(s[i]), Whole(v)))];
        });
        // Again: rewritten again (no "already Z-ordered" check, as Spark's rewrite-all).
        long z = Metadata(table).CurrentSnapshotId!.Value;
        Iceberg.RewriteDataFiles(table, zOrderColumns: ["s", "a"]);
        Assert.NotEqual(z, Metadata(table).CurrentSnapshotId);
    }

    [Fact]
    public void Identity_partition_columns_are_passed_over_and_where_chooses_the_files()
    {
        using var dir = new TempDirectory("iceberg-zorder-");
        string table = Table(dir, partitioned: true);
        Assert.Equal(12, DataFiles(table).Count);

        Iceberg.RewriteDataFiles(table, where: Col("part") == "b", zOrderColumns: ["part", "a", "s"]);

        List<ContentFile> files = DataFiles(table);
        Assert.Equal(6, files.Count(static f => (string)f.Partition[0]! == "a")); // not chosen: as they were
        List<ContentFile> b = [.. files.Where(static f => (string)f.Partition[0]! == "b")];
        Assert.Single(b);
        LaidOutAlongTheCurve(b, KeysOfAS);

        var e = Assert.Throws<IcebergException>(() => Iceberg.RewriteDataFiles(table, zOrderColumns: ["part", "part"]));
        Assert.Equal($"The table at {table} was not compacted: every column given to Z-order by ('part') is an identity partition column, whose value is the "
                     + "same throughout each partition: give at least one other column.", e.Message);
    }

    [Fact]
    public void In_a_sorted_table_z_ordered_files_record_no_order_and_a_later_compaction_sorts_them_again()
    {
        using var dir = new TempDirectory("iceberg-zorder-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), sortOrder: [IcebergSortField.Asc("id")]);
        var random = new Random(9);
        for (int f = 0; f < 3; f++)
        {
            using DataFrame rows = DataFrame.From<Row>([.. Enumerable.Range(0, 100).Select(i => RandomRow(random, f * 100 + i, "a"))]);
            rows.WriteIceberg(table);
        }
        Assert.All(DataFiles(table), static f => Assert.Equal(1, f.SortOrderId));

        Iceberg.RewriteDataFiles(table, zOrderColumns: ["a", "s"]);
        LaidOutAlongTheCurve(DataFiles(table), KeysOfAS);

        Iceberg.RewriteDataFiles(table);
        ContentFile sorted = Assert.Single(DataFiles(table));
        Assert.Equal(1, sorted.SortOrderId);
        using DataFrame read = DataFrame.ReadParquet(sorted.FilePath);
        Assert.Equal([.. Enumerable.Range(0, 300).Select(static i => (long)i)], read["id"].ToArray<long>());
    }

    [Fact]
    public void Every_type_Java_z_orders_is_laid_out_by_Javas_bytes()
    {
        using var dir = new TempDirectory("iceberg-zorder-");
        string table = Path.Combine(dir.Path, "t");
        var random = new Random(31);
        DateTime epoch = DateTime.UnixEpoch;
        for (int f = 0; f < 3; f++)
        {
            using DataFrame rows = DataFrame.From<Typed>([.. Enumerable.Range(0, 150).Select(i => new Typed(f * 150 + i,
                random.Next(5) == 0 ? null : random.Next(2) == 0,
                random.Next(8) == 0 ? null : random.Next(4) == 0 ? -0.0f : (float)(random.NextDouble() - 0.5) * 100,
                random.Next(8) == 0 ? null : (byte[])[1, 2, .. Enumerable.Range(0, random.Next(0, 9)).Select(_ => (byte)random.Next(256))],
                random.Next(8) == 0 ? null : DateOnly.FromDateTime(epoch).AddDays(random.Next(-40, 40)),
                random.Next(8) == 0 ? null : epoch.AddTicks(random.NextInt64(-20_000_000, 20_000_000) * 10),
                random.Next(8) == 0 ? null : new DateTimeOffset(epoch).AddTicks(random.NextInt64(-5_000_000, 5_000_000) * 10)))]);
            rows.WriteIceberg(table);
        }
        long[] before = Ids(table);

        Iceberg.RewriteDataFiles(table, zOrderColumns: ["b", "f", "bin", "day", "naive", "zoned"]);

        Assert.Equal(before, Ids(table));
        LaidOutAlongTheCurve(DataFiles(table), static rows =>
        {
            bool?[] b = rows["b"].ToArray<bool?>();
            float?[] f = rows["f"].ToArray<float?>();
            byte[][] bin = rows["bin"].ToArray<byte[]>();
            DateOnly?[] day = rows["day"].ToArray<DateOnly?>();
            DateTime?[] naive = rows["naive"].ToArray<DateTime?>();
            DateTimeOffset?[] zoned = rows["zoned"].ToArray<DateTimeOffset?>();
            return [.. b.Select((v, i) => Key(
                v == true ? 0x8100_0000_0000_0000UL : 0,
                Floating(f[i]),
                Bytes(bin[i]),
                Whole(day[i] is { } d ? d.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber : null),
                Whole(naive[i] is { } n ? (n - DateTime.UnixEpoch).Ticks / 10 : null),
                // Spark keys a timestamp with a zone by whole seconds (rounded down).
                Whole(zoned[i] is { } z ? (long)Math.Floor((z - DateTimeOffset.UnixEpoch).Ticks / 1e7) : null)))];
        });
    }

    [Fact]
    public void A_column_given_twice_weighs_twice_and_a_group_of_deleted_rows_writes_nothing()
    {
        using var dir = new TempDirectory("iceberg-zorder-");
        string table = Table(dir, partitioned: true, properties: new() { ["write.delete.mode"] = "merge-on-read" });
        // Every row of partition b deleted by position: its group hands the engine's keys no rows.
        Iceberg.Delete(table, Col("part") == "b");
        long[] before = Ids(table);

        Iceberg.RewriteDataFiles(table, zOrderColumns: ["a", "a", "s"]);

        Assert.Equal(before, Ids(table));
        List<ContentFile> files = DataFiles(table);
        Assert.All(files, static f => Assert.Equal("a", (string)f.Partition[0]!));
        LaidOutAlongTheCurve(files, static rows =>
        {
            int?[] a = rows["a"].ToArray<int?>();
            string[] s = rows["s"].ToArray<string>();
            return [.. a.Select((v, i) => Key(Whole(v), Whole(v), Text(s[i])))];
        });
    }

    [Fact]
    public void A_format_version_3_table_keeps_its_rows_lineage()
    {
        using var dir = new TempDirectory("iceberg-zorder-");
        string table = Table(dir, properties: new() { ["format-version"] = "3" });
        string[] Lineage()
        {
            using DataFrame read = DataFrame.ReadIceberg(table, includeRowLineage: true);
            using DataFrame sorted = read.Sort(Col("id"));
            long[] ids = sorted["id"].ToArray<long>();
            long?[] rowIds = sorted["_row_id"].ToArray<long?>(), sequences = sorted["_last_updated_sequence_number"].ToArray<long?>();
            return [.. ids.Select((id, i) => $"{id}:{rowIds[i]}:{sequences[i]}")];
        }
        string[] before = Lineage();

        Iceberg.RewriteDataFiles(table, zOrderColumns: ["a", "s"]);

        Assert.Equal(before, Lineage());
        LaidOutAlongTheCurve(DataFiles(table), KeysOfAS);
    }

    [Fact]
    public void Columns_that_cannot_be_z_ordered_by_are_refused()
    {
        using var dir = new TempDirectory("iceberg-zorder-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Odd>([new(1, 1.5m, new Inner(2), new TimeOnly(1, 2)), new(2, null, new Inner(null), null)]))
            rows.WriteIceberg(table);
        string prefix = $"The table at {table} was not compacted: ";

        string Refused(params string[] columns) => Assert.Throws<IcebergException>(() => Iceberg.RewriteDataFiles(table, zOrderColumns: columns)).Message;

        Assert.Equal(prefix + "Z-ordering takes at least one column.", Refused());
        string x = Refused("id", "x");
        Assert.StartsWith(prefix + "the column 'x' is of type decimal(", x);
        Assert.EndsWith("which rows are not Z-ordered by: Z-order by columns of types int, long, float, double, boolean, string, binary, fixed, uuid, date, "
                        + "timestamp or timestamptz.", x);
        Assert.StartsWith(prefix + "the column 't' is of type time,", Refused("t"));
        Assert.StartsWith(prefix + "the column 'st' is of type struct,", Refused("st"));
        Assert.Equal(prefix + "'st.y' is a field of a struct: rows are Z-ordered by top-level columns.", Refused("st.y"));
        Assert.Equal(prefix + "the table has no column 'ID' to Z-order by (names are matched exactly): its columns are 'id', 'x', 'st', 't'.", Refused("ID"));
        Assert.Single(Metadata(table).Snapshots);
    }
}
