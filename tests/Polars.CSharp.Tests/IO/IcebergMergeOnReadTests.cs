using System.Text;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Polars.NET.Core.Storage;

namespace Polars.CSharp.Tests;

/// <summary>
/// Merge-on-read deletes of Iceberg tables at a path (<c>write.delete.mode</c> <c>merge-on-read</c>), read back by our
/// reader: the rows a delete matches go to position delete files (one per data file, holding again that file's earlier
/// ones; or one per partition), as Spark with Iceberg 1.12 writes them. (Against Spark: the integration tests.)
/// </summary>
public class IcebergMergeOnReadTests
{
    private sealed record Row(long id, string part, double? x);

    private static readonly IcebergPartitionField[] ByPart = [IcebergPartitionField.Identity("part")];

    private static long[] Ids(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return sorted["id"].ToArray<long>();
    }

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static IReadOnlyDictionary<string, string> Summary(string table) => Metadata(table).CurrentSnapshot!.Summary;

    /// <summary>The live files of the current snapshot of a content, with their entries' fields.</summary>
    private static List<ContentFile> Live(string table, FileContent content)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        string root = m.Location.TrimEnd('/') + "/";
        string Relative(string path) => path.Replace("file:", "")[root.Replace("file:", "").Length..];
        return [.. ManifestReader.ReadList(fs, Relative(m.CurrentSnapshot!.ManifestList!))
            .SelectMany(manifest => ManifestReader.ReadEntries(fs, manifest with { Path = Relative(manifest.Path) }))
            .Where(e => e.Status != EntryStatus.Deleted && e.Content == content)];
    }

    /// <summary>A delete file's rows as data file name and position.</summary>
    private static string[] Rows(ContentFile delete)
    {
        var fs = new LocalFileSystem("/");
        Dictionary<string, List<long>> rows = PositionDeletes.Read(new FileSystemRandomAccess(fs, delete.FilePath.TrimStart('/'), delete.FileSizeInBytes), delete);
        return [.. rows.SelectMany(p => p.Value.Select(pos => $"{Path.GetFileName(p.Key)}@{pos}"))];
    }

    /// <summary>A merge-on-read table partitioned by part: a=[1, 2, 3] and b=[4, 5] in one snapshot, a=[6, 7] in a second.</summary>
    private static string Table(TempDirectory dir, Dictionary<string, string> more = null)
    {
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), ByPart, properties: new Dictionary<string, string>(more ?? [])
        {
            ["write.delete.mode"] = "merge-on-read",
        });
        using (DataFrame first = DataFrame.From<Row>([new(1, "a", 1.5), new(2, "a", null), new(3, "a", 7), new(4, "b", -1), new(5, "b", 2)]))
            first.WriteIceberg(table);
        using (DataFrame second = DataFrame.From<Row>([new(6, "a", 0), new(7, "a", 3)])) second.WriteIceberg(table);
        return table;
    }

    [Fact]
    public void A_delete_writes_the_rows_it_matches_to_a_position_delete_file_of_their_data_file()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir);
        string[] dataBefore = [.. Live(table, FileContent.Data).Select(f => f.FilePath).Order()];

        Iceberg.Delete(table, Col("id") == 2L);

        Assert.Equal([1L, 3, 4, 5, 6, 7], Ids(table));
        Assert.Equal(dataBefore, Live(table, FileContent.Data).Select(f => f.FilePath).Order().ToArray());
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal("delete", summary["operation"]);
        Assert.Equal("1", summary["added-position-delete-files"]);
        Assert.Equal("1", summary["added-delete-files"]);
        Assert.Equal("1", summary["added-position-deletes"]);
        Assert.Equal("1", summary["total-delete-files"]);
        Assert.Equal("1", summary["total-position-deletes"]);
        Assert.Equal("7", summary["total-records"]);
        Assert.False(summary.ContainsKey("deleted-data-files"));

        ContentFile delete = Assert.Single(Live(table, FileContent.PositionDeletes));
        ContentFile data = Live(table, FileContent.Data).Single(f => f.RecordCount == 3);
        Assert.Equal(["a"], delete.Partition);
        Assert.Equal(data.SpecId, delete.SpecId);
        Assert.Equal("PARQUET", delete.FileFormat);
        Assert.Matches(@"/data/part=a/00000-0-[0-9a-f-]{36}-00001-deletes\.parquet$", delete.FilePath);
        Assert.Equal([$"{Path.GetFileName(data.FilePath)}@1"], Rows(delete));
        // Java's entry of a delete file of one data file: column sizes, the whole path and the positions as bounds, no counts.
        Assert.Equal([PositionDeleteFiles.PosId, PositionDeleteFiles.FilePathId], delete.ColumnSizes.Select(c => c.Id).Order());
        Assert.Equal(data.FilePath, Encoding.UTF8.GetString(delete.LowerBounds.Single(b => b.Id == PositionDeleteFiles.FilePathId).Value));
        Assert.Equal(data.FilePath, Encoding.UTF8.GetString(delete.UpperBounds.Single(b => b.Id == PositionDeleteFiles.FilePathId).Value));
        Assert.Equal(1L, BitConverter.ToInt64(delete.LowerBounds.Single(b => b.Id == PositionDeleteFiles.PosId).Value));
        Assert.Empty(delete.ValueCounts);
        Assert.Empty(delete.NullValueCounts);
        Assert.Null(delete.ReferencedDataFile);
        Assert.Null(delete.SortOrderId);
        Assert.NotNull(delete.SplitOffsets);

        // The file itself: the spec's two required columns with their ids, the delete schema and type in its metadata.
        using ParquetFile file = ParquetFile.Open(delete.FilePath);
        Assert.Equal([("file_path", 2147483546), ("pos", 2147483545)], file.Metadata.Schema.Skip(1).Select(e => (e.Name, e.FieldId ?? 0)));
        Assert.All(file.Metadata.Schema.Skip(1), e => Assert.Equal(0, e.Repetition)); // required
        Dictionary<string, string> kv = file.Metadata.KeyValueMetadata.ToDictionary();
        Assert.Equal("position", kv["delete-type"]);
        Assert.Equal("""{"type":"struct","schema-id":0,"fields":[{"id":2147483546,"name":"file_path","required":true,"type":"string","doc":"Path of a file in which a deleted row is stored"},{"id":2147483545,"name":"pos","required":true,"type":"long","doc":"Ordinal position of a deleted row in the data file"}]}""",
            kv["iceberg.schema"]);
    }

    [Fact]
    public void A_second_delete_on_a_file_holds_its_earlier_deletes_again_and_removes_them()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir);
        Iceberg.Delete(table, Col("id") == 2L);
        string first = Assert.Single(Live(table, FileContent.PositionDeletes)).FilePath;

        Iceberg.Delete(table, Col("id") == 3L);

        Assert.Equal([1L, 4, 5, 6, 7], Ids(table));
        ContentFile delete = Assert.Single(Live(table, FileContent.PositionDeletes));
        Assert.NotEqual(first, delete.FilePath);
        Assert.Equal(2, delete.RecordCount);
        Assert.Equal(["@1", "@2"], Rows(delete).Select(r => r[r.IndexOf('@')..]));
        Assert.Equal(1L, BitConverter.ToInt64(delete.LowerBounds.Single(b => b.Id == PositionDeleteFiles.PosId).Value));
        Assert.Equal(2L, BitConverter.ToInt64(delete.UpperBounds.Single(b => b.Id == PositionDeleteFiles.PosId).Value));
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal("1", summary["removed-position-delete-files"]);
        Assert.Equal("1", summary["removed-delete-files"]);
        Assert.Equal("1", summary["removed-position-deletes"]);
        Assert.Equal("2", summary["added-position-deletes"]);
        Assert.Equal("1", summary["total-delete-files"]);
        Assert.Equal("2", summary["total-position-deletes"]);
    }

    [Fact]
    public void Positions_are_the_rows_places_in_their_files_with_rows_deleted_before_them()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir);
        // The second delete reads the file with its first row deleted: its positions still count that row.
        Iceberg.Delete(table, Col("id") == 1L);
        Iceberg.Delete(table, Col("id") == 3L | Col("id") == 7L);

        Assert.Equal([2L, 4, 5, 6], Ids(table));
        Assert.Equal(["@0", "@1", "@2"], Live(table, FileContent.PositionDeletes).SelectMany(Rows).Select(r => r[r.IndexOf('@')..]).Order());
    }

    [Fact]
    public void Partition_granularity_writes_one_delete_file_per_partition_without_bounds_and_merges_none()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir, new() { ["write.delete.granularity"] = "partition" });
        Iceberg.Delete(table, Col("id") == 1L | Col("id") == 6L | Col("id") == 4L);

        List<ContentFile> deletes = Live(table, FileContent.PositionDeletes);
        Assert.Equal(2, deletes.Count);
        ContentFile a = deletes.Single(d => (string)d.Partition[0]! == "a");
        Assert.Equal(2, a.RecordCount); // two data files' rows in one file, ordered by path
        string[] paths = [.. Rows(a).Select(r => r[..r.IndexOf('@')])];
        Assert.Equal(paths.Order(StringComparer.Ordinal), paths);
        Assert.Equal(2, paths.Distinct().Count());
        Assert.Empty(a.LowerBounds);
        Assert.Empty(a.UpperBounds);
        Assert.NotEmpty(deletes.Single(d => (string)d.Partition[0]! == "b").LowerBounds); // one data file's: bounds

        Iceberg.Delete(table, Col("id") == 2L);
        Assert.Equal(3, Live(table, FileContent.PositionDeletes).Count);
        Assert.False(Summary(table).ContainsKey("removed-delete-files"));
        Assert.Equal([3L, 5, 7], Ids(table));
    }

    [Fact]
    public void Delete_files_take_the_delete_format_and_codec_else_the_data_files()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string avro = Table(dir, new() { ["write.delete.format.default"] = "avro" });
        Iceberg.Delete(avro, Col("id") == 2L);
        ContentFile delete = Assert.Single(Live(avro, FileContent.PositionDeletes));
        Assert.Equal("AVRO", delete.FileFormat);
        Assert.EndsWith("-deletes.avro", delete.FilePath);
        Assert.Empty(delete.ColumnSizes); // Java writes no metrics for Avro delete files
        Assert.Empty(delete.LowerBounds);
        Assert.Equal([1L, 3, 4, 5, 6, 7], Ids(avro));
        // Not file-scoped (no bounds): a second delete adds a file.
        Iceberg.Delete(avro, Col("id") == 3L);
        Assert.Equal(2, Live(avro, FileContent.PositionDeletes).Count);
        Assert.Equal([1L, 4, 5, 6, 7], Ids(avro));

        // Codecs: the delete files' own (and its level), else the data files' (and theirs).
        PositionDeleteFormat Format(params (string, string)[] p) => IcebergWriteSettings.DeleteFormat(p.ToDictionary(x => x.Item1, x => x.Item2), "t");
        Assert.IsType<GzipCompression>(Format().ParquetCompression);
        Assert.IsType<SnappyCompression>(Format(("write.parquet.compression-codec", "snappy")).ParquetCompression);
        Assert.IsType<GzipCompression>(Format(("write.parquet.compression-codec", "snappy"), ("write.delete.parquet.compression-codec", "gzip")).ParquetCompression);
        // A zstd level of the data files' is not given to the delete files' own gzip (it is no gzip level).
        Assert.IsType<GzipCompression>(Format(("write.parquet.compression-codec", "zstd"), ("write.parquet.compression-level", "19"),
            ("write.delete.parquet.compression-codec", "gzip")).ParquetCompression);
        var level = Assert.Throws<IcebergException>(() => Format(("write.parquet.compression-codec", "zstd"), ("write.delete.parquet.compression-level", "40")));
        Assert.Contains("write.delete.parquet.compression-level is 40", level.Message);
        Assert.Equal(TableFileFormat.Avro, Format(("write.format.default", "avro")).Format);
        Assert.Equal(TableFileFormat.Parquet, Format(("write.format.default", "avro"), ("write.delete.format.default", "parquet")).Format);
        Assert.Equal(TableFileFormat.Orc, Format(("write.format.default", "orc")).Format);
        Assert.Equal(TableFileFormat.Parquet, Format(("write.format.default", "orc"), ("write.delete.format.default", "parquet")).Format);
        Assert.Equal(TableFileFormat.Orc, Format(("write.delete.format.default", "ORC")).Format);
        Assert.IsType<ZstandardCompression>(Format(("write.delete.format.default", "avro"), ("write.avro.compression-codec", "zstd")).AvroCompression);
        Assert.IsType<SnappyCompression>(Format(("write.delete.format.default", "avro"), ("write.avro.compression-codec", "zstd"),
            ("write.delete.avro.compression-codec", "snappy")).AvroCompression);
        // ORC: the delete files' own codec, strategy and stripe size, else the data files'.
        Assert.Equal(Kaminari.Seseragi.Files.Orc.OrcCompression.Zstd, Format(("write.delete.format.default", "orc"), ("write.orc.compression-codec", "zstd")).Orc!.Compression);
        var orc = Format(("write.delete.format.default", "orc"), ("write.orc.compression-codec", "zstd"), ("write.delete.orc.compression-codec", "lz4"),
            ("write.orc.stripe-size-bytes", "1000000"), ("write.delete.orc.stripe-size-bytes", "2000000")).Orc!;
        Assert.Equal((Kaminari.Seseragi.Files.Orc.OrcCompression.Lz4, 2_000_000L), (orc.Compression, orc.StripeBytes));
        Assert.Equal(1_000_000L, Format(("write.delete.format.default", "orc"), ("write.orc.stripe-size-bytes", "1000000")).Orc!.StripeBytes);
        // ORC's own orc.stripe.size when neither write.orc.stripe-size-bytes nor the delete twin is set (as Iceberg's ORC.dataContext).
        Assert.Equal(3_000_000L, Format(("write.delete.format.default", "orc"), ("orc.stripe.size", "3000000")).Orc!.StripeBytes);
        Assert.Equal(3_000_000L, IcebergWriteSettings.OrcOptions(new Dictionary<string, string> { ["orc.stripe.size"] = "3000000" }).StripeBytes);
        Assert.Equal(1_000_000L, IcebergWriteSettings.OrcOptions(new Dictionary<string, string> { ["orc.stripe.size"] = "3000000", ["write.orc.stripe-size-bytes"] = "1000000" }).StripeBytes);
        Assert.Equal(2_000_000L, IcebergWriteSettings.OrcOptions(new Dictionary<string, string> { ["orc.stripe.size"] = "3000000", ["write.delete.orc.stripe-size-bytes"] = "2000000" }, deletes: true).StripeBytes);
        Assert.Contains("orc.stripe.size is 'big'", Assert.Throws<IcebergException>(() => IcebergWriteSettings.OrcOptions(new Dictionary<string, string> { ["orc.stripe.size"] = "big" })).Message);
        // At most 1 GiB (a stripe's stream is held in one buffer of at most 2 GiB, passed by up to a segment of rows).
        Assert.Equal(1L << 30, IcebergWriteSettings.OrcOptions(new Dictionary<string, string> { ["write.orc.stripe-size-bytes"] = "1073741824" }).StripeBytes);
        Assert.Contains("is 1073741825 bytes", Assert.Throws<IcebergException>(() => IcebergWriteSettings.OrcOptions(new Dictionary<string, string> { ["write.delete.orc.stripe-size-bytes"] = "1073741825" }, deletes: true)).Message);
        // The compression strategy (speed by default, names in any case).
        Assert.Equal(Kaminari.Seseragi.Files.Orc.OrcCompressionStrategy.Compression, IcebergWriteSettings.OrcOptions(new Dictionary<string, string> { ["write.orc.compression-strategy"] = "compression" }).CompressionStrategy);
        Assert.Equal(Kaminari.Seseragi.Files.Orc.OrcCompressionStrategy.Speed, IcebergWriteSettings.OrcOptions(new Dictionary<string, string> { ["write.orc.compression-strategy"] = "SPEED" }).CompressionStrategy);
        Assert.Contains("write.delete.orc.compression-codec is lzo", Assert.Throws<IcebergException>(() =>
            Format(("write.delete.format.default", "orc"), ("write.delete.orc.compression-codec", "lzo"))).Message);
        Assert.Contains("write.delete.format.default", Assert.Throws<IcebergException>(() => Format(("write.delete.format.default", "lance"))).Message);
    }

    [Fact]
    public void A_delete_whose_every_file_matches_by_metadata_removes_them_and_a_mixed_one_writes_every_row()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir);
        Iceberg.Delete(table, Col("part") == "b");
        Assert.Equal("1", Summary(table)["deleted-data-files"]);
        Assert.Empty(Live(table, FileContent.PositionDeletes));

        // Partition a's second file matches in every row by its metrics (6, 7 ≥ 6), its first in one: as Spark, both
        // get position deletes (the first file stays).
        Iceberg.Delete(table, Col("id") >= 6L | Col("id") == 1L);
        Assert.Equal([2L, 3], Ids(table));
        Assert.Equal(2, Live(table, FileContent.Data).Count);
        Assert.Equal(3, Live(table, FileContent.PositionDeletes).Sum(d => d.RecordCount));
        Assert.Equal("delete", Summary(table)["operation"]);
        Assert.False(Summary(table).ContainsKey("deleted-data-files"));
    }

    [Fact]
    public void Rows_of_Avro_data_files_are_deleted_by_position_and_delete_manifests_say_so()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir, new() { ["write.format.default"] = "avro" });
        Iceberg.Delete(table, Col("id") == 2L | Col("id") == 7L);
        Assert.Equal([1L, 3, 4, 5, 6], Ids(table));
        List<ContentFile> deletes = Live(table, FileContent.PositionDeletes);
        Assert.All(deletes, d => Assert.Equal("AVRO", d.FileFormat)); // the data files' format
        Assert.Equal(["@1", "@1"], deletes.SelectMany(Rows).Select(r => r[r.IndexOf('@')..]));
        // Again, on the files holding those deletes: positions still count the rows deleted before (Avro delete files
        // are of no one data file, so a file is added).
        Iceberg.Delete(table, Col("id") == 3L);
        Assert.Equal([1L, 4, 5, 6], Ids(table));
        Assert.Equal(["@1", "@1", "@2"], Live(table, FileContent.PositionDeletes).SelectMany(Rows).Select(r => r[r.IndexOf('@')..]).Order());

        // The manifest of the delete files: content deletes in its header as in the manifest list.
        TableMetadata m = Metadata(table);
        string root = m.Location.TrimEnd('/') + "/";
        ManifestFile manifest = ManifestReader.ReadList(new LocalFileSystem(table), m.CurrentSnapshot!.ManifestList![root.Length..])
            .First(f => f.Content == ManifestContent.Deletes);
        using var reader = Kaminari.Seseragi.Files.Avro.AvroReader.Open(manifest.Path);
        Assert.Equal("deletes", Encoding.UTF8.GetString(reader.Metadata["content"]));
    }

    [Fact]
    public void Overwriting_the_partitions_of_an_unpartitioned_table_removes_every_delete_file()
    {
        // As Spark's overwritePartitions does (its replaced "partition" is the whole table).
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Path.Combine(dir.Path, "u");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [], properties: new Dictionary<string, string> { ["write.delete.mode"] = "merge-on-read" });
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1), new(2, "a", 2), new(3, "a", 3)])) rows.WriteIceberg(table);
        Iceberg.Delete(table, Col("id") == 2L);
        Assert.Single(Live(table, FileContent.PositionDeletes));

        using (DataFrame rows = DataFrame.From<Row>([new(9, "b", 9)])) rows.WriteIceberg(table, IcebergSaveMode.OverwritePartitions);

        Assert.Equal([9L], Ids(table));
        Assert.Empty(Live(table, FileContent.PositionDeletes));
        Assert.Equal("1", Summary(table)["removed-delete-files"]);
        Assert.Equal("0", Summary(table)["total-delete-files"]);
    }

    [Fact]
    public void Nothing_is_committed_when_nothing_matches_and_null_keeps_a_row()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir);
        int snapshots = Metadata(table).Snapshots.Count;
        Iceberg.Delete(table, Col("id") == 99L);
        Iceberg.Delete(table, Col("x") > 100.0);
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);
        Iceberg.Delete(table, Col("x") > 1.0); // id 2's x is null: kept
        Assert.Equal([2L, 4, 6], Ids(table));
    }

    [Fact]
    public void Modes_and_granularities_not_known_are_refused()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir, new() { ["write.delete.granularity"] = "row" });
        var e = Assert.Throws<IcebergException>(() => Iceberg.Delete(table, Col("id") == 2L));
        Assert.Contains("write.delete.granularity 'row'", e.Message);
        using var other = new TempDirectory("iceberg-mor-");
        string cow = Path.Combine(other.Path, "t");
        Iceberg.CreateTable(cow, PolarsSchema.From<Row>(), ByPart, properties: new Dictionary<string, string> { ["write.delete.mode"] = "merge" });
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1)])) rows.WriteIceberg(cow);
        e = Assert.Throws<IcebergException>(() => Iceberg.Delete(cow, Col("id") == 1L));
        Assert.Contains("write.delete.mode 'merge'", e.Message);
    }

    /// <summary>A merge-on-read delete made on the table as it was, after another writer changed it (the delete's target is stale).</summary>
    private static void StaleDelete(string table, Action meanwhile, Expr predicate)
    {
        (IWritableFileSystem store, string root) = TableStorage.Open(table, CloudArgs.Local);
        using var t = new IcebergTableFiles(store, root, CloudArgs.Local, table);
        using PathTable stale = PathTables.Load(store, root)!;
        meanwhile();
        using var target = new PathTarget(store, stale, root);
        using var handle = predicate.CloneHandle();
        IcebergRowLevel.Delete(t, target, handle);
    }

    [Theory]
    [InlineData("serializable")]
    [InlineData("snapshot")]
    public void A_delete_another_writer_added_matching_rows_under_is_made_again_when_serializable(string isolation)
    {
        using var dir = new TempDirectory("iceberg-mor-");
        string table = Table(dir, new()
        {
            ["write.delete.isolation-level"] = isolation, ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2",
        });
        StaleDelete(table, () =>
        {
            using DataFrame late = DataFrame.From<Row>([new(8, "a", 9)]);
            late.WriteIceberg(table);
        }, Col("x") > 2.5);

        Assert.Equal(isolation == "serializable" ? [1L, 2, 4, 5, 6] : [1L, 2, 4, 5, 6, 8], Ids(table));
        // The first attempt's delete files went with it.
        Assert.Equal(Live(table, FileContent.PositionDeletes).Count,
            Directory.EnumerateFiles(Path.Combine(table, "data"), "*-deletes.parquet", SearchOption.AllDirectories).Count());
    }

    [Fact]
    public void A_delete_whose_data_file_another_writer_rewrote_is_made_again_and_one_adding_deletes_is_not_a_conflict()
    {
        using var dir = new TempDirectory("iceberg-mor-");
        // Snapshot isolation: only the data file deleted from being gone conflicts (no new file conflicts by its rows).
        string table = Table(dir, new()
        {
            ["write.delete.isolation-level"] = "snapshot", ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2",
        });
        // Another writer rewrites a's first file (copy-on-write) while ours deletes from it by position.
        StaleDelete(table, () =>
        {
            using DataFrame keep = DataFrame.From<Row>([new(1, "a", 1.5), new(3, "a", 7)]);
            keep.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("id") <= 3L & Col("part") == "a");
        }, Col("id") == 1L);
        Assert.Equal([3L, 4, 5, 6, 7], Ids(table));

        // Another writer deletes from the same file by position meanwhile: both commit, once each.
        int snapshots = Metadata(table).Snapshots.Count;
        StaleDelete(table, () => Iceberg.Delete(table, Col("id") == 6L), Col("id") == 7L);
        Assert.Equal([3L, 4, 5], Ids(table));
        Assert.Equal(snapshots + 2, Metadata(table).Snapshots.Count);
    }
}
