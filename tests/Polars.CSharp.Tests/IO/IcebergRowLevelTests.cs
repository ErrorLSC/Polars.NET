using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Polars.NET.Core.Storage;

namespace Polars.CSharp.Tests;

/// <summary>
/// Row-level changes to Iceberg tables at a path, read back by our reader: the overwrites (every row, the rows a
/// predicate matches, the partitions the rows fall into) and deletes, copy-on-write, with the operations and summaries
/// Spark's commits carry; files whose every row matches are removed by their metadata alone. (Against Spark: the
/// integration tests.)
/// </summary>
public class IcebergRowLevelTests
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

    private static string[] Operations(string table) => [.. Metadata(table).Snapshots.Select(s => s.Summary["operation"])];

    private static string[] DataFiles(string table) => [.. Directory.EnumerateFiles(Path.Combine(table, "data"), "*.parquet", SearchOption.AllDirectories)];

    /// <summary>A partition's data files made unreadable (zeros of their length): a change that reads them fails.</summary>
    private static void Spoil(string table, string partition)
    {
        foreach (string file in Directory.EnumerateFiles(Path.Combine(table, "data", partition), "*.parquet"))
            File.WriteAllBytes(file, new byte[new FileInfo(file).Length]);
    }

    /// <summary>A table partitioned by part: a=[1, 2] b=[3] in the first snapshot, a=[4] c=[5] in the second.</summary>
    private static string Table(TempDirectory dir)
    {
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame first = DataFrame.From<Row>([new(1, "a", 1.5), new(2, "a", null), new(3, "b", -1)])) first.WriteIceberg(table, partitionBy: ByPart);
        using (DataFrame second = DataFrame.From<Row>([new(4, "a", 0), new(5, "c", 2)])) second.WriteIceberg(table);
        return table;
    }

    [Fact]
    public void Overwrite_replaces_every_row()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Table(dir);

        using (DataFrame rows = DataFrame.From<Row>([new(10, "z", 1)])) rows.WriteIceberg(table, IcebergSaveMode.Overwrite);

        Assert.Equal([10L], Ids(table));
        Assert.Equal(["append", "append", "overwrite"], Operations(table));
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal(("1", "4", "5", "1", "1"), (summary["added-data-files"], summary["deleted-data-files"], summary["deleted-records"],
            summary["total-records"], summary["total-data-files"]));
        Assert.Equal("4", summary["changed-partition-count"]); // a, b and c removed, z added
    }

    [Fact]
    public void OverwritePartitions_replaces_the_partitions_the_rows_fall_into()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Table(dir);

        using (DataFrame rows = DataFrame.From<Row>([new(6, "a", 1), new(7, "d", 1)])) rows.WriteIceberg(table, IcebergSaveMode.OverwritePartitions);

        Assert.Equal([3L, 5L, 6L, 7L], Ids(table));
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal(("overwrite", "true", "2", "2", "3"), (summary["operation"], summary["replace-partitions"], summary["added-data-files"],
            summary["deleted-data-files"], summary["deleted-records"]));
        // No rows: nothing replaced, nothing committed.
        int snapshots = Metadata(table).Snapshots.Count;
        using (DataFrame none = DataFrame.From<Row>([])) none.WriteIceberg(table, IcebergSaveMode.OverwritePartitions);
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);
        // An unpartitioned table's partition is the whole table.
        string flat = Path.Combine(dir.Path, "flat");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1), new(2, "b", 1)])) rows.WriteIceberg(flat);
        using (DataFrame rows = DataFrame.From<Row>([new(3, "c", 1)])) rows.WriteIceberg(flat, IcebergSaveMode.OverwritePartitions);
        Assert.Equal([3L], Ids(flat));
    }

    [Fact]
    public void A_delete_of_whole_partitions_reads_no_data_file()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Table(dir);
        foreach (string partition in (string[])["part=a", "part=b", "part=c"]) Spoil(table, partition);

        Iceberg.Delete(table, Col("part") == "b");

        Assert.Equal(["append", "append", "delete"], Operations(table));
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal(("1", "1", "4"), (summary["deleted-data-files"], summary["deleted-records"], summary["total-records"]));
        Assert.False(summary.ContainsKey("added-data-files"));
    }

    [Fact]
    public void A_delete_writes_again_the_files_it_matches_in_some_rows()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Table(dir);
        Spoil(table, "part=b"); // id 3: never read, nothing there may match
        Spoil(table, "part=c");

        Iceberg.Delete(table, Col("id") == 1L);

        using (LazyFrame a = LazyFrame.ScanIceberg(table).Filter(Col("part") == "a"))
        using (DataFrame read = a.Sort(Col("id")).Collect())
            Assert.Equal([2L, 4L], read["id"].ToArray<long>());
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal(("overwrite", "1", "1", "2", "1"), (summary["operation"], summary["added-data-files"], summary["added-records"],
            summary["deleted-records"], summary["deleted-data-files"]));
        // A file whose every row matches is removed whole: nothing is written again.
        Iceberg.Delete(table, Col("x") == 0.0 & Col("part") == "a");
        Assert.Equal(("delete", "1"), (Summary(table)["operation"], Summary(table)["deleted-data-files"]));
    }

    [Fact]
    public void A_delete_keeps_the_rows_its_predicate_is_null_for_and_commits_nothing_when_nothing_matches()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Table(dir);
        int snapshots = Metadata(table).Snapshots.Count;

        Iceberg.Delete(table, Col("id") == 99L);
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);

        Iceberg.Delete(table, Col("x") > 0.5);

        Assert.Equal([2L, 3L, 4L], Ids(table)); // 2's x is null: kept
        Assert.Throws<IcebergTableNotFoundException>(() => Iceberg.Delete(Path.Combine(dir.Path, "none"), Col("id") == 1L));
    }

    [Fact]
    public void An_overwrite_where_replaces_the_rows_it_matches()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Table(dir);
        Spoil(table, "part=b");

        // Every row of part a's files matches: removed by metadata (b and c not read: they cannot match).
        Spoil(table, "part=a");
        using (DataFrame rows = DataFrame.From<Row>([new(8, "a", 1)])) rows.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("part") == "a");
        Assert.Equal(("overwrite", "1", "2", "3"), (Summary(table)["operation"], Summary(table)["added-data-files"], Summary(table)["deleted-data-files"],
            Summary(table)["deleted-records"]));

        // Some rows of a file: it is written again without them, with the new rows, in one snapshot.
        string other = Path.Combine(dir.Path, "u");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1), new(2, "a", 1), new(3, "b", 1)])) rows.WriteIceberg(other, partitionBy: ByPart);
        using (DataFrame rows = DataFrame.From<Row>([new(0, "a", 9)])) rows.WriteIceberg(other, IcebergSaveMode.Overwrite, overwriteWhere: Col("id") <= 1L);
        Assert.Equal([0L, 2L, 3L], Ids(other));
        // Unpartitioned too.
        string flat = Path.Combine(dir.Path, "flat");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1), new(2, "a", 1)])) rows.WriteIceberg(flat);
        using (DataFrame rows = DataFrame.From<Row>([new(0, "z", 9)])) rows.WriteIceberg(flat, IcebergSaveMode.Overwrite, overwriteWhere: Col("id") <= 1L);
        Assert.Equal([0L, 2L], Ids(flat));
        // The rows' match is checked as they are written, not written: the files hold the table's columns only.
        foreach (string file in DataFiles(other).Concat(DataFiles(flat)))
        {
            using ParquetFile parquet = ParquetFile.Open(file);
            using ParquetReader reader = parquet.OpenReader();
            Assert.Equal(["id", "part", "x"], reader.Schema.FieldsList.Select(f => f.Name));
        }
        Assert.Equal(("2", "1", "2"), (Summary(other)["added-data-files"], Summary(other)["deleted-data-files"], Summary(other)["added-records"]));
        Assert.Equal(["append", "overwrite"], Operations(other));
    }

    [Fact]
    public void Rows_an_overwrite_where_does_not_match_are_refused_and_nothing_is_written()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Table(dir);
        string[] before = DataFiles(table);
        int snapshots = Metadata(table).Snapshots.Count;

        using DataFrame rows = DataFrame.From<Row>([new(8, "a", 1), new(9, "b", null)]);
        var e = Assert.Throws<IcebergException>(() => rows.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("part") == "a"));

        Assert.Contains("does not match overwriteWhere (id=9, part='b', x=null)", e.Message);
        Assert.Equal(before.Order(StringComparer.Ordinal), DataFiles(table).Order(StringComparer.Ordinal));
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);
        // A row the predicate is null for does not match it either.
        using DataFrame nulls = DataFrame.From<Row>([new(8, "a", null)]);
        Assert.Throws<IcebergException>(() => nulls.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("x") > 0.0));
    }

    [Fact]
    public void Snapshots_lists_the_snapshots_as_Sparks_snapshots_table()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Table(dir);
        Iceberg.Delete(table, Col("part") == "c");

        using DataFrame snapshots = Iceberg.Snapshots(table);

        Assert.Equal(["committed_at", "snapshot_id", "parent_id", "operation", "manifest_list", "summary"], snapshots.Columns);
        TableMetadata m = Metadata(table);
        Assert.Equal(m.Snapshots.Select(s => s.SnapshotId), snapshots["snapshot_id"].ToArray<long>());
        Assert.Equal(m.Snapshots.Select(s => s.ParentSnapshotId), snapshots["parent_id"].ToArray<long?>());
        Assert.Equal(["append", "append", "delete"], snapshots["operation"].ToArray<string>());
        Assert.Equal(m.Snapshots.Select(s => DateTimeOffset.FromUnixTimeMilliseconds(s.TimestampMs)), snapshots["committed_at"].ToArray<DateTimeOffset>());
        Assert.All(snapshots["manifest_list"].ToArray<string>(), l => Assert.EndsWith(".avro", l));
        Dictionary<string, string>[] summaries = snapshots["summary"].ToArray<Dictionary<string, string>>();
        Assert.Equal(m.Snapshots.Select(s => s.Summary.Where(p => p.Key != "operation").OrderBy(p => p.Key, StringComparer.Ordinal)),
            summaries.Select(d => d.OrderBy(p => p.Key, StringComparer.Ordinal)));
        Assert.Equal("1", summaries[2]["deleted-data-files"]);
    }

    [Theory]
    [InlineData("serializable")]
    [InlineData("snapshot")]
    public void A_delete_another_writer_added_matching_rows_under_is_made_again_when_serializable(string isolation)
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), ByPart, properties: new Dictionary<string, string>
        {
            ["write.delete.isolation-level"] = isolation, ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2",
        });
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1.5), new(2, "a", null), new(3, "b", -1)])) rows.WriteIceberg(table);
        (IWritableFileSystem store, string root) = TableStorage.Open(table, CloudArgs.Local);
        using var t = new IcebergTableFiles(store, root, CloudArgs.Local, table);

        // The delete reads the table as it was; another writer then adds a row it matches, and commits first.
        using PathTable stale = PathTables.Load(store, root)!;
        using (DataFrame late = DataFrame.From<Row>([new(6, "a", 9)])) late.WriteIceberg(table);
        using Expr predicate = Col("x") > 0.5;
        using var target = new PathTarget(store, stale, root);
        using (var handle = predicate.CloneHandle()) IcebergCopyOnWrite.ReplaceRows(t, target, handle, [], overwrite: false);

        // Serializable: the added file may hold matching rows, so the delete is made again on the table as it is.
        Assert.Equal(isolation == "serializable" ? [2L, 3L] : [2L, 3L, 6L], Ids(table));
    }

    [Fact]
    public void Data_files_go_where_the_tables_properties_place_them()
    {
        using var dir = new TempDirectory("iceberg-dml-");
        string table = Path.Combine(dir.Path, "db", "t"), elsewhere = Path.Combine(dir.Path, "elsewhere");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), ByPart, properties: new Dictionary<string, string>
        {
            ["write.data.path"] = elsewhere, ["write.object-storage.enabled"] = "true", ["write.metadata.path"] = Path.Combine(dir.Path, "meta"),
        });
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1), new(2, "b", 2)])) rows.WriteIceberg(table);
        Iceberg.Delete(table, Col("id") == 2L);

        // Under the data path: the hash's four directories, then the table's namespace and name, then the partition.
        string[] files = [.. Directory.EnumerateFiles(elsewhere, "*.parquet", SearchOption.AllDirectories).Select(f => Path.GetRelativePath(elsewhere, f))];
        Assert.Equal(2, files.Length);
        Assert.All(files, f => Assert.Matches(@"^[01]{4}/[01]{4}/[01]{4}/[01]{8}/db/t/part=[ab]/[^/]+\.parquet$", f));
        Assert.False(Directory.Exists(Path.Combine(table, "data")));
        // Manifests and lists under the metadata path; the metadata files at the table's (a path table's).
        Assert.NotEmpty(Directory.GetFiles(Path.Combine(dir.Path, "meta"), "snap-*.avro"));
        Assert.Empty(Directory.GetFiles(Path.Combine(table, "metadata"), "*.avro"));
        Assert.Equal([1L], Ids(table));
        Assert.StartsWith(Path.Combine(dir.Path, "meta"), Metadata(table).CurrentSnapshot!.ManifestList!);
    }
}

