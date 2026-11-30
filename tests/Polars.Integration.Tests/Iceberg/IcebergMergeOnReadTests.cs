using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Merge-on-read deletes of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12 (a Hadoop
/// catalog over the warehouse): the same deletes of twin tables commit the same snapshots, manifests and position
/// deletes (per data file, merged; per partition; Avro; over two partition specs); each engine goes on from the
/// other's delete files (Spark merges ours as its own); positions count from a file's start even where the reader
/// skips row groups; concurrent writers all land. Every reader (Spark, pyiceberg, ours) reads the same rows.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergMergeOnReadTests
{
    private sealed record Row(long id, string s, string part);

    private sealed class Warehouse : IDisposable
    {
        public string Root { get; } = Directory.CreateTempSubdirectory("iceberg-mor-").FullName;

        public string Table(string name) => Path.Combine(Root, "db", name);

        public List<string[]> Spark(params string[] statements) => IcebergOracles.Spark("iceberg_path.py", Root, statements);

        public void Dispose() => Directory.Delete(Root, recursive: true);
    }

    private const string MergeOnRead = "'format-version'='2', 'write.delete.mode'='merge-on-read'";

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static IReadOnlyDictionary<string, string> Snapshot(string table) => Metadata(table).CurrentSnapshot!.Summary;

    /// <summary>The current snapshot's operation and summary counts (sizes and the engines' own keys left out).</summary>
    private static string Summary(string table)
    {
        Snapshot s = Metadata(table).CurrentSnapshot!;
        string[] keys = ["operation", "added-data-files", "deleted-data-files", "added-records", "deleted-records",
            "added-position-delete-files", "removed-position-delete-files", "added-delete-files", "removed-delete-files",
            "added-position-deletes", "removed-position-deletes", "changed-partition-count", "manifests-created", "manifests-kept",
            "manifests-replaced", "total-records", "total-data-files", "total-delete-files", "total-position-deletes"];
        return $"seq {s.SequenceNumber} " + string.Join(" ", keys.Where(s.Summary.ContainsKey).Select(k => $"{k}={s.Summary[k]}"));
    }

    private static string Relative(TableMetadata m, string path) => path.Replace("file:", "")[(m.Location.Replace("file:", "").TrimEnd('/').Length + 1)..];

    /// <summary>
    /// The current snapshot's manifests in their order: content, counts and sequence numbers, each entry's status, content,
    /// sequence numbers, partition, rows and format, a delete file's bounds (file-scoped or not) and positions.
    /// </summary>
    private static string Manifests(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        IReadOnlyList<ManifestFile> list = ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!));
        return string.Join("\n", list.Select(manifest =>
        {
            string entries = string.Join(" ", ManifestReader.ReadEntries(fs, manifest with { Path = Relative(m, manifest.Path) }).Select(e =>
                    $"{e.Status}:{e.Content}:{e.DataSequenceNumber}/{e.FileSequenceNumber}:{string.Join(",", e.Partition)}:{e.RecordCount}:{e.FileFormat}"
                    + (e.Content == FileContent.Data ? "" : $":bounds{e.LowerBounds.Length}:{Positions(fs, m, e)}"))
                .Order(StringComparer.Ordinal));
            return $"{manifest.Content} spec {manifest.SpecId} seq {manifest.SequenceNumber} min {manifest.MinSequenceNumber} +{manifest.AddedFiles} ={manifest.ExistingFiles} -{manifest.DeletedFiles} [{entries}]";
        }));
    }

    /// <summary>A delete file's positions, by the rows of its data files (the data files' ids, which the twins share).</summary>
    private static string Positions(IFileSystem fs, TableMetadata m, ContentFile delete)
    {
        Dictionary<string, List<long>> rows = PositionDeletes.Read(new FileSystemRandomAccess(fs, Relative(m, delete.FilePath), delete.FileSizeInBytes), delete);
        return string.Join("|", rows.Values.Select(p => string.Join(",", p)).Order(StringComparer.Ordinal));
    }

    private static string[] Rows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return [.. Enumerable.Range(0, (int)sorted.Height).Select(i => $"{sorted["id"].ToArray<long>()[i]}:{sorted["s"].ToArray<string>()[i]}:{sorted["part"].ToArray<string>()[i]}")];
    }

    /// <summary>
    /// A table's rows as Spark reads them, as pyiceberg reads them (0.12 reads no Avro delete files: not with
    /// <paramref name="pyiceberg"/> false), and as we read them: one list, the same from each.
    /// </summary>
    private static string[] AllRead(Warehouse wh, string name, bool pyiceberg = true)
    {
        string table = wh.Table(name);
        string[] ours = Rows(table);
        Assert.Equal(ours, wh.Spark($"Q:SELECT concat_ws(':', CAST(id AS STRING), s, part) FROM local.db.{name} ORDER BY id")[0]);
        if (!pyiceberg) return ours;
        string[] py = IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(table).MetadataLocation!);
        Assert.Equal(ours.Select(r => r.Split(':')).Select(r => $"{{\"id\": {r[0]}, \"part\": \"{r[2]}\", \"s\": \"{r[1]}\"}}").Order(StringComparer.Ordinal), py);
        return ours;
    }

    private static string Values(params Row[] rows) =>
        string.Join(", ", rows.Select(r => FormattableString.Invariant($"({r.id}L, '{r.s}', '{r.part}')")));

    [Theory]
    [InlineData("")]
    [InlineData(", 'write.delete.granularity'='partition'")]
    [InlineData(", 'write.delete.format.default'='avro'")]
    public void The_same_deletes_commit_what_Spark_commits(string properties)
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        Row[] first = [new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "a"), new(4, "w", "b"), new(5, "v", "b")], second = [new(6, "u", "a"), new(7, "t", "c")];
        // The twins: Spark's table and ours, made alike (one data file per partition and write).
        string create = $"USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead}{properties})";
        wh.Spark($"CREATE TABLE local.db.spark (id BIGINT, s STRING, part STRING) {create}",
            $"CREATE TABLE local.db.ours (id BIGINT, s STRING, part STRING) {create}",
            $"INSERT INTO local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(first)} AS v(id, s, part)",
            $"INSERT INTO local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(second)} AS v(id, s, part)");
        using (DataFrame rows = DataFrame.From<Row>(first)) rows.WriteIceberg(ours);
        using (DataFrame rows = DataFrame.From<Row>(second)) rows.WriteIceberg(ours);

        Step("some rows of a file", "id = 2", Col("id") == 2L);
        Step("a file holding deletes again", "id = 3", Col("id") == 3L);
        Step("files matched in every row by their metrics and some rows of another", "id >= 6 OR id = 4", Col("id") >= 6L | Col("id") == 4L);
        Step("a partition whose every file matches (metadata only)", "part = 'b' OR id = 7", Col("part") == "b" | Col("id") == 7L);
        Step("the last row of a file holding deletes", "id = 1", Col("id") == 1L);

        void Step(string what, string where, Expr predicate)
        {
            wh.Spark($"DELETE FROM local.db.spark WHERE {where}");
            Polars.CSharp.Iceberg.Delete(ours, predicate);
            Assert.True(Summary(spark) == Summary(ours), $"{what}:\n Spark {Summary(spark)}\n ours  {Summary(ours)}");
            Assert.True(Manifests(spark) == Manifests(ours), $"{what}:\nSpark\n{Manifests(spark)}\nours\n{Manifests(ours)}");
            Assert.Equal(Rows(spark), Rows(ours));
        }
    }

    [Fact]
    public void Deletes_over_two_partition_specs_commit_what_Spark_commits()
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        List<string> statements = [];
        foreach (string name in (string[])["spark", "ours"])
        {
            statements.AddRange(
            [
                $"CREATE TABLE local.db.{name} (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead})",
                $"INSERT INTO local.db.{name} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "a"))} AS v(id, s, part)",
                $"ALTER TABLE local.db.{name} ADD PARTITION FIELD bucket(2, id)",
                $"INSERT INTO local.db.{name} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(new(4, "w", "a"), new(6, "v", "a"))} AS v(id, s, part)",
            ]);
        }
        statements.Add("DELETE FROM local.db.spark WHERE id IN (1, 4)");
        wh.Spark([.. statements]);
        Polars.CSharp.Iceberg.Delete(ours, Col("id") == 1L | Col("id") == 4L);

        Assert.True(Summary(spark) == Summary(ours), $"Spark {Summary(spark)}\n ours  {Summary(ours)}");
        Assert.True(Manifests(spark) == Manifests(ours), $"Spark\n{Manifests(spark)}\nours\n{Manifests(ours)}");
        Assert.Equal(["2:y:a", "3:z:a", "6:v:a"], AllRead(wh, "ours"));
    }

    [Fact]
    public void A_copy_on_write_delete_by_the_metadata_alone_removes_the_delete_files_of_the_partitions_it_takes_whole()
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        List<string> statements = [];
        foreach (string name in (string[])["spark", "ours"])
        {
            statements.AddRange(
            [
                $"CREATE TABLE local.db.{name} (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead})",
                $"INSERT INTO local.db.{name} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "b"), new(4, "w", "b"), new(5, "v", "c"))} AS v(id, s, part)",
                $"DELETE FROM local.db.{name} WHERE id IN (1, 3)",
                $"ALTER TABLE local.db.{name} SET TBLPROPERTIES ('write.delete.mode'='copy-on-write')",
            ]);
        }
        statements.Add("DELETE FROM local.db.spark WHERE part = 'b' OR id = 5");
        wh.Spark([.. statements]);
        Polars.CSharp.Iceberg.Delete(ours, Col("part") == "b" | Col("id") == 5L);

        Assert.True(Summary(spark) == Summary(ours), $"Spark {Summary(spark)}\n ours  {Summary(ours)}");
        Assert.True(Manifests(spark) == Manifests(ours), $"Spark\n{Manifests(spark)}\nours\n{Manifests(ours)}");
        Assert.Equal("1", Snapshot(ours)["removed-delete-files"]);
        Assert.Equal(["2:y:a"], AllRead(wh, "ours"));
    }

    [Fact]
    public void Overwrites_remove_the_delete_files_Spark_removes()
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        Row[] rows = [new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "b"), new(4, "w", "b"), new(5, "v", "c"), new(6, "u", "c")];
        List<string> statements = [];
        foreach (string name in (string[])["spark", "ours"])
        {
            statements.AddRange(
            [
                $"CREATE TABLE local.db.{name} (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead})",
                $"INSERT INTO local.db.{name} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(rows)} AS v(id, s, part)",
                $"DELETE FROM local.db.{name} WHERE id IN (1, 3, 5)",
            ]);
        }
        wh.Spark([.. statements]);

        // An overwrite by a predicate: the delete files of the partitions it takes whole go (a's), others stay.
        Row[] a = [new(10, "n", "a")];
        Step("an overwrite of a partition", [$"INSERT OVERWRITE local.db.spark PARTITION (part = 'a') SELECT 10L, 'n'"], () =>
        {
            using DataFrame frame = DataFrame.From<Row>(a);
            frame.WriteIceberg(ours, IcebergSaveMode.Overwrite, overwriteWhere: Col("part") == "a");
        });
        // A dynamic overwrite: the replaced partitions' delete files go.
        Row[] b = [new(11, "m", "b")];
        Step("a dynamic overwrite", ["SET spark.sql.sources.partitionOverwriteMode=dynamic",
            $"INSERT OVERWRITE local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(b)} AS v(id, s, part)"], () =>
        {
            using DataFrame frame = DataFrame.From<Row>(b);
            frame.WriteIceberg(ours, IcebergSaveMode.OverwritePartitions);
        });
        // A whole overwrite: every delete file goes.
        Row[] d = [new(12, "l", "d")];
        Step("an overwrite of the table", [$"INSERT OVERWRITE local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(d)} AS v(id, s, part)"], () =>
        {
            using DataFrame frame = DataFrame.From<Row>(d);
            frame.WriteIceberg(ours, IcebergSaveMode.Overwrite);
        });
        Assert.Equal("0", Snapshot(ours)["total-delete-files"]);
        Assert.Equal(["12:l:d"], AllRead(wh, "ours"));

        void Step(string what, string[] sql, Action change)
        {
            wh.Spark(sql);
            change();
            Assert.True(Summary(spark) == Summary(ours), $"{what}:\n Spark {Summary(spark)}\n ours  {Summary(ours)}");
            Assert.True(Manifests(spark) == Manifests(ours), $"{what}:\nSpark\n{Manifests(spark)}\nours\n{Manifests(ours)}");
            Assert.Equal(Rows(spark), Rows(ours));
        }
    }

    [Fact]
    public void Each_engine_goes_on_from_the_others_delete_files()
    {
        using var wh = new Warehouse();
        Row[] rows = [new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "a"), new(4, "w", "a")];
        wh.Spark($"CREATE TABLE local.db.t (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead})",
            $"INSERT INTO local.db.t SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(rows)} AS v(id, s, part)",
            $"CREATE TABLE local.db.p (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead}, 'write.delete.granularity'='partition')",
            $"INSERT INTO local.db.p SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(rows)} AS v(id, s, part)",
            $"CREATE TABLE local.db.av (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead}, 'write.delete.format.default'='avro')",
            $"INSERT INTO local.db.av SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(rows)} AS v(id, s, part)",
            "DELETE FROM local.db.p WHERE id = 1", "DELETE FROM local.db.av WHERE id = 1");

        // Ours first: Spark takes our delete file for one of its data file alone, and holds its rows again in its own.
        Polars.CSharp.Iceberg.Delete(wh.Table("t"), Col("id") == 1L);
        wh.Spark("DELETE FROM local.db.t WHERE id = 2");
        IReadOnlyDictionary<string, string> spark = Snapshot(wh.Table("t"));
        Assert.Equal("1", spark["removed-position-delete-files"]);
        Assert.Equal("2", spark["added-position-deletes"]);
        // Spark's again: ours holds Spark's rows again and removes its file.
        Polars.CSharp.Iceberg.Delete(wh.Table("t"), Col("id") == 3L);
        Assert.Equal("1", Snapshot(wh.Table("t"))["removed-position-delete-files"]);
        Assert.Equal("3", Snapshot(wh.Table("t"))["added-position-deletes"]);
        Assert.Equal(["4:w:a"], AllRead(wh, "t"));

        // Spark's delete files of a partition, and its Avro ones, are of no one data file: ours adds a file beside them.
        foreach (string name in (string[])["p", "av"])
        {
            Polars.CSharp.Iceberg.Delete(wh.Table(name), Col("id") == 2L);
            Assert.False(Snapshot(wh.Table(name)).ContainsKey("removed-delete-files"));
            Assert.Equal("2", Snapshot(wh.Table(name))["total-delete-files"]);
            wh.Spark($"DELETE FROM local.db.{name} WHERE id = 3");
            Assert.Equal(["4:w:a"], AllRead(wh, name, pyiceberg: name != "av"));
        }
    }

    [Fact]
    public void Positions_count_from_the_files_start_where_the_reader_skips_row_groups()
    {
        using var wh = new Warehouse();
        // One data file of 5000 rows (ids 0..4999 in order) in many small row groups.
        wh.Spark($"CREATE TABLE local.db.t (id BIGINT, s STRING, part STRING) USING iceberg TBLPROPERTIES ({MergeOnRead}, "
                 + "'write.parquet.row-group-size-bytes'='4096', 'write.parquet.row-group-check-min-record-count'='10', "
                 + "'write.parquet.row-group-check-max-record-count'='100')",
            "INSERT INTO local.db.t SELECT /*+ COALESCE(1) */ id, 's', 'a' FROM range(5000) ORDER BY id",
            "DELETE FROM local.db.t WHERE id = 1");
        string table = wh.Table("t");
        string dataFile = Directory.EnumerateFiles(Path.Combine(table, "data"), "*.parquet").Single(f => !f.EndsWith("-deletes.parquet", StringComparison.Ordinal));
        using (ParquetFile file = ParquetFile.Open(dataFile)) Assert.True(file.Metadata.RowGroups.Count > 4, $"{file.Metadata.RowGroups.Count} row groups");

        // The reader leaves out the row groups below 4000; its positions still count every row before them.
        Polars.CSharp.Iceberg.Delete(table, Col("id") >= 4000L & Col("id") % 7L == 0L);

        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        long[] deleted = [.. ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!))
            .SelectMany(manifest => ManifestReader.ReadEntries(fs, manifest with { Path = Relative(m, manifest.Path) }))
            .Where(e => e.Status != EntryStatus.Deleted && e.Content == FileContent.PositionDeletes)
            .SelectMany(e => PositionDeletes.Read(new FileSystemRandomAccess(fs, Relative(m, e.FilePath), e.FileSizeInBytes), e).Values.SelectMany(p => p))
            .Order()];
        Assert.Equal([1L, .. Enumerable.Range(4000, 1000).Where(i => i % 7 == 0).Select(i => (long)i)], deleted);
        string[] sparkCount = wh.Spark("Q:SELECT CAST(count(*) AS STRING) FROM local.db.t", "Q:SELECT CAST(count(*) AS STRING) FROM local.db.t WHERE id >= 4000 AND id % 7 = 0")
            .Select(r => r[0]).ToArray();
        Assert.Equal([(5000 - 1 - 143).ToString(System.Globalization.CultureInfo.InvariantCulture), "0"], sparkCount);
        Assert.Equal(5000 - 1 - 143, IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(table).MetadataLocation!).Length);
        using DataFrame ours = DataFrame.ReadIceberg(table);
        Assert.Equal(5000 - 1 - 143, ours.Height);
    }

    [Fact]
    public async Task Concurrent_merge_on_read_deletes_and_appends_all_hold()
    {
        using var wh = new Warehouse();
        string table = wh.Table("t");
        Row[] initial = [.. Enumerable.Range(0, 200).Select(i => new Row(i, "s", $"p{i % 4}"))];
        Polars.CSharp.Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")],
            new Dictionary<string, string>
            {
                ["write.delete.mode"] = "merge-on-read", ["commit.retry.num-retries"] = "40", ["commit.retry.min-wait-ms"] = "5",
                ["commit.retry.max-wait-ms"] = "200",
            });
        using (DataFrame rows = DataFrame.From<Row>(initial)) rows.WriteIceberg(table);

        // Deleters of id % 10 = k each delete from every file (by position: their delete files of one file are merged by
        // whoever comes later); appenders add ids no delete matches, in files the deleters cannot rule out.
        using var start = new Barrier(6);
        Task[] writers =
        [
            .. Enumerable.Range(0, 4).Select(k => Task.Run(() =>
            {
                start.SignalAndWait();
                Polars.CSharp.Iceberg.Delete(table, Col("id") % 10L == (long)k);
            })),
            .. Enumerable.Range(0, 2).Select(j => Task.Run(() =>
            {
                start.SignalAndWait();
                using DataFrame more = DataFrame.From<Row>([.. Enumerable.Range(0, 10).Select(i => new Row(1000 + j * 100 + i * 10 + 5 + (i % 5), "n", $"p{i % 4}"))]);
                more.WriteIceberg(table);
            })),
        ];
        await Task.WhenAll(writers);

        long[] expected = [.. initial.Select(r => r.id).Where(id => id % 10 >= 4),
            .. Enumerable.Range(0, 2).SelectMany(j => Enumerable.Range(0, 10).Select(i => (long)(1000 + j * 100 + i * 10 + 5 + (i % 5))))];
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        Assert.Equal(expected.Order(), sorted["id"].ToArray<long>());
        Assert.Equal(7, Metadata(table).Snapshots.Count); // the first append, four deletes and two appends
        Assert.Equal(sorted.Height, IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(table).MetadataLocation!).Length);
        string[] spark = wh.Spark("Q:SELECT CAST(count(*) AS STRING) FROM local.db.t")[0];
        Assert.Equal([sorted.Height.ToString(System.Globalization.CultureInfo.InvariantCulture)], spark);
    }
}
