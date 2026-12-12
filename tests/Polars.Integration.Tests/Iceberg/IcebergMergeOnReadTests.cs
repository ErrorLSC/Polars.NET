using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

using static Polars.Integration.Tests.Iceberg.IcebergTwins;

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
    [IcebergSparkTheory]
    [InlineData("", 2)]
    [InlineData(", 'write.delete.granularity'='partition'", 2)]
    [InlineData(", 'write.delete.format.default'='avro'", 2)]
    [InlineData("", 3)]
    [InlineData(", 'write.delete.granularity'='partition'", 3)]
    public void The_same_deletes_commit_what_Spark_commits(string properties, int formatVersion)
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        Row[] first = [new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "a"), new(4, "w", "b"), new(5, "v", "b")], second = [new(6, "u", "a"), new(7, "t", "c")];
        // The twins: Spark's table and ours, made alike (one data file per partition and write).
        // Format version 3: deletion vectors (one Puffin file a commit, whatever the granularity), the vector of a file
        // holding its earlier deletes again.
        string create = $"USING iceberg PARTITIONED BY (part) TBLPROPERTIES ({MergeOnRead.Replace("'format-version'='2'", $"'format-version'='{formatVersion}'")}{properties})";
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
        // Spark and pyiceberg read our deletion vectors as we do.
        if (formatVersion == 3) Assert.Equal(Rows(spark), AllRead(wh, "ours"));

        void Step(string what, string where, Expr predicate)
        {
            wh.Spark($"DELETE FROM local.db.spark WHERE {where}");
            Polars.CSharp.Iceberg.Delete(ours, predicate);
            Assert.True(Summary(spark) == Summary(ours), $"{what}:\n Spark {Summary(spark)}\n ours  {Summary(ours)}");
            Assert.True(Manifests(spark) == Manifests(ours), $"{what}:\nSpark\n{Manifests(spark)}\nours\n{Manifests(ours)}");
            Assert.Equal(Rows(spark), Rows(ours));
        }
    }

    [IcebergSparkTheory]
    [InlineData("file")]
    [InlineData("partition")]
    public void Deletes_after_an_upgrade_hold_the_old_position_deletes_in_deletion_vectors(string granularity)
    {
        // Spark's "upgraded_posdel" probe: a v2 table's position deletes, then the upgrade, then deletes of the same files:
        // each vector holds the file's earlier deletes too; the position delete files of that file alone are removed, those
        // of several files stay.
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        Row[] rows = [new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "a"), new(4, "w", "b"), new(5, "v", "b"), new(6, "u", "b")];
        foreach (string t in (string[])["spark", "ours"])
            wh.Spark($"CREATE TABLE local.db.{t} (id BIGINT, s STRING, part STRING) USING iceberg TBLPROPERTIES ({MergeOnRead}, 'write.delete.granularity'='{granularity}')",
                $"INSERT INTO local.db.{t} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(rows[..3])} AS v(id, s, part)",
                $"INSERT INTO local.db.{t} SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(rows[3..])} AS v(id, s, part)",
                $"DELETE FROM local.db.{t} WHERE id IN (2, 5)");
        wh.Spark("ALTER TABLE local.db.spark SET TBLPROPERTIES ('format-version'='3')");
        Polars.CSharp.Iceberg.AlterTable(ours, [IcebergChange.UpgradeFormatVersion(3)]);
        foreach (var (where, predicate) in ((string, Expr)[])[("id = 3", Col("id") == 3L), ("id IN (1, 6)", Col("id") == 1L | Col("id") == 6L)])
        {
            wh.Spark($"DELETE FROM local.db.spark WHERE {where}");
            Polars.CSharp.Iceberg.Delete(ours, predicate);
            Assert.True(Summary(spark) == Summary(ours), $"{where}:\n Spark {Summary(spark)}\n ours  {Summary(ours)}");
            Assert.True(Manifests(spark) == Manifests(ours), $"{where}:\nSpark\n{Manifests(spark)}\nours\n{Manifests(ours)}");
            Assert.Equal(AllRead(wh, "spark"), AllRead(wh, "ours"));
        }
    }

    [IcebergSparkFact]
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

    [IcebergSparkFact]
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

    [IcebergSparkFact]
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

    [IcebergSparkFact]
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

    [IcebergSparkFact]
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

    [IcebergSparkFact]
    public async Task Concurrent_merge_on_read_deletes_and_appends_all_hold()
    {
        using var wh = new Warehouse();
        string table = wh.Table("t");
        Row[] initial = [.. Enumerable.Range(0, 200).Select(i => new Row(i, "s", $"p{i % 4}"))];
        Polars.CSharp.Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")],
            properties: new Dictionary<string, string>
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
