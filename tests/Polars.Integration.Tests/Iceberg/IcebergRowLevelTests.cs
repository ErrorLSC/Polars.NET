using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Deletes and overwrites of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12 (a Hadoop
/// catalog over the warehouse): the same changes to twin tables commit the same operations, summaries and manifests,
/// and each engine changes the other's tables (merge-on-read deletes included) as every reader then reads them.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergRowLevelTests
{
    private sealed record Row(long id, string s, string part);

    private sealed class Warehouse : IDisposable
    {
        public string Root { get; } = Directory.CreateTempSubdirectory("iceberg-wh-").FullName;

        public string Table(string name) => Path.Combine(Root, "db", name);

        public List<string[]> Spark(params string[] statements) => IcebergOracles.Spark("iceberg_path.py", Root, statements);

        public void Dispose() => Directory.Delete(Root, recursive: true);
    }

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    /// <summary>The current snapshot's operation and summary counts (sizes and the engines' own keys left out).</summary>
    private static string Summary(string table)
    {
        Snapshot s = Metadata(table).CurrentSnapshot!;
        string[] keys = ["operation", "replace-partitions", "added-data-files", "deleted-data-files", "added-records", "deleted-records",
            "changed-partition-count", "manifests-created", "manifests-kept", "manifests-replaced", "total-records", "total-data-files",
            "total-delete-files"];
        return $"seq {s.SequenceNumber} " + string.Join(" ", keys.Where(s.Summary.ContainsKey).Select(k => $"{k}={s.Summary[k]}"));
    }

    /// <summary>The current snapshot's manifests in their order: counts and sequence numbers, each entry's status, sequence numbers, partition and rows.</summary>
    private static string Manifests(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        string root = m.Location.TrimEnd('/') + "/";
        IReadOnlyList<ManifestFile> list = ManifestReader.ReadList(fs, m.CurrentSnapshot!.ManifestList!.Replace("file:", "")[root.Replace("file:", "").Length..]);
        return string.Join("\n", list.Select(manifest =>
        {
            var relative = manifest with { Path = manifest.Path.Replace("file:", "")[root.Replace("file:", "").Length..] };
            string entries = string.Join(" ", ManifestReader.ReadEntries(fs, relative)
                .Select(e => $"{e.Status}:{e.DataSequenceNumber}/{e.FileSequenceNumber}:{string.Join(",", e.Partition)}:{e.RecordCount}").Order(StringComparer.Ordinal));
            return $"{manifest.Content} seq {manifest.SequenceNumber} min {manifest.MinSequenceNumber} +{manifest.AddedFiles} ={manifest.ExistingFiles} -{manifest.DeletedFiles} [{entries}]";
        }));
    }

    private static string[] Rows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return [.. Enumerable.Range(0, (int)sorted.Height).Select(i => $"{sorted["id"].ToArray<long>()[i]}:{sorted["s"].ToArray<string>()[i]}:{sorted["part"].ToArray<string>()[i]}")];
    }

    private static string Values(params Row[] rows) =>
        string.Join(", ", rows.Select(r => FormattableString.Invariant($"({r.id}L, '{r.s}', '{r.part}')")));

    [IcebergSparkFact]
    public void The_same_deletes_and_overwrites_commit_what_Spark_commits()
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        Row[] first = [new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "b")], second = [new(4, "w", "a"), new(5, "v", "c")];
        wh.Spark("CREATE TABLE local.db.spark (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('format-version'='2')",
            $"INSERT INTO local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(first)} AS v(id, s, part)",
            $"INSERT INTO local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(second)} AS v(id, s, part)");
        using (DataFrame rows = DataFrame.From<Row>(first)) rows.WriteIceberg(ours, partitionBy: [IcebergPartitionField.Identity("part")]);
        using (DataFrame rows = DataFrame.From<Row>(second)) rows.WriteIceberg(ours);
        Same("the appends");

        Step("a delete of a partition (metadata only)", ["DELETE FROM local.db.spark WHERE part = 'b'"], () => Polars.CSharp.Iceberg.Delete(ours, Col("part") == "b"));
        Step("a delete of some rows of a file (copy-on-write)", ["DELETE FROM local.db.spark WHERE id = 1"], () => Polars.CSharp.Iceberg.Delete(ours, Col("id") == 1L));
        Step("a delete of a file's every row (by its metrics)", ["DELETE FROM local.db.spark WHERE id = 5"], () => Polars.CSharp.Iceberg.Delete(ours, Col("id") == 5L));
        Row[] replacing = [new(10, "n", "a"), new(11, "m", "d")];
        Step("a dynamic overwrite", ["SET spark.sql.sources.partitionOverwriteMode=dynamic",
                $"INSERT OVERWRITE local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(replacing)} AS v(id, s, part)"],
            () =>
            {
                using DataFrame rows = DataFrame.From<Row>(replacing);
                rows.WriteIceberg(ours, IcebergSaveMode.OverwritePartitions);
            });
        Step("an overwrite of a partition", ["INSERT OVERWRITE local.db.spark PARTITION (part = 'a') SELECT 20L, 'q'"], () =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(20, "q", "a")]);
            rows.WriteIceberg(ours, IcebergSaveMode.Overwrite, overwriteWhere: Col("part") == "a");
        });
        Step("an overwrite of the table", [$"INSERT OVERWRITE local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(new Row(30, "t", "e"))} AS v(id, s, part)"], () =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(30, "t", "e")]);
            rows.WriteIceberg(ours, IcebergSaveMode.Overwrite);
        });
        Step("a delete of every row", ["DELETE FROM local.db.spark"], () => Polars.CSharp.Iceberg.Delete(ours, Lit(true)));

        void Step(string what, string[] statements, Action change)
        {
            wh.Spark(statements);
            change();
            Same(what);
        }

        void Same(string what)
        {
            Assert.True(Summary(spark) == Summary(ours), $"{what}:\n Spark {Summary(spark)}\n ours  {Summary(ours)}");
            Assert.True(Manifests(spark) == Manifests(ours), $"{what}:\nSpark\n{Manifests(spark)}\nours\n{Manifests(ours)}");
            Assert.Equal(Rows(spark), Rows(ours));
        }
    }

    /// <summary>A table's rows as Spark reads them, as pyiceberg reads them, and as we read them: one list, the same from each.</summary>
    private static string[] AllRead(Warehouse wh, string name)
    {
        string table = wh.Table(name);
        string[] ours = Rows(table);
        string[] spark = wh.Spark($"Q:SELECT concat_ws(':', CAST(id AS STRING), s, part) FROM local.db.{name} ORDER BY id")[0];
        Assert.Equal(ours, spark);
        string[] py = IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(table).MetadataLocation!);
        Assert.Equal(ours.Select(r => r.Split(':')).Select(r => $"{{\"id\": {r[0]}, \"part\": \"{r[2]}\", \"s\": \"{r[1]}\"}}").Order(StringComparer.Ordinal), py);
        return ours;
    }

    [IcebergSparkFact]
    public void Each_engine_deletes_and_overwrites_the_others_tables_merge_on_read_deletes_included()
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        Row[] rows = [new(1, "x", "a"), new(2, "y", "a"), new(3, "z", "a"), new(10, "q", "a"), new(4, "w", "b"), new(5, "v", "b"), new(6, "u", "c")];
        // Spark's table holds position deletes: a merge-on-read delete and update.
        wh.Spark("CREATE TABLE local.db.spark (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) "
                 + "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read')",
            $"INSERT INTO local.db.spark SELECT /*+ COALESCE(1) */ * FROM VALUES {Values(rows)} AS v(id, s, part)",
            "DELETE FROM local.db.spark WHERE id = 2", "UPDATE local.db.spark SET s = 'zz' WHERE id = 3");
        Assert.True(int.Parse(Metadata(spark).CurrentSnapshot!.Summary["total-delete-files"], CultureInfo.InvariantCulture) > 0);

        // The table is merge-on-read: the row goes to a position delete file holding a's earlier deletes again.
        Polars.CSharp.Iceberg.Delete(spark, Col("id") == 1L);
        using (DataFrame b = DataFrame.From<Row>([new(7, "t", "b")])) b.WriteIceberg(spark, IcebergSaveMode.OverwritePartitions);
        Assert.Equal(["3:zz:a", "6:u:c", "7:t:b", "10:q:a"], AllRead(wh, "spark"));
        // Spark goes on with the table we changed.
        wh.Spark("DELETE FROM local.db.spark WHERE id = 6", "INSERT INTO local.db.spark VALUES (8L, 's', 'a')");
        Assert.Equal(["3:zz:a", "7:t:b", "8:s:a", "10:q:a"], AllRead(wh, "spark"));

        // Our table, changed by Spark copy-on-write, then merge-on-read, then by us again.
        using (DataFrame all = DataFrame.From<Row>(rows)) all.WriteIceberg(ours, partitionBy: [IcebergPartitionField.Identity("part")]);
        wh.Spark("DELETE FROM local.db.ours WHERE id = 1",
            "ALTER TABLE local.db.ours SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')", "DELETE FROM local.db.ours WHERE id = 4");
        Polars.CSharp.Iceberg.Delete(ours, Col("id") == 2L | Col("id") == 5L);
        using (DataFrame a = DataFrame.From<Row>([new(9, "r", "a")])) a.WriteIceberg(ours, IcebergSaveMode.Overwrite, overwriteWhere: Col("s") == "z" | Col("id") == 9L);
        Assert.Equal(["6:u:c", "9:r:a", "10:q:a"], AllRead(wh, "ours"));
    }

    [Fact]
    public async Task Concurrent_deletes_and_appends_all_hold()
    {
        using var wh = new Warehouse();
        string table = wh.Table("t");
        Row[] initial = [.. Enumerable.Range(0, 200).Select(i => new Row(i, "s", $"p{i % 4}"))];
        // Writers that lose commit again: give them room.
        Polars.CSharp.Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")],
            properties: new Dictionary<string, string> { ["commit.retry.num-retries"] = "40", ["commit.retry.min-wait-ms"] = "5", ["commit.retry.max-wait-ms"] = "200" });
        using (DataFrame rows = DataFrame.From<Row>(initial)) rows.WriteIceberg(table);

        // Deleters of id % 10 = k each touch every file (their rewrites conflict); appenders add ids no delete matches,
        // in files the deleters cannot rule out (serializable: they conflict too, and the deletes are made again).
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
    }
}

