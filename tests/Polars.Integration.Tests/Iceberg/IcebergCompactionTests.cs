using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.CSharp;
using static Polars.CSharp.Polars;
using static Polars.Integration.Tests.Iceberg.IcebergTwins;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Compaction and manifest rewrites of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12 (a
/// Hadoop catalog over the warehouse): twin tables made by the same statements, Spark's compacted by its procedures
/// (<c>rewrite_data_files</c>, <c>rewrite_manifests</c>), ours by ours, hold the same data files (partitions, rows,
/// sequence numbers) and the same rows for every reader. Where we differ from Spark on purpose: delete files that name a
/// rewritten file go in the same commit (Spark leaves them, dangling).
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergCompactionTests
{
    /// <summary>The statements that make twin tables <c>{name}_spark</c> and <c>{name}_ours</c> alike.</summary>
    private static IEnumerable<string> Twins(string name, params string[] statements) =>
        [.. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark")), .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours"))];

    private const string Create = "CREATE TABLE {t} (id bigint, s string, part string) USING iceberg PARTITIONED BY (part) TBLPROPERTIES (" + MergeOnRead;

    /// <summary>The live files of the current snapshot, of one content: partition, rows and sequence numbers (equal in twins), in order.</summary>
    private static string[] Live(string table, FileContent content)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        return [.. ManifestReader.ReadList(fs, Relative(m, m.CurrentSnapshot!.ManifestList!))
            .SelectMany(f => ManifestReader.ReadEntries(fs, f with { Path = Relative(m, f.Path) }))
            .Where(e => e.Status != EntryStatus.Deleted && e.Content == content)
            .Select(e => $"{e.SpecId}:{string.Join(",", e.Partition)}:{e.RecordCount}:{e.DataSequenceNumber}/{e.FileSequenceNumber}")
            .Order(StringComparer.Ordinal)];
    }

    /// <summary>The current snapshot's summary values of <paramref name="keys"/> (absent: "-").</summary>
    private static string Counts(string table, params string[] keys)
    {
        IReadOnlyDictionary<string, string> s = Snapshot(table);
        return string.Join(" ", keys.Select(k => $"{k}={s.GetValueOrDefault(k, "-")}"));
    }

    private static readonly string[] Replaced =
        ["operation", "added-data-files", "deleted-data-files", "added-records", "deleted-records", "total-records", "total-data-files"];

    private static string Values(string part, params int[] ids) => string.Join(", ", ids.Select(i => $"({i}, 's{i}', '{part}')"));

    [IcebergSparkFact]
    public void Binpacking_rewrites_the_partitions_Spark_rewrites_and_keeps_the_rows()
    {
        using var wh = new Warehouse();
        // x: six inserts (a row deleted by position); y: three (a row deleted by equality); z: one; w: five.
        wh.Spark([.. Twins("a", [
            Create + ")",
            .. Enumerable.Range(0, 6).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i, i + 100)}"),
            .. Enumerable.Range(10, 3).Select(i => $"INSERT INTO {{t}} VALUES {Values("y", i)}"),
            $"INSERT INTO {{t}} VALUES {Values("z", 20)}",
            .. Enumerable.Range(30, 5).Select(i => $"INSERT INTO {{t}} VALUES {Values("w", i)}"),
            "DELETE FROM {t} WHERE id = 1"]),
            .. ((string[])["spark", "ours"]).Select(side => $$"""JEQDELETE:{"name": "a_{{side}}", "columns": ["s"], "rows": [{"s": "s11"}], "partition": ["y"]}"""),
        ]);
        // pyiceberg reads no equality deletes: Spark and ours only.
        string[] before = AllRead(wh, "a_ours", pyiceberg: false);
        Assert.Equal(before, AllRead(wh, "a_spark", pyiceberg: false));

        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.a_spark')");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("a_ours"));

        // x and w rewritten (six and five files: one each, deletes applied), y (three) and z (one) not; the new files keep
        // the sequence number of the snapshot read.
        Assert.Equal(Live(wh.Table("a_spark"), FileContent.Data), Live(wh.Table("a_ours"), FileContent.Data));
        Assert.Equal(["0:w:5:17/18", "0:x:11:17/18", "0:y:1:7/7", "0:y:1:8/8", "0:y:1:9/9", "0:z:1:10/10"], Live(wh.Table("a_ours"), FileContent.Data));
        Assert.Equal(Counts(wh.Table("a_spark"), Replaced), Counts(wh.Table("a_ours"), Replaced));
        Assert.Equal("operation=replace added-data-files=2 deleted-data-files=11 added-records=16 deleted-records=17 total-records=20 total-data-files=6",
            Counts(wh.Table("a_ours"), Replaced));
        // x's delete file named a rewritten file: ours removes it, Spark leaves it; y's equality deletes stay in both.
        Assert.Equal(["0:x:1:16/16"], Live(wh.Table("a_spark"), FileContent.PositionDeletes));
        Assert.Empty(Live(wh.Table("a_ours"), FileContent.PositionDeletes));
        Assert.Equal(["0:y:1:17/17"], Live(wh.Table("a_ours"), FileContent.EqualityDeletes));
        Assert.Equal("removed-position-delete-files=1 total-delete-files=1", Counts(wh.Table("a_ours"), "removed-position-delete-files", "total-delete-files"));
        Assert.Equal(before, AllRead(wh, "a_ours", pyiceberg: false));
        Assert.Equal(before, AllRead(wh, "a_spark", pyiceberg: false));

        // Nothing left to do: nothing committed.
        long current = Metadata(wh.Table("a_ours")).CurrentSnapshotId!.Value;
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("a_ours"));
        Assert.Equal(current, Metadata(wh.Table("a_ours")).CurrentSnapshotId);
    }

    [IcebergSparkFact]
    public void A_file_deletes_took_thirty_percent_of_is_rewritten_alone_and_its_deletes_go()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("b",
            Create + ")",
            "INSERT INTO {t} SELECT /*+ REPARTITION(1) */ id, concat('s', id), 'h' FROM range(10)",
            "INSERT INTO {t} SELECT /*+ REPARTITION(1) */ id + 100, concat('s', id + 100), 'l' FROM range(10)",
            "DELETE FROM {t} WHERE id IN (1, 2, 3, 4)", "DELETE FROM {t} WHERE id IN (101, 102)")]);
        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.b_spark')");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("b_ours"));

        // h (40% deleted) rewritten alone; l (20%) not.
        Assert.Equal(Live(wh.Table("b_spark"), FileContent.Data), Live(wh.Table("b_ours"), FileContent.Data));
        Assert.Equal(["0:h:6:4/5", "0:l:10:2/2"], Live(wh.Table("b_ours"), FileContent.Data));
        Assert.Equal(["0:h:4:3/3", "0:l:2:4/4"], Live(wh.Table("b_spark"), FileContent.PositionDeletes));
        Assert.Equal(["0:l:2:4/4"], Live(wh.Table("b_ours"), FileContent.PositionDeletes));

        // A third delete of l takes it to 30%: rewritten; Spark drops h's delete file then (older than every data file).
        wh.Spark([.. Twins("b", "DELETE FROM {t} WHERE id = 103")]);
        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.b_spark')");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("b_ours"));
        Assert.Equal(Live(wh.Table("b_spark"), FileContent.Data), Live(wh.Table("b_ours"), FileContent.Data));
        Assert.Equal(["0:l:3:6/6"], Live(wh.Table("b_spark"), FileContent.PositionDeletes));
        Assert.Empty(Live(wh.Table("b_ours"), FileContent.PositionDeletes));
        Assert.Equal(AllRead(wh, "b_spark"), AllRead(wh, "b_ours"));
    }

    [IcebergSparkFact]
    public void A_predicate_takes_the_files_their_metadata_shows_may_hold_a_matching_row()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("c",
            [Create + ")",
            .. Enumerable.Range(0, 5).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}, {Values("y", i + 50)}"),
            .. Enumerable.Range(200, 5).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}")])]);
        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.c_spark', where => 'part = \"x\" and id >= 200')");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("c_ours"), where: Col("part") == Lit("x") & Col("id") >= 200);

        // The five files of x holding 200–204 only: the files of 0–4 cannot match by their bounds.
        Assert.Equal(Live(wh.Table("c_spark"), FileContent.Data), Live(wh.Table("c_ours"), FileContent.Data));
        Assert.Equal(11, Live(wh.Table("c_ours"), FileContent.Data).Length);
        Assert.Equal(Counts(wh.Table("c_spark"), Replaced), Counts(wh.Table("c_ours"), Replaced));

        // One file may match (a group of one), or none: nothing committed.
        long current = Metadata(wh.Table("c_ours")).CurrentSnapshotId!.Value;
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("c_ours"), where: Col("id") == 52);
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("c_ours"), where: Col("part") == Lit("nope"));
        Assert.Equal(current, Metadata(wh.Table("c_ours")).CurrentSnapshotId);
        Assert.Equal(AllRead(wh, "c_spark"), AllRead(wh, "c_ours"));
    }

    [IcebergSparkFact]
    public void Files_of_an_older_partition_spec_are_rewritten_together_into_the_current_one()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("g",
            [Create + ")",
            .. Enumerable.Range(0, 3).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}"),
            .. Enumerable.Range(10, 3).Select(i => $"INSERT INTO {{t}} VALUES {Values("y", i)}"),
            "ALTER TABLE {t} ADD PARTITION FIELD bucket(2, id)",
            .. Enumerable.Range(20, 2).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}")])]);
        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.g_spark')");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("g_ours"));

        // The six files of spec 0 (three partitions of x, y) taken together, written into spec 1's partitions.
        Assert.Equal(Live(wh.Table("g_spark"), FileContent.Data), Live(wh.Table("g_ours"), FileContent.Data));
        Assert.DoesNotContain(Live(wh.Table("g_ours"), FileContent.Data), static f => f.StartsWith("0:", StringComparison.Ordinal));
        Assert.Equal(AllRead(wh, "g_spark"), AllRead(wh, "g_ours"));
    }

    [IcebergSparkFact]
    public void Position_deletes_of_a_whole_partition_stay_when_a_file_they_delete_from_is_kept()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("p",
            [Create + ", 'write.delete.granularity'='partition')",
            .. Enumerable.Range(0, 5).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}"),
            $"INSERT INTO {{t}} VALUES {Values("x", 100, 101)}",
            "DELETE FROM {t} WHERE id IN (0, 100)"])]);
        string[] deletes = Live(wh.Table("p_ours"), FileContent.PositionDeletes);
        Assert.Single(deletes); // one file for both data files

        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.p_spark', where => 'id < 50')");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("p_ours"), where: Col("id") < 50);

        Assert.Equal(Live(wh.Table("p_spark"), FileContent.Data), Live(wh.Table("p_ours"), FileContent.Data));
        Assert.Equal(deletes, Live(wh.Table("p_ours"), FileContent.PositionDeletes));
        Assert.Equal(Live(wh.Table("p_spark"), FileContent.PositionDeletes), Live(wh.Table("p_ours"), FileContent.PositionDeletes));
        Assert.Equal(["1:s1:x", "2:s2:x", "3:s3:x", "4:s4:x", "101:s101:x"], AllRead(wh, "p_ours"));
        Assert.Equal(AllRead(wh, "p_spark"), AllRead(wh, "p_ours"));
    }

    [IcebergSparkFact]
    public void Manifests_are_rewritten_as_Spark_rewrites_them()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("e",
            [Create + ")",
            .. Enumerable.Range(0, 4).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i, i + 10)}, {Values("y", i + 100, i + 110)}"),
            .. Enumerable.Range(0, 3).Select(i => $"DELETE FROM {{t}} WHERE id = {i}")])]);
        string[] data = Live(wh.Table("e_ours"), FileContent.Data), deletes = Live(wh.Table("e_ours"), FileContent.PositionDeletes);

        wh.Spark("CALL local.system.rewrite_manifests(table => 'db.e_spark')");
        Polars.CSharp.Iceberg.RewriteManifests(wh.Table("e_ours"));

        string[] keys = ["operation", "manifests-created", "manifests-kept", "manifests-replaced", "entries-processed", "total-records", "total-data-files", "total-delete-files"];
        Assert.Equal(Counts(wh.Table("e_spark"), keys), Counts(wh.Table("e_ours"), keys));
        Assert.Equal("operation=replace manifests-created=2 manifests-kept=0 manifests-replaced=7 entries-processed=0 total-records=16 total-data-files=8 total-delete-files=3",
            Counts(wh.Table("e_ours"), keys));
        // The same files, with their sequence numbers.
        Assert.Equal(data, Live(wh.Table("e_ours"), FileContent.Data));
        Assert.Equal(deletes, Live(wh.Table("e_ours"), FileContent.PositionDeletes));
        Assert.Equal(Manifests(wh.Table("e_spark")), Manifests(wh.Table("e_ours")));
        Assert.Equal(AllRead(wh, "e_spark"), AllRead(wh, "e_ours"));

        // One manifest of each kind: nothing to do. A tiny target size: one manifest per partition.
        long current = Metadata(wh.Table("e_ours")).CurrentSnapshotId!.Value;
        Polars.CSharp.Iceberg.RewriteManifests(wh.Table("e_ours"));
        Assert.Equal(current, Metadata(wh.Table("e_ours")).CurrentSnapshotId);
        wh.Spark([.. Twins("e", "ALTER TABLE {t} SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='1')", $"INSERT INTO {{t}} VALUES {Values("x", 300)}")]);
        wh.Spark("CALL local.system.rewrite_manifests(table => 'db.e_spark')");
        Polars.CSharp.Iceberg.RewriteManifests(wh.Table("e_ours"));
        Assert.Equal(Counts(wh.Table("e_spark"), keys), Counts(wh.Table("e_ours"), keys));
        Assert.Equal(Manifests(wh.Table("e_spark")), Manifests(wh.Table("e_ours")));
        Assert.Equal(AllRead(wh, "e_spark"), AllRead(wh, "e_ours"));
    }

    [IcebergSparkFact]
    public void Manifests_of_an_older_partition_spec_are_left_as_they_are()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("m",
            [Create + ")",
            .. Enumerable.Range(0, 3).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}"),
            "ALTER TABLE {t} ADD PARTITION FIELD bucket(2, id)",
            .. Enumerable.Range(10, 3).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}")])]);
        wh.Spark("CALL local.system.rewrite_manifests(table => 'db.m_spark')");
        Polars.CSharp.Iceberg.RewriteManifests(wh.Table("m_ours"));

        // The three manifests of spec 1 into one; spec 0's (one: Spark's appends merged them) kept as it is.
        Assert.Equal(Manifests(wh.Table("m_spark")), Manifests(wh.Table("m_ours")));
        Assert.Equal([1, 0], Metadata(wh.Table("m_ours")).CurrentSnapshot is { } s
            ? ManifestReader.ReadList(new LocalFileSystem(wh.Table("m_ours")), Relative(Metadata(wh.Table("m_ours")), s.ManifestList!)).Select(static f => f.SpecId)
            : []);
        Assert.Equal(AllRead(wh, "m_spark"), AllRead(wh, "m_ours"));
    }

    [IcebergSparkFact]
    public void Tables_of_format_version_1_are_refused_and_those_of_3_compacted_with_their_rows_lineage()
    {
        using var wh = new Warehouse();
        wh.Spark([.. ((int[])[1, 3]).SelectMany(v => (string[])[
            $"CREATE TABLE local.db.v{v} (id bigint) USING iceberg TBLPROPERTIES ('format-version'='{v}')",
            .. Enumerable.Range(0, 5).Select(i => $"INSERT INTO local.db.v{v} VALUES ({i})")])]);
        string[] files = [.. Directory.EnumerateFiles(wh.Table("v1"), "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal)];
        Assert.Contains("format version 1", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("v1"))).Message);
        Assert.Contains("format version 1", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.RewriteManifests(wh.Table("v1"))).Message);
        Assert.Equal(files, Directory.EnumerateFiles(wh.Table("v1"), "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal));

        // Version 3: the rows keep their ids and sequence numbers, as Spark reads them before and after.
        string Lineage() => string.Join(" ", wh.Spark("Q:SELECT concat_ws(':', CAST(id AS STRING), CAST(_row_id AS STRING), CAST(_last_updated_sequence_number AS STRING)) FROM local.db.v3 ORDER BY id")[0]);
        string before = Lineage();
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("v3"));
        Polars.CSharp.Iceberg.RewriteManifests(wh.Table("v3"));
        Assert.Equal(["replace", "replace"], Metadata(wh.Table("v3")).Snapshots.OrderBy(static s => s.SequenceNumber).TakeLast(2).Select(static s => s.Operation));
        Assert.Equal(before, Lineage());
    }

    [IcebergSparkFact]
    public void Spark_reads_and_compacts_what_ours_compacted_and_ours_what_Spark_compacted()
    {
        using var wh = new Warehouse();
        wh.Spark([.. Twins("r", [Create + ")", .. Enumerable.Range(0, 5).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}"), "DELETE FROM {t} WHERE id = 2"])]);
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("r_ours"));
        Polars.CSharp.Iceberg.RewriteManifests(wh.Table("r_ours"));
        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.r_spark')", "CALL local.system.rewrite_manifests(table => 'db.r_spark')");
        // Each side appends five more and the other compacts them.
        wh.Spark([.. Twins("r", [.. Enumerable.Range(10, 5).Select(i => $"INSERT INTO {{t}} VALUES {Values("x", i)}")])]);
        wh.Spark("CALL local.system.rewrite_data_files(table => 'db.r_ours')", "CALL local.system.rewrite_manifests(table => 'db.r_ours')");
        Polars.CSharp.Iceberg.RewriteDataFiles(wh.Table("r_spark"));
        Polars.CSharp.Iceberg.RewriteManifests(wh.Table("r_spark"));
        Assert.Single(Live(wh.Table("r_ours"), FileContent.Data));
        Assert.Single(Live(wh.Table("r_spark"), FileContent.Data));
        Assert.Equal(AllRead(wh, "r_spark"), AllRead(wh, "r_ours"));
        Assert.Equal(9, AllRead(wh, "r_ours").Length);
    }
}
