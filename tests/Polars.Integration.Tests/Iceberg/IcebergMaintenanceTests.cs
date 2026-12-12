using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.Integration.Tests.Fixtures;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Table maintenance of Iceberg tables at paths by Polars.NET's kernel against Spark 4.1 + Iceberg 1.12 (a Hadoop catalog
/// over the warehouse): twin tables made by the same statements, Spark's expired or cleaned by its procedures
/// (<c>expire_snapshots</c>, <c>remove_orphan_files</c>), ours by ours, keep the same snapshots, refs, logs, statistics and
/// files, and Spark reads ours afterwards.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergMaintenanceTests
{
    /// <summary>A cutoff later than every snapshot (Spark's procedures take a timestamp literal; ours an age of zero).</summary>
    private const string Later = "TIMESTAMP '2100-01-01 00:00:00'";

    /// <summary>The statements that make twin tables <c>{name}_spark</c> and <c>{name}_ours</c> alike.</summary>
    private static IEnumerable<string> Twins(string name, params string[] statements) =>
        [.. statements.Select(s => s.Replace("{t}", $"local.db.{name}_spark")), .. statements.Select(s => s.Replace("{t}", $"local.db.{name}_ours"))];

    /// <summary>
    /// What expiry leaves of a table, by sequence numbers (equal in twins): the snapshots, the refs, the snapshot log, the
    /// statistics, and how many files of each kind remain.
    /// </summary>
    private static string State(string table)
    {
        TableMetadata m = IcebergTwins.Metadata(table);
        Dictionary<long, long> seq = m.Snapshots.ToDictionary(static s => s.SnapshotId, static s => s.SequenceNumber);
        string Seq(long id) => seq.TryGetValue(id, out long n) ? n.ToString(System.Globalization.CultureInfo.InvariantCulture) : "gone";
        string[] files = [.. Directory.EnumerateFiles(table, "*", SearchOption.AllDirectories).Select(f => Path.GetRelativePath(table, f)).Where(static f => !f.EndsWith(".crc", StringComparison.Ordinal))];
        int Count(Func<string, bool> kind) => files.Count(kind);
        return string.Join("\n",
            $"snapshots {string.Join(",", m.Snapshots.Select(static s => s.SequenceNumber).Order())}",
            $"refs {string.Join(",", m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal).Select(r => $"{r.Name}@{Seq(r.SnapshotId)}"))}",
            $"log {string.Join(",", m.SnapshotLog.Select(e => Seq(e.SnapshotId)))}",
            $"statistics {string.Join(",", m.Statistics.OrderBy(static s => s.Partition).ThenBy(s => seq[s.SnapshotId]).Select(s => $"{(s.Partition ? "p" : "t")}{Seq(s.SnapshotId)}"))}",
            $"data {Count(static f => f.StartsWith("data", StringComparison.Ordinal))} manifests {Count(static f => f.EndsWith("-m0.avro", StringComparison.Ordinal) || f.Contains("-m", StringComparison.Ordinal) && f.EndsWith(".avro", StringComparison.Ordinal) && !Path.GetFileName(f).StartsWith("snap-", StringComparison.Ordinal))}"
            + $" lists {Count(static f => Path.GetFileName(f).StartsWith("snap-", StringComparison.Ordinal))} statistics {Count(static f => f.EndsWith(".stats", StringComparison.Ordinal) || Path.GetFileName(f).StartsWith("partition-stats", StringComparison.Ordinal))}"
            + $" metadata {Count(static f => f.EndsWith(".metadata.json", StringComparison.Ordinal))}");
    }

    /// <summary>The ids of a table's rows as Spark reads them (at a tag or branch when given), in order.</summary>
    private static string[] SparkRows(IcebergTwins.Warehouse wh, string table, string? version = null) =>
        [.. wh.Spark($"Q:SELECT CAST(id AS STRING) FROM local.db.{table}{(version is null ? "" : $" VERSION AS OF '{version}'")}")[0]
            .OrderBy(static id => long.Parse(id, System.Globalization.CultureInfo.InvariantCulture))];

    [IcebergSparkFact]
    public void Expiring_keeps_and_deletes_what_Spark_keeps_and_deletes()
    {
        using var wh = new IcebergTwins.Warehouse();
        // a: deletes of both kinds, a tag, a branch with a commit of its own, table and partition statistics;
        // c: retention by the table's properties (refs past their age go, a tag with its own age stays);
        // r: a branch's own retention wins over retain_last; u: snapshots no ref reaches (a dropped branch's, a rolled-back main's).
        wh.Spark([
            .. Twins("a",
                $"CREATE TABLE {{t}} (id bigint, p string) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ({IcebergTwins.MergeOnRead})",
                "INSERT INTO {t} VALUES (0, 'x'), (10, 'y')", "INSERT INTO {t} VALUES (1, 'x'), (11, 'y')", "INSERT INTO {t} VALUES (2, 'x'), (12, 'y')",
                "INSERT INTO {t} VALUES (3, 'x'), (13, 'y')", "DELETE FROM {t} WHERE id = 1",
                "ALTER TABLE {t} SET TBLPROPERTIES ('write.delete.mode'='copy-on-write')", "DELETE FROM {t} WHERE id = 12"),
            .. Twins("c",
                "CREATE TABLE {t} (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2', 'history.expire.max-snapshot-age-ms'='1', 'history.expire.min-snapshots-to-keep'='2', 'history.expire.max-ref-age-ms'='1')",
                "INSERT INTO {t} VALUES (0)", "INSERT INTO {t} VALUES (1)", "INSERT INTO {t} VALUES (2)", "INSERT INTO {t} VALUES (3)"),
            .. Twins("r",
                "CREATE TABLE {t} (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2')", "INSERT INTO {t} VALUES (0)",
                "ALTER TABLE {t} CREATE BRANCH b WITH SNAPSHOT RETENTION 3 SNAPSHOTS",
                "INSERT INTO {t}.branch_b VALUES (1)", "INSERT INTO {t}.branch_b VALUES (2)", "INSERT INTO {t}.branch_b VALUES (3)", "INSERT INTO {t}.branch_b VALUES (4)",
                "INSERT INTO {t} VALUES (10)", "INSERT INTO {t} VALUES (11)"),
            .. Twins("u",
                "CREATE TABLE {t} (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2')", "INSERT INTO {t} VALUES (0)",
                "ALTER TABLE {t} CREATE BRANCH gone", "INSERT INTO {t}.branch_gone VALUES (1)", "ALTER TABLE {t} DROP BRANCH gone",
                "INSERT INTO {t} VALUES (2)", "INSERT INTO {t} VALUES (3)"),
        ]);
        // Tags and branches, statistics (of the current snapshots), the branch's commit, the rollback: by snapshot ids, which
        // differ between the twins.
        wh.Spark([.. ((string[])["spark", "ours"]).SelectMany(side =>
        {
            string a = $"local.db.a_{side}", c = $"local.db.c_{side}", u = $"local.db.u_{side}";
            IReadOnlyList<Snapshot> sa = IcebergTwins.Metadata(wh.Table($"a_{side}")).Snapshots, sc = IcebergTwins.Metadata(wh.Table($"c_{side}")).Snapshots;
            long first = IcebergTwins.Metadata(wh.Table($"u_{side}")).Snapshots[0].SnapshotId;
            return (string[])[
                $"ALTER TABLE {a} CREATE TAG t1 AS OF VERSION {sa[1].SnapshotId}", $"ALTER TABLE {a} CREATE BRANCH b1 AS OF VERSION {sa[2].SnapshotId}",
                $"CALL local.system.compute_table_stats(table => 'db.a_{side}')", $"CALL local.system.compute_partition_stats(table => 'db.a_{side}')",
                $"INSERT INTO {a}.branch_b1 VALUES (99, 'z')",
                $"ALTER TABLE {c} CREATE TAG oldtag AS OF VERSION {sc[0].SnapshotId}", $"ALTER TABLE {c} CREATE TAG keeptag AS OF VERSION {sc[1].SnapshotId} RETAIN 7 DAYS",
                $"ALTER TABLE {c} CREATE BRANCH oldbr AS OF VERSION {sc[1].SnapshotId}",
                $"CALL local.system.compute_table_stats(table => 'db.u_{side}')",
                $"CALL local.system.rollback_to_snapshot('db.u_{side}', {first})", $"INSERT INTO {u} VALUES (4)"];
        })]);
        wh.Spark(
            $"CALL local.system.expire_snapshots(table => 'db.a_spark', older_than => {Later}, retain_last => 1)",
            "CALL local.system.expire_snapshots(table => 'db.c_spark')",
            $"CALL local.system.expire_snapshots(table => 'db.r_spark', older_than => {Later}, retain_last => 1)",
            $"CALL local.system.expire_snapshots(table => 'db.u_spark', older_than => {Later}, retain_last => 1)");
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("a_ours"), olderThan: TimeSpan.Zero, retainLast: 1);
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("c_ours"));
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("r_ours"), olderThan: TimeSpan.Zero, retainLast: 1);
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("u_ours"), olderThan: TimeSpan.Zero, retainLast: 1);

        foreach (string name in (string[])["a", "c", "r", "u"])
            Assert.Equal(State(wh.Table($"{name}_spark")), State(wh.Table($"{name}_ours")));
        // Spark reads ours: the current rows, the tag, the branch.
        Assert.Equal(SparkRows(wh, "a_spark"), SparkRows(wh, "a_ours"));
        Assert.Equal(SparkRows(wh, "a_spark", "t1"), SparkRows(wh, "a_ours", "t1"));
        Assert.Equal(SparkRows(wh, "a_spark", "b1"), SparkRows(wh, "a_ours", "b1"));
        Assert.Equal(["0", "2", "3", "10", "11", "13"], SparkRows(wh, "a_ours"));
        Assert.Equal(SparkRows(wh, "c_spark", "keeptag"), SparkRows(wh, "c_ours", "keeptag"));
    }

    [IcebergSparkFact]
    public void Expiring_tables_of_format_versions_1_and_3_keeps_what_Spark_keeps()
    {
        using var wh = new IcebergTwins.Warehouse();
        foreach (int version in (int[])[1, 3])
        {
            wh.Spark([.. Twins($"v{version}",
                $"CREATE TABLE {{t}} (id bigint) USING iceberg TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')",
                "INSERT INTO {t} VALUES (0), (10)", "INSERT INTO {t} VALUES (1), (11)", "INSERT INTO {t} VALUES (2), (12)",
                "DELETE FROM {t} WHERE id = 10", "DELETE FROM {t} WHERE id IN (2, 11)")]);
        }
        wh.Spark([.. ((int[])[1, 3]).Select(v => $"CALL local.system.expire_snapshots(table => 'db.v{v}_spark', older_than => {Later}, retain_last => 1)")]);
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("v1_ours"), TimeSpan.Zero, 1);
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("v3_ours"), TimeSpan.Zero, 1);
        foreach (int version in (int[])[1, 3])
        {
            Assert.Equal(State(wh.Table($"v{version}_spark")).Split('\n')[1..], State(wh.Table($"v{version}_ours")).Split('\n')[1..]);
            Assert.Single(IcebergTwins.Metadata(wh.Table($"v{version}_ours")).Snapshots);
            Assert.Equal(["0", "1", "12"], SparkRows(wh, $"v{version}_ours"));
        }
    }

    [IcebergSparkTheory]
    [InlineData(2)]
    [InlineData(3)]
    public void Expiring_deletes_the_delete_files_a_later_delete_replaced_and_keeps_those_still_needed(int version)
    {
        using var wh = new IcebergTwins.Warehouse();
        // Two data files; one delete from both (one delete manifest of two delete files or vectors), then a delete from the
        // first that replaces its delete file: the manifest is written again, the second file's delete kept in it.
        wh.Spark([.. Twins("d",
            $"CREATE TABLE {{t}} (id bigint) USING iceberg TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')",
            "INSERT INTO {t} SELECT /*+ REPARTITION(1) */ id FROM range(10)", "INSERT INTO {t} SELECT /*+ REPARTITION(1) */ id FROM range(20, 25)",
            "DELETE FROM {t} WHERE id IN (1, 21)", "DELETE FROM {t} WHERE id = 2")]);
        List<string[]> before = wh.Spark("Q:SELECT CAST(count(*) AS STRING) FROM local.db.d_spark.all_delete_files", "Q:SELECT CAST(count(*) AS STRING) FROM local.db.d_spark.delete_files");
        Assert.True(int.Parse(before[0][0], System.Globalization.CultureInfo.InvariantCulture) > int.Parse(before[1][0], System.Globalization.CultureInfo.InvariantCulture));
        // Spark's counts: columns data, position deletes, equality deletes, manifests, lists, statistics.
        string[] counts = wh.Spark($"T:CALL local.system.expire_snapshots(table => 'db.d_spark', older_than => {Later}, retain_last => 1)")[0][0].Split('\t');
        // v2: the replaced position delete file goes. v3: both vectors were in one Puffin file, which still holds the kept
        // vector: it stays (the replacing vector is in a new one).
        int deletedDeletes = int.Parse(counts[1], System.Globalization.CultureInfo.InvariantCulture);
        Assert.True(version == 2 ? deletedDeletes >= 1 : deletedDeletes == 0, $"Spark's counts: {string.Join(",", counts)}");
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("d_ours"), TimeSpan.Zero, 1);

        Assert.Equal(State(wh.Table("d_spark")), State(wh.Table("d_ours")));
        string[] expected = ["0", "3", "4", "5", "6", "7", "8", "9", "20", "22", "23", "24"];
        Assert.Equal(expected, SparkRows(wh, "d_spark"));
        Assert.Equal(expected, SparkRows(wh, "d_ours"));
        using Polars.CSharp.DataFrame ours = Polars.CSharp.DataFrame.ReadIceberg(wh.Table("d_ours"));
        Assert.Equal(expected.Select(long.Parse).Order(), ours["id"].ToArray<long>().Order());

        // The delete files (and vectors) kept are reached: with every file old, Spark finds what we find.
        string table = wh.Table("d_ours");
        foreach (string path in Directory.EnumerateFiles(table, "*", SearchOption.AllDirectories)) File.SetLastWriteTimeUtc(path, DateTime.UtcNow.AddDays(-10));
        string[] spark = [.. wh.Spark("Q:CALL local.system.remove_orphan_files(table => 'db.d_ours', dry_run => true)")[0]
            .Select(f => Path.GetRelativePath(table, f.Replace("file:", ""))).Order(StringComparer.Ordinal)];
        string[] orphans = [.. Polars.CSharp.Iceberg.FindOrphanFiles(table).Select(f => Path.GetRelativePath(table, f)).Order(StringComparer.Ordinal)];
        Assert.Equal(spark, orphans);
    }

    [IcebergSparkFact]
    public void Nothing_to_expire_commits_nothing_and_a_table_without_gc_is_refused()
    {
        using var wh = new IcebergTwins.Warehouse();
        wh.Spark(
            "CREATE TABLE local.db.t (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2')", "INSERT INTO local.db.t VALUES (0)",
            "INSERT INTO local.db.t VALUES (1)",
            "CREATE TABLE local.db.nogc (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2', 'gc.enabled'='false')",
            "INSERT INTO local.db.nogc VALUES (0)", "INSERT INTO local.db.nogc VALUES (1)");
        string before = State(wh.Table("t"));
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("t")); // five days: none is that old
        Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("t"), retainLast: 1);
        Assert.Equal(before, State(wh.Table("t")));

        var refused = Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("nogc"), TimeSpan.Zero));
        Assert.Contains("gc.enabled is 'false'", refused.Message);
        Assert.Contains("gc.enabled is 'false'", Assert.Throws<IcebergException>(() => Polars.CSharp.Iceberg.FindOrphanFiles(wh.Table("nogc"))).Message);
        Assert.Equal(2, IcebergTwins.Metadata(wh.Table("nogc")).Snapshots.Count);
        Assert.Throws<ArgumentOutOfRangeException>(() => Polars.CSharp.Iceberg.ExpireSnapshots(wh.Table("t"), retainLast: 0));
    }

    [IcebergSparkFact]
    public void Orphan_files_are_those_Spark_finds_and_removing_them_leaves_the_table_whole()
    {
        using var wh = new IcebergTwins.Warehouse();
        wh.Spark(
            "CREATE TABLE local.db.o (id bigint, p string) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='2', 'write.metadata.previous-versions-max'='1')",
            "INSERT INTO local.db.o VALUES (0, 'x')", "INSERT INTO local.db.o VALUES (1, 'x')", "INSERT INTO local.db.o VALUES (2, 'y')");
        string table = wh.Table("o");
        DateTime old = DateTime.UtcNow.AddDays(-10);
        foreach (string rel in (string[])["data/p=x/stray.parquet", "metadata/stray.avro", "stray-root.txt", "other/deep/f.bin", "data/_temporary/x.parquet",
                     "data/.hidden.parquet", "metadata/_tmp.json", "data/_p=x/f.parquet", "data/young.parquet"])
        {
            string path = Path.Combine(table, rel);
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            File.WriteAllText(path, "x");
            if (!rel.Contains("young", StringComparison.Ordinal)) File.SetLastWriteTimeUtc(path, old);
        }
        // Every file of the table old too: those its metadata reaches stay, the metadata files out of its log are orphans.
        foreach (string path in (string[])[.. Directory.EnumerateFiles(Path.Combine(table, "metadata")), .. Directory.EnumerateFiles(Path.Combine(table, "data"), "*", SearchOption.AllDirectories)])
        {
            if (!path.Contains("young", StringComparison.Ordinal)) File.SetLastWriteTimeUtc(path, old);
        }

        string[] spark = [.. wh.Spark("Q:CALL local.system.remove_orphan_files(table => 'db.o', dry_run => true)")[0]
            .Select(f => Path.GetRelativePath(table, f.Replace("file:", ""))).Order(StringComparer.Ordinal)];
        string[] ours = [.. Polars.CSharp.Iceberg.FindOrphanFiles(table).Select(f => Path.GetRelativePath(table, f.Replace("file:", ""))).Order(StringComparer.Ordinal)];
        Assert.Equal(spark, ours);
        Assert.Contains("metadata/v1.metadata.json", ours);
        Assert.Contains("stray-root.txt", ours);
        Assert.DoesNotContain("data/young.parquet", ours);

        Polars.CSharp.Iceberg.RemoveOrphanFiles(table);
        Assert.All(ours, f => Assert.False(File.Exists(Path.Combine(table, f))));
        Assert.Empty(Polars.CSharp.Iceberg.FindOrphanFiles(table));
        Assert.Equal(["0", "1", "2"], SparkRows(wh, "o"));
        Assert.Empty(wh.Spark("Q:CALL local.system.remove_orphan_files(table => 'db.o', dry_run => true)")[0]);
        Assert.Contains("24 hours", Assert.Throws<ArgumentOutOfRangeException>(() => Polars.CSharp.Iceberg.FindOrphanFiles(table, TimeSpan.FromHours(23))).Message);
    }

    [IcebergSparkFact]
    public void Orphan_files_of_a_table_whose_metadata_is_compressed_are_those_Spark_finds_after_our_commits_too()
    {
        using var wh = new IcebergTwins.Warehouse();
        wh.Spark(
            "CREATE TABLE local.db.g (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.metadata.compression-codec'='gzip', 'write.metadata.previous-versions-max'='2')",
            "INSERT INTO local.db.g VALUES (0)", "INSERT INTO local.db.g VALUES (1)", "INSERT INTO local.db.g VALUES (2)");
        string table = wh.Table("g");
        string[] Aged()
        {
            foreach (string path in Directory.EnumerateFiles(table, "*", SearchOption.AllDirectories)) File.SetLastWriteTimeUtc(path, DateTime.UtcNow.AddDays(-10));
            return [.. wh.Spark("Q:CALL local.system.remove_orphan_files(table => 'db.g', dry_run => true)")[0]
                .Select(f => Path.GetRelativePath(table, f.Replace("file:", ""))).Order(StringComparer.Ordinal)];
        }
        string[] Ours() => [.. Polars.CSharp.Iceberg.FindOrphanFiles(table).Select(f => Path.GetRelativePath(table, f)).Order(StringComparer.Ordinal)];

        string[] spark = Aged();
        Assert.Contains("metadata/v1.gz.metadata.json", spark);
        Assert.Equal(spark, Ours());
        string current = Path.GetRelativePath(table, Polars.CSharp.Iceberg.Detail(table).MetadataLocation!.Replace("file:", ""));
        Assert.EndsWith(".gz.metadata.json", current);
        Assert.DoesNotContain(current, Ours());

        // Our commit names the compressed file it was made on in its log: no file the table needs is an orphan.
        using (var rows = Polars.CSharp.DataFrame.From<Id>([new(3)])) rows.WriteIceberg(table);
        spark = Aged();
        Assert.Equal(spark, Ours());
        Polars.CSharp.Iceberg.RemoveOrphanFiles(table);
        Assert.Equal(["0", "1", "2", "3"], SparkRows(wh, "g"));
        Assert.Empty(Ours());
    }

    [IcebergSparkFact]
    public void Commits_delete_the_metadata_files_their_log_leaves_out_when_the_table_says()
    {
        using var wh = new IcebergTwins.Warehouse();
        wh.Spark([.. Twins("h",
            "CREATE TABLE {t} (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='2')",
            "INSERT INTO {t} VALUES (0)")]);
        wh.Spark("INSERT INTO local.db.h_spark VALUES (1)", "INSERT INTO local.db.h_spark VALUES (2)", "INSERT INTO local.db.h_spark VALUES (3)");
        foreach (long i in (long[])[1, 2, 3])
        {
            using var rows = Polars.CSharp.DataFrame.From<Id>([new(i)]);
            rows.WriteIceberg(wh.Table("h_ours"), Polars.CSharp.IcebergSaveMode.Append);
        }
        static string[] MetadataFiles(string table) =>
            [.. Directory.EnumerateFiles(Path.Combine(table, "metadata"), "*.metadata.json").Select(Path.GetFileName).Order(StringComparer.Ordinal)!];
        Assert.Equal(MetadataFiles(wh.Table("h_spark")), MetadataFiles(wh.Table("h_ours")));
        Assert.Equal(["v3.metadata.json", "v4.metadata.json", "v5.metadata.json"], MetadataFiles(wh.Table("h_ours")));
        Assert.Equal(["0", "1", "2", "3"], SparkRows(wh, "h_ours"));
    }

    private sealed record Id(long id);
}

/// <summary>
/// Table maintenance through Apache Iceberg's REST catalog test server by <see cref="Polars.CSharp.IcebergRestCatalog"/>:
/// expiry committed through the catalog keeps what Spark's (through the same catalog) keeps of a twin, orphan files are
/// those Spark finds, and Spark reads the tables afterwards.
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergRestMaintenanceTests(IcebergRestFixture rest) : IClassFixture<IcebergRestFixture>
{
    private string[] SparkRows(string ns, string table, string? version = null) =>
        [.. rest.Spark($"Q:SELECT CAST(id AS STRING) FROM rest.{ns}.{table}{(version is null ? "" : $" VERSION AS OF '{version}'")}")[0]
            .OrderBy(static id => long.Parse(id, System.Globalization.CultureInfo.InvariantCulture))];

    private TableMetadata Metadata(Polars.CSharp.IcebergRestCatalog catalog, string ns, string table) =>
        MetadataParser.Parse(File.ReadAllBytes(catalog.Detail([ns], table).MetadataLocation!.Replace("file:", "")));

    /// <summary>What expiry leaves of a table, by sequence numbers: snapshots, refs, log, statistics, files of each kind.</summary>
    private string State(Polars.CSharp.IcebergRestCatalog catalog, string ns, string table)
    {
        TableMetadata m = Metadata(catalog, ns, table);
        Dictionary<long, long> seq = m.Snapshots.ToDictionary(static s => s.SnapshotId, static s => s.SequenceNumber);
        string dir = m.Location.Replace("file:", "");
        string[] files = [.. Directory.EnumerateFiles(dir, "*", SearchOption.AllDirectories).Select(f => Path.GetFileName(f)).Where(static f => !f.EndsWith(".crc", StringComparison.Ordinal))];
        return string.Join("\n",
            $"snapshots {string.Join(",", m.Snapshots.Select(static s => s.SequenceNumber).Order())}",
            $"refs {string.Join(",", m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal).Select(r => $"{r.Name}@{seq[r.SnapshotId]}"))}",
            $"log {string.Join(",", m.SnapshotLog.Select(e => seq[e.SnapshotId]))}",
            $"statistics {string.Join(",", m.Statistics.OrderBy(static s => s.Partition).Select(s => $"{(s.Partition ? "p" : "t")}{seq[s.SnapshotId]}"))}",
            $"lists {files.Count(static f => f.StartsWith("snap-", StringComparison.Ordinal))} parquet {files.Count(static f => f.EndsWith(".parquet", StringComparison.Ordinal))}"
            + $" stats {files.Count(static f => f.EndsWith(".stats", StringComparison.Ordinal))}");
    }

    [IcebergSparkFact]
    public async Task Expiring_through_the_catalog_keeps_what_Spark_keeps()
    {
        using var catalog = new Polars.CSharp.IcebergRestCatalog(rest.Url);
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        string[] make(string t) => [
            $"CREATE TABLE rest.{ns}.{t} (id bigint, p string) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
            $"INSERT INTO rest.{ns}.{t} VALUES (0, 'x'), (10, 'y')", $"INSERT INTO rest.{ns}.{t} VALUES (1, 'x'), (11, 'y')",
            $"INSERT INTO rest.{ns}.{t} VALUES (2, 'x')", $"DELETE FROM rest.{ns}.{t} WHERE id = 1"];
        rest.Spark([.. make("s"), .. make("o")]);
        rest.Spark([.. ((string[])["s", "o"]).SelectMany(t => (string[])[
            $"ALTER TABLE rest.{ns}.{t} CREATE TAG t1 AS OF VERSION {Metadata(catalog, ns, t).Snapshots[1].SnapshotId} RETAIN 7 DAYS",
            $"ALTER TABLE rest.{ns}.{t} CREATE TAG old AS OF VERSION {Metadata(catalog, ns, t).Snapshots[0].SnapshotId}",
            $"ALTER TABLE rest.{ns}.{t} SET TBLPROPERTIES ('history.expire.max-ref-age-ms'='1')",
            $"CALL rest.system.compute_table_stats(table => '{ns}.{t}')", $"INSERT INTO rest.{ns}.{t} VALUES (3, 'y')"]),
            $"CALL rest.system.expire_snapshots(table => '{ns}.s', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1)"]);

        catalog.ExpireSnapshots([ns], "o", TimeSpan.Zero, 1);

        Assert.Equal(State(catalog, ns, "s"), State(catalog, ns, "o"));
        Assert.DoesNotContain("old", Metadata(catalog, ns, "o").Refs.Keys); // removed through the catalog (remove-snapshot-ref)
        Assert.Equal(["0", "2", "3", "10", "11"], SparkRows(ns, "o"));
        Assert.Equal(SparkRows(ns, "s", "t1"), SparkRows(ns, "o", "t1"));
        // Our own writes, expired asynchronously: the table keeps its newest snapshot (and the tag's).
        using (var more = Polars.CSharp.DataFrame.From<Row>([new(4, "x")])) catalog.WriteTable([ns], "o", more);
        await catalog.ExpireSnapshotsAsync([ns], "o", TimeSpan.Zero, 1);
        Assert.Equal(2, Metadata(catalog, ns, "o").Snapshots.Count);
        Assert.Equal(["0", "2", "3", "4", "10", "11"], SparkRows(ns, "o"));
    }

    [IcebergSparkFact]
    public async Task Orphan_files_through_the_catalog_are_those_Spark_finds()
    {
        using var catalog = new Polars.CSharp.IcebergRestCatalog(rest.Url);
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        using (var rows = Polars.CSharp.DataFrame.From<Row>([new(1, "x"), new(2, "y")])) catalog.WriteTable([ns], "t", rows);
        using (var more = Polars.CSharp.DataFrame.From<Row>([new(3, "x")])) catalog.WriteTable([ns], "t", more);
        string dir = Metadata(catalog, ns, "t").Location.Replace("file:", "");
        DateTime old = DateTime.UtcNow.AddDays(-10);
        foreach (string rel in (string[])["data/stray.parquet", "metadata/stray.avro", "_hidden/x"])
        {
            string path = Path.Combine(dir, rel);
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            File.WriteAllText(path, "x");
        }
        foreach (string path in Directory.EnumerateFiles(dir, "*", SearchOption.AllDirectories)) File.SetLastWriteTimeUtc(path, old);

        string[] spark = [.. rest.Spark($"Q:CALL rest.system.remove_orphan_files(table => '{ns}.t', dry_run => true)")[0]
            .Select(f => Path.GetRelativePath(dir, f.Replace("file:", ""))).Order(StringComparer.Ordinal)];
        string[] ours = [.. catalog.FindOrphanFiles([ns], "t").Select(f => Path.GetRelativePath(dir, f.Replace("file:", ""))).Order(StringComparer.Ordinal)];
        Assert.Equal(spark, ours);
        Assert.Contains("data/stray.parquet", ours);
        await catalog.RemoveOrphanFilesAsync([ns], "t");
        Assert.Empty(catalog.FindOrphanFiles([ns], "t"));
        Assert.Equal(["1", "2", "3"], SparkRows(ns, "t"));
    }

    [IcebergSparkFact]
    public async Task Compacting_through_the_catalog_rewrites_what_Spark_rewrites()
    {
        using var catalog = new Polars.CSharp.IcebergRestCatalog(rest.Url);
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        string[] make(string t) => [
            $"CREATE TABLE rest.{ns}.{t} (id bigint, p string) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
            .. Enumerable.Range(0, 5).Select(i => $"INSERT INTO rest.{ns}.{t} VALUES ({i}, 'x'), ({i + 100}, 'x'), ({i + 10}, 'y'), ({i + 110}, 'y')"),
            $"DELETE FROM rest.{ns}.{t} WHERE id IN (1, 11)"];
        rest.Spark([.. make("s"), .. make("o"),
            $"CALL rest.system.rewrite_data_files(table => '{ns}.s')", $"CALL rest.system.rewrite_manifests(table => '{ns}.s')"]);

        catalog.RewriteDataFiles([ns], "o");
        await catalog.RewriteManifestsAsync([ns], "o");

        string Files(string t, string content) => rest.Spark($"Q:SELECT CAST(count(*) AS STRING) FROM rest.{ns}.{t}.{content}")[0][0];
        // Five files of each partition into one, deletes applied; ours removes the delete files that named them (Spark keeps them).
        Assert.Equal(("2", "2"), (Files("s", "data_files"), Files("o", "data_files")));
        Assert.Equal(("2", "0"), (Files("s", "delete_files"), Files("o", "delete_files")));
        Assert.Equal(("1", "1"), (Count(catalog, ns, "s", 0), Count(catalog, ns, "o", 0)));
        Assert.Equal(SparkRows(ns, "s"), SparkRows(ns, "o"));
        Assert.Equal(["0", "2", "3", "4", "10", "12", "13", "14", "100", "101", "102", "103", "104", "110", "111", "112", "113", "114"], SparkRows(ns, "o"));
        Assert.Equal("replace", Metadata(catalog, ns, "o").CurrentSnapshot!.Summary["operation"]);
        // Nothing left to do: nothing committed.
        long current = Metadata(catalog, ns, "o").CurrentSnapshotId!.Value;
        await catalog.RewriteDataFilesAsync([ns], "o", Polars.CSharp.Polars.Col("p") == Polars.CSharp.Polars.Lit("x"));
        catalog.RewriteManifests([ns], "o");
        Assert.Equal(current, Metadata(catalog, ns, "o").CurrentSnapshotId);

        // Z-ordering through the catalog: every file rewritten (one per partition here), the rows kept.
        await catalog.RewriteDataFilesAsync([ns], "o", zOrderColumns: ["id"]);
        Assert.NotEqual(current, Metadata(catalog, ns, "o").CurrentSnapshotId);
        Assert.Equal(("replace", "2", "2"), (Metadata(catalog, ns, "o").CurrentSnapshot!.Summary["operation"],
            Metadata(catalog, ns, "o").CurrentSnapshot!.Summary["deleted-data-files"], Files("o", "data_files")));
        Assert.Equal(SparkRows(ns, "s"), SparkRows(ns, "o"));
    }

    /// <summary>How many data (0) or delete (1) manifests the current snapshot of a table lists.</summary>
    private string Count(Polars.CSharp.IcebergRestCatalog catalog, string ns, string table, int content)
    {
        TableMetadata m = Metadata(catalog, ns, table);
        string list = m.CurrentSnapshot!.ManifestList!.Replace("file:", "");
        var fs = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(Path.GetDirectoryName(list)!);
        return Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ManifestReader.ReadList(fs, Path.GetFileName(list))
            .Count(f => (int)f.Content == content).ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    private sealed record Row(long id, string p);
}
