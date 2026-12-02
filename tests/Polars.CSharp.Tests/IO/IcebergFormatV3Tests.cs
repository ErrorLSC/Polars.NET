using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Tables of format version 3 at a path through the public API: made with <c>format-version</c> 3, upgraded from 2,
/// written by appends, whole and partition overwrites, branch writes, schema changes and manifest rewrites, each snapshot
/// assigning row ids as Iceberg's Java library does, read back with <c>includeRowLineage</c>; the changes not yet written
/// to such tables refused. (Against Spark: the integration tests.)
/// </summary>
public class IcebergFormatV3Tests
{
    private sealed record Row(long id, string part);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    /// <summary>Each row as <c>id:row id:sequence</c> (a null as <c>-</c>), by id.</summary>
    private static string[] Lineage(string table, string reference = null)
    {
        using DataFrame read = DataFrame.ReadIceberg(table, reference: reference, includeRowLineage: true);
        using DataFrame sorted = read.Sort(Col("id"));
        long[] ids = sorted["id"].ToArray<long>();
        long?[] rowIds = sorted["_row_id"].ToArray<long?>(), sequences = sorted["_last_updated_sequence_number"].ToArray<long?>();
        return [.. ids.Select((id, i) => $"{id}:{rowIds[i]?.ToString() ?? "-"}:{sequences[i]?.ToString() ?? "-"}")];
    }

    private static string Table(TempDirectory dir, string formatVersion = "3", params Row[] rows)
    {
        string table = Path.Combine(dir.Path, "t");
        using DataFrame df = DataFrame.From<Row>(rows.Length > 0 ? rows : [new(1, "a"), new(2, "b"), new(3, "a")]);
        df.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")], properties: new Dictionary<string, string> { ["format-version"] = formatVersion });
        return table;
    }

    [Fact]
    public void A_table_made_in_version_3_assigns_row_ids_on_every_write()
    {
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Table(dir);
        TableMetadata m = Metadata(table);
        Assert.Equal((3, 3L), (m.FormatVersion, m.NextRowId));
        // One file per partition: a's rows (1, 3) first, as the manifest lists the files.
        string[] first = Lineage(table);
        Assert.Equal(3, first.Select(static r => r.Split(':')[1]).Distinct().Count());
        Assert.All(first, static r => Assert.EndsWith(":1", r));

        using (DataFrame more = DataFrame.From<Row>([new(4, "b")])) more.WriteIceberg(table);
        Assert.Equal("4:3:2", Lineage(table)[3]);
        // A partition overwrite replaces b's rows: the new row takes the next id, the others keep theirs.
        using (DataFrame b = DataFrame.From<Row>([new(5, "b")])) b.WriteIceberg(table, IcebergSaveMode.OverwritePartitions);
        string[] after = Lineage(table);
        Assert.Equal([first[0], first[2], "5:4:3"], after);
        // That commit gave ids to its new row (4) and to the manifest it wrote again (a's two rows, written out: 5, 6), as
        // Java's does; a whole overwrite then: every row new.
        Assert.Equal(7, Metadata(table).NextRowId);
        using (DataFrame all = DataFrame.From<Row>([new(6, "a")])) all.WriteIceberg(table, IcebergSaveMode.Overwrite);
        Assert.Equal(["6:7:4"], Lineage(table));
        Assert.Equal(8, Metadata(table).NextRowId);
    }

    [Fact]
    public void Schema_changes_branches_and_manifest_rewrites_keep_the_rows_ids()
    {
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Table(dir);
        string[] rows = Lineage(table);
        Iceberg.AlterTable(table, [IcebergChange.AddColumn("q", DataType.Int32)]);
        Assert.Equal(rows, Lineage(table));
        // A branch write assigns ids off main too (the table's next-row-id grows).
        Iceberg.CreateBranch(table, "dev");
        using (DataFrame more = DataFrame.From<Row>([new(4, "a")])) more.WriteIceberg(table, branch: "dev");
        Assert.Equal([.. rows, "4:3:2"], Lineage(table, "dev"));
        Assert.Equal(rows, Lineage(table));
        using (DataFrame more = DataFrame.From<Row>([new(5, "a")])) more.WriteIceberg(table);
        Assert.Equal([.. rows, "5:4:3"], Lineage(table));
        // A manifest rewrite moves no row: the ids stay (its new manifest takes ids of its own, as Java's does).
        long next = Metadata(table).NextRowId!.Value;
        Iceberg.RewriteManifests(table);
        Assert.Equal([.. rows, "5:4:3"], Lineage(table));
        Assert.True(Metadata(table).NextRowId > next);
    }

    [Fact]
    public void An_upgraded_table_has_lineage_from_its_next_commit_on()
    {
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Table(dir, "2");
        Assert.Contains("format version 2", Assert.Throws<IcebergException>(() => DataFrame.ReadIceberg(table, includeRowLineage: true).Dispose()).Message);
        Iceberg.AlterTable(table, [IcebergChange.UpgradeFormatVersion(3)]);
        TableMetadata m = Metadata(table);
        Assert.Equal((3, 0L), (m.FormatVersion, m.NextRowId));
        // The rows of the snapshot before the upgrade have no lineage.
        Assert.Equal(["1:-:-", "2:-:-", "3:-:-"], Lineage(table));
        // The next commit gives them ids, after its own rows'.
        using (DataFrame more = DataFrame.From<Row>([new(4, "b")])) more.WriteIceberg(table);
        string[] after = Lineage(table);
        Assert.Equal("4:0:2", after[3]);
        Assert.Equal(["1", "2", "3"], after[..3].Select(static r => r.Split(':')[1]).Order());
        Assert.All(after[..3], static r => Assert.EndsWith(":1", r));
        // Upgrading again changes nothing; a version is never lowered.
        Iceberg.AlterTable(table, [IcebergChange.UpgradeFormatVersion(3)]);
        Assert.Equal(m.FormatVersion, Metadata(table).FormatVersion);
        Assert.Contains("never lowered", Assert.Throws<IcebergException>(() => Iceberg.AlterTable(table, [IcebergChange.UpgradeFormatVersion(2)])).Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergChange.UpgradeFormatVersion(4));
    }

    [Fact]
    public void Tables_are_made_in_version_2_or_3_only()
    {
        using var dir = new TempDirectory("iceberg-v3-");
        Assert.Equal(2, Metadata(Table(dir, "2")).FormatVersion);
        using DataFrame rows = DataFrame.From<Row>([new(1, "a")]);
        var error = Assert.Throws<IcebergException>(() => rows.WriteIceberg(Path.Combine(dir.Path, "u"), properties: new Dictionary<string, string> { ["format-version"] = "4" }));
        Assert.Contains("format version 2 or 3", error.Message);
        Assert.False(Directory.Exists(Path.Combine(dir.Path, "u", "metadata")));
    }

    [Fact]
    public void Merge_on_read_deletes_write_deletion_vectors_and_leave_the_other_rows_lineage()
    {
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Table(dir, "3", new(1, "a"), new(2, "a"), new(3, "a"), new(4, "b"));
        Iceberg.AlterTable(table, [IcebergChange.SetTableProperties(new Dictionary<string, string> { ["write.delete.mode"] = "merge-on-read" })]);
        string[] before = Lineage(table);
        Iceberg.Delete(table, Col("id") == 2);
        Iceberg.Delete(table, Col("id") == 1 | Col("id") == 4);
        Assert.Equal([before[2]], Lineage(table));
        // One Puffin file a commit, a vector per data file: the second commit's vector of a replaced the first (holding
        // rows 1 and 2), b got one of its own (a file of a commit that deletes by position, as Spark deletes it).
        string[] puffins = Directory.GetFiles(Path.Combine(table, "data"), "*.puffin", SearchOption.AllDirectories);
        Assert.Equal(2, puffins.Length);
        TableMetadata m = Metadata(table);
        Assert.Equal(("2", "1", "2", "3"), (m.CurrentSnapshot!.Summary["added-dvs"], m.CurrentSnapshot.Summary["removed-dvs"],
            m.CurrentSnapshot.Summary["total-delete-files"], m.CurrentSnapshot.Summary["total-position-deletes"]));
        Assert.DoesNotContain("added-position-delete-files", m.CurrentSnapshot.Summary.Keys);
    }

    /// <summary>A table of rows 1..4 in one file (partition a) and 5 in another (b), changes made as <paramref name="mode"/>.</summary>
    private static string Moving(TempDirectory dir, string mode)
    {
        string table = Table(dir, "3", new(1, "a"), new(2, "a"), new(3, "a"), new(4, "a"), new(5, "b"));
        Iceberg.AlterTable(table, [IcebergChange.SetTableProperties(new Dictionary<string, string>
        {
            ["write.delete.mode"] = mode, ["write.update.mode"] = mode, ["write.merge.mode"] = mode,
        })]);
        return table;
    }

    /// <summary>Each row's id and row id (as Lineage shows them, the sequence number left out).</summary>
    private static Dictionary<string, string> Ids(string[] rows) => rows.ToDictionary(static r => r.Split(':')[0], static r => r.Split(':')[1]);

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void Updated_rows_keep_their_ids_and_take_the_commits_sequence_number(string mode)
    {
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Moving(dir, mode);
        Dictionary<string, string> before = Ids(Lineage(table));
        Iceberg.Update(table, Col("id") == 2, new Dictionary<string, Expr> { ["part"] = Lit("z") });
        string[] after = Lineage(table);
        Assert.Equal(before, Ids(after));
        long sequence = Metadata(table).CurrentSnapshot!.SequenceNumber;
        // Spark's: the updated row's sequence number is the commit's; copy-on-write carries the file's other rows as they were.
        Assert.Equal($"2:{before["2"]}:{sequence}", after.Single(static r => r.StartsWith("2:", StringComparison.Ordinal)));
        Assert.All(after.Where(static r => !r.StartsWith("2:", StringComparison.Ordinal)), static r => Assert.EndsWith(":1", r));
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void A_merge_keeps_the_ids_of_rows_it_updates_and_gives_new_ones_to_rows_it_inserts(string mode)
    {
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Moving(dir, mode);
        Dictionary<string, string> before = Ids(Lineage(table));
        long next = Metadata(table).NextRowId!.Value;
        using DataFrame source = DataFrame.From<Row>([new(3, "m"), new(9, "a")]);
        source.MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        string[] after = Lineage(table);
        long sequence = Metadata(table).CurrentSnapshot!.SequenceNumber;
        Assert.Contains($"3:{before["3"]}:{sequence}", after);
        string inserted = after.Single(static r => r.StartsWith("9:", StringComparison.Ordinal));
        Assert.True(long.Parse(inserted.Split(':')[1], System.Globalization.CultureInfo.InvariantCulture) >= next, inserted);
        Assert.EndsWith($":{sequence}", inserted);
        Assert.Equal(before, Ids(after).Where(static p => p.Key != "9").ToDictionary());
        Assert.All(after.Where(static r => r[0] is '1' or '2' or '4' or '5'), static r => Assert.EndsWith(":1", r));
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void Deletes_leave_the_other_rows_lineage_as_it_was(string mode)
    {
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Moving(dir, mode);
        string[] before = Lineage(table);
        Iceberg.Delete(table, Col("id") == 2);
        Assert.Equal(before.Where(static r => !r.StartsWith("2:", StringComparison.Ordinal)), Lineage(table));
        // An overwrite by a predicate too: the rows it keeps of a file written again keep theirs; the rows written are new.
        using (DataFrame rows = DataFrame.From<Row>([new(7, "a")])) rows.WriteIceberg(table, IcebergSaveMode.Overwrite, overwriteWhere: Col("id") == 3 | Col("id") == 7);
        string[] after = Lineage(table);
        Assert.Equal(before.Where(static r => r[0] is '1' or '4' or '5'), after.Where(static r => r[0] is '1' or '4' or '5'));
        Assert.EndsWith($":{Metadata(table).CurrentSnapshot!.SequenceNumber}", after.Single(static r => r.StartsWith("7:", StringComparison.Ordinal)));
    }

    [Fact]
    public void Compaction_keeps_every_rows_lineage_and_writes_it_out()
    {
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Moving(dir, "merge-on-read");
        using (DataFrame more = DataFrame.From<Row>([new(6, "a")])) more.WriteIceberg(table);
        Iceberg.Update(table, Col("id") == 2, new Dictionary<string, Expr> { ["part"] = Lit("a") });
        Iceberg.Delete(table, Col("id") == 4);
        string[] before = Lineage(table);
        Iceberg.RewriteDataFiles(table);
        Assert.Equal(before, Lineage(table));
        // The files written hold the two columns (by their ids), as Spark's rewrite_data_files writes them; no delete file is left.
        TableMetadata m = Metadata(table);
        Assert.Equal("0", m.CurrentSnapshot!.Summary["total-delete-files"]);
        string file = Kaminari.Seseragi.Lakehouse.Iceberg.Scan.TableScan.Plan(new LocalFileSystem(table), m).Tasks
            .Select(static t => t.File.FilePath).First(static p => p.Contains("part=a", StringComparison.Ordinal));
        using DataFrame raw = DataFrame.ReadParquet(file);
        Assert.Equal(["id", "part", "_row_id", "_last_updated_sequence_number"], raw.Columns);
    }

    [Fact]
    public void Rows_without_a_column_that_has_a_write_default_are_refused()
    {
        // Format version 3's write-default (written by Iceberg's Java API; Spark 4.1 has no column defaults): not applied yet.
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Table(dir);
        string metadata = Path.Combine(table, "metadata", "v1.metadata.json");
        string json = File.ReadAllText(metadata);
        File.WriteAllText(metadata, json.Replace("\"name\":\"part\",\"required\":false,\"type\":\"string\"", "\"name\":\"part\",\"required\":false,\"type\":\"string\",\"write-default\":\"z\""));
        Assert.Contains("write-default", File.ReadAllText(metadata));
        using DataFrame rows = DataFrame.From<IdOnly>([new(7)]);
        var error = Assert.Throws<IcebergException>(() => rows.WriteIceberg(table));
        Assert.Contains("lack the column 'part', whose write default (\"z\")", error.Message);
        error = Assert.Throws<IcebergException>(() => rows.MergeIceberg(table, ["id"]).WhenNotMatchedInsert().Execute());
        Assert.Contains("without the column 'part', whose write default", error.Message);
        // Rows that give the column are written.
        using DataFrame full = DataFrame.From<Row>([new(8, "a")]);
        full.WriteIceberg(table);
    }

    private sealed record IdOnly(long id);

    [Theory]
    [InlineData("file", "1")]
    [InlineData("partition", null)]
    public void A_vector_holds_the_old_position_deletes_and_removes_those_of_its_file_alone(string granularity, string removed)
    {
        // Spark's "upgraded_posdel" probe: after an upgrade, the first vector of a file holds the rows the v2 position
        // delete files deleted in it; a delete file of that file alone goes, one of several files stays.
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Table(dir, "2", new(1, "a"), new(2, "a"), new(3, "a"), new(4, "a"));
        using (DataFrame more = DataFrame.From<Row>([new(5, "a"), new(6, "a")])) more.WriteIceberg(table);
        Iceberg.AlterTable(table, [IcebergChange.SetTableProperties(new Dictionary<string, string>
        {
            ["write.delete.mode"] = "merge-on-read", ["write.delete.granularity"] = granularity,
        })]);
        Iceberg.Delete(table, Col("id") == 2 | Col("id") == 5);
        Iceberg.AlterTable(table, [IcebergChange.UpgradeFormatVersion(3)]);
        Iceberg.Delete(table, Col("id") == 3);
        Assert.Equal(["1", "4", "6"], Lineage(table).Select(static r => r.Split(':')[0]));
        Dictionary<string, string> summary = new(Metadata(table).CurrentSnapshot!.Summary);
        Assert.Equal(removed, summary.GetValueOrDefault("removed-delete-files"));
        Assert.Equal("1", summary["added-dvs"]);
        Assert.Equal("2", summary["added-position-deletes"]); // rows 2 and 3 of the first file
    }

    [Fact]
    public void Compacting_one_partition_keeps_the_other_vectors_of_a_shared_Puffin_file()
    {
        // One merge-on-read delete over two partitions: one Puffin file, a vector per data file. Compacting partition a
        // drops a's vector alone; b's row stays deleted.
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Table(dir, "3", new(1, "a"), new(2, "a"), new(3, "b"), new(4, "b"));
        Iceberg.AlterTable(table, [IcebergChange.SetTableProperties(new Dictionary<string, string> { ["write.delete.mode"] = "merge-on-read" })]);
        Iceberg.Delete(table, Col("id") == 1 | Col("id") == 3);
        string[] before = Lineage(table);
        Assert.Single(Directory.GetFiles(table, "*.puffin", SearchOption.AllDirectories));
        Iceberg.RewriteDataFiles(table, Col("part") == "a");
        Assert.Equal(before, Lineage(table));
        TableMetadata m = Metadata(table);
        var tasks = Kaminari.Seseragi.Lakehouse.Iceberg.Scan.TableScan.Plan(new LocalFileSystem(table), m).Tasks;
        Assert.Equal([null, "b"], tasks.OrderBy(static t => t.File.Partition[0] as string).Select(static t => t.DeletionVector is null ? null : t.File.Partition[0] as string));
        Assert.Equal(("1", "1"), (m.CurrentSnapshot!.Summary["removed-dvs"], m.CurrentSnapshot.Summary["total-delete-files"]));
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void Avro_data_files_keep_the_rows_lineage_too(string mode)
    {
        // write.format.default avro: the lineage read from Avro files, and written into them by rows moved.
        using var dir = new TempDirectory("iceberg-v3-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "a"), new(3, "a"), new(4, "a")]))
            rows.WriteIceberg(table, properties: new Dictionary<string, string>
            {
                ["format-version"] = "3", ["write.format.default"] = "avro",
                ["write.delete.mode"] = mode, ["write.update.mode"] = mode, ["write.merge.mode"] = mode,
            });
        using (DataFrame more = DataFrame.From<Row>([new(5, "a")])) more.WriteIceberg(table);
        Dictionary<string, string> before = Ids(Lineage(table));
        Assert.Equal(5, before.Values.Distinct().Count());
        Iceberg.Update(table, Col("id") == 2, new Dictionary<string, Expr> { ["part"] = Lit("a") });
        Iceberg.Delete(table, Col("id") == 3);
        long sequence = Metadata(table).Snapshots.Max(static s => s.SequenceNumber);
        string[] after = Lineage(table);
        Assert.Equal(before.Where(static p => p.Key != "3").ToDictionary(), Ids(after));
        Assert.Contains($"2:{before["2"]}:{sequence - 1}", after);
        Iceberg.RewriteDataFiles(table);
        Assert.Equal(after, Lineage(table));
        Assert.All(Directory.GetFiles(Path.Combine(table, "data"), "*", SearchOption.AllDirectories).Where(static f => !f.EndsWith(".puffin", StringComparison.Ordinal)),
            static f => Assert.EndsWith(".avro", f));
    }
}
