using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Row lineage on commits (format version 3) as Spark 4.1 + Iceberg 1.12 makes it (the 2026-12-02 probes): a snapshot's
/// <c>first-row-id</c> the table's <c>next-row-id</c>; each data manifest of its list without a first row id (new,
/// rewritten, or of a snapshot made before an upgrade) given the next ones in list order, as many as its added and existing
/// rows; <c>added-rows</c> their sum, added to <c>next-row-id</c>; entries carried on write the ids they inherited; added
/// ones inherit. Manifests, lists and metadata of version 3; upgrades from 2; version 2 tables written as before.
/// </summary>
public sealed class IcebergRowLineageWriteTests
{
    private static readonly IcebergSchema Schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);

    private static ContentFile File(string location, string name, long rows) => new()
    {
        Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.Data, FilePath = $"{location}/data/{name}",
        FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = rows, FileSizeInBytes = 100 * rows,
    };

    private static LocalFileSystem Table(string dir, int formatVersion)
    {
        var fs = new LocalFileSystem(dir);
        PathTables.Create(fs, new NewTableMetadata("u", dir, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []), new Dictionary<string, string>(), 1,
            formatVersion), dir);
        return fs;
    }

    private static Snapshot Append(LocalFileSystem fs, string dir, params ContentFile[] files)
    {
        using PathTable t = PathTables.Load(fs, dir)!;
        return SnapshotProducer.Append(fs, t, dir, files)!;
    }

    private static Snapshot Commit(LocalFileSystem fs, string dir, SnapshotChange change)
    {
        using PathTable t = PathTables.Load(fs, dir)!;
        return SnapshotProducer.Commit(fs, t, dir, change);
    }

    private static TableMetadata Metadata(LocalFileSystem fs) => MetadataFiles.Load(fs).Metadata;

    private static string Relative(string dir, string path) => path[(dir.Length + 1)..];

    /// <summary>The current snapshot's manifests, and each one's entries (ids inherited as a reader reads them).</summary>
    private static List<(ManifestFile Manifest, IReadOnlyList<ContentFile> Entries)> Manifests(LocalFileSystem fs, string dir)
    {
        TableMetadata m = Metadata(fs);
        return [.. ManifestReader.ReadList(fs, Relative(dir, m.CurrentSnapshot!.ManifestList!))
            .Select(f => (f, ManifestReader.ReadEntries(fs, f with { Path = Relative(dir, f.Path) })))];
    }

    /// <summary>Each data file's name and first row id as a reader reads them (live entries), in list order.</summary>
    private static string Ids(LocalFileSystem fs, string dir) =>
        string.Join(" ", Manifests(fs, dir).Where(static m => m.Manifest.Content == ManifestContent.Data)
            .SelectMany(static m => m.Entries.Where(static e => e.Status != EntryStatus.Deleted)).Select(static e => $"{Path.GetFileName(e.FilePath)}={e.FirstRowId}"));

    private static Dictionary<string, string> Header(LocalFileSystem fs, string relative)
    {
        using FileBytes bytes = fs.ReadFile(relative)!;
        using var reader = AvroReader.Open(bytes.Memory);
        return reader.Metadata.ToDictionary(static p => p.Key, static p => Encoding.UTF8.GetString(p.Value));
    }

    /// <summary>The ids of the fields of the Avro schema of a manifest (<c>data_file</c>'s) or manifest list.</summary>
    private static int[] FieldIds(Dictionary<string, string> header, bool manifest)
    {
        using JsonDocument schema = JsonDocument.Parse(header["avro.schema"]);
        JsonElement fields = schema.RootElement.GetProperty("fields");
        if (manifest) fields = fields.EnumerateArray().Single(static f => f.GetProperty("name").GetString() == "data_file").GetProperty("type").GetProperty("fields");
        return [.. fields.EnumerateArray().Select(static f => f.GetProperty("field-id").GetInt32())];
    }

    [Fact]
    public void Appends_take_the_next_row_ids_and_their_files_inherit_them()
    {
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 3);
        Assert.Equal(0, Metadata(fs).NextRowId);
        Snapshot first = Append(fs, dir.Path, File(dir.Path, "a", 1), File(dir.Path, "b", 2));
        Snapshot second = Append(fs, dir.Path, File(dir.Path, "c", 2));
        Assert.Equal((0L, 3L), (first.FirstRowId, first.AddedRows));
        Assert.Equal((3L, 2L), (second.FirstRowId, second.AddedRows));
        TableMetadata m = Metadata(fs);
        Assert.Equal(5, m.NextRowId);
        Assert.Equal((3L, 2L), (m.CurrentSnapshot!.FirstRowId, m.CurrentSnapshot.AddedRows)); // read back from the metadata file
        // The new manifest first (3), the carried one keeps its own (0); within one, the files in order.
        Assert.Equal([3L, 0L], Manifests(fs, dir.Path).Select(static x => x.Manifest.FirstRowId!.Value));
        Assert.Equal("c=3 a=0 b=1", Ids(fs, dir.Path));
        // Version 3 files: the list's header names the snapshot's first row id; the schemas have the v3 fields (as Java's).
        Dictionary<string, string> list = Header(fs, Relative(dir.Path, m.CurrentSnapshot.ManifestList!));
        Assert.Equal(("3", "3"), (list["format-version"], list["first-row-id"]));
        Assert.Equal([500, 501, 502, 517, 515, 516, 503, 504, 505, 506, 512, 513, 514, 507, 519, 520], FieldIds(list, manifest: false));
        Dictionary<string, string> manifest = Header(fs, Relative(dir.Path, Manifests(fs, dir.Path)[0].Manifest.Path));
        Assert.Equal("3", manifest["format-version"]);
        Assert.Equal([134, 100, 101, 102, 103, 104, 108, 109, 110, 137, 125, 128, 131, 132, 135, 140, 142, 143, 144, 145], FieldIds(manifest, manifest: true));
    }

    [Fact]
    public void A_rewritten_manifest_writes_its_entries_ids_and_takes_new_ones()
    {
        // Spark's "c" probe: a metadata delete rewrites the manifest; its DELETED and EXISTING entries write the ids they had,
        // and the manifest (a new one, without a first row id) is given the next ids for its existing rows.
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 3);
        Append(fs, dir.Path, File(dir.Path, "a", 2), File(dir.Path, "b", 3));
        HashSet<string> gone = [$"{dir.Path}/data/a"];
        Snapshot s = Commit(fs, dir.Path, new SnapshotChange { Removes = f => gone.Contains(f.FilePath), Required = gone, BaseSnapshotId = Metadata(fs).CurrentSnapshotId });
        Assert.Equal((5L, 3L), (s.FirstRowId, s.AddedRows));
        Assert.Equal(8, Metadata(fs).NextRowId);
        var (manifest, entries) = Manifests(fs, dir.Path).Single();
        Assert.Equal(5, manifest.FirstRowId);
        // As written: the deleted entry and the existing one both carry their ids (a reader does not inherit them anew).
        Assert.Equal(["Deleted a=0", "Existing b=2"], entries.Select(static e => $"{e.Status} {Path.GetFileName(e.FilePath)}={e.FirstRowId}"));
    }

    [Fact]
    public async Task An_upgraded_table_starts_row_lineage_and_gives_the_old_manifests_ids_on_its_next_commit()
    {
        // Spark's "e" probe: next-row-id 0 on the upgrade, the old snapshots keep none; the next append's list gives the new
        // manifest the first ids, then the old manifests theirs (their rows counted, a deleted entry's not).
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 2);
        Append(fs, dir.Path, File(dir.Path, "a", 1), File(dir.Path, "b", 2));
        Append(fs, dir.Path, File(dir.Path, "c", 2));
        HashSet<string> gone = [$"{dir.Path}/data/a"];
        Commit(fs, dir.Path, new SnapshotChange { Removes = f => gone.Contains(f.FilePath), Required = gone, BaseSnapshotId = Metadata(fs).CurrentSnapshotId });
        Assert.Null(Metadata(fs).NextRowId);
        Assert.Null(Metadata(fs).CurrentSnapshot!.FirstRowId);

        TableChange? upgrade;
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
            upgrade = await AlterTable.RunAsync(target, [new TableEdit.UpgradeFormatVersion(3)], null, async: false, default);
        Assert.Equal([new TableUpdate.UpgradeFormatVersion(3)], upgrade!.Updates);
        TableMetadata m = Metadata(fs);
        Assert.Equal((3, 0L), (m.FormatVersion, m.NextRowId));
        Assert.All(m.Snapshots, static s => Assert.Null(s.FirstRowId));

        Snapshot s = Append(fs, dir.Path, File(dir.Path, "d", 4));
        // d 0..3; then c (2 rows) 4..5; then the manifest of a (deleted) and b (existing, 2 rows) 6..7.
        Assert.Equal((0L, 8L), (s.FirstRowId, s.AddedRows));
        Assert.Equal(8, Metadata(fs).NextRowId);
        Assert.Equal([0L, 4L, 6L], Manifests(fs, dir.Path).Select(static x => x.Manifest.FirstRowId!.Value));
        Assert.Equal("d=0 c=4 b=6", Ids(fs, dir.Path));
    }

    [Fact]
    public void A_version_2_table_is_written_as_before()
    {
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 2);
        Snapshot s = Append(fs, dir.Path, File(dir.Path, "a", 1));
        Assert.Equal((null, null), (s.FirstRowId, s.AddedRows));
        TableMetadata m = Metadata(fs);
        Assert.Null(m.NextRowId);
        Dictionary<string, string> list = Header(fs, Relative(dir.Path, m.CurrentSnapshot!.ManifestList!));
        Assert.Equal("2", list["format-version"]);
        Assert.False(list.ContainsKey("first-row-id"));
        Assert.DoesNotContain(520, FieldIds(list, manifest: false));
        Assert.Null(Manifests(fs, dir.Path)[0].Manifest.FirstRowId);
        Dictionary<string, string> manifest = Header(fs, Relative(dir.Path, Manifests(fs, dir.Path)[0].Manifest.Path));
        Assert.Equal("2", manifest["format-version"]);
        Assert.Equal([134, 100, 101, 102, 103, 104, 108, 109, 110, 137, 125, 128, 131, 132, 135, 140, 143], FieldIds(manifest, manifest: true));
        string json = System.IO.File.ReadAllText(Path.Combine(dir.Path, "metadata", "v2.metadata.json"));
        Assert.DoesNotContain("next-row-id", json);
        Assert.DoesNotContain("first-row-id", json);
    }

    [Fact]
    public void A_new_table_of_version_3_is_written_as_Java_writes_one()
    {
        using var dir = new TempDirectory("iceberg-lineage-");
        Table(dir.Path, 3);
        string json = System.IO.File.ReadAllText(Path.Combine(dir.Path, "metadata", "v1.metadata.json"));
        Assert.StartsWith("{\"format-version\":3,", json);
        Assert.Contains("\"current-snapshot-id\":null,\"next-row-id\":0,\"refs\":{}", json);
        Assert.Throws<ArgumentException>(() => MetadataJson.Create(new NewTableMetadata("u", dir.Path, Schema, 1, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string>(), 1, 4)).Dispose());
    }

    [Fact]
    public void A_format_version_is_never_lowered_and_its_own_changes_nothing()
    {
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 3);
        TableMetadata m = Metadata(fs);
        Assert.Null(TableEditor.Apply(m, [new TableEdit.UpgradeFormatVersion(3)], "at /t"));
        var error = Assert.Throws<IcebergException>(() => TableEditor.Apply(m, [new TableEdit.UpgradeFormatVersion(2)], "at /t"));
        Assert.Equal("The table at /t was not changed: The table is of format version 3: a format version is never lowered (to 2).", error.Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => TableEditor.Apply(m, [new TableEdit.UpgradeFormatVersion(4)], "at /t"));
        Assert.Contains("IcebergChange.UpgradeFormatVersion",
            Assert.Throws<IcebergException>(() => TableEditor.Apply(m, [new TableEdit.SetProperties(new Dictionary<string, string> { ["format-version"] = "3" })], "at /t")).Message);
    }

    [Fact]
    public async Task A_branch_of_an_empty_table_gets_an_empty_snapshot_of_no_rows()
    {
        // Spark's "be" probe: CREATE BRANCH on an empty v3 table makes a snapshot with first-row-id 0 and added-rows 0.
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 3);
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
            await AlterTable.RunAsync(target, [new TableEdit.CreateBranch("b1", null, new RefRetention())], (_, _, _) => ValueTask.FromResult<IWritableFileSystem>(fs), async: true, default);
        TableMetadata m = Metadata(fs);
        Snapshot empty = m.Snapshots.Single();
        Assert.Equal((0L, 0L, 0L), (empty.FirstRowId!.Value, empty.AddedRows!.Value, m.NextRowId!.Value));
        Assert.Equal("0", Header(fs, Relative(dir.Path, empty.ManifestList!))["first-row-id"]);
    }

    [Fact]
    public async Task Rewritten_manifests_keep_their_entries_ids_and_take_new_ones()
    {
        // Spark's rewrite_manifests: the entries keep their (written out) ids; the new manifest takes ids for its rows.
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 3);
        Append(fs, dir.Path, File(dir.Path, "a", 2));
        Append(fs, dir.Path, File(dir.Path, "b", 3));
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
        {
            Snapshot s = (await RewriteManifests.RunAsync(target, fs, async: false, default))!;
            Assert.Equal((5L, 5L), (s.FirstRowId, s.AddedRows));
        }
        Assert.Equal(10, Metadata(fs).NextRowId);
        var (manifest, entries) = Manifests(fs, dir.Path).Single();
        Assert.Equal(5, manifest.FirstRowId);
        Assert.Equal(["a=0", "b=2"], entries.Select(static e => $"{Path.GetFileName(e.FilePath)}={e.FirstRowId}").Order(StringComparer.Ordinal));
    }

    [Fact]
    public void Row_ids_go_to_data_manifests_without_them_in_list_order()
    {
        ManifestFile Data(long? first, long added, long existing, long deleted) =>
            new("m", 1, 0, ManifestContent.Data, 1, 1, 1, 0, 0, 0, added, existing, deleted, null, first);
        List<ManifestFile> list =
        [
            Data(null, 3, 0, 0), Data(0, 9, 9, 9), new("d", 1, 0, ManifestContent.Deletes, 1, 1, 1, 1, 0, 0, 7, 0, 0, null, null), Data(null, 0, 2, 1),
        ];
        Assert.Equal(5, RowIds.Assign(list, 5));
        Assert.Equal([5L, 0L, null, 8L], list.Select(static m => m.FirstRowId));
        List<ManifestFile> v2 = [Data(null, 3, 0, 0)];
        Assert.Null(RowIds.Assign(v2, null));
        Assert.Null(v2[0].FirstRowId);
    }

    [Fact]
    public void Metadata_commits_add_the_snapshots_rows_to_the_next_row_id_and_upgrades_start_it()
    {
        byte[] v2 = Encoding.UTF8.GetBytes("""
            {"format-version":2,"table-uuid":"u","location":"/t","last-sequence-number":1,"last-updated-ms":1,"last-column-id":1,"current-schema-id":0,
             "schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],"default-spec-id":0,
             "partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,"properties":{},"current-snapshot-id":-1,"refs":{},
             "snapshots":[],"snapshot-log":[],"metadata-log":[]}
            """);
        using NativeBufferWriter upgraded = MetadataJson.Commit(v2, new MetadataCommit(new TableChange([new TableUpdate.UpgradeFormatVersion(3)], []), "/t/metadata/v1.metadata.json", 1, 2), 100);
        string json = Encoding.UTF8.GetString(upgraded.WrittenSpan);
        Assert.StartsWith("{\"format-version\":3,", json);
        Assert.EndsWith(",\"next-row-id\":0}", json);
        Assert.Equal((3, 0L), (MetadataParser.Parse(upgraded.WrittenSpan).FormatVersion, MetadataParser.Parse(upgraded.WrittenSpan).NextRowId));

        var snapshot = new Snapshot(7, null, 2, 3, "/t/metadata/snap-7.avro", null, new Dictionary<string, string> { ["operation"] = "append" }, 0, 0, 4);
        using NativeBufferWriter added = MetadataJson.Commit(upgraded.WrittenSpan, MetadataCommit.Of(snapshot, MetadataParser.Parse(upgraded.WrittenSpan), "/t/metadata/v2.metadata.json", 2), 100);
        TableMetadata m = MetadataParser.Parse(added.WrittenSpan);
        Assert.Equal(4, m.NextRowId);
        Assert.Equal((0L, 4L), (m.CurrentSnapshot!.FirstRowId, m.CurrentSnapshot.AddedRows));
        Assert.Contains("\"schema-id\":0,\"first-row-id\":0,\"added-rows\":4}", Encoding.UTF8.GetString(added.WrittenSpan));
        // Never lowered.
        Assert.Throws<ArgumentException>(() => MetadataJson.Commit(added.WrittenSpan, new MetadataCommit(new TableChange([new TableUpdate.UpgradeFormatVersion(2)], []), "/t/metadata/v3.metadata.json", 3, 4), 100).Dispose());
    }

    [Fact]
    public void A_REST_commit_sends_the_upgrade_and_the_snapshots_row_ids_as_Java_does()
    {
        var snapshot = new Snapshot(7, null, 1, 3, "/t/metadata/snap-7.avro", null, new Dictionary<string, string> { ["operation"] = "append" }, 0, 3, 2);
        using var buffer = new NativeBufferWriter(1024);
        using (var w = new Utf8JsonWriter(buffer))
        {
            w.WriteStartArray();
            RestUpdates.Write(w, new TableChange([new TableUpdate.UpgradeFormatVersion(3), new TableUpdate.AddSnapshot(snapshot)], []),
                MetadataParser.Parse("""{"format-version":2,"location":"/t","last-updated-ms":1,"last-column-id":0,"schemas":[],"current-schema-id":0,"partition-specs":[],"default-spec-id":0}"""u8));
            w.WriteEndArray();
        }
        string json = Encoding.UTF8.GetString(buffer.WrittenSpan);
        Assert.StartsWith("[{\"action\":\"upgrade-format-version\",\"format-version\":3},{\"action\":\"add-snapshot\",", json);
        Assert.Contains("\"manifest-list\":\"/t/metadata/snap-7.avro\",\"schema-id\":0,\"first-row-id\":3,\"added-rows\":2}", json);
    }

    [Fact]
    public void An_added_file_inherits_its_ids_whatever_it_carries()
    {
        // The spec: new data files are written with a null first_row_id (inherited from the manifest).
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 3);
        Append(fs, dir.Path, File(dir.Path, "a", 2));
        Append(fs, dir.Path, File(dir.Path, "b", 3) with { FirstRowId = 99 });
        Assert.Equal("b=2 a=0", Ids(fs, dir.Path));
    }

    [Fact]
    public async Task An_upgrade_and_a_branch_of_an_empty_table_in_one_change_give_the_branch_a_snapshot_of_the_new_version()
    {
        using var dir = new TempDirectory("iceberg-lineage-");
        LocalFileSystem fs = Table(dir.Path, 2);
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
        using (var target = new PathTarget(fs, t, dir.Path))
            await AlterTable.RunAsync(target, [new TableEdit.UpgradeFormatVersion(3), new TableEdit.CreateBranch("b1", null, new RefRetention())], (_, _, _) => ValueTask.FromResult<IWritableFileSystem>(fs),
                async: false, default);
        TableMetadata m = Metadata(fs);
        Snapshot empty = m.Snapshots.Single();
        Assert.Equal((3, 0L, 0L, 0L), (m.FormatVersion, m.NextRowId!.Value, empty.FirstRowId!.Value, empty.AddedRows!.Value));
        Assert.Equal(("3", "0"), (Header(fs, Relative(dir.Path, empty.ManifestList!))["format-version"], Header(fs, Relative(dir.Path, empty.ManifestList!))["first-row-id"]));
    }
}
