using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Deletion vectors as Iceberg's Java library (1.12) writes them (the 2026-12-02 probes of Spark 4.1): the Puffin file's
/// layout and footer, each blob byte for byte as Spark's for the same rows, the delete files the manifests list, their
/// identity (a Puffin file and an offset), and the conflict of two writers adding a vector for one data file.
/// </summary>
public sealed class IcebergDeletionVectorWriteTests
{
    private static ContentFile Data(string path, long rows = 10) => new()
    {
        Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.Data, FilePath = path,
        FileFormat = "PARQUET", SpecId = 0, Partition = [], RecordCount = rows, FileSizeInBytes = 100,
    };

    private static List<ContentFile> Write(LocalFileSystem fs, string dir, string name, params (string DataFile, long[] Rows)[] vectors)
    {
        List<DeletionVectorFiles.Vector> made = [.. vectors.Select(v => new DeletionVectorFiles.Vector(Data(v.DataFile), RoaringBitmap64.FromRows(v.Rows)))];
        try
        {
            return DeletionVectorFiles.WriteAsync(fs, $"data/{name}", $"{dir}/data/{name}", made, async: false, default).AsTask().GetAwaiter().GetResult();
        }
        finally
        {
            foreach (DeletionVectorFiles.Vector v in made) v.Rows.Dispose();
        }
    }

    [Fact]
    public void Each_blob_is_Sparks_byte_for_byte_and_the_Puffin_file_is_laid_out_as_Javas()
    {
        using var dir = new TempDirectory("iceberg-dv-");
        var fs = new LocalFileSystem(dir.Path);
        List<ContentFile> files = Write(fs, dir.Path, "v.puffin", ("/t/data/a.parquet", [0]), ("/t/data/b.parquet", [0, 1]));
        byte[] puffin = File.ReadAllBytes(Path.Combine(dir.Path, "data", "v.puffin"));
        // The blobs Spark wrote for rows {0} and {0, 1} (probe1.log): length, magic, portable Roaring bitmap, CRC-32.
        Assert.Equal("00000022d1d339640100000000000000000000003a3000000100000000000000100000000000f7a6b4b5",
            Convert.ToHexStringLower(puffin.AsSpan(4, 42)));
        Assert.Equal("00000024d1d339640100000000000000000000003a30000001000000000001001000000000000100e2be924e",
            Convert.ToHexStringLower(puffin.AsSpan(46, 44)));
        Assert.Equal([(4L, 42L), (46L, 44L)], files.Select(static f => (f.ContentOffset!.Value, f.ContentSizeInBytes!.Value)));
        // PFA1, the blobs, then the footer: PFA1, its JSON, its length (LE), flags 0, PFA1.
        Assert.Equal("PFA1"u8.ToArray(), puffin[..4]);
        Assert.Equal("PFA1"u8.ToArray(), puffin[90..94]);
        Assert.Equal("PFA1"u8.ToArray(), puffin[^4..]);
        Assert.Equal(0, BinaryPrimitives.ReadInt32LittleEndian(puffin.AsSpan(puffin.Length - 8)));
        int payload = BinaryPrimitives.ReadInt32LittleEndian(puffin.AsSpan(puffin.Length - 12));
        Assert.Equal(puffin.Length - 12 - 94, payload);
        using JsonDocument footer = JsonDocument.Parse(puffin.AsMemory(94, payload));
        JsonElement blob = footer.RootElement.GetProperty("blobs")[1];
        Assert.Equal("""{"type":"deletion-vector-v1","fields":[2147483645],"snapshot-id":-1,"sequence-number":-1,"offset":46,"length":44,"properties":{"referenced-data-file":"/t/data/b.parquet","cardinality":"2"}}""",
            blob.GetRawText());
        Assert.StartsWith("Polars.NET Seseragi ", footer.RootElement.GetProperty("properties").GetProperty("created-by").GetString());
        // The delete files: one per vector, the Puffin file's path and size, the rows deleted, no metrics.
        Assert.All(files, f =>
        {
            Assert.Equal((FileContent.PositionDeletes, "PUFFIN", $"{dir.Path}/data/v.puffin", (long)puffin.Length), (f.Content, f.FileFormat, f.FilePath, f.FileSizeInBytes));
            Assert.Empty(f.ValueCounts);
            Assert.Empty(f.LowerBounds);
        });
        Assert.Equal([("/t/data/a.parquet", 1L), ("/t/data/b.parquet", 2L)], files.Select(static f => (f.ReferencedDataFile!, f.RecordCount)));
        // Read back as the scan reads them.
        using RoaringBitmap64 b = PositionDeletes.ReadVector(new FileSystemRandomAccess(fs, "data/v.puffin", puffin.Length), files[1]);
        Assert.Equal(2, b.Cardinality);
        Assert.True(b.Contains(0) && b.Contains(1));
    }

    [Fact]
    public void A_vector_is_named_by_its_file_and_offset_a_position_delete_file_by_its_path()
    {
        using var dir = new TempDirectory("iceberg-dv-");
        var fs = new LocalFileSystem(dir.Path);
        List<ContentFile> files = Write(fs, dir.Path, "v.puffin", ("/t/data/a.parquet", [3]), ("/t/data/b.parquet", [4]));
        Assert.Equal([$"{dir.Path}/data/v.puffin#4", $"{dir.Path}/data/v.puffin#46"], files.Select(DeletionVectorFiles.Key));
        Assert.Equal("/t/data/p-deletes.parquet", DeletionVectorFiles.Key(Data("/t/data/p-deletes.parquet") with { Content = FileContent.PositionDeletes, ContentOffset = 4 }));
        Assert.Throws<IcebergException>(() => Write(fs, dir.Path, "v.puffin", ("/t/data/c.parquet", [1])));
        Assert.Throws<IcebergException>(() => Write(fs, dir.Path, "w.puffin", ("/t/data/c.parquet", [])));
    }

    [Fact]
    public void A_vector_another_writer_added_for_the_same_data_file_conflicts_even_with_a_delete()
    {
        using var dir = new TempDirectory("iceberg-dv-");
        var fs = new LocalFileSystem(dir.Path);
        IcebergSchema schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);
        PathTables.Create(fs, new NewTableMetadata("u", dir.Path, schema, 1, new PartitionSpec(0, []), new SortOrder(0, []),
            new Dictionary<string, string> { ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2" }, 1, 3), dir.Path);
        string a = $"{dir.Path}/data/a", b = $"{dir.Path}/data/b";
        using (PathTable t = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Append(fs, t, dir.Path, [Data(a), Data(b)]);
        using PathTable stale = PathTables.Load(fs, dir.Path)!;
        // Another writer deletes a row of a (a vector); ours deletes rows of b, then of a.
        using (PathTable other = PathTables.Load(fs, dir.Path)!)
            new RowDelta { AddedDeletes = Write(fs, dir.Path, "other.puffin", (a, [1])), ReferencedDataFiles = new HashSet<string> { a }, BaseSnapshotId = other.Metadata.CurrentSnapshotId }
                .Commit(new PathTarget(fs, other, dir.Path), fs, TableLocations.Of(other.Metadata));
        RowDelta Ours(string file, string name) => new()
        {
            AddedDeletes = Write(fs, dir.Path, name, (file, [2])), ReferencedDataFiles = new HashSet<string> { file }, Command = RowLevelCommand.Delete,
            BaseSnapshotId = stale.Metadata.CurrentSnapshotId,
        };
        using (var target = new PathTarget(fs, stale, dir.Path)) Ours(b, "b.puffin").Commit(target, fs, TableLocations.Of(stale.Metadata));
        using var again = new PathTarget(fs, stale, dir.Path);
        var error = Assert.Throws<IcebergCommitConflictException>(() => Ours(a, "a.puffin").Commit(again, fs, TableLocations.Of(stale.Metadata)));
        Assert.Contains($"deletion vector for the data file {a}", error.Message);
    }

    [Fact]
    public void Replacing_one_vector_of_a_Puffin_file_keeps_the_others()
    {
        // Spark's "partitioned" probe: one Puffin of two vectors; a later delete replaces the vector of one data file alone.
        using var dir = new TempDirectory("iceberg-dv-");
        var fs = new LocalFileSystem(dir.Path);
        IcebergSchema schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);
        PathTables.Create(fs, new NewTableMetadata("u", dir.Path, schema, 1, new PartitionSpec(0, []), new SortOrder(0, []), new Dictionary<string, string>(), 1, 3), dir.Path);
        string a = $"{dir.Path}/data/a", b = $"{dir.Path}/data/b";
        using (PathTable t = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Append(fs, t, dir.Path, [Data(a), Data(b)]);
        List<ContentFile> both = Write(fs, dir.Path, "both.puffin", (a, [1]), (b, [1]));
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
            new RowDelta { AddedDeletes = both, ReferencedDataFiles = new HashSet<string> { a, b }, BaseSnapshotId = t.Metadata.CurrentSnapshotId }
                .Commit(new PathTarget(fs, t, dir.Path), fs, TableLocations.Of(t.Metadata));
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
            new RowDelta
            {
                AddedDeletes = Write(fs, dir.Path, "a2.puffin", (a, [1, 2])), RemovedDeletes = new HashSet<string> { DeletionVectorFiles.Key(both[0]) },
                ReferencedDataFiles = new HashSet<string> { a }, BaseSnapshotId = t.Metadata.CurrentSnapshotId,
            }.Commit(new PathTarget(fs, t, dir.Path), fs, TableLocations.Of(t.Metadata));
        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        List<ScanTask> tasks = [.. TableScan.Plan(fs, m).Tasks.OrderBy(static t => t.File.FilePath, StringComparer.Ordinal)];
        Assert.Equal([("a2.puffin", 4L, 2L), ("both.puffin", 46L, 1L)],
            tasks.Select(static t => (Path.GetFileName(t.DeletionVector!.FilePath), t.DeletionVector.ContentOffset!.Value, t.DeletionVector.RecordCount)));
        Assert.Equal(("1", "1", "3"), (m.CurrentSnapshot!.Summary["added-delete-files"], m.CurrentSnapshot.Summary["removed-delete-files"], m.CurrentSnapshot.Summary["total-position-deletes"]));
        // A vector's size is its blob's (Spark's added-files-size 42 for a 468-byte Puffin file), not its file's.
        Assert.Equal(("44", "42"), (m.CurrentSnapshot.Summary["added-files-size"], m.CurrentSnapshot.Summary["removed-files-size"]));
    }

    [Fact]
    public void Removing_a_data_file_removes_its_vector_but_not_position_delete_files()
    {
        // Java's dangling deletion vectors (ManifestFilterManager.isDanglingDV): a commit that removes a data file drops the
        // vector of that file in the same snapshot; a position delete file of it stays (Spark's twins, v3 runs).
        using var dir = new TempDirectory("iceberg-dv-");
        var fs = new LocalFileSystem(dir.Path);
        IcebergSchema schema = new(0, new IcebergStruct([new(1, "id", false, IcebergPrimitive.Long)]), []);
        PathTables.Create(fs, new NewTableMetadata("u", dir.Path, schema, 1, new PartitionSpec(0, []), new SortOrder(0, []), new Dictionary<string, string>(), 1, 3), dir.Path);
        string a = $"{dir.Path}/data/a", b = $"{dir.Path}/data/b";
        using (PathTable t = PathTables.Load(fs, dir.Path)!) SnapshotProducer.Append(fs, t, dir.Path, [Data(a), Data(b)]);
        ContentFile positional = Data($"{dir.Path}/data/b-deletes.parquet", 1) with { Content = FileContent.PositionDeletes, ReferencedDataFile = b };
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
            new RowDelta { AddedDeletes = [.. Write(fs, dir.Path, "v.puffin", (a, [1])), positional], ReferencedDataFiles = new HashSet<string> { a, b }, BaseSnapshotId = t.Metadata.CurrentSnapshotId }
                .Commit(new PathTarget(fs, t, dir.Path), fs, TableLocations.Of(t.Metadata));
        HashSet<string> gone = [a, b];
        using (PathTable t = PathTables.Load(fs, dir.Path)!)
            SnapshotProducer.Commit(fs, t, dir.Path, new SnapshotChange { Removes = f => gone.Contains(f.FilePath), Required = gone, BaseSnapshotId = t.Metadata.CurrentSnapshotId });
        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        Assert.Equal(("1", "1", "1"), (m.CurrentSnapshot!.Summary["removed-delete-files"], m.CurrentSnapshot.Summary["removed-dvs"], m.CurrentSnapshot.Summary["total-delete-files"]));
    }
}
