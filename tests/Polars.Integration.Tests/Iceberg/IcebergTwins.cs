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
/// What the Iceberg row-level tests compare twin tables by (Spark's and ours, of one warehouse, a Hadoop catalog of
/// Spark 4.1 + Iceberg 1.12): the current snapshot's summary counts, its manifests (entries, delete files' bounds and
/// positions), and the rows every reader (Spark, pyiceberg, ours) reads.
/// </summary>
internal static class IcebergTwins
{
    public sealed record Row(long id, string s, string part);

    public sealed class Warehouse : IDisposable
    {
        public string Root { get; } = Directory.CreateTempSubdirectory("iceberg-mor-").FullName;

        public string Table(string name) => Path.Combine(Root, "db", name);

        public List<string[]> Spark(params string[] statements) => IcebergOracles.Spark("iceberg_path.py", Root, statements);

        public void Dispose() => Directory.Delete(Root, recursive: true);
    }

    public const string MergeOnRead = "'format-version'='2', 'write.delete.mode'='merge-on-read'";

    public static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    public static IReadOnlyDictionary<string, string> Snapshot(string table) => Metadata(table).CurrentSnapshot!.Summary;

    /// <summary>The current snapshot's operation and summary counts (sizes and the engines' own keys left out).</summary>
    public static string Summary(string table)
    {
        Snapshot s = Metadata(table).CurrentSnapshot!;
        string[] keys = ["operation", "added-data-files", "deleted-data-files", "added-records", "deleted-records",
            "added-position-delete-files", "removed-position-delete-files", "added-delete-files", "removed-delete-files", "added-dvs", "removed-dvs",
            "added-position-deletes", "removed-position-deletes", "changed-partition-count", "manifests-created", "manifests-kept",
            "manifests-replaced", "total-records", "total-data-files", "total-delete-files", "total-position-deletes"];
        return $"seq {s.SequenceNumber} " + string.Join(" ", keys.Where(s.Summary.ContainsKey).Select(k => $"{k}={s.Summary[k]}"));
    }

    public static string Relative(TableMetadata m, string path) => path.Replace("file:", "")[(m.Location.Replace("file:", "").TrimEnd('/').Length + 1)..];

    /// <summary>
    /// The current snapshot's manifests in their order: content, counts and sequence numbers, each entry's status, content,
    /// sequence numbers, partition, rows and format, a delete file's bounds (file-scoped or not) and positions.
    /// </summary>
    public static string Manifests(string table)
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

    /// <summary>A delete file's positions, by the rows of its data files (the data files' ids, which the twins share); a deletion vector's.</summary>
    public static string Positions(IFileSystem fs, TableMetadata m, ContentFile delete)
    {
        if (delete.FileFormat == "PUFFIN")
        {
            using Kaminari.Sazanami.Bitmaps.RoaringBitmap64 vector = PositionDeletes.ReadVector(new FileSystemRandomAccess(fs, Relative(m, delete.FilePath), delete.FileSizeInBytes), delete);
            long[] deleted = new long[vector.Cardinality];
            vector.CopyTo(deleted);
            // Its size, not its offset: Java orders a Puffin file's vectors by a hash map.
            return $"dv+{delete.ContentSizeInBytes}:{string.Join(",", deleted)}";
        }
        Dictionary<string, List<long>> rows = PositionDeletes.Read(new FileSystemRandomAccess(fs, Relative(m, delete.FilePath), delete.FileSizeInBytes), delete);
        return string.Join("|", rows.Values.Select(p => string.Join(",", p)).Order(StringComparer.Ordinal));
    }

    public static string[] Rows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return [.. Enumerable.Range(0, (int)sorted.Height).Select(i => $"{sorted["id"].ToArray<long>()[i]}:{sorted["s"].ToArray<string>()[i]}:{sorted["part"].ToArray<string>()[i]}")];
    }

    /// <summary>
    /// A table's rows as Spark reads them, as pyiceberg reads them (0.12 reads no Avro delete files: not with
    /// <paramref name="pyiceberg"/> false), and as we read them: one list, the same from each.
    /// </summary>
    public static string[] AllRead(Warehouse wh, string name, bool pyiceberg = true)
    {
        string table = wh.Table(name);
        string[] ours = Rows(table);
        Assert.Equal(ours, wh.Spark($"Q:SELECT concat_ws(':', CAST(id AS STRING), coalesce(s, ''), part) FROM local.db.{name} ORDER BY id")[0]);
        if (!pyiceberg) return ours;
        string[] py = IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(table).MetadataLocation!);
        Assert.Equal(ours.Select(r => r.Split(':')).Select(r => $"{{\"id\": {r[0]}, \"part\": \"{r[2]}\", \"s\": {(r[1].Length == 0 ? "null" : $"\"{r[1]}\"")}}}").Order(StringComparer.Ordinal), py);
        return ours;
    }

    public static string Values(params Row[] rows) =>
        string.Join(", ", rows.Select(r => FormattableString.Invariant($"({r.id}L, '{r.s}', '{r.part}')")));
}
