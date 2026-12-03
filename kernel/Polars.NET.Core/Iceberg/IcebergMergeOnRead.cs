using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Deletes merge-on-read (<c>write.delete.mode</c> <c>merge-on-read</c>), as Spark (with Iceberg 1.12) makes them: the
/// rows deleted are written to position delete files (format version 2) or deletion vectors (3), the data files stay.
/// </summary>
internal static class IcebergMergeOnRead
{
    /// <summary>
    /// Deletes the rows <paramref name="predicate"/> matches (not consumed; null: kept): when every data file it may
    /// match it matches in every row by the metadata alone (partition values, metrics), those files are removed
    /// (<see cref="DeleteFiles"/>); otherwise every row it matches, in every file, is written to position delete files
    /// (<see cref="RowDelta"/>): one per data file (<c>write.delete.granularity</c> <c>file</c>, the default), holding
    /// again the rows of the delete files of that data file alone, which are removed; or one per partition
    /// (<c>partition</c>). One <c>delete</c> snapshot. A commit another writer's conflicts with (a data file deleted
    /// from removed meanwhile; with serializable isolation, a data file added that may hold a matching row) is made again
    /// on the table as it is then, up to <c>commit.retry.num-retries</c> times; delete files another writer added
    /// meanwhile do not conflict.
    /// </summary>
    /// <returns>The snapshot committed; null when nothing matched (nothing is committed).</returns>
    public static Snapshot? Delete(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate) =>
        DualMode.Sync(DeleteAsync(t, target, predicate, async: false, default));

    /// <inheritdoc cref="Delete"/>
    /// <remarks>The engine's part (rows found, delete files written) runs as <see cref="EngineWork"/>; the commit is awaited.</remarks>
    /// <param name="branch">The branch whose rows are deleted.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public static async ValueTask<Snapshot?> DeleteAsync(IcebergTableFiles t, ICommitTarget target, ExprHandle predicate, bool async,
        CancellationToken cancellationToken, string branch = "main", string? wapId = null)
    {
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            if (Kaminari.Seseragi.Lakehouse.Iceberg.Writing.SnapshotProducer.Head(m, branch, target.Name) is not { } snapshot) return null;
            TableLocations locations = TableLocations.Of(m);
            IWritableFileSystem store = t.Files(locations);
            IsolationLevel isolation = Isolation.Of(m.Properties, "delete");
            List<ContentFile> written = [];
            Dictionary<string, DeletedRows> positions = [];
            try
            {
                SnapshotOperation? operation = await EngineWork.RunAsync(Plan, async, cancellationToken).ConfigureAwait(false);
                if (operation is null) return null;
                return await operation.CommitAsync(target, store, locations, async, cancellationToken).ConfigureAwait(false);
            }
            catch (IcebergCommitConflictException) when (attempt <= RetryPolicy.Of(m.Properties).Retries)
            {
                // Made again on the table as the other writer left it: these delete files are not the table's.
                await RemoveAsync(store, locations, written, async).ConfigureAwait(false);
                await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not IcebergCommitStateUnknownException)
            {
                await RemoveAsync(store, locations, written, async).ConfigureAwait(false);
                throw;
            }
            finally
            {
                foreach (DeletedRows rows in positions.Values) rows.Dispose();
            }

            // The engine's part: the rows found and the delete files written; null when no row matches.
            SnapshotOperation? Plan(CancellationToken token)
            {
                var scans = new PlannedScans(t, m, snapshot, branch);
                IcebergRowLevel.Candidates candidates = IcebergRowLevel.Find(scans, predicate);
                if (candidates.Files.Count == 0) return null;
                if (candidates.Mixed.Count == 0)
                {
                    // Every row of every candidate matches by the metadata: the data files go, with the delete files of the
                    // partitions the predicate takes whole (others stay, as Java leaves them).
                    return new DeleteFiles
                    {
                        Removed = candidates.Files.Keys.ToHashSet(StringComparer.Ordinal), RowFilter = RowFilter.Of(m, candidates.KeptPushed),
                        BaseSnapshotId = snapshot.SnapshotId, ConflictDetectionFilter = candidates.Pushed, Isolation = isolation, Branch = branch, WapId = wapId,
                    };
                }
                positions = Positions(scans, candidates.Files.Keys.ToHashSet(StringComparer.Ordinal), predicate);
                if (positions.Count == 0) return null;
                token.ThrowIfCancellationRequested();
                HashSet<string> merged = new(StringComparer.Ordinal);
                written = WriteDeleteFiles(t, m, locations, store, candidates.Files, positions, merged);
                return new RowDelta
                {
                    AddedDeletes = written, RemovedDeletes = merged, ReferencedDataFiles = positions.Keys.ToHashSet(StringComparer.Ordinal),
                    Command = RowLevelCommand.Delete, BaseSnapshotId = snapshot.SnapshotId, ConflictDetectionFilter = candidates.Pushed, Isolation = isolation,
                    Branch = branch, WapId = wapId,
                };
            }
        }

        // Not cancelled: these files are removed whatever stopped the commit.
        static async ValueTask RemoveAsync(IWritableFileSystem store, TableLocations locations, List<ContentFile> files, bool async)
        {
            // The deletion vectors of one Puffin file share its path: each file once.
            foreach (string file in files.Select(static f => f.FilePath).Distinct(StringComparer.Ordinal))
                await store.DeleteAsync(locations.Relative(file), async, CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Whether the table's position delete files each hold the rows of one partition (<c>write.delete.granularity</c>
    /// <c>partition</c>) rather than of one data file (<c>file</c>, the default as Spark writes them).
    /// </summary>
    /// <exception cref="IcebergException">The property names neither granularity.</exception>
    private static bool ByPartition(TableMetadata m, string location)
    {
        if (!m.Properties.TryGetValue("write.delete.granularity", out string? granularity)) return false;
        return granularity.Trim().ToLowerInvariant() switch
        {
            "file" => false,
            "partition" => true,
            _ => throw new IcebergException($"The table at {location} has write.delete.granularity '{granularity}', which is no delete granularity: "
                                            + "set it to file or partition."),
        };
    }

    /// <summary>
    /// The positions of the rows <paramref name="predicate"/> (not consumed) matches in <paramref name="files"/> (rows
    /// deleted already not among them), by data file path as the manifests name it: read by the engine over the
    /// table's scan with each row's file and position.
    /// </summary>
    internal static Dictionary<string, DeletedRows> Positions(PlannedScans scans, IReadOnlySet<string> files, ExprHandle predicate)
    {
        LazyFrameHandle matched = PolarsWrapper.LazyFilter(scans.Rows(files, paths: true, positions: true), PolarsWrapper.CloneExpr(predicate));
        return PositionsOf(matched);
    }

    /// <summary>
    /// The positions of <paramref name="rows"/> (consumed; with <see cref="PlannedScans.FileColumn"/> and
    /// <see cref="PlannedScans.PositionColumn"/>), by data file path as the manifests name it.
    /// </summary>
    internal static Dictionary<string, DeletedRows> PositionsOf(LazyFrameHandle rows)
    {
        LazyFrameHandle selected = PolarsWrapper.LazySelect(rows, [PolarsWrapper.Col(PlannedScans.FileColumn), PolarsWrapper.Col(PlannedScans.PositionColumn)]);
        using DataFrameHandle df = PolarsWrapper.LazyCollect(selected, PlEngine.Auto);
        using SeriesHandle pathColumn = PolarsWrapper.DataFrameGetColumn(df, PlannedScans.FileColumn);
        using SeriesHandle pathChunk = PolarsWrapper.SeriesRechunk(pathColumn);
        using IArrowArray paths = PolarsWrapper.SeriesToArrow(pathChunk);
        using SeriesHandle posColumn = PolarsWrapper.DataFrameGetColumn(df, PlannedScans.PositionColumn);
        using SeriesHandle posChunk = PolarsWrapper.SeriesRechunk(posColumn);
        using IArrowArray posArray = PolarsWrapper.SeriesToArrow(posChunk);
        ReadOnlySpan<long> pos = ((Int64Array)posArray).Values;
        Dictionary<string, DeletedRows> byFile = new(StringComparer.Ordinal);
        try
        {
            // The rows come file by file (mostly): a path is made a string only where it changes.
            DeletedRows? current = null;
            ReadOnlySpan<byte> currentPath = default;
            int start = 0;
            for (int i = 0; i < paths.Length; i++)
            {
                ReadOnlySpan<byte> path = ArrowBytes.Of(paths, i);
                if (current is not null && path.SequenceEqual(currentPath)) continue;
                current?.Add(pos[start..i]);
                string name = Encoding.UTF8.GetString(path);
                if (!byFile.TryGetValue(name, out current)) byFile[name] = current = new DeletedRows(name);
                currentPath = path;
                start = i;
            }
            current?.Add(pos[start..]);
            return byFile;
        }
        catch
        {
            foreach (DeletedRows deleted in byFile.Values) deleted.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Writes the position delete files of <paramref name="positions"/> (each data file's partition spec and partition):
    /// one per data file, holding again the rows of each delete file of that data file alone (which <paramref name="merged"/>
    /// is told of), or one per partition (<c>write.delete.granularity</c> <c>partition</c>, nothing merged). The files
    /// written are removed when this throws.
    /// </summary>
    internal static List<ContentFile> WriteDeleteFiles(IcebergTableFiles t, TableMetadata m, TableLocations locations, IWritableFileSystem store,
        Dictionary<string, ScanTask> candidates, Dictionary<string, DeletedRows> positions, HashSet<string> merged)
    {
        if (m.FormatVersion >= 3) return WriteVectors(t, locations, store, candidates, positions, merged);
        PositionDeleteFormat format = IcebergWriteSettings.DeleteFormat(m.Properties, $"The table at {t.Location}");
        string writeId = Guid.NewGuid().ToString(), extension = format.Avro ? ".avro" : ".parquet";
        Dictionary<int, PartitionKeys> keys = [];
        List<ContentFile> written = [];
        try
        {
            if (ByPartition(m, t.Location))
            {
                foreach (IGrouping<(int, string), ScanTask> partition in positions.Keys.Select(p => candidates[p])
                             .GroupBy(static c => (c.File.SpecId, PartitionKeys.TupleKey(c.File.Partition))))
                {
                    ContentFile first = partition.First().File;
                    written.Add(Write(first.SpecId, first.Partition, [.. partition.Select(c => positions[c.File.FilePath])]));
                }
                return written;
            }
            foreach ((string path, DeletedRows rows) in positions)
            {
                ScanTask task = candidates[path];
                // The delete files of this data file alone: their rows are held again by the new one, which replaces them.
                foreach (ContentFile delete in task.PositionDeletes)
                {
                    if (!PositionDeleteFiles.ScopedTo(delete, path)) continue;
                    (IFileSystem files, string at) = t.Reading(delete.FilePath, locations);
                    var source = new FileSystemRandomAccess(files, at, delete.FileSizeInBytes);
                    if (PositionDeletes.Read(source, delete).TryGetValue(path, out List<long>? old)) rows.Add(CollectionsMarshal.AsSpan(old));
                    merged.Add(DeletionVectorFiles.Key(delete));
                }
                written.Add(Write(task.File.SpecId, task.File.Partition, [rows]));
            }
            return written;
        }
        catch
        {
            foreach (ContentFile file in written) store.Delete(locations.Relative(file.FilePath));
            throw;
        }

        ContentFile Write(int specId, object?[] partition, IReadOnlyList<DeletedRows> rows)
        {
            if (!keys.TryGetValue(specId, out PartitionKeys? partitionKeys)) keys[specId] = partitionKeys = new PartitionKeys(m.Spec(specId), m.CurrentSchema);
            string? partitionPath = partition.Length == 0 ? null : partitionKeys.PathOf(partition);
            string at = locations.DataFile(partitionPath, $"00000-0-{writeId}-{written.Count + 1:D5}-deletes{extension}");
            return PositionDeleteFiles.Write(store, locations.Relative(at), at, format, rows, specId, partition);
        }
    }

    /// <summary>
    /// Writes the deletion vectors of <paramref name="positions"/> (format version 3; Spark's, whatever the delete
    /// granularity): one Puffin file, a vector per data file holding every row deleted in it, those the change deletes and
    /// those deleted before (its vector's, else every position delete file's of its partition that deletes rows of it,
    /// as readers then read the vector alone). The vector it had and the position delete files of it alone are removed
    /// (<paramref name="merged"/>, by <see cref="DeletionVectorFiles.Key"/>); position delete files of several data files
    /// stay, as Java leaves them. The file is removed when this throws.
    /// </summary>
    private static List<ContentFile> WriteVectors(IcebergTableFiles t, TableLocations locations, IWritableFileSystem store,
        Dictionary<string, ScanTask> candidates, Dictionary<string, DeletedRows> positions, HashSet<string> merged)
    {
        List<DeletionVectorFiles.Vector> vectors = [];
        try
        {
            foreach ((string path, DeletedRows rows) in positions)
            {
                ScanTask task = candidates[path];
                foreach (ContentFile delete in task.PositionDeletes)
                {
                    (IFileSystem files, string at) = t.Reading(delete.FilePath, locations);
                    var source = new FileSystemRandomAccess(files, at, delete.FileSizeInBytes);
                    if (PositionDeletes.Read(source, delete).TryGetValue(path, out List<long>? old)) rows.Add(CollectionsMarshal.AsSpan(old));
                    if (PositionDeleteFiles.ScopedTo(delete, path)) merged.Add(DeletionVectorFiles.Key(delete));
                }
                RoaringBitmap64 bitmap = RoaringBitmap64.FromSorted(rows.Positions);
                if (task.DeletionVector is { } vector)
                {
                    (IFileSystem files, string at) = t.Reading(vector.FilePath, locations);
                    using RoaringBitmap64 before = PositionDeletes.ReadVector(new FileSystemRandomAccess(files, at, vector.FileSizeInBytes), vector);
                    RoaringBitmap64 union = bitmap.Union(before);
                    bitmap.Dispose();
                    bitmap = union;
                    merged.Add(DeletionVectorFiles.Key(vector));
                }
                vectors.Add(new DeletionVectorFiles.Vector(task.File, bitmap));
            }
            string puffin = locations.DataFile(null, $"00000-0-{Guid.NewGuid()}-00001-deletes.puffin");
            return DualMode.Sync(DeletionVectorFiles.WriteAsync(store, locations.Relative(puffin), puffin, vectors, async: false, default));
        }
        finally
        {
            foreach (DeletionVectorFiles.Vector v in vectors) v.Rows.Dispose();
        }
    }
}
