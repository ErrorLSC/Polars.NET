using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;

/// <summary>Data files rewritten together into new ones (of one partition, or of older partition specs).</summary>
/// <param name="Tasks">The files, with the delete files that apply to them.</param>
/// <param name="InputBytes">Their size.</param>
/// <param name="FileSize">The size the new files close at (Java's input split size: about the input over the files expected).</param>
internal sealed record RewriteGroup(IReadOnlyList<ScanTask> Tasks, long InputBytes, long FileSize)
{
    /// <summary>The files' paths, as the manifests name them.</summary>
    public HashSet<string> Paths => [.. Tasks.Select(static t => t.File.FilePath)];
}

/// <summary>
/// Compacts a table's data files (bin-packing), as Iceberg's Java library plans it (<c>BinPackRewriteFilePlanner</c>,
/// 1.12, the <c>rewrite_data_files</c> procedure's defaults); the engine writes each group's rows again (deletes
/// applied) and <see cref="Change"/> commits the new files in their place.
/// </summary>
/// <remarks>
/// A data file is a candidate when its size is under 75% or over 180% of the target size
/// (<c>write.target-file-size-bytes</c>), or when the position deletes that name it delete 30% of its rows or more.
/// Candidates are grouped by partition of the current spec (those of older specs together: they are written into
/// the current one), at most 100 GiB a group; a group is rewritten when it holds 5 files or more, or more than one
/// file and more than the target size, or more than 180% of it, or a file deletes made heavy.
/// <para>
/// In a table this kernel sorts (<see cref="SortOrders.Applies"/>), the engine writes each group sorted by the table's
/// order (Spark's <c>sort</c> strategy); a data file not written in that order (its <c>sort_order_id</c> another's, or
/// none) is a candidate too and its group is rewritten (Spark rewrites such files only with <c>rewrite-all</c>).
/// </para>
/// </remarks>
internal static class RewriteDataFiles
{
    public const double MinFileSizeRatio = 0.75, MaxFileSizeRatio = 1.80, DeleteRatioThreshold = 0.3;
    public const int MinInputFiles = 5;
    public const long MaxGroupBytes = 100L * 1024 * 1024 * 1024;
    private const long SplitOverhead = 5L * 1024;

    /// <summary>The groups of <paramref name="tasks"/> (the candidates: every live data file, or those a filter may match) to rewrite.</summary>
    /// <param name="m">The table's metadata.</param>
    /// <param name="tasks">The data files, with their deletes (a file in several tasks counted once).</param>
    /// <param name="targetFileSize">The table's target data file size.</param>
    /// <param name="everyFile">Whether every file of <paramref name="tasks"/> is rewritten, every group whatever its files
    /// (as Spark's <c>rewrite-all</c>): a Z-order rewrite (<see cref="ZOrdering"/>) lays out all the files it is given.</param>
    public static List<RewriteGroup> Plan(TableMetadata m, IReadOnlyList<ScanTask> tasks, long targetFileSize, bool everyFile = false)
    {
        long minSize = (long)(targetFileSize * MinFileSizeRatio), maxSize = (long)(targetFileSize * MaxFileSizeRatio);
        long writeMaxSize = (long)(targetFileSize + (maxSize - targetFileSize) * 0.5);
        SortOrder order = SortOrders.Default(m);
        int? sortedBy = SortOrders.Applies(order, m.CurrentSchema) ? order.OrderId : null;
        // The candidates by partition (older specs' together), in the order they come.
        Dictionary<(bool OtherSpec, string Key), List<ScanTask>> byPartition = [];
        HashSet<string> seen = new(StringComparer.Ordinal);
        foreach (ScanTask task in tasks)
        {
            ContentFile file = task.File;
            if (!seen.Add(file.FilePath)) continue;
            if (!everyFile && file.FileSizeInBytes >= minSize && file.FileSizeInBytes <= maxSize && !DeleteHeavy(task) && !Unsorted(task)) continue;
            (bool, string) key = file.SpecId == m.DefaultSpecId ? (false, PartitionKeys.TupleKey(file.Partition)) : (true, "");
            (byPartition.TryGetValue(key, out List<ScanTask>? list) ? list : byPartition[key] = []).Add(task);
        }

        List<RewriteGroup> groups = [];
        foreach (List<ScanTask> candidates in byPartition.Values)
        {
            // Packed in order, a group closed when the next file does not fit (Java's ListPacker, lookback 1).
            List<ScanTask> group = [];
            long bytes = 0;
            foreach (ScanTask task in candidates)
            {
                if (group.Count > 0 && bytes + task.File.FileSizeInBytes > MaxGroupBytes)
                {
                    Close(group, bytes);
                    (group, bytes) = ([], 0);
                }
                group.Add(task);
                bytes += task.File.FileSizeInBytes;
            }
            if (group.Count > 0) Close(group, bytes);
        }
        return groups;

        void Close(List<ScanTask> group, long bytes)
        {
            bool rewrite = everyFile || (group.Count > 1 && group.Count >= MinInputFiles) || (group.Count > 1 && bytes > targetFileSize) || bytes > maxSize
                           || group.Any(DeleteHeavy) || group.Any(Unsorted);
            if (rewrite) groups.Add(new RewriteGroup(group, bytes, FileSize(bytes)));
        }

        // A file of a sorted table not written in its order.
        bool Unsorted(ScanTask task) => sortedBy is int id && task.File.SortOrderId != id;

        // Java's inputSplitSize: the input over the files expected, never under the target nor over the write maximum.
        long FileSize(long input)
        {
            long estimated = input / ExpectedFiles(input) + SplitOverhead;
            return estimated < targetFileSize ? targetFileSize : Math.Min(estimated, writeMaxSize);
        }

        // Java's expectedOutputFiles: a remainder under the minimum size spread over the others when they stay small enough.
        long ExpectedFiles(long input)
        {
            if (input < targetFileSize) return 1;
            long withRemainder = (input + targetFileSize - 1) / targetFileSize, withoutRemainder = input / targetFileSize;
            if (input % targetFileSize > minSize) return withRemainder;
            return input / withoutRemainder < Math.Min(1.1 * targetFileSize, writeMaxSize) ? withoutRemainder : withRemainder;
        }
    }

    /// <summary>
    /// Whether deletes remove 30% or more of a data file's rows, as far as its file-scoped position deletes and deletion
    /// vector tell (their record counts; equality deletes and position deletes of a whole partition are not counted).
    /// </summary>
    internal static bool DeleteHeavy(ScanTask task)
    {
        long rows = task.File.RecordCount;
        if (rows <= 0) return false;
        long deleted = task.PositionDeletes.Where(static d => PositionDeleteFiles.ReferencedFile(d) is not null).Sum(static d => d.RecordCount)
                       + (task.DeletionVector is { } dv && PositionDeleteFiles.ReferencedFile(dv) is not null ? dv.RecordCount : 0);
        return (double)Math.Min(deleted, rows) / rows >= DeleteRatioThreshold;
    }

    /// <summary>
    /// What the rewrite commits: <paramref name="added"/> (the groups' rows written again) in place of the groups'
    /// files, as a <c>replace</c> snapshot whose new files keep <paramref name="start"/>'s sequence number; and the
    /// delete files that apply to nothing then: those naming a file rewritten, and (as Java's commits drop them) those
    /// older than every data file left. A commit after another writer's conflicts when a rewritten file is gone, or when
    /// a position delete file added may delete rows of one; equality deletes added still apply to the new files.
    /// </summary>
    /// <param name="start">The snapshot the rewrite read.</param>
    /// <param name="all">Every live data file of <paramref name="start"/>, with its deletes.</param>
    /// <param name="groups">The groups rewritten.</param>
    /// <param name="added">The data files written in their place.</param>
    public static SnapshotChange Change(Snapshot start, IReadOnlyList<ScanTask> all, IReadOnlyList<RewriteGroup> groups, IReadOnlyList<ContentFile> added)
    {
        List<ContentFile> rewritten = [.. groups.SelectMany(static g => g.Tasks).Select(static t => t.File)];
        HashSet<string> removed = [.. rewritten.Select(static f => f.FilePath)];
        // The oldest data sequence number left: the files kept and the new ones (the starting snapshot's).
        long oldest = all.Where(t => !removed.Contains(t.File.FilePath)).Select(static t => t.File.DataSequenceNumber).Append(start.SequenceNumber).Min();
        return new SnapshotChange
        {
            Operation = "replace",
            Added = added,
            Removes = f => removed.Contains(f.FilePath),
            Required = removed,
            RemovesDeletes = d => d.DataSequenceNumber < oldest || (PositionDeleteFiles.ReferencedFile(d) is { } file && removed.Contains(file)),
            ConflictsWithDeletes = d => rewritten.Any(f => PositionDeleteFiles.MayDeleteFrom(d, f)),
            BaseSnapshotId = start.SnapshotId,
            AddedDataSequenceNumber = start.SequenceNumber,
        };
    }
}
