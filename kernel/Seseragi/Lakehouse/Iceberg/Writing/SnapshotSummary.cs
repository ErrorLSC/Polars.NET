using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A snapshot's summary as Java's library writes it.</summary>
internal static class SnapshotSummary
{
    /// <summary>
    /// The summary of a snapshot, as Java's library writes it: its operation (<see cref="SnapshotChange.Operation"/>),
    /// the data and delete files added and removed, the partitions they are in, the manifests made, kept and replaced,
    /// and the table's totals (the parent's, changed by the files; a total the parent does not tell is left out).
    /// </summary>
    public static Dictionary<string, string> Of(Snapshot? parent, SnapshotChange change, IReadOnlyList<ContentFile> removed,
        IReadOnlyList<ContentFile> removedDeletes, int created, int keptManifests, int replaced)
    {
        IReadOnlyList<ContentFile> files = change.Added, deletes = change.AddedDeletes;
        long records = files.Sum(static f => f.RecordCount), removedRecords = removed.Sum(static f => f.RecordCount);
        long bytes = files.Sum(static f => f.FileSizeInBytes) + deletes.Sum(static f => f.FileSizeInBytes);
        long removedBytes = removed.Sum(static f => f.FileSizeInBytes) + removedDeletes.Sum(static f => f.FileSizeInBytes);
        long positions = Deletes(deletes, FileContent.PositionDeletes), removedPositions = Deletes(removedDeletes, FileContent.PositionDeletes);
        long equalities = Deletes(deletes, FileContent.EqualityDeletes), removedEqualities = Deletes(removedDeletes, FileContent.EqualityDeletes);
        // Java's RowDelta: deletes only (data files removed, delete files added) is a delete; data files only added an append.
        string operation = change.Operation ?? (files.Count == 0 && (removed.Count > 0 || deletes.Count > 0) ? "delete"
            : removed.Count == 0 && deletes.Count == 0 && removedDeletes.Count == 0 ? "append" : "overwrite");
        var summary = new Dictionary<string, string>(StringComparer.Ordinal) { ["operation"] = operation };
        if (change.ReplacePartitions) summary["replace-partitions"] = "true";
        if (files.Count > 0)
        {
            summary["added-data-files"] = Text(files.Count);
            summary["added-records"] = Text(records);
        }
        if (removed.Count > 0)
        {
            summary["deleted-data-files"] = Text(removed.Count);
            summary["deleted-records"] = Text(removedRecords);
        }
        if (deletes.Count > 0)
        {
            if (deletes.Any(static f => f.Content == FileContent.PositionDeletes))
                summary["added-position-delete-files"] = Text(deletes.Count(static f => f.Content == FileContent.PositionDeletes));
            summary["added-delete-files"] = Text(deletes.Count);
        }
        if (removedDeletes.Count > 0)
        {
            if (removedDeletes.Any(static f => f.Content == FileContent.PositionDeletes))
                summary["removed-position-delete-files"] = Text(removedDeletes.Count(static f => f.Content == FileContent.PositionDeletes));
            if (removedDeletes.Any(static f => f.Content == FileContent.EqualityDeletes))
                summary["removed-equality-delete-files"] = Text(removedDeletes.Count(static f => f.Content == FileContent.EqualityDeletes));
            summary["removed-delete-files"] = Text(removedDeletes.Count);
        }
        if (files.Count + deletes.Count > 0) summary["added-files-size"] = Text(bytes);
        if (removed.Count + removedDeletes.Count > 0) summary["removed-files-size"] = Text(removedBytes);
        if (positions > 0) summary["added-position-deletes"] = Text(positions);
        if (removedPositions > 0) summary["removed-position-deletes"] = Text(removedPositions);
        if (removedEqualities > 0) summary["removed-equality-deletes"] = Text(removedEqualities);
        summary["changed-partition-count"] = Text(files.Concat(removed).Concat(deletes).Concat(removedDeletes)
            .Select(static f => $"{f.SpecId}\u0002{string.Join("\u0001", f.Partition.Select(Key))}").Distinct().Count());
        summary["manifests-created"] = Text(created);
        summary["manifests-kept"] = Text(keptManifests);
        summary["manifests-replaced"] = Text(replaced);
        Total("total-records", records - removedRecords);
        Total("total-files-size", bytes - removedBytes);
        Total("total-data-files", files.Count - removed.Count);
        Total("total-delete-files", deletes.Count - removedDeletes.Count);
        Total("total-position-deletes", positions - removedPositions);
        Total("total-equality-deletes", equalities - removedEqualities);
        return summary;

        static long Deletes(IReadOnlyList<ContentFile> files, FileContent content) => files.Where(f => f.Content == content).Sum(static f => f.RecordCount);

        void Total(string key, long change)
        {
            if (parent is null) summary[key] = Text(change);
            else if (parent.Summary.TryGetValue(key, out string? was) && long.TryParse(was, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long total))
                summary[key] = Text(total + change);
        }

        static string Key(object? value) => value switch
        {
            null => "\u0000",
            byte[] b => Convert.ToHexString(b),
            IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString() ?? "",
        };
    }

    private static string Text(long value) => value.ToString(CultureInfo.InvariantCulture);
}
