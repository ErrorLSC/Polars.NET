using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// Row ids of a new snapshot (format version 3, the spec's "Row Lineage"), as Iceberg's Java library assigns them: the
/// snapshot's <c>first-row-id</c> is the table's <c>next-row-id</c> when the snapshot is made (each attempt of a commit
/// anew); each data manifest of its list that has no first row id (one it adds or writes again, or one of a snapshot made
/// before the table had row lineage) gets the next ones in list order, as many as its added and existing rows (deleted
/// ones take none); the snapshot's <c>added-rows</c> is how many it assigned, which the commit adds to the table's
/// <c>next-row-id</c>. Manifests carried on keep theirs; delete manifests have none.
/// </summary>
internal static class RowIds
{
    /// <summary>The first row id of a snapshot made on <paramref name="m"/>: its next row id (format version 3), else null.</summary>
    public static long? First(TableMetadata m) => m.FormatVersion >= 3 ? m.NextRowId ?? 0 : null;

    /// <summary>
    /// Gives the data manifests of <paramref name="manifests"/> without a first row id theirs, from
    /// <paramref name="firstRowId"/> on (in place); null leaves the list as it is (a table of format version 2).
    /// </summary>
    /// <returns>The row ids assigned (the snapshot's <c>added-rows</c>); null for no first row id.</returns>
    public static long? Assign(List<ManifestFile> manifests, long? firstRowId)
    {
        if (firstRowId is not long next) return null;
        long first = next;
        for (int i = 0; i < manifests.Count; i++)
        {
            ManifestFile m = manifests[i];
            if (m.Content != ManifestContent.Data || m.FirstRowId is not null) continue;
            manifests[i] = m with { FirstRowId = next };
            next += (m.AddedRows ?? 0) + (m.ExistingRows ?? 0);
        }
        return next - first;
    }
}
