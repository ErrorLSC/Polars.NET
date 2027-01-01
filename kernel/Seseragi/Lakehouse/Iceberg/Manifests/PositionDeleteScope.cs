using System.Text;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;

/// <summary>Which data files a position delete file (or deletion vector) deletes rows of, as its manifest entry tells.</summary>
internal static class PositionDeleteScope
{
    /// <summary>The id of the column <c>file_path</c> of position delete files, which the spec reserves.</summary>
    public const int FilePathId = 2147483546;

    /// <summary>Whether a position delete file deletes rows of <paramref name="dataFile"/> only, as its entry's bounds tell (or its referenced data file).</summary>
    public static bool ScopedTo(ContentFile delete, string dataFile) => ReferencedFile(delete) == dataFile;

    /// <summary>
    /// The one data file a position delete file (or deletion vector) deletes rows of: its referenced data file, else
    /// its path bounds when they are equal (Java's <c>ContentFileUtil.referencedDataFile</c>); null for one that may
    /// delete rows of several (partition-scoped) and for an equality delete file.
    /// </summary>
    public static string? ReferencedFile(ContentFile delete)
    {
        if (delete.Content != FileContent.PositionDeletes) return null;
        if (delete.ReferencedDataFile is { } referenced) return referenced;
        byte[]? lower = PathBound(delete.LowerBounds), upper = PathBound(delete.UpperBounds);
        return lower is null || upper is null || !lower.AsSpan().SequenceEqual(upper) ? null : Encoding.UTF8.GetString(lower);
    }

    /// <summary>
    /// Whether a position delete file (or deletion vector) may delete rows of <paramref name="dataFile"/>, as its entry
    /// tells: of the data file's partition, and naming it (its referenced data file), or with the path among its path
    /// bounds (none: any path).
    /// </summary>
    public static bool MayDeleteFrom(ContentFile delete, ContentFile dataFile)
    {
        if (delete.Content != FileContent.PositionDeletes || delete.SpecId != dataFile.SpecId
            || PartitionTuples.TupleKey(delete.Partition) != PartitionTuples.TupleKey(dataFile.Partition)) return false;
        if (delete.ReferencedDataFile is { } referenced) return referenced == dataFile.FilePath;
        byte[] path = Encoding.UTF8.GetBytes(dataFile.FilePath);
        return (PathBound(delete.LowerBounds) is not { } lower || lower.AsSpan().SequenceCompareTo(path) <= 0)
               && (PathBound(delete.UpperBounds) is not { } upper || upper.AsSpan().SequenceCompareTo(path) >= 0);
    }

    private static byte[]? PathBound((int Id, byte[] Value)[] bounds)
    {
        foreach ((int id, byte[] value) in bounds)
            if (id == FilePathId) return value;
        return null;
    }
}
