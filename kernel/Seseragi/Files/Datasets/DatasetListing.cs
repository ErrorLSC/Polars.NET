using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files;

/// <summary>The files that paths, directories and globs name at a moment.</summary>
/// <param name="Store">Where they are.</param>
/// <param name="Files">The files in their order, with what a listing says of them.</param>
/// <param name="HiveStart">Where Hive keys start in their paths; null: no partitions from paths.</param>
/// <param name="Versions">Each file's size, and what the store tells of its version; null for one there is not.</param>
internal sealed record DatasetListing(IFileStore Store, List<(string Path, long? Size, StoredFile? Listed)> Files, int? HiveStart, StoredFile?[] Versions)
{
    /// <summary>Whether the other has the same files, none of them written since, as far as the store tells.</summary>
    public bool IsSame(DatasetListing other) => Versions.AsSpan().SequenceEqual(other.Versions);
}
