using Apache.Arrow;

namespace Kaminari.Seseragi.Files;

/// <summary>
/// Rows of a dataset file to leave out by the values of a few of its columns (<see cref="DatasetFile.Exclude"/>): the
/// key columns are read with the file's rows (whether selected or not), converted to the dataset's types, and a row
/// whose key the exclusion holds is not delivered.
/// </summary>
/// <param name="keys">The key columns: each a path of the dataset's names from a top-level column down through struct fields.</param>
internal abstract class RowExclusion(IReadOnlyList<string[]> keys)
{
    /// <summary>The key columns' paths.</summary>
    public IReadOnlyList<string[]> Keys { get; } = keys;

    /// <summary>
    /// Clears in <paramref name="keep"/> (a bit per row, set for rows kept so far) the bit of each row whose key is
    /// excluded; <paramref name="keys"/> holds the key columns' values, in <see cref="Keys"/>' order, of
    /// <paramref name="length"/> rows. Safe on any thread (files are read side by side).
    /// </summary>
    public abstract void Exclude(IReadOnlyList<IArrowArray> keys, int length, Span<ulong> keep);
}
