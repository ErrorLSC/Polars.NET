namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// The data pages of a column chunk, in order: where each starts in the chunk (its header), its size there (header
/// included) and the row it starts at. From the chunk's offset index, or from its page headers
/// (a flat chunk's, <see cref="PageReader.WalkDataPages"/>); what lies before the first data page is the dictionary page, if any.
/// Lets the slices of a row group decoded side by side each start at the page holding its first row.
/// </summary>
internal sealed class ChunkPages(long[] firstRows, long[] offsets, int[] sizes, long rows)
{
    /// <summary>The row each page starts at, ascending from 0.</summary>
    public long[] FirstRows { get; } = firstRows;

    /// <summary>Where each page starts in the chunk.</summary>
    public long[] Offsets { get; } = offsets;

    /// <summary>Each page's size, header included.</summary>
    public int[] Sizes { get; } = sizes;

    /// <summary>The rows of the chunk (its row group's).</summary>
    public long Rows { get; } = rows;

    public int PageCount => FirstRows.Length;

    /// <summary>Where the data pages start in the chunk: the bytes before them hold the dictionary page, if any.</summary>
    public long DataStart => Offsets[0];

    /// <summary>The rows of page <paramref name="page"/>.</summary>
    public long RowsOf(int page) => (page + 1 < FirstRows.Length ? FirstRows[page + 1] : Rows) - FirstRows[page];

    /// <summary>The page holding row <paramref name="row"/>.</summary>
    public int PageOf(long row)
    {
        int i = Array.BinarySearch(FirstRows, row);
        return i >= 0 ? i : ~i - 1;
    }

    /// <summary>The pages of a chunk starting at <paramref name="chunkStart"/> in the file, by its checked offset index.</summary>
    public static ChunkPages FromIndex(ChunkPageIndex index, long chunkStart) =>
        new(index.FirstRows, [.. index.Offsets.Select(o => o - chunkStart)], index.Sizes, index.GroupRows);
}
