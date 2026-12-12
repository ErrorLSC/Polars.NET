namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// The data pages of a column chunk, in order: where each starts in the chunk (its header), its size there (header
/// included) and the first row starting in it. From the chunk's offset index, from its page headers (a flat chunk's,
/// <see cref="PageReader.WalkDataPages"/>), or from its repetition levels (a nested chunk's without an index,
/// <see cref="NestedPageWalk"/>); what lies before the first data page is the dictionary page, if any. Lets the slices
/// of a row group decoded side by side each start at the page holding its first row. A nested page may start inside a
/// record (<see cref="Continued"/>; never with an offset index), and one may hold no record's start at all.
/// </summary>
internal sealed class ChunkPages(long[] firstRows, long[] offsets, int[] sizes, long rows, bool[]? continued = null)
{
    /// <summary>The first row starting in each page (the rows starting before it), ascending from 0; equal where a page holds no row's start.</summary>
    public long[] FirstRows { get; } = firstRows;

    /// <summary>Whether each page starts inside a record, going on with the one before (null: none does).</summary>
    public bool[]? Continued { get; } = continued;

    /// <summary>Where each page starts in the chunk.</summary>
    public long[] Offsets { get; } = offsets;

    /// <summary>Each page's size, header included.</summary>
    public int[] Sizes { get; } = sizes;

    /// <summary>The rows of the chunk (its row group's).</summary>
    public long Rows { get; } = rows;

    public int PageCount => FirstRows.Length;

    /// <summary>Where the data pages start in the chunk: the bytes before them hold the dictionary page, if any.</summary>
    public long DataStart => Offsets[0];

    /// <summary>The rows starting in page <paramref name="page"/>.</summary>
    public long RowsOf(int page) => (page + 1 < FirstRows.Length ? FirstRows[page + 1] : Rows) - FirstRows[page];

    /// <summary>Whether page <paramref name="page"/> starts inside a record.</summary>
    public bool ContinuedAt(int page) => Continued?[page] ?? false;

    /// <summary>The page where row <paramref name="row"/> starts: the last one whose first row is at most it (pages before it may share its first row, holding no row's start).</summary>
    public int PageOf(long row)
    {
        int low = 0, high = FirstRows.Length; // the first page whose first row is past the row, by bisection
        while (low < high)
        {
            int middle = low + (high - low) / 2;
            if (FirstRows[middle] <= row) low = middle + 1;
            else high = middle;
        }
        return low - 1;
    }

    /// <summary>
    /// The page after the last one a slice of rows ending before <paramref name="end"/> reads: the page where row
    /// <paramref name="end"/> starts, unless that row starts the page (the record before it then ended with the page
    /// before); all pages for the chunk's end.
    /// </summary>
    public int EndPage(long end)
    {
        if (end >= Rows) return PageCount;
        int page = PageOf(end);
        return FirstRows[page] == end && !ContinuedAt(page) ? page : page + 1;
    }

    /// <summary>The pages of a chunk starting at <paramref name="chunkStart"/> in the file, by its checked offset index.</summary>
    public static ChunkPages FromIndex(ChunkPageIndex index, long chunkStart) =>
        new(index.FirstRows, [.. index.Offsets.Select(o => o - chunkStart)], index.Sizes, index.GroupRows);
}
