using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// The data pages of a nested column chunk without an offset index (<see cref="PageReader.WalkNestedPages"/>), and the
/// records starting in each, counted from its repetition levels alone (a record starts at level 0): the page table
/// slices of the row group are cut by. Pages are counted one by one (<see cref="Count"/>), on any thread; each page's
/// levels come from the start of its body only (a data page v2 stores them uncompressed, a v1 page's start is
/// decompressed alone). A writer may end a page inside a record (pyarrow before 23 does, without an offset index): the
/// next page then goes on with it.
/// </summary>
internal sealed class NestedPageWalk(PageReader reader, PageHeader[] headers, long[] offsets, int[] sizes, int[] headerLengths, int maxRepetition)
{
    private readonly long[] _starts = [.. Enumerable.Repeat(-1L, headers.Length)]; // records starting in each page; -1 where not counted
    private readonly bool[] _continued = new bool[headers.Length]; // whether a page starts inside a record

    /// <summary>The chunk's data pages.</summary>
    public int PageCount => headers.Length;

    /// <summary>Counts the records starting in <paramref name="page"/> (any thread, one page at a time per scratch).</summary>
    public void Count(int page, Scratch scratch) =>
        (_starts[page], _continued[page]) = reader.CountRecords(headers[page], offsets[page] + headerLengths[page], maxRepetition, scratch);

    /// <summary>
    /// The page table once every page is counted; null when one could not be, the first page starts inside a record,
    /// or the records are not the row group's <paramref name="groupRows"/>.
    /// </summary>
    public ChunkPages? Pages(long groupRows)
    {
        var firstRows = new long[_starts.Length];
        long rows = 0;
        for (int p = 0; p < _starts.Length; p++)
        {
            if (_starts[p] < 0 || p == 0 && _continued[p]) return null;
            firstRows[p] = rows;
            rows += _starts[p];
        }
        return rows == groupRows ? new ChunkPages(firstRows, offsets, sizes, rows, _continued.Contains(true) ? _continued : null) : null;
    }

    /// <summary>A thread's buffers for counting pages: the stored page (read from a file), its decompressed start, its levels.</summary>
    internal sealed class Scratch : IDisposable
    {
        public NativeByteBuffer Stored { get; } = new(0, pooled: true);
        public NativeByteBuffer Body { get; } = new(0, pooled: true);
        public NativeByteBuffer Levels { get; } = new(0, pooled: true);

        public void Dispose()
        {
            Stored.Release();
            Body.Release();
            Levels.Release();
        }
    }
}
