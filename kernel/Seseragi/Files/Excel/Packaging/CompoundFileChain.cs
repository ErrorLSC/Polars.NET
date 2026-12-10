using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Excel.Packaging;

/// <summary>
/// A stream of a compound file as data read at offsets: a chain of sectors (of the file, or mini sectors of the mini
/// stream), runs of consecutive sectors read at once. Reads go to the parent at absolute offsets, so several streams
/// over the same file do not disturb each other; <see cref="RandomAccessStream"/> makes one a <see cref="Stream"/>.
/// </summary>
/// <param name="parent">The file, or the mini stream.</param>
/// <param name="sectors">The chain, covering at least <paramref name="length"/> bytes.</param>
/// <param name="shift">The sector size as a power of 2.</param>
/// <param name="afterHeader">Sector n starts at (n + 1) sectors (file sectors) instead of n (mini sectors).</param>
/// <param name="length">The stream size.</param>
internal sealed class CompoundFileChain(IRandomAccess parent, uint[] sectors, int shift, bool afterHeader, long length) : IRandomAccess
{
    private readonly long _headerSectors = afterHeader ? 1 : 0;

    public long Length => length;

    public int ReadAt(long offset, Span<byte> destination)
    {
        int count = (int)Math.Clamp(Length - offset, 0, destination.Length);
        int total = 0;
        while (total < count)
        {
            var (at, run) = Locate(offset + total, count - total);
            if (parent.ReadAt(at, destination.Slice(total, run)) < run) throw Truncated();
            total += run;
        }
        return count;
    }

    public async ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken)
    {
        int count = (int)Math.Clamp(Length - offset, 0, destination.Length);
        int total = 0;
        while (total < count)
        {
            var (at, run) = Locate(offset + total, count - total);
            if (await parent.ReadAtAsync(at, destination.Slice(total, run), cancellationToken).ConfigureAwait(false) < run) throw Truncated();
            total += run;
        }
        return count;
    }

    // Where the byte at offset sits in the parent, and how many of the wanted bytes follow it contiguously.
    private (long At, int Run) Locate(long offset, int wanted)
    {
        int size = 1 << shift;
        long index = offset >> shift;
        int inner = (int)(offset & (size - 1));
        long end = index + 1;
        long bytes = size - inner;
        while (bytes < wanted && end < sectors.Length && sectors[end] == sectors[end - 1] + 1)
        {
            end++;
            bytes += size;
        }
        return ((sectors[index] + _headerSectors << shift) + inner, (int)Math.Min(bytes, wanted));
    }

    private static ExcelFormatException Truncated() => new("The compound file is truncated: a stream's sectors lie past its end.");
}
