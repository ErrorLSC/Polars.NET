using System.Buffers;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>Rows of several batches, marked by their numbers in all of them: a bit for each row, in native memory, of the batches alone that have a marked one.</summary>
/// <param name="starts">The first row of each batch, and at last how many rows there are; no batch is empty.</param>
internal sealed class RowMarks(long[] starts) : IDisposable
{
    private readonly IMemoryOwner<byte>?[] _bits = new IMemoryOwner<byte>?[starts.Length - 1];

    /// <summary>Marks rows by their numbers, in any order; quickest where those of a batch follow each other.</summary>
    /// <exception cref="IndexOutOfRangeException">There is no such row.</exception>
    public void Mark(ReadOnlySpan<uint> rows)
    {
        long start = 0, length = 0;
        Span<byte> bits = default;
        foreach (uint row in rows)
        {
            long at = row - start;
            if ((ulong)at >= (ulong)length)
            {
                int batch = System.Array.BinarySearch(starts, row);
                if (batch < 0) batch = ~batch - 1;
                bits = BitsOf(batch);
                (start, length) = (starts[batch], starts[batch + 1] - starts[batch]);
                at = row - start;
            }
            bits[(int)(at >> 3)] |= (byte)(1 << (int)(at & 7));
        }
    }

    /// <summary>The batches with a marked row, in their order.</summary>
    public int[] Batches => [.. Enumerable.Range(0, _bits.Length).Where(b => _bits[b] is not null)];

    /// <summary>Which rows of a batch are marked, as a column for the caller to dispose. It is asked for once.</summary>
    public BooleanArray Take(int batch)
    {
        BitsOf(batch);
        ArrowBuffer bits = NativeBatchExport.NewBuffer(_bits[batch]!);
        _bits[batch] = null;
        return new(bits, ArrowBuffer.Empty, (int)(starts[batch + 1] - starts[batch]), 0, 0);
    }

    private Span<byte> BitsOf(int batch)
    {
        if (_bits[batch] is not { } bits)
        {
            _bits[batch] = bits = PooledArrowAllocator.Instance.Allocate((int)((starts[batch + 1] - starts[batch] + 7) >> 3));
            bits.Memory.Span.Clear(); // zero is a row without a mark
        }
        return bits.Memory.Span;
    }

    public void Dispose()
    {
        foreach (IMemoryOwner<byte>? bits in _bits) bits?.Dispose();
    }
}
