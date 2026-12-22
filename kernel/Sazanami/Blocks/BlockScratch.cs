using System.Runtime.InteropServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// The native scratch memory of an evaluation (computed values, masks, column blocks): blocks of
/// <see cref="NativeMemoryPool"/>, kept from one block of rows to the next (<see cref="Reset"/>) and freed together on
/// <see cref="Dispose"/>, unless taken out (<see cref="Detach"/>) to become the buffers of a result. Not thread-safe:
/// one per worker.
/// </summary>
internal sealed unsafe class BlockScratch : IDisposable
{
    private readonly List<(nint Pointer, long Bytes)> _blocks = [];
    private int _used; // the blocks before it are handed out since the last Reset

    /// <summary>A block of <paramref name="count"/> values, contents undefined, until the next <see cref="Reset"/>.</summary>
    public Span<T> Rent<T>(int count) where T : unmanaged => new(RentPointer<T>(count), count);

    /// <summary>As <see cref="Rent{T}"/>, by address.</summary>
    public T* RentPointer<T>(int count) where T : unmanaged
    {
        long bytes = Math.Max(1L, (long)count * sizeof(T));
        // An evaluation repeated on the next block of rows asks for the same sizes in the same order: the n-th request
        // finds the n-th block, grown when it is too small.
        if (_used == _blocks.Count) _blocks.Add(default);
        ref var block = ref CollectionsMarshal.AsSpan(_blocks)[_used];
        if (block.Bytes < bytes)
        {
            NativeMemoryPool.Free((void*)block.Pointer);
            block = default; // the allocation below may throw
            block = ((nint)NativeMemoryPool.Alloc(bytes), bytes);
        }
        _used++;
        return (T*)block.Pointer;
    }

    /// <summary>A mask of <paramref name="length"/> rows, contents undefined.</summary>
    public Span<ulong> RentMask(int length) => Rent<ulong>(Masks.Words(length));

    /// <summary>Takes back everything handed out: its memory serves the requests that follow.</summary>
    public void Reset() => _used = 0;

    /// <summary>Takes the block starting at <paramref name="first"/> out of the scratch (its memory is then the caller's to free); false when none handed out starts there.</summary>
    public bool Detach(void* first)
    {
        Span<(nint Pointer, long Bytes)> blocks = CollectionsMarshal.AsSpan(_blocks)[.._used];
        for (int i = 0; i < blocks.Length; i++)
        {
            if (blocks[i].Pointer != (nint)first) continue;
            blocks[i] = default;
            return true;
        }
        return false;
    }

    public void Dispose()
    {
        foreach (var (pointer, _) in _blocks) NativeMemoryPool.Free((void*)pointer);
        _blocks.Clear();
        _used = 0;
    }
}
