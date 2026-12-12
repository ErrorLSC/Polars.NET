using System.Buffers;
using System.Runtime.InteropServices;

namespace Kaminari.Sazanami.Buffers;

/// <summary>
/// A growable byte buffer in native memory, for large I/O scratch (file blocks, decompression output) that
/// should neither land on the managed heap nor stay parked in <see cref="ArrayPool{T}"/> after use.
/// Being a <see cref="MemoryManager{T}"/>, it hands out <see cref="Memory{T}"/> for stream I/O; spans and memory
/// taken from it are invalid after <see cref="EnsureCapacity"/> grows it or after disposal.
/// The owner releases it (<see cref="Release"/> or <c>Dispose</c>): there is no finalizer, since spans taken from it do
/// not keep it reachable (CA2015) and a finalizer could free memory a span still reads.
/// </summary>
internal sealed unsafe class NativeByteBuffer : MemoryManager<byte>, INativeMemory
{
    private readonly bool _pooled;

    /// <param name="initialCapacity">The bytes allocated up front.</param>
    /// <param name="pooled">
    /// Whether the memory comes from <see cref="NativeMemoryPool"/> (scratch reused across readers; cannot be
    /// <see cref="Detach"/>ed) rather than <see cref="NativeMemory.Alloc(nuint)"/>.
    /// </param>
    public NativeByteBuffer(int initialCapacity = 0, bool pooled = false)
    {
        _pooled = pooled;
        if (initialCapacity <= 0) return;
        Pointer = pooled ? NativeMemoryPool.Alloc(initialCapacity) : (byte*)NativeMemory.Alloc((nuint)initialCapacity);
        Capacity = initialCapacity;
        Allocated();
    }

    // Whether this buffer is in the leak record (NativeLeakTracking: tests).
    private bool _tracked;

    // Recorded by address: called once the memory is held, and before it is given up (its address may be handed out again at once).
    private void Allocated() => _tracked = NativeLeakTracking.Allocated((nint)Pointer, typeof(NativeByteBuffer));

    private void Freed()
    {
        if (!_tracked) return;
        _tracked = false;
        NativeLeakTracking.Freed((nint)Pointer);
    }

    public int Capacity { get; private set; }

    /// <summary>The whole buffer (its capacity).</summary>
    public Span<byte> Span => new(Pointer, Capacity);

    /// <summary>Grows to at least <paramref name="size"/> bytes, keeping the current contents.</summary>
    public void EnsureCapacity(long size)
    {
        if (size <= Capacity) return;
        if (size > Array.MaxLength) throw new InvalidOperationException("A native buffer cannot exceed 2 GB.");
        long next = Math.Min(Math.Max(size, (long)Capacity * 2), Array.MaxLength);
        Freed(); // the memory moves
        if (_pooled)
        {
            byte* grown = NativeMemoryPool.Alloc(next);
            if (Pointer != null)
            {
                Buffer.MemoryCopy(Pointer, grown, next, Capacity);
                NativeMemoryPool.Free(Pointer);
            }
            Pointer = grown;
        }
        else Pointer = (byte*)NativeMemory.Realloc(Pointer, (nuint)next);
        Allocated();
        Capacity = (int)next;
    }

    public override Span<byte> GetSpan() => Span;

    /// <summary>Where the memory starts (it moves when the buffer grows: taken only once it is written).</summary>
    public byte* Pointer { get; private set; }

    public override MemoryHandle Pin(int elementIndex = 0) => new(Pointer + elementIndex);

    public override void Unpin() { }

    protected override void Dispose(bool disposing)
    {
        if (Pointer == null) return;
        Freed();
        if (_pooled) NativeMemoryPool.Free(Pointer);
        else NativeMemory.Free(Pointer);
        Pointer = null;
        Capacity = 0;
    }

    /// <summary>
    /// Hands the allocation to the caller, who frees it with <see cref="NativeMemory.Free"/>, and leaves this
    /// buffer empty. Returns null when nothing was allocated.
    /// </summary>
    public byte* Detach()
    {
        if (_pooled) throw new InvalidOperationException("A pooled buffer cannot be detached.");
        byte* p = Pointer;
        if (p != null) Freed();
        Pointer = null;
        Capacity = 0;
        return p;
    }

    /// <summary>
    /// Returns the memory and stays usable: the next <see cref="EnsureCapacity"/> allocates again. Memory and spans
    /// taken before are invalid (and would see the new allocation): only for buffers that hand none out.
    /// </summary>
    public void Empty() => Dispose(true);

    /// <summary>Frees the memory.</summary>
    public void Release() => Dispose(true);
}
