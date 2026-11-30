using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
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
    private byte* _ptr;
    private int _capacity;

    /// <param name="initialCapacity">The bytes allocated up front.</param>
    /// <param name="pooled">
    /// Whether the memory comes from <see cref="NativeMemoryPool"/> (scratch reused across readers; cannot be
    /// <see cref="Detach"/>ed) rather than <see cref="NativeMemory.Alloc(nuint)"/>.
    /// </param>
    public NativeByteBuffer(int initialCapacity = 0, bool pooled = false)
    {
        _pooled = pooled;
        if (initialCapacity <= 0) return;
        _ptr = pooled ? NativeMemoryPool.Alloc(initialCapacity) : (byte*)NativeMemory.Alloc((nuint)initialCapacity);
        _capacity = initialCapacity;
        Allocated();
    }

    /// <summary>
    /// Whether buffers allocating memory are recorded, with where they were made (tests turn it on and check at the end
    /// that every buffer was released: nothing frees one that is not). Turned off, buffers recorded before still leave
    /// the record when released (tests measuring managed allocations turn it off: the record allocates).
    /// </summary>
    internal static bool Tracked
    {
        get => _trackingOn;
        set
        {
            // Made on first use: code that never tracks keeps no record at all.
            if (value) Interlocked.CompareExchange(ref _live, new(), null);
            _trackingOn = value;
        }
    }

    private static bool _trackingOn;

    /// <summary>What the tracking records with each allocation besides its stack (tests: the test running).</summary>
    internal static Func<string?>? TrackedContext { get; set; }

    /// <summary>A tracked buffer's allocation: where, and in what context (<see cref="TrackedContext"/>).</summary>
    internal readonly record struct Allocation(StackTrace Stack, string? Context);

    private static ConcurrentDictionary<NativeByteBuffer, Allocation>? _live;

    /// <summary>The tracked buffers holding memory now, each with its allocation.</summary>
    internal static Allocation[] Live => _live is { } live ? [.. live.Values] : [];

    // Whether this buffer's allocation is recorded (tracking may be turned off, or on, while it lives).
    private bool _tracked;

    private void Allocated()
    {
        if (!Tracked) return;
        _tracked = true;
        _live!.TryAdd(this, new Allocation(new StackTrace(2, false), TrackedContext?.Invoke()));
    }

    private void Freed()
    {
        if (!_tracked) return;
        _tracked = false;
        _live!.TryRemove(this, out _);
    }

    public int Capacity => _capacity;

    /// <summary>The whole buffer (its capacity).</summary>
    public Span<byte> Span => new(_ptr, _capacity);

    /// <summary>Grows to at least <paramref name="size"/> bytes, keeping the current contents.</summary>
    public void EnsureCapacity(long size)
    {
        if (size <= _capacity) return;
        if (size > Array.MaxLength) throw new InvalidOperationException("A native buffer cannot exceed 2 GB.");
        long next = Math.Min(Math.Max(size, (long)_capacity * 2), Array.MaxLength);
        if (_pooled)
        {
            byte* grown = NativeMemoryPool.Alloc(next);
            if (_ptr != null)
            {
                Buffer.MemoryCopy(_ptr, grown, next, _capacity);
                NativeMemoryPool.Free(_ptr);
            }
            _ptr = grown;
        }
        else _ptr = (byte*)NativeMemory.Realloc(_ptr, (nuint)next);
        if (_capacity == 0) Allocated();
        _capacity = (int)next;
    }

    public override Span<byte> GetSpan() => Span;

    /// <summary>Where the memory starts (it moves when the buffer grows: taken only once it is written).</summary>
    public byte* Pointer => _ptr;

    public override MemoryHandle Pin(int elementIndex = 0) => new(_ptr + elementIndex);

    public override void Unpin() { }

    protected override void Dispose(bool disposing)
    {
        if (_ptr == null) return;
        if (_pooled) NativeMemoryPool.Free(_ptr);
        else NativeMemory.Free(_ptr);
        Freed();
        _ptr = null;
        _capacity = 0;
    }

    /// <summary>
    /// Hands the allocation to the caller, who frees it with <see cref="NativeMemory.Free"/>, and leaves this
    /// buffer empty. Returns null when nothing was allocated.
    /// </summary>
    public byte* Detach()
    {
        if (_pooled) throw new InvalidOperationException("A pooled buffer cannot be detached.");
        byte* p = _ptr;
        if (p != null) Freed();
        _ptr = null;
        _capacity = 0;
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
