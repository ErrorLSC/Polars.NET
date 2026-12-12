using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Buffers;

/// <summary>
/// A growable array of unmanaged values in native memory (<see cref="NativeMemoryPool"/>), as a struct: the scratch of
/// objects made often (a Parquet leaf reader per column chunk holds about twenty buffers), where a
/// <see cref="NativeArray{T}"/> object per buffer would be managed allocation of its own on every chunk — more than the
/// pooled arrays it replaces cost once warm. Otherwise as <see cref="NativeArray{T}"/>: it holds no length of its own,
/// and memory it hands out is not zeroed, neither at first nor when it grows.
/// </summary>
/// <remarks>
/// A mutable struct: keep it in a field that is not <c>readonly</c> and use it in place, passing it on by <c>ref</c>.
/// Never copy it (a copy shares the memory: disposing both frees it twice, and a copy that grows leaves the original
/// pointing at freed memory), and never hold it in a <c>using</c> or <c>readonly</c> variable (calls would grow a
/// hidden copy). The default value is empty. Spans taken from it are invalid once it grows or is disposed;
/// <see cref="Dispose"/> returns the memory to the pool, and nothing else does. Not thread-safe.
/// </remarks>
internal unsafe struct NativeScratch<T> where T : unmanaged
{
    private T* _ptr;
    private int _capacity;
    private bool _tracked; // in the leak record (NativeLeakTracking: tests)

    /// <summary>The values it holds (at least what was asked for: the pool's block sizes round up).</summary>
    public readonly int Capacity => _capacity;

    /// <summary>The whole array (its capacity).</summary>
    public readonly Span<T> Span => new(_ptr, _capacity);

    public readonly Span<T> AsSpan(int start, int length) => Span.Slice(start, length);

    public readonly Span<T> AsSpan(int start) => Span[start..];

    /// <summary>The value at <paramref name="index"/> (checked against the capacity, as an array's index is).</summary>
    public readonly ref T this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if ((uint)index >= (uint)_capacity) ThrowIndex(index);
            return ref _ptr[index];
        }
    }

    /// <summary>The value at <paramref name="index"/>, checked only in Debug builds (the tests): for per-value hot paths that made room just before.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly ref T At(int index)
    {
        Debug.Assert((uint)index < (uint)_capacity, $"Index {index} is outside the native scratch.");
        return ref _ptr[index];
    }

    /// <summary>
    /// Grows to at least <paramref name="size"/> values (doubling at least), keeping the first <paramref name="keep"/>;
    /// the rest is undefined. Nothing happens when it holds that many already.
    /// </summary>
    public void Grow(int size, int keep)
    {
        if (size <= _capacity) return;
        ArgumentOutOfRangeException.ThrowIfNegative(keep);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(keep, _capacity);
        T* grown = Allocate(Next(size), out int capacity);
        if (keep > 0) Buffer.MemoryCopy(_ptr, grown, (long)capacity * sizeof(T), (long)keep * sizeof(T));
        Free();
        _ptr = grown;
        _capacity = capacity;
        Track();
    }

    /// <summary>
    /// Makes room for at least <paramref name="size"/> values without keeping any (doubling at least; the old memory
    /// is freed first). Nothing happens, contents kept, when it holds that many already.
    /// </summary>
    public void Reserve(int size)
    {
        if (size <= _capacity) return;
        int next = Next(size);
        Free();
        _ptr = Allocate(next, out _capacity);
        Track();
    }

    /// <summary>Sets every value (the whole capacity) to zero.</summary>
    public readonly void Clear() => Span.Clear();

    /// <summary>Returns the memory to the pool; it is empty after (and may grow again). Safe to repeat.</summary>
    public void Dispose() => Free();

    private void Free()
    {
        if (_ptr == null) return;
        if (_tracked)
        {
            NativeLeakTracking.Freed((nint)_ptr);
            _tracked = false;
        }
        NativeMemoryPool.Free(_ptr);
        _ptr = null;
        _capacity = 0;
    }

    // Records the memory held now (tests).
    private void Track() => _tracked = NativeLeakTracking.Allocated((nint)_ptr, typeof(NativeScratch<T>));

    /// <summary>The size to grow to: at least double, at most <see cref="Array.MaxLength"/>.</summary>
    private readonly int Next(int size)
    {
        if ((uint)size > (uint)Array.MaxLength) throw new InvalidOperationException($"A native scratch cannot exceed {Array.MaxLength} values.");
        return (int)Math.Min(Math.Max(size, 2L * _capacity), Array.MaxLength);
    }

    private static T* Allocate(int size, out int capacity)
    {
        byte* p = NativeMemoryPool.Alloc((long)size * sizeof(T));
        capacity = (int)Math.Min(NativeMemoryPool.UsableSize(p) / sizeof(T), Array.MaxLength);
        return (T*)p;
    }

    [DoesNotReturn]
    private static void ThrowIndex(int index) =>
        throw new IndexOutOfRangeException($"Index {index} is outside the native scratch.");
}
