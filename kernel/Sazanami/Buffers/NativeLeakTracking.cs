using System.Collections.Concurrent;
using System.Diagnostics;

namespace Kaminari.Sazanami.Buffers;

/// <summary>
/// A record of the memory native buffers (<see cref="NativeByteBuffer"/>, <see cref="NativeArray{T}"/>,
/// <see cref="NativeScratch{T}"/>) hold, by its address, with where each block was allocated: tests turn it on and check
/// at the end that every buffer was released, since nothing frees one that is not (they have no finalizer: spans taken
/// from them do not keep them reachable). Off in production: one static read per allocation.
/// </summary>
/// <remarks>
/// Keyed by address, not by buffer object: hashing objects by identity (<see cref="System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(object)"/>)
/// cost the Files suite 7 % of its CPU. A buffer leaves the record before it gives its memory up (the address may be
/// handed out again at once) and joins it again once it holds new memory (growing moves it).
/// </remarks>
internal static class NativeLeakTracking
{
    private static bool _enabled;
    private static ConcurrentDictionary<nint, Allocation>? _live;

    /// <summary>
    /// Whether allocations are recorded. Turned off, buffers recorded before still leave the record when released (tests
    /// measuring managed allocations turn it off: the record allocates).
    /// </summary>
    internal static bool Enabled
    {
        get => _enabled;
        set
        {
            // Made on first use: code that never tracks keeps no record at all.
            if (value) Interlocked.CompareExchange(ref _live, new(), null);
            _enabled = value;
        }
    }

    /// <summary>What is recorded with each allocation (tests: the test running).</summary>
    internal static Func<string?>? Context { get; set; }

    /// <summary>Whether each allocation's stack is recorded too (costly: tests turn it on to find where a leak is made).</summary>
    internal static bool Stacks { get; set; }

    /// <summary>A recorded buffer's allocation: its type, in what <see cref="Context"/>, and where when <see cref="Stacks"/>.</summary>
    internal readonly record struct Allocation(Type Type, string? Context, StackTrace? Stack);

    /// <summary>The recorded buffers holding memory now.</summary>
    internal static Allocation[] Live => _live is { } live ? [.. live.Values] : [];

    /// <summary>
    /// Records the memory at <paramref name="address"/>, held by a buffer of <paramref name="type"/>, when tracking is
    /// on; returns whether it was recorded.
    /// </summary>
    internal static bool Allocated(nint address, Type type)
    {
        if (!_enabled) return false;
        _live!.TryAdd(address, new Allocation(type, Context?.Invoke(), Stacks ? new StackTrace(1, false) : null));
        return true;
    }

    /// <summary>Removes the memory at <paramref name="address"/> from the record (its buffer is giving it up).</summary>
    internal static void Freed(nint address) => _live!.TryRemove(address, out _);
}
