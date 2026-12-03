using System.Collections.Concurrent;
using System.Diagnostics;

namespace Kaminari.Sazanami.Buffers;

/// <summary>
/// A record of the native buffers (<see cref="NativeByteBuffer"/>, <see cref="NativeArray{T}"/>; <see cref="NativeScratch{T}"/>,
/// a struct, by its memory's address) holding memory, with where
/// each was allocated: tests turn it on and check at the end that every buffer was released, since nothing frees one that
/// is not (they have no finalizer: spans taken from them do not keep them reachable). Off in production: one static read
/// per allocation.
/// </summary>
internal static class NativeLeakTracking
{
    private static bool _enabled;
    private static ConcurrentDictionary<object, Allocation>? _live;
    private static ConcurrentDictionary<nint, Allocation>? _liveAt; // by address: buffers that are structs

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
            if (value)
            {
                Interlocked.CompareExchange(ref _live, new(ReferenceEqualityComparer.Instance), null);
                Interlocked.CompareExchange(ref _liveAt, new(), null);
            }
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
    internal static Allocation[] Live => [.. _live?.Values ?? [], .. _liveAt?.Values ?? []];

    /// <summary>Records <paramref name="buffer"/> as holding memory, when tracking is on; returns whether it was recorded.</summary>
    internal static bool Allocated(object buffer)
    {
        if (!_enabled) return false;
        _live!.TryAdd(buffer, new Allocation(buffer.GetType(), Context?.Invoke(), Stacks ? new StackTrace(1, false) : null));
        return true;
    }

    /// <summary>Removes a recorded buffer (it released its memory).</summary>
    internal static void Freed(object buffer) => _live!.TryRemove(buffer, out _);

    /// <summary>
    /// Records the memory at <paramref name="address"/>, held by a buffer of <paramref name="type"/> that is a struct (no
    /// identity of its own), when tracking is on; returns whether it was recorded.
    /// </summary>
    internal static bool Allocated(nint address, Type type)
    {
        if (!_enabled) return false;
        _liveAt!.TryAdd(address, new Allocation(type, Context?.Invoke(), Stacks ? new StackTrace(1, false) : null));
        return true;
    }

    /// <summary>Removes the memory at <paramref name="address"/> from the record (its buffer released it).</summary>
    internal static void Freed(nint address) => _liveAt!.TryRemove(address, out _);
}
