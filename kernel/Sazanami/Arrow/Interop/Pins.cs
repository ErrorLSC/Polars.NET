using System.Buffers;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Arrow.Interop;

/// <summary>
/// The buffers of a batch held by address while it is read or written: native memory (<see cref="INativeMemory"/>) by its address,
/// managed memory pinned.
/// </summary>
/// <param name="capacity">The buffers expected (handles of pinned ones kept in one array of this size, made at the first pin).</param>
internal sealed unsafe class Pins(int capacity = 8) : IDisposable
{
    private MemoryHandle[] _handles = [];
    private int _count;

    public byte* Pin(ArrowBuffer buffer)
    {
        if (buffer.IsEmpty) return null;
        // Native memory stays put: its address alone (the batch keeps it while it is used), no handle.
        if (TryNative(buffer, out byte* address)) return address;
        MemoryHandle handle = buffer.Memory.Pin();
        if (_count == _handles.Length) System.Array.Resize(ref _handles, _count == 0 ? Math.Max(1, capacity) : _count * 2);
        _handles[_count++] = handle;
        return (byte*)handle.Pointer;
    }

    /// <summary>Where <paramref name="buffer"/> lies when it is native memory (<see cref="INativeMemory"/>), which stays put while whoever holds it does; false for other memory, and for an empty buffer.</summary>
    public static bool TryNative(ArrowBuffer buffer, out byte* address)
    {
        address = null;
        if (buffer.IsEmpty || !MemoryMarshal.TryGetMemoryManager(buffer.Memory, out MemoryManager<byte>? manager, out int start, out _) || manager is not INativeMemory native)
            return false;
        address = native.Pointer + start;
        return true;
    }

    /// <summary>The data buffers of a string or binary view array (its buffers from the third), pinned, by address.</summary>
    public nint[] ViewData(ArrayData data)
    {
        nint[] buffers = new nint[Math.Max(0, data.Buffers.Length - 2)];
        for (int i = 0; i < buffers.Length; i++) buffers[i] = (nint)Pin(data.Buffers[i + 2]);
        return buffers;
    }

    /// <summary>The buffers of <paramref name="data"/>, its children and dictionary (what reading it may pin).</summary>
    public static int Count(ArrayData data)
    {
        int count = data.Buffers.Length;
        foreach (ArrayData child in data.Children ?? []) count += Count(child);
        return data.Dictionary is { } dictionary ? count + Count(dictionary) : count;
    }

    public void Dispose()
    {
        for (int i = 0; i < _count; i++) _handles[i].Dispose();
        System.Array.Clear(_handles, 0, _count);
        _count = 0;
    }
}
