using System.Runtime.InteropServices;
using Kaminari.Sazanami.Arrow.Interop;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Memory for the long strings that one kernel makes of block after block of rows, which a result may hold instead of copying them (<see cref="BytesBuffer.Owner"/>). The strings
/// of a block come behind those of the ones before while someone holds these, else in their place. Not thread-safe; one for each kernel that makes strings of the same rows.
/// </summary>
internal sealed unsafe class TextRoom : IDisposable
{
    /// <summary>The bytes of the first memory, which a few rows may hold, and the most that each next one doubles to.</summary>
    private const int First = 64 * 1024, Most = 1024 * 1024;

    private SharedBlock? _block;
    private GCHandle _owner;
    private long _used;

    /// <summary>
    /// Room for <paramref name="bytes"/> bytes in <paramref name="memory"/> from <paramref name="start"/> on, not zeroed; what was made of the rows before is not read any more, but by who holds it. <see cref="End"/> says
    /// how many were written.
    /// </summary>
    public void Begin(int bytes, out byte* memory, out int start)
    {
        if (_block is { IsShared: false }) _used = 0;
        if (_block is null || _block.Capacity - _used < bytes)
        {
            long next = Math.Max(bytes, _block is null ? First : Math.Min(2 * _block.Capacity, Most));
            Leave();
            _block = new(next);
            _owner = GCHandle.Alloc(_block);
        }
        memory = _block.Pointer;
        start = (int)_used;
    }

    /// <summary>The memory up to <paramref name="end"/>, the place behind the last byte written since <see cref="Begin"/>, as a data buffer.</summary>
    public BytesBuffer End(int end)
    {
        _used = end;
        return new(_block!.Pointer, end, GCHandle.ToIntPtr(_owner));
    }

    private void Leave()
    {
        if (_block is null) return;
        _owner.Free();
        _block.Release();
        (_block, _used) = (null, 0);
    }

    public void Dispose() => Leave();
}
