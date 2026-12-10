using System.Buffers;
using System.Text;

namespace Kaminari.Sazanami.Buffers;

/// <summary>
/// A growable <see cref="IBufferWriter{T}"/> in native memory (<see cref="NativeMemoryPool"/>), shaped like
/// <see cref="ArrayBufferWriter{T}"/>: encoders write pages, levels and scratch into it without touching the managed
/// heap. Spans and memory taken from it are invalid once it grows or is disposed; <see cref="Dispose"/> returns the
/// memory to the pool, and nothing else does: the owner disposes it.
/// </summary>
/// <param name="initialCapacity">The bytes allocated at the first write (at least).</param>
internal sealed class NativeBufferWriter(int initialCapacity = 4096) : IBufferWriter<byte>, IDisposable
{
    private NativeByteBuffer? _buffer;

    /// <summary>The bytes written.</summary>
    public int WrittenCount { get; private set; }

    /// <summary>The native bytes it holds (none before the first write and after <see cref="Dispose"/>, which it may follow).</summary>
    public long Capacity => _buffer?.Capacity ?? 0;

    public ReadOnlySpan<byte> WrittenSpan => _buffer is null ? [] : _buffer.Span[..WrittenCount];

    public ReadOnlyMemory<byte> WrittenMemory => _buffer is null ? default : _buffer.Memory[..WrittenCount];

    /// <summary>
    /// A read-only stream over the bytes written, in place (no copy): valid while nothing more is written and the
    /// writer is not disposed (for readers that take a stream, such as XML).
    /// </summary>
    public unsafe Stream OpenRead()
    {
        if (_buffer is null || WrittenCount == 0) return Stream.Null;
        using MemoryHandle pin = _buffer.Memory.Pin(); // native memory: the address stays
        return new UnmanagedMemoryStream((byte*)pin.Pointer, WrittenCount);
    }

    /// <summary>Appends what <paramref name="stream"/> holds from its position to its end.</summary>
    public void ReadFrom(Stream stream, int sizeHint = 1 << 16)
    {
        while (true)
        {
            int read = stream.Read(GetSpan(Capacity > WrittenCount ? 1 : sizeHint)); // the room left first (a body of announced length fills it exactly)
            if (read == 0) return;
            Advance(read);
        }
    }

    /// <inheritdoc cref="ReadFrom"/>
    public async Task ReadFromAsync(Stream stream, CancellationToken cancellationToken, int sizeHint = 1 << 16)
    {
        while (true)
        {
            int read = await stream.ReadAsync(GetMemory(Capacity > WrittenCount ? 1 : sizeHint), cancellationToken).ConfigureAwait(false);
            if (read == 0) return;
            Advance(read);
        }
    }

    /// <summary>The bytes written, to change in place (an encoder filling in a length it reserved room for).</summary>
    public Span<byte> Written => _buffer is null ? [] : _buffer.Span[..WrittenCount];

    /// <summary>Takes back the last <paramref name="count"/> bytes written.</summary>
    public void Unwrite(int count)
    {
        if ((uint)count > (uint)WrittenCount) throw new ArgumentOutOfRangeException(nameof(count), $"{count} bytes cannot be taken back of the {WrittenCount} written.");
        WrittenCount -= count;
    }

    /// <summary>Forgets what was written, keeping the memory for the next writes.</summary>
    public void ResetWrittenCount() => WrittenCount = 0;

    /// <summary>Makes room for <paramref name="bytes"/> more bytes at once (avoiding growth while they are written).</summary>
    public void Reserve(int bytes) => Ensure(bytes);

    public void Advance(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (count == 0) return;
        if (_buffer is null || WrittenCount + count > _buffer.Capacity) throw new InvalidOperationException("Advanced past the memory handed out.");
        WrittenCount += count;
    }

    /// <summary>Appends <paramref name="text"/> as UTF-8.</summary>
    public void WriteUtf8(ReadOnlySpan<char> text)
    {
        if (text.IsEmpty) return;
        Advance(Encoding.UTF8.GetBytes(text, GetSpan(Encoding.UTF8.GetMaxByteCount(text.Length))));
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        Ensure(sizeHint);
        return _buffer!.Memory[WrittenCount..];
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        Ensure(sizeHint);
        return _buffer!.Span[WrittenCount..];
    }

    private void Ensure(int hint)
    {
        long needed = (long)WrittenCount + Math.Max(hint, 1);
        if (_buffer is not null && _buffer.Capacity >= needed) return;
        _buffer ??= new NativeByteBuffer(0, pooled: true);
        _buffer.EnsureCapacity(Math.Max(needed, initialCapacity)); // doubles, keeping what was written
    }

    /// <summary>
    /// Returns the memory to the pool between uses, keeping the writer's objects (a writer that lives long would
    /// otherwise point to a new one, young, at its next write). Memory taken before is invalid: only for scratch
    /// whose bytes are never handed out.
    /// </summary>
    public void Trim()
    {
        _buffer?.Empty();
        WrittenCount = 0;
    }

    public void Dispose()
    {
        _buffer?.Release();
        _buffer = null;
        WrittenCount = 0;
    }
}
