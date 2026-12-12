using System.Text;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>
/// The text decoding stream that decodes blocks side by side (UTF-16 here, to UTF-8). Its native blocks are released on
/// every path: the leak check at the end of the run (LeakCheckFramework) fails on one that is not.
/// </summary>
public class ParallelTextDecodingStreamTests
{
    // UTF-16 (little endian) to UTF-8: an encoding whose text is cut into blocks.
    private static TextDecoder Utf16() => new Utf16TextDecoder(false, false);

    [Fact]
    public async Task BlocksAreDecodedInOrder()
    {
        string text = string.Concat(Enumerable.Range(0, 2000).Select(i => $"{i}é😀,"));
        await using var stream = new ParallelTextDecodingStream(new MemoryStream(Encoding.Unicode.GetBytes(text)), Utf16, 0, 3, leaveOpen: false, block: 64);
        using var all = new MemoryStream();
        await stream.CopyToAsync(all);
        Assert.Equal(Encoding.UTF8.GetBytes(text), all.ToArray());
    }

    /// <summary>
    /// A block read whole while the caller cancels is decoded all the same: the decoding task owns the block, and a task
    /// cancelled before it starts would never release it.
    /// </summary>
    [Fact]
    public async Task ABlockReadAsTheCallerCancels_IsStillDecoded()
    {
        using var cts = new CancellationTokenSource();
        await using var stream = new ParallelTextDecodingStream(new CancellingSource(Encoding.Unicode.GetBytes("hello"), cts), Utf16, 0, 2,
            leaveOpen: false, block: 16);
        byte[] read = new byte[64];
        int n = await stream.ReadAsync(read, cts.Token);
        Assert.True(cts.IsCancellationRequested);
        Assert.Equal("hello", Encoding.UTF8.GetString(read, 0, n));
    }

    /// <summary>A source that cancels the reader's token while it is read (the caller cancelling then), and answers anyway.</summary>
    private sealed class CancellingSource(byte[] data, CancellationTokenSource cts) : Stream
    {
        private int _at;

        public override int Read(Span<byte> buffer)
        {
            cts.Cancel();
            int n = Math.Min(buffer.Length, data.Length - _at);
            data.AsSpan(_at, n).CopyTo(buffer);
            _at += n;
            return n;
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) => ValueTask.FromResult(Read(buffer.Span));

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
