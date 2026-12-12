using System.Text;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Json.Reading;

namespace Seseragi.Files.Tests;

/// <summary>
/// Inputs read in order, disposed while a read holds their gate: the read's buffers (the bytes carried to the next unit,
/// the JSON stream's buffer) are freed by the read when it leaves, not under it by the disposal, and not left behind (the
/// leak check at the end of the run, LeakCheckFramework, fails on a buffer nothing released).
/// </summary>
public class DisposeDuringReadTests
{
    private static RecordCut Cut() => new(RecordRules.Default, static start => new InvalidDataException($"record at {start}"), static e => new InvalidDataException("damaged", e));

    [Fact]
    public async Task AStreamInputDisposedDuringARead_FreesWhatTheReadCarries()
    {
        // Unit 0 carries "b" on; the read of unit 1 waits in the stream, then carries "cc" on.
        var stream = new ScriptedStream(["aa\nb"u8.ToArray(), "b\ncc"u8.ToArray()], waitAt: 1);
        var units = new StreamInput(stream, leaveOpen: true, unitBytes: 4, Cut());
        using (TextUnitBytes? first = await units.GetAsync(0, true, default)) Assert.Equal("aa\n", Encoding.UTF8.GetString(first!.Memory.Span));
        units.Release(0);
        Task<TextUnitBytes?> second = Task.Run(() => units.GetAsync(1, true, default).AsTask());
        await stream.Waiting;
        units.Dispose();
        stream.Go();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => second);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => units.GetAsync(2, true, default).AsTask());
    }

    [Fact]
    public async Task AJsonStreamDisposedDuringARead_FreesItsBuffer()
    {
        var stream = new ScriptedStream(["[1,2,3]"u8.ToArray()], waitAt: 0);
        var input = JsonDocumentInput.Of(stream, leaveOpen: true, unitBytes: 4);
        Task<TextUnitBytes?> first = Task.Run(() => input.GetAsync(0, true, default).AsTask());
        await stream.Waiting;
        input.Dispose();
        stream.Go();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => first);
    }

    /// <summary>A stream answering its pieces one read each (then its end); the read <c>waitAt</c> waits until <see cref="Go"/>.</summary>
    private sealed class ScriptedStream(byte[][] pieces, int waitAt) : Stream
    {
        private readonly TaskCompletionSource _waiting = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _go = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _reads;

        /// <summary>Completes once the read <c>waitAt</c> waits.</summary>
        public Task Waiting => _waiting.Task;

        public void Go() => _go.TrySetResult();

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int read = _reads++;
            if (read == waitAt)
            {
                _waiting.TrySetResult();
                await _go.Task;
            }
            if (read >= pieces.Length) return 0;
            byte[] piece = pieces[read];
            if (piece.Length > buffer.Length) throw new InvalidOperationException($"Read {read} has room for {buffer.Length} bytes, not the piece's {piece.Length}.");
            piece.CopyTo(buffer);
            return piece.Length;
        }

        public override int Read(byte[] buffer, int offset, int count) => ReadAsync(buffer.AsMemory(offset, count)).AsTask().GetAwaiter().GetResult();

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
