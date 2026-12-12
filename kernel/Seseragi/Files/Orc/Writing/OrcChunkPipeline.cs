using System.Buffers;
using System.Collections.Concurrent;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>When a writer's chunks are compressed (tests force the two ends of what helpers may do).</summary>
internal enum OrcChunkTiming
{
    /// <summary>By helpers of the thread pool as they come, or by a thread that needs them done.</summary>
    Pooled,

    /// <summary>At once, as a chunk is cut (on the thread that cut it).</summary>
    AtOnce,

    /// <summary>Only when the writer needs them done: never by a helper.</summary>
    AtDrain,
}

/// <summary>
/// The compressions of the chunks of a file's streams, off the threads writing its columns: a chunk is compressed by a
/// helper of the thread pool while its column goes on, or by a thread that needs it done (a stream finishing, the
/// writer measuring its stripe). At most a few per thread wait (a thread cutting one more then compresses the oldest).
/// A stream lets its chunks go (<see cref="OrcOutStream.Dispose"/>): those not started never run.
/// </summary>
internal sealed class OrcChunkPipeline(int threads, OrcChunkTiming timing = OrcChunkTiming.Pooled)
{
    private readonly WorkGroup _group = new(new WorkBudget(timing == OrcChunkTiming.AtDrain ? 0 : threads));
    private readonly ConcurrentQueue<Work> _waiting = new(); // chunks given, oldest first, not taken by a drain yet
    private readonly int _cap = 4 * threads;
    private int _count, _submitted;

    /// <summary>The chunks given that no drain (or a stream past the cap) has taken yet, done or not (for tests).</summary>
    public int Waiting => Volatile.Read(ref _count);

    /// <summary>The chunks given (for tests).</summary>
    public int Submitted => Volatile.Read(ref _submitted);

    /// <summary>Takes a chunk to compress.</summary>
    public void Submit(OrcChunk chunk)
    {
        Work work = _group.Fork(chunk.Compress);
        chunk.Work = work;
        Interlocked.Increment(ref _submitted);
        if (timing == OrcChunkTiming.AtOnce)
        {
            _group.Join(work);
            return;
        }
        _waiting.Enqueue(work);
        if (Interlocked.Increment(ref _count) > _cap) CompleteOldest();
    }

    /// <summary>The chunk compressed (here, when no one has started it); its failure rethrown.</summary>
    public void Complete(OrcChunk chunk) => _group.Join(chunk.Work!);

    /// <summary>Every chunk given compressed (helping with them here).</summary>
    public void Drain()
    {
        while (CompleteOldest()) { }
    }

    private bool CompleteOldest()
    {
        if (!_waiting.TryDequeue(out Work? work)) return false;
        Interlocked.Decrement(ref _count);
        _group.Join(work);
        return true;
    }
}

/// <summary>
/// A chunk of a stream being compressed: its bytes (a copy: the stream goes on in its buffer) and, once
/// <see cref="IsDone"/>, the chunk as the file takes it (header and bytes). Native memory only.
/// </summary>
internal sealed class OrcChunk : IDisposable
{
    private readonly OrcCompressor _compressor;
    private readonly bool _fastest;
    private readonly NativeBufferWriter _output;
    private NativeBufferWriter? _raw;

    public OrcChunk(OrcCompressor compressor, ReadOnlySpan<byte> block, bool fastest)
    {
        (_compressor, _fastest, RawLength) = (compressor, fastest, block.Length);
        _raw = new NativeBufferWriter(block.Length);
        _raw.Write(block);
        _output = new NativeBufferWriter(OrcCompressor.HeaderBytes + compressor.MaxChunkLength(block.Length));
    }

    /// <summary>The bytes it compresses.</summary>
    public int RawLength { get; }

    /// <summary>Its compression (set when it is given to the pipeline).</summary>
    public Work? Work { get; set; }

    /// <summary>Whether it is compressed.</summary>
    public bool IsDone => Work!.IsDone;

    /// <summary>The chunk as the file takes it (once done).</summary>
    public ReadOnlySpan<byte> Output => _output.WrittenSpan;

    /// <summary>The native memory it holds, about (its bytes until compressed, and room for the chunk).</summary>
    public long HeldBytes => 2L * RawLength + OrcCompressor.HeaderBytes;

    /// <summary>Compresses it (its bytes let go then).</summary>
    public void Compress()
    {
        _compressor.Chunk(_raw!.WrittenSpan, _output, _fastest);
        _raw.Dispose();
        _raw = null;
    }

    /// <summary>Lets it go (its compression done or dropped).</summary>
    public void Dispose()
    {
        _raw?.Dispose();
        _output.Dispose();
    }
}
