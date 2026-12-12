using System.Globalization;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Lakehouse.Storage;

/// <summary>
/// A file written to an object store in parts. The bytes fill a buffer of one part; a file that fits in it is written
/// with one request at commit (a plain or a conditional upload). Once the buffer overflows, an upload in parts starts
/// (<see cref="ObjectUpload"/>) and every full buffer goes out as a part while the next one fills, a few at a time;
/// the commit sends the rest with the completion. Disposing without a commit cancels the parts in flight and aborts
/// the upload.
/// </summary>
/// <remarks>
/// Every part but the last has the same size (stores such as R2 require it). Beyond <c>maxParts</c> parts the write is
/// refused (S3 and GCS take 10 000). Buffers are native memory from <see cref="NativeMemoryPool"/>, handed to the HTTP
/// requests as they are; the first part's buffer grows as bytes come, so a small file holds little.
/// <para>
/// The parts go up as tasks on the thread pool in either mode (a request's signing and its HTTP completions run there),
/// so a blocking write waits for the pool's workers, as every blocking read or write over a store that is not local
/// does (Seseragi.Files' README, "Datasets and stores"): the one exception to "a blocking wait waits only for work a
/// running thread is doing". Over a remote store on a busy pool, write asynchronously.
/// </para>
/// </remarks>
internal sealed class CloudWriteStream(ObjectStoreClient client, string key, bool createOnly, int partSize, int concurrency, int maxParts)
    : FileWriteStream
{
    private const int FirstBuffer = 64 * 1024;

    private NativeByteBuffer? _buffer; // the part being filled
    private int _filled;
    private ObjectUpload? _upload;
    private readonly List<Task<UploadedPart>> _parts = [];
    private readonly List<Task<UploadedPart>> _running = [];
    private readonly CancellationTokenSource _abort = new();
    private long _bufferBytes, _inFlightBytes; // the part being filled (its buffer), the parts being sent (BufferedBytes)

    public override long BufferedBytes => Volatile.Read(ref _bufferBytes) + Interlocked.Read(ref _inFlightBytes);

    protected override void WriteCore(ReadOnlySpan<byte> buffer)
    {
        while (!buffer.IsEmpty)
        {
            if (_filled == partSize) DualMode.Sync(SendPartAsync(async: false, CancellationToken.None));
            buffer = buffer[Copy(buffer)..];
        }
    }

    protected override async ValueTask WriteCoreAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
    {
        while (!buffer.IsEmpty)
        {
            if (_filled == partSize) await SendPartAsync(async: true, cancellationToken).ConfigureAwait(false);
            buffer = buffer[Copy(buffer.Span)..];
        }
    }

    /// <summary>Copies what fits of <paramref name="source"/> into the part being filled; returns how much.</summary>
    private int Copy(ReadOnlySpan<byte> source)
    {
        int count = Math.Min(source.Length, partSize - _filled);
        int needed = _filled + count;
        if (_buffer is null) _buffer = new NativeByteBuffer(Math.Min(partSize, Math.Max(needed, FirstBuffer)), pooled: true);
        else if (needed > _buffer.Capacity) _buffer.EnsureCapacity(Math.Min(partSize, Math.Max(needed, 2L * _buffer.Capacity))); // keeps the bytes
        Volatile.Write(ref _bufferBytes, _buffer.Capacity);
        source[..count].CopyTo(_buffer.Span[_filled..]);
        _filled = needed;
        return count;
    }

    /// <summary>Sends the full buffer as the next part (starting the upload first), once fewer parts than allowed are in flight.</summary>
    private async ValueTask SendPartAsync(bool async, CancellationToken cancellationToken)
    {
        ThrowIfAPartFailed();
        // The part sent now is followed by one more at least (the bytes that overflowed).
        if (_parts.Count + 2 > maxParts)
        {
            throw new IOException(string.Create(CultureInfo.InvariantCulture,
                $"'{key}' is too large to upload in parts: more than {maxParts} parts of {partSize / 1048576.0:0.##} MiB ({(double)maxParts * partSize / (1L << 30):0.#} GiB)."));
        }
        try
        {
            _upload ??= await client.StartUploadAsync(key, createOnly, async, cancellationToken).ConfigureAwait(false);
        }
        catch (StorageException e)
        {
            throw new IOException(e.Message, e);
        }

        int limit = Math.Max(1, Math.Min(concurrency, _upload.MaxConcurrency));
        _running.RemoveAll(static part => part.IsCompleted);
        while (_running.Count >= limit)
        {
            // The parts go up in parallel on the thread pool (in either mode); a blocking writer waits here for one.
            if (async) await Task.WhenAny(_running).WaitAsync(cancellationToken).ConfigureAwait(false);
            else Task.WaitAny([.. _running], cancellationToken);
            _running.RemoveAll(static part => part.IsCompleted);
        }
        ThrowIfAPartFailed();

        Interlocked.Add(ref _inFlightBytes, _buffer!.Capacity);
        Volatile.Write(ref _bufferBytes, 0);
        // On the thread pool: preparing a request (S3 signs the part's SHA-256, ~17 ms for 10 MiB without SHA
        // instructions) would otherwise run here, on the writer's thread, before the first wait — one part at a time.
        (ObjectUpload upload, int index, NativeByteBuffer buffer, int filled) = (_upload, _parts.Count, _buffer, _filled);
        Task<UploadedPart> part = Task.Run(() => PutAsync(upload, index, buffer, filled));
        _buffer = null;
        _filled = 0;
        _parts.Add(part);
        _running.Add(part);
    }

    /// <summary>Uploads a part, then gives its buffer back to the pool.</summary>
    private async Task<UploadedPart> PutAsync(ObjectUpload upload, int index, NativeByteBuffer buffer, int length)
    {
        try
        {
            return await upload.PutPartAsync(index, buffer.Memory[..length], async: true, _abort.Token).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Add(ref _inFlightBytes, -buffer.Capacity);
            buffer.Release();
        }
    }

    private void ThrowIfAPartFailed()
    {
        foreach (Task<UploadedPart> part in _parts)
        {
            if (part.IsFaulted)
            {
                Exception e = part.Exception!.InnerException!;
                throw new IOException($"Failed to upload a part of '{key}': {e.Message}", e);
            }
        }
    }

    protected override bool CommitCore() => DualMode.Sync(CommitAsync(async: false, CancellationToken.None));

    protected override ValueTask<bool> CommitCoreAsync(CancellationToken cancellationToken) => CommitAsync(async: true, cancellationToken);

    private async ValueTask<bool> CommitAsync(bool async, CancellationToken cancellationToken)
    {
        try
        {
            return _upload is null
                ? await PutWholeAsync(async, cancellationToken).ConfigureAwait(false)
                : await CompleteAsync(async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            ReturnBuffer();
        }
    }

    /// <summary>The whole file in one request.</summary>
    private async ValueTask<bool> PutWholeAsync(bool async, CancellationToken cancellationToken)
    {
        ReadOnlyMemory<byte> content = _buffer is null ? ReadOnlyMemory<byte>.Empty : _buffer.Memory[.._filled];
        try
        {
            if (createOnly) return await client.PutIfAbsentAsync(key, content, async, cancellationToken).ConfigureAwait(false);
            await client.PutAsync(key, content, async, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (StorageException e)
        {
            throw new IOException(e.Message, e);
        }
    }

    /// <summary>Waits for the parts, then completes the upload with the bytes left.</summary>
    private async ValueTask<bool> CompleteAsync(bool async, CancellationToken cancellationToken)
    {
        UploadedPart[] parts;
        try
        {
            Task<UploadedPart[]> all = Task.WhenAll(_parts);
            parts = async ? await all.WaitAsync(cancellationToken).ConfigureAwait(false) : all.GetAwaiter().GetResult();
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            ThrowIfAPartFailed();
            throw;
        }
        try
        {
            ReadOnlyMemory<byte> last = _buffer is null ? ReadOnlyMemory<byte>.Empty : _buffer.Memory[.._filled];
            return await _upload!.CompleteAsync(parts, last, async, cancellationToken).ConfigureAwait(false);
        }
        catch (StorageException e)
        {
            throw new IOException(e.Message, e);
        }
    }

    protected override void Abort() => DualMode.Sync(AbortAsync(async: false));

    protected override ValueTask AbortAsync() => AbortAsync(async: true);

    private async ValueTask AbortAsync(bool async)
    {
        try
        {
            // Parts still in flight finish (cancelled) first: one landing after the abort would stay on the store.
            if (async) await _abort.CancelAsync().ConfigureAwait(false);
            else _abort.Cancel();
            try
            {
                Task all = Task.WhenAll(_parts);
                if (async) await all.ConfigureAwait(false);
                else all.GetAwaiter().GetResult();
            }
            catch (Exception)
            {
                // Failed or cancelled: either way no longer in flight.
            }
            if (_upload is not null) await _upload.AbortAsync(async, CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            Release();
        }
    }

    protected override void Release()
    {
        ReturnBuffer();
        _abort.Dispose();
    }

    private void ReturnBuffer()
    {
        _buffer?.Release();
        _buffer = null;
        _filled = 0;
        Volatile.Write(ref _bufferBytes, 0);
    }
}
