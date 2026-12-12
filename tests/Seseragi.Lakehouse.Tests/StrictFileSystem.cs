using System.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// A file system that holds its callers to one mode: every call must come with <c>async</c> equal to
/// <paramref name="asynchronous"/>, or it fails naming the call. Asynchronous calls really yield before they are
/// served, so a caller that blocks on one (instead of awaiting it) is caught too: in a blocking operation a task that
/// did not complete at once is a wait on the thread pool.
/// </summary>
internal sealed class StrictFileSystem(IWritableFileSystem inner, bool asynchronous) : ForwardingFileSystem(inner)
{
    /// <summary>The calls served, in order (their names).</summary>
    public List<string> Calls { get; } = [];

    private async ValueTask Check(string call, bool async)
    {
        if (async != asynchronous)
            throw new InvalidOperationException($"{call} was called {(async ? "asynchronously" : "blocking")} in a {(asynchronous ? "asynchronous" : "blocking")} operation.");
        lock (Calls) Calls.Add(call);
        if (async) await Task.Yield();
    }

    public override async ValueTask<IReadOnlyList<FileEntry>> ListAsync(string directory, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        await Check(nameof(ListAsync), async);
        return await base.ListAsync(directory, startFrom, async, cancellationToken);
    }

    public override async ValueTask<bool> TryReadAllAsync(string path, IBufferWriter<byte> into, bool async, CancellationToken cancellationToken)
    {
        await Check(nameof(TryReadAllAsync), async);
        return await base.TryReadAllAsync(path, into, async, cancellationToken);
    }

    public override async ValueTask<FileRead?> ReadRangeAsync(string path, long offset, Memory<byte> destination, string? version, bool async,
        CancellationToken cancellationToken)
    {
        await Check(nameof(ReadRangeAsync), async);
        return await base.ReadRangeAsync(path, offset, destination, version, async, cancellationToken);
    }

    public override async ValueTask<bool> TryCreateAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        await Check(nameof(TryCreateAsync), async);
        return await base.TryCreateAsync(path, content, async, cancellationToken);
    }

    public override async ValueTask OverwriteAsync(string path, ReadOnlyMemory<byte> content, bool async, CancellationToken cancellationToken)
    {
        await Check(nameof(OverwriteAsync), async);
        await base.OverwriteAsync(path, content, async, cancellationToken);
    }

    public override async ValueTask<bool> DeleteAsync(string path, bool async, CancellationToken cancellationToken)
    {
        await Check(nameof(DeleteAsync), async);
        return await base.DeleteAsync(path, async, cancellationToken);
    }

    public override async ValueTask<IReadOnlyList<FileEntry>> ListAllAsync(string directory, bool async, CancellationToken cancellationToken)
    {
        await Check(nameof(ListAllAsync), async);
        return await base.ListAllAsync(directory, async, cancellationToken);
    }

    public override async ValueTask<FileTail?> ReadTailAsync(string path, int length, bool async, CancellationToken cancellationToken)
    {
        await Check(nameof(ReadTailAsync), async);
        return await base.ReadTailAsync(path, length, async, cancellationToken);
    }
}
