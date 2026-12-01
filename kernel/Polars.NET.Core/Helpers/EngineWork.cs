namespace Polars.NET.Core.Helpers;

/// <summary>
/// The part of a table operation the engine does: its queries run and their rows streamed into files, blocking calls
/// into the engine from start to end. An asynchronous operation runs it on a thread of its own (the engine needs one
/// while it works) and awaits it, so the caller's thread is free meanwhile; a blocking operation runs it in place.
/// </summary>
internal static class EngineWork
{
    /// <summary>
    /// Runs <paramref name="work"/>: on a dedicated thread when <paramref name="async"/>, else on the calling thread. The
    /// work sees <paramref name="cancellationToken"/> and stops between batches when it is cancelled; a token cancelled
    /// already stops it before it starts (what it would have consumed stays the caller's to release).
    /// </summary>
    public static async ValueTask<T> RunAsync<T>(Func<CancellationToken, T> work, bool async, CancellationToken cancellationToken)
    {
        if (!async) return work(cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        // Not given the token: once past the check above the work runs (it sees the token itself), so what it would
        // consume is consumed, or not, as on the calling thread.
        return await Task.Factory.StartNew(() => work(cancellationToken), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)
            .ConfigureAwait(false);
    }
}
