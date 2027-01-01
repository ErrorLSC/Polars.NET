using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// Runs a whole operation again when its commit conflicts with another writer's: each attempt reads the table anew
/// and plans from it (its files of a failed attempt were already deleted), waiting a random 50-100 ms before the first retry, twice that before each next one (at most
/// 3.2-6.4 s).
/// </summary>
internal static class ConflictRetry
{
    /// <summary>How often an operation is tried, where nothing else is said.</summary>
    public const int DefaultAttempts = 5;

    /// <summary>Runs <paramref name="attempt"/>, again on a commit conflict (see the class).</summary>
    /// <remarks>The waits between attempts are timers, or (<paramref name="async"/> false) block the calling thread.</remarks>
    internal static async ValueTask<T> RunAsync<T>(Func<bool, CancellationToken, ValueTask<T>> attempt, int attempts, bool async, CancellationToken cancellationToken)
    {
        for (int i = 1; ; i++)
        {
            try
            {
                return await attempt(async, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (i < attempts && IsConflict(e))
            {
                TimeSpan wait = Backoff.Doubling(i, TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(6400));
                await DualMode.Delay(wait, async, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool IsConflict(Exception e) =>
        e is DeltaCommitConflictException || e.InnerException is DeltaCommitConflictException;
}
