using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>How often and how long a commit that lost to another writer is tried again (<c>commit.retry.*</c>).</summary>
internal sealed record RetryPolicy(int Retries, TimeSpan MinWait, TimeSpan MaxWait)
{
    /// <exception cref="IcebergException">A <c>commit.retry.*</c> property is not a whole number.</exception>
    public static RetryPolicy Of(IReadOnlyDictionary<string, string> properties) => new(
        TableProperties.Int(properties, "commit.retry.num-retries") ?? 4,
        TimeSpan.FromMilliseconds(TableProperties.Int(properties, "commit.retry.min-wait-ms") ?? 100),
        TimeSpan.FromMilliseconds(TableProperties.Int(properties, "commit.retry.max-wait-ms") ?? 60_000));

    /// <summary>
    /// After attempt <paramref name="attempt"/> of a commit lost to another writer (the attempt's own files cleaned up):
    /// refuses past the table's retries; else waits (doubling from the least, at most the most, with jitter) and reads
    /// the table again, for the next attempt.
    /// </summary>
    /// <param name="target">The table committed to.</param>
    /// <param name="attempt">The attempt lost, from 1.</param>
    /// <param name="what">What was committed, as the refusal names it (<c>The commit to the table t</c>).</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the wait and the read.</param>
    /// <exception cref="IcebergException">Every attempt the table allows lost.</exception>
    public async ValueTask AfterLossAsync(ICommitTarget target, int attempt, string what, bool async, CancellationToken cancellationToken)
    {
        if (attempt > Retries) throw new IcebergException($"{what} failed {attempt} times: other writers committed first each time.");
        await DualMode.Delay(Backoff.Doubling(attempt, MinWait, MaxWait), async, cancellationToken).ConfigureAwait(false);
        await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
    }
}
