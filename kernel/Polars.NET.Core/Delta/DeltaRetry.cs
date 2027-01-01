using Kaminari.Seseragi.Lakehouse.Delta;

namespace Polars.NET.Core.Delta;

/// <summary>
/// <see cref="ConflictRetry"/> with the attempts that the environment says: <c>POLARS_DELTA_MAX_RETRIES</c> (5 by default).
/// </summary>
internal static class DeltaRetry
{
    private static int MaxAttempts =>
        int.TryParse(Environment.GetEnvironmentVariable("POLARS_DELTA_MAX_RETRIES"), out int n) && n > 0 ? n : ConflictRetry.DefaultAttempts;

    /// <summary>Runs <paramref name="attempt"/>, again where its commit conflicts with another writer's.</summary>
    internal static ValueTask<T> RunAsync<T>(Func<bool, CancellationToken, ValueTask<T>> attempt, bool async, CancellationToken cancellationToken) =>
        ConflictRetry.RunAsync(attempt, MaxAttempts, async, cancellationToken);
}
