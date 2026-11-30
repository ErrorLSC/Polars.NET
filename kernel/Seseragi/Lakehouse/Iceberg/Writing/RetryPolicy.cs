using System.Globalization;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>How often and how long a commit that lost to another writer is tried again (<c>commit.retry.*</c>).</summary>
internal sealed record RetryPolicy(int Retries, TimeSpan MinWait, TimeSpan MaxWait)
{
    public static RetryPolicy Of(IReadOnlyDictionary<string, string> properties) => new(
        Int(properties, "commit.retry.num-retries", 4),
        TimeSpan.FromMilliseconds(Int(properties, "commit.retry.min-wait-ms", 100)),
        TimeSpan.FromMilliseconds(Int(properties, "commit.retry.max-wait-ms", 60_000)));

    /// <summary>The wait before attempt <paramref name="attempt"/> + 1: doubling from the least, at most the most, with jitter.</summary>
    public TimeSpan Wait(int attempt)
    {
        double ms = Math.Min(MaxWait.TotalMilliseconds, MinWait.TotalMilliseconds * Math.Pow(2, attempt - 1));
        return TimeSpan.FromMilliseconds(ms * (0.5 + Random.Shared.NextDouble() / 2));
    }

    private static int Int(IReadOnlyDictionary<string, string> p, string key, int fallback) =>
        p.TryGetValue(key, out string? v) && int.TryParse(v, NumberStyles.None, CultureInfo.InvariantCulture, out int n) ? n : fallback;
}
