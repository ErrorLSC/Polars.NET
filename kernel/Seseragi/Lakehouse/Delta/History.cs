using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>One commit of a table's history.</summary>
/// <param name="Version">The version.</param>
/// <param name="Timestamp">When it was committed, as the protocol defines it (in-commit timestamp, else file time).</param>
/// <param name="CommitInfo">Its provenance (operation, parameters, metrics), when the writer recorded one.</param>
public sealed record HistoryEntry(long Version, DateTimeOffset Timestamp, CommitInfoAction? CommitInfo);

/// <summary>The commits of a table, newest first, as far back as the log still holds them.</summary>
public static class History
{
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="limit">The number of newest commits; 0 for all.</param>
    public static List<HistoryEntry> Read(IFileSystem fileSystem, int limit = 0) =>
        DualMode.Sync(ReadAsync(fileSystem, limit, async: false, default));

    /// <inheritdoc cref="Read"/>
    public static async ValueTask<List<HistoryEntry>> ReadAsync(IFileSystem fileSystem, int limit, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        if (limit < 0) throw new ArgumentOutOfRangeException(nameof(limit), "The limit cannot be negative.");
        CommitTimeline timeline = await CommitTimeline.LoadAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
        List<HistoryEntry> entries = [];
        for (long version = timeline.LatestVersion; version >= timeline.EarliestVersion; version--)
        {
            if (limit > 0 && entries.Count == limit) break;
            // The commit file the timeline lists (for a catalog-managed table, a ratified commit not yet published too).
            if ((await ActionParser.ParseFileAsync(fileSystem, timeline.PathOf(version), async, cancellationToken).ConfigureAwait(false)) is not { } actions) continue; // only a checkpoint left for it
            CommitInfoAction? info = actions.OfType<CommitInfoAction>().FirstOrDefault();
            entries.Add(new HistoryEntry(version, await timeline.TimestampOfAsync(version, async, cancellationToken).ConfigureAwait(false), info));
        }
        return entries;
    }
}
