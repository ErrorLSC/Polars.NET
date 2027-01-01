using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta.Scan;

/// <summary>Which version of a table a query reads at each run: the newest there is then, unless one is named by its number or by a time.</summary>
/// <param name="fileSystem">The table's storage.</param>
/// <param name="version">The version; null for none named.</param>
/// <param name="asOf">The version is the last one committed at or before this time; null for none named.</param>
internal sealed class DeltaVersions(IFileSystem fileSystem, long? version, DateTimeOffset? asOf)
{
    /// <summary>A version as the log was found to have it: one of the same number whose commit is another is of a table made anew in the same place.</summary>
    /// <param name="Version">Its number.</param>
    /// <param name="Written">When its commit was written.</param>
    /// <param name="Size">How long the commit is.</param>
    /// <param name="IsLast">Whether no later look finds another.</param>
    public sealed record Found(long Version, DateTimeOffset Written, long Size, bool IsLast);

    /// <summary>Looks for the version to read; the snapshot is null where that is the one <paramref name="known"/>, for which the log is listed, not read.</summary>
    /// <exception cref="DeltaTableNotFoundException">There is no table.</exception>
    /// <exception cref="DeltaException">There is no such version, or the log is damaged.</exception>
    public async ValueTask<(Found Found, Snapshot? Snapshot)> LookAsync(Found? known, bool async, CancellationToken cancellationToken)
    {
        if (known is { IsLast: true }) return (known, null);
        // (A commit made from now on is no version as of a time that is past.)
        bool isLast = version is not null || asOf < DateTimeOffset.UtcNow;
        long? named = version;
        if (asOf is { } time)
        {
            CommitTimeline timeline = await CommitTimeline.LoadAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
            named = await timeline.VersionAsOfAsync(time, async, cancellationToken).ConfigureAwait(false);
        }
        LogSegment segment = await LogSegment.FindAsync(fileSystem, named, useCheckpoints: true, async, cancellationToken).ConfigureAwait(false);
        Found found = new(segment.Version, segment.LastModified, segment.Commits is [.., var last] ? last.Entry.Size : 0, isLast);
        return found == known ? (known, null) : (found, await Snapshot.LoadSegmentAsync(fileSystem, segment, async, cancellationToken).ConfigureAwait(false));
    }
}
