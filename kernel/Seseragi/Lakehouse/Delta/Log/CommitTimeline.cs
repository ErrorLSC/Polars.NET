using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta.Log;

/// <summary>
/// The commit time of every version still in the log. The time of a commit is the modification time of its file,
/// adjusted so that times strictly increase with the version; or, from the version where in-commit timestamps
/// were enabled, the timestamp written inside the commit.
/// </summary>
public sealed class CommitTimeline
{
    /// <summary>The table property that turns in-commit timestamps on.</summary>
    public const string InCommitTimestampsKey = "delta.enableInCommitTimestamps";
    /// <summary>The table property naming the version that turned in-commit timestamps on (absent: from version 0).</summary>
    public const string EnablementVersionKey = "delta.inCommitTimestampEnablementVersion";
    /// <summary>The table property holding the in-commit timestamp of the version that turned them on.</summary>
    public const string EnablementTimestampKey = "delta.inCommitTimestampEnablementTimestamp";

    private readonly IFileSystem _fileSystem;
    private readonly List<LogFile> _commits;
    private readonly long[] _fileTimes; // milliseconds, strictly increasing
    private readonly long _inCommitFrom;  // first version with in-commit timestamps; long.MaxValue when off
    private readonly Dictionary<long, long> _inCommitCache = [];

    private CommitTimeline(IFileSystem fileSystem, List<LogFile> commits, long inCommitFrom)
    {
        _fileSystem = fileSystem;
        _commits = commits;
        _inCommitFrom = inCommitFrom;
        _fileTimes = new long[commits.Count];
        for (int i = 0; i < commits.Count; i++)
        {
            long time = commits[i].Entry.LastModified.ToUnixTimeMilliseconds();
            _fileTimes[i] = i > 0 && time <= _fileTimes[i - 1] ? _fileTimes[i - 1] + 1 : time;
        }
    }

    /// <summary>The earliest version whose commit is still in the log.</summary>
    public long EarliestVersion => _commits[0].Version;

    /// <summary>The latest version.</summary>
    public long LatestVersion => _commits[^1].Version;

    /// <summary>Reads the timeline of a table.</summary>
    /// <exception cref="DeltaTableNotFoundException">The location holds no Delta table.</exception>
    public static CommitTimeline Load(IFileSystem fileSystem) => DualMode.Sync(LoadAsync(fileSystem, async: false, default));

    /// <inheritdoc cref="Load(IFileSystem)"/>
    public static async ValueTask<CommitTimeline> LoadAsync(IFileSystem fileSystem, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);

        List<LogFile> commits = await LogSegment.ListCommitsAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
        if (commits.Count == 0)
            throw new DeltaTableNotFoundException("No Delta table found: the log directory holds no commit.");

        // Keep the contiguous run that ends at the latest version: a gap means older commits were cleaned up.
        int first = commits.Count - 1;
        while (first > 0 && commits[first - 1].Version == commits[first].Version - 1) first--;
        if (first > 0) commits.RemoveRange(0, first);

        return Build(fileSystem, commits, (await Snapshot.LoadHeadAsync(fileSystem, null, async, cancellationToken).ConfigureAwait(false)).Metadata);
    }

    /// <summary>The timeline of a table whose latest metadata is already known.</summary>
    internal static CommitTimeline Load(IFileSystem fileSystem, MetadataAction latestMetadata) =>
        DualMode.Sync(LoadAsync(fileSystem, latestMetadata, async: false, default));

    /// <inheritdoc cref="Load(IFileSystem, MetadataAction)"/>
    internal static async ValueTask<CommitTimeline> LoadAsync(IFileSystem fileSystem, MetadataAction latestMetadata, bool async, CancellationToken cancellationToken)
    {
        List<LogFile> commits = await LogSegment.ListCommitsAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
        if (commits.Count == 0)
            throw new DeltaTableNotFoundException("No Delta table found: the log directory holds no commit.");
        int first = commits.Count - 1;
        while (first > 0 && commits[first - 1].Version == commits[first].Version - 1) first--;
        if (first > 0) commits.RemoveRange(0, first);
        return Build(fileSystem, commits, latestMetadata);
    }

    private static CommitTimeline Build(IFileSystem fileSystem, List<LogFile> commits, MetadataAction latestMetadata)
    {
        long inCommitFrom = long.MaxValue;
        if (latestMetadata.Configuration.TryGetValue(InCommitTimestampsKey, out string? enabled)
            && string.Equals(enabled, "true", StringComparison.OrdinalIgnoreCase))
        {
            // Without an enablement version the feature was on from the table's first commit.
            inCommitFrom = latestMetadata.Configuration.TryGetValue(EnablementVersionKey, out string? v) && long.TryParse(v, out long from)
                ? from
                : 0;
        }

        return new CommitTimeline(fileSystem, commits, inCommitFrom);
    }

    /// <summary>The commit time of a version.</summary>
    /// <exception cref="DeltaException">The commit of the version is not in the log.</exception>
    public DateTimeOffset TimestampOf(long version) => DualMode.Sync(TimestampOfAsync(version, async: false, default));

    /// <inheritdoc cref="TimestampOf"/>
    public async ValueTask<DateTimeOffset> TimestampOfAsync(long version, bool async, CancellationToken cancellationToken) =>
        DateTimeOffset.FromUnixTimeMilliseconds(await MillisAtAsync(IndexOf(version), async, cancellationToken).ConfigureAwait(false));

    /// <summary>The latest version committed at or before a time; the latest version when the time is after it.</summary>
    /// <exception cref="DeltaException">The time is before the earliest commit still in the log.</exception>
    public long VersionAsOf(DateTimeOffset timestamp) => DualMode.Sync(VersionAsOfAsync(timestamp, async: false, default));

    /// <inheritdoc cref="VersionAsOf"/>
    public async ValueTask<long> VersionAsOfAsync(DateTimeOffset timestamp, bool async, CancellationToken cancellationToken) =>
        await VersionAtOrBeforeAsync(timestamp, async, cancellationToken).ConfigureAwait(false)
        ?? throw new DeltaException(
            $"The time {timestamp:O} is before the earliest version still in the log (version {EarliestVersion}, committed at {await TimestampOfAsync(EarliestVersion, async, cancellationToken).ConfigureAwait(false):O}).");

    /// <summary>The latest version committed at or before a time (the latest version when the time is after it), or null when the time is before the earliest commit still in the log.</summary>
    internal async ValueTask<long?> VersionAtOrBeforeAsync(DateTimeOffset timestamp, bool async, CancellationToken cancellationToken)
    {
        long target = timestamp.ToUnixTimeMilliseconds();
        if (await MillisAtAsync(0, async, cancellationToken).ConfigureAwait(false) > target) return null;

        // Times increase with the version, so the answer is the last index whose time is not after the target.
        int low = 0, high = _commits.Count - 1;
        while (low < high)
        {
            int mid = low + (high - low + 1) / 2;
            if (await MillisAtAsync(mid, async, cancellationToken).ConfigureAwait(false) <= target) low = mid;
            else high = mid - 1;
        }
        return _commits[low].Version;
    }

    /// <summary>The earliest version committed at or after a time, or null when the time is after the last commit.</summary>
    public long? VersionAtOrAfter(DateTimeOffset timestamp) => DualMode.Sync(VersionAtOrAfterAsync(timestamp, async: false, default));

    /// <inheritdoc cref="VersionAtOrAfter"/>
    public async ValueTask<long?> VersionAtOrAfterAsync(DateTimeOffset timestamp, bool async, CancellationToken cancellationToken)
    {
        long target = timestamp.ToUnixTimeMilliseconds();
        if (await MillisAtAsync(_commits.Count - 1, async, cancellationToken).ConfigureAwait(false) < target) return null;

        int low = 0, high = _commits.Count - 1;
        while (low < high)
        {
            int mid = low + (high - low) / 2;
            if (await MillisAtAsync(mid, async, cancellationToken).ConfigureAwait(false) >= target) high = mid;
            else low = mid + 1;
        }
        return _commits[low].Version;
    }

    /// <summary>The file of the commit of a version, as the log lists it (a catalog's ratified commit may not be published yet).</summary>
    /// <exception cref="DeltaException">The commit of the version is not in the log.</exception>
    internal string PathOf(long version) => _commits[IndexOf(version)].Entry.Path;

    private int IndexOf(long version)
    {
        long index = version - EarliestVersion;
        if (index < 0 || index >= _commits.Count)
            throw new DeltaException($"The commit of version {version} is not in the log (versions {EarliestVersion} to {LatestVersion} are).");
        return (int)index;
    }

    private async ValueTask<long> MillisAtAsync(int index, bool async, CancellationToken cancellationToken)
    {
        long version = _commits[index].Version;
        if (version < _inCommitFrom) return _fileTimes[index];

        if (_inCommitCache.TryGetValue(version, out long cached)) return cached;
        foreach (DeltaAction action in await ActionParser.ParseFileAsync(_fileSystem, _commits[index].Entry.Path, async, cancellationToken).ConfigureAwait(false)
            ?? throw new DeltaException($"The commit of version {version} disappeared while reading the log."))
        {
            if (action is CommitInfoAction { InCommitTimestamp: long time })
            {
                _inCommitCache[version] = time;
                return time;
            }
        }
        throw new DeltaException($"The commit of version {version} has no in-commit timestamp although the table has them enabled.");
    }
}
