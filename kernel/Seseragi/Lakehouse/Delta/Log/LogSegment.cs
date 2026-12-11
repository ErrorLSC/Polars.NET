using System.Text.Json;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta.Log;

/// <summary>
/// The log files that together give the state of a table at one version: at most one checkpoint, and the commits
/// after it up to the version.
/// </summary>
internal sealed class LogSegment
{
    /// <summary>The version the segment ends at.</summary>
    public required long Version { get; init; }
    /// <summary>The files of the checkpoint the segment starts from; empty when it starts from commit 0.</summary>
    public required IReadOnlyList<LogFile> Checkpoint { get; init; }
    /// <summary>The version of the checkpoint, or -1.</summary>
    public required long CheckpointVersion { get; init; }
    /// <summary>
    /// The commits after the checkpoint, oldest first. A run of them may be replaced by a compacted commit
    /// (<c>N.M.compacted.json</c>) that holds their reconciled actions; the last commit is always its own file.
    /// </summary>
    public required IReadOnlyList<LogFile> Commits { get; init; }
    /// <summary>The modification time of the newest file of the segment.</summary>
    public required DateTimeOffset LastModified { get; init; }

    /// <summary>Finds the segment for the latest version, or for <paramref name="version"/>.</summary>
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="version">The version wanted, or null for the latest.</param>
    /// <param name="useCheckpoints">False to start from commit 0 whatever the checkpoints (tests compare the two).</param>
    public static LogSegment Find(IFileSystem fileSystem, long? version, bool useCheckpoints) =>
        DualMode.Sync(FindAsync(fileSystem, version, useCheckpoints, async: false, default));

    /// <inheritdoc cref="Find"/>
    public static async ValueTask<LogSegment> FindAsync(IFileSystem fileSystem, long? version, bool useCheckpoints, bool async, CancellationToken cancellationToken)
    {
        // A catalog-managed table is what its catalog says: asked once, before listing.
        CatalogLog? log = await CatalogLogAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);

        // The hint lets a long log be listed from its last checkpoint on. It may be stale or missing, and it is of
        // no use for a version before it; then the whole log is listed.
        long? hint = useCheckpoints ? await LastCheckpointVersionAsync(fileSystem, async, cancellationToken).ConfigureAwait(false) : null;
        if (hint is long from && (version is null || version >= from))
        {
            List<LogFile> tail = await ListedAsync(fileSystem, $"{from:D20}", log, async, cancellationToken).ConfigureAwait(false);
            LogSegment? segment = TryBuild(tail, version, useCheckpoints, requireCheckpoint: true, out _);
            if (segment is not null) return segment;
        }

        List<LogFile> all = await ListedAsync(fileSystem, null, log, async, cancellationToken).ConfigureAwait(false);
        return TryBuild(all, version, useCheckpoints, requireCheckpoint: false, out string? error)
            ?? throw (all.Count == 0 || error is null
                ? new DeltaTableNotFoundException("No Delta table found: the log directory holds no commit.")
                : new DeltaException(error));
    }

    /// <summary>The commit files still present in the log, oldest first (for a catalog-managed table, as its catalog has them).</summary>
    public static List<LogFile> ListCommits(IFileSystem fileSystem) => DualMode.Sync(ListCommitsAsync(fileSystem, async: false, default));

    /// <inheritdoc cref="ListCommits"/>
    public static async ValueTask<List<LogFile>> ListCommitsAsync(IFileSystem fileSystem, bool async, CancellationToken cancellationToken)
    {
        CatalogLog? log = await CatalogLogAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
        List<LogFile> commits = await ListedAsync(fileSystem, null, log, async, cancellationToken).ConfigureAwait(false);
        commits.RemoveAll(static f => f.Kind != LogFileKind.Commit);
        commits.Sort(static (a, b) => a.Version.CompareTo(b.Version));
        return commits;
    }

    /// <summary>What the table's managing catalog holds of its log; null when no catalog manages it.</summary>
    private static async ValueTask<CatalogLog?> CatalogLogAsync(IFileSystem fileSystem, bool async, CancellationToken cancellationToken) =>
        CatalogManaged.CatalogOf(fileSystem) is { } catalog ? await catalog.GetLogAsync(async, cancellationToken).ConfigureAwait(false) : null;

    private static async ValueTask<List<LogFile>> ListedAsync(IFileSystem fileSystem, string? startFrom, CatalogLog? log, bool async,
        CancellationToken cancellationToken)
    {
        List<LogFile> listed = await ListLogAsync(fileSystem, startFrom, async, cancellationToken).ConfigureAwait(false);
        return log is null ? listed : CatalogManaged.Apply(listed, log);
    }

    internal static List<LogFile> ListLog(IFileSystem fileSystem, string? startFrom) => DualMode.Sync(ListLogAsync(fileSystem, startFrom, async: false, default));

    /// <inheritdoc cref="ListLog"/>
    internal static async ValueTask<List<LogFile>> ListLogAsync(IFileSystem fileSystem, string? startFrom, bool async, CancellationToken cancellationToken)
    {
        List<LogFile> files = [];
        foreach (FileEntry entry in await fileSystem.ListAsync(LogFile.LogDirectory, startFrom, async, cancellationToken).ConfigureAwait(false))
        {
            if (LogFile.TryParse(entry, out LogFile file)) files.Add(file);
        }
        return files;
    }

    /// <summary>The version the <c>_last_checkpoint</c> hint names; null when there is none or it cannot be read (a corrupt hint is ignored, as the protocol allows).</summary>
    internal static async ValueTask<long?> LastCheckpointVersionAsync(IFileSystem fileSystem, bool async, CancellationToken cancellationToken)
    {
        using FileBytes? bytes = await fileSystem.ReadFileAsync(LogFile.LastCheckpointPath, async, cancellationToken).ConfigureAwait(false);
        if (bytes is null) return null;
        try
        {
            using JsonDocument doc = JsonDocument.Parse(bytes.Memory);
            return doc.RootElement.ValueKind == JsonValueKind.Object
                && doc.RootElement.TryGetProperty("version", out JsonElement v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out long version)
                ? version
                : null;
        }
        catch (JsonException)
        {
            return null; // a corrupt hint is ignored, as the protocol allows
        }
    }

    private static LogSegment? TryBuild(List<LogFile> files, long? version, bool useCheckpoints, bool requireCheckpoint, out string? error)
    {
        error = null;
        var commits = new SortedDictionary<long, LogFile>();
        var compactions = new Dictionary<long, List<LogFile>>();
        var checkpoints = new SortedDictionary<long, List<LogFile>>();
        foreach (LogFile file in files)
        {
            switch (file.Kind)
            {
                case LogFileKind.Commit:
                    commits[file.Version] = file;
                    break;
                case LogFileKind.CompactedCommit:
                    if (!compactions.TryGetValue(file.Version, out List<LogFile>? starting)) compactions[file.Version] = starting = [];
                    starting.Add(file);
                    break;
                case LogFileKind.ClassicCheckpoint or LogFileKind.MultiPartCheckpoint or LogFileKind.V2Checkpoint:
                    if (!checkpoints.TryGetValue(file.Version, out List<LogFile>? list)) checkpoints[file.Version] = list = [];
                    list.Add(file);
                    break;
            }
        }

        // Complete checkpoints, newest first.
        List<(long Version, List<LogFile> Files)> complete = [];
        if (useCheckpoints)
        {
            foreach (var (v, candidates) in checkpoints.Reverse())
            {
                List<LogFile>? chosen = ChooseComplete(candidates);
                if (chosen is not null) complete.Add((v, chosen));
            }
        }

        long latest = -1;
        if (commits.Count > 0) latest = commits.Keys.Max();
        if (complete.Count > 0) latest = Math.Max(latest, complete[0].Version);
        if (latest < 0) return null;

        long target = version ?? latest;
        if (target < 0 || target > latest)
        {
            error = $"Version {target} does not exist; the latest version is {latest}.";
            return null;
        }

        long checkpointVersion = -1;
        List<LogFile> checkpointFiles = [];
        foreach (var (v, chosen) in complete)
        {
            if (v <= target)
            {
                checkpointVersion = v;
                checkpointFiles = chosen;
                break;
            }
        }
        if (requireCheckpoint && checkpointVersion < 0) return null;

        List<LogFile> needed = [];
        for (long v = checkpointVersion + 1; v <= target; v++)
        {
            if (!commits.TryGetValue(v, out LogFile commit))
            {
                error = checkpointVersion < 0 && v == 0
                    ? (checkpoints.Count > 0 && !useCheckpoints
                        ? "The log does not start at version 0: reading it needs a checkpoint, and checkpoints were not used."
                        : $"Version {target} cannot be read: the log starts at version {(commits.Count > 0 ? commits.Keys.Min() : 0)}, and no checkpoint at or before " +
                          $"version {target} is left to start from (older commits were cleaned up)." +
                          (complete.Count > 0 ? $" Versions from {complete[^1].Version} on can be read." : ""))
                    : $"The log is not contiguous: the commit of version {v} is missing.";
                return null;
            }
            needed.Add(commit);
        }
        needed = UseCompactions(needed, compactions, target);

        DateTimeOffset lastModified = needed.Count > 0
            ? needed[^1].Entry.LastModified
            : commits.TryGetValue(target, out LogFile own) ? own.Entry.LastModified : checkpointFiles[0].Entry.LastModified;

        return new LogSegment
        {
            Version = target,
            Checkpoint = checkpointFiles,
            CheckpointVersion = checkpointVersion,
            Commits = needed,
            LastModified = lastModified,
        };
    }

    /// <summary>
    /// Replaces runs of commits by the compacted commits that cover them, taking the longest run at each step. A
    /// compaction is used only when it ends before <paramref name="target"/>: the last commit is read on its own,
    /// because its file time is the time of the snapshot.
    /// </summary>
    private static List<LogFile> UseCompactions(List<LogFile> commits, Dictionary<long, List<LogFile>> compactions, long target)
    {
        if (compactions.Count == 0 || commits.Count == 0) return commits;
        var result = new List<LogFile>(commits.Count);
        long first = commits[0].Version;
        int i = 0;
        while (i < commits.Count)
        {
            long v = commits[i].Version;
            LogFile? best = null;
            if (compactions.TryGetValue(v, out List<LogFile>? starting))
            {
                foreach (LogFile compaction in starting)
                {
                    long end = compaction.EndVersion;
                    if (end > v && end < target && (best is null || end > best.Value.EndVersion)) best = compaction;
                }
            }
            if (best is LogFile chosen)
            {
                result.Add(chosen);
                i = (int)(chosen.EndVersion - first) + 1;
            }
            else
            {
                result.Add(commits[i]);
                i++;
            }
        }
        return result;
    }

    /// <summary>Of the checkpoint files of one version, picks a set that forms a whole checkpoint, or null.</summary>
    internal static List<LogFile>? ChooseComplete(List<LogFile> candidates)
    {
        foreach (LogFile file in candidates)
        {
            if (file.Kind == LogFileKind.V2Checkpoint) return [file];
        }
        foreach (LogFile file in candidates)
        {
            if (file.Kind == LogFileKind.ClassicCheckpoint) return [file];
        }
        // A multi-part checkpoint counts only when every part of one writer's set is there.
        foreach (IGrouping<int, LogFile> group in candidates.Where(f => f.Kind == LogFileKind.MultiPartCheckpoint).GroupBy(f => f.NumParts))
        {
            List<LogFile> parts = [.. group.DistinctBy(f => f.Part).OrderBy(f => f.Part)];
            if (parts.Count == group.Key) return parts;
        }
        return null;
    }
}
