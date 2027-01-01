using System.Globalization;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>Which files a vacuum considers.</summary>
public enum VacuumMode
{
    /// <summary>
    /// Only files the log names: those removed (with their deletion vectors) and the change data written by the commits
    /// made before the retention, since the ones the last vacuum read; no listing of the storage. Refused, as Spark
    /// refuses it, when commits since the last vacuum are no longer in the log.
    /// </summary>
    Lite,
    /// <summary>Every file under the table, so files no commit ever referenced (failed writes) go too.</summary>
    Full,
}

/// <summary>What a vacuum deleted, or would delete in a dry run.</summary>
/// <param name="Files">The files, relative to the table root.</param>
/// <param name="Bytes">Their total size, when known (a lite vacuum knows the size the log recorded).</param>
/// <param name="DryRun">Whether nothing was deleted.</param>
/// <param name="Directories">Empty directories removed (stores with real directories, full mode).</param>
public sealed record VacuumResult(IReadOnlyList<string> Files, long Bytes, bool DryRun, int Directories = 0);

/// <summary>
/// Deletes data files the table no longer needs: not part of the latest version, and removed longer ago than the
/// retention (<c>delta.deletedFileRetentionDuration</c>, 7 days by default), so time travel within the retention
/// keeps working. Files written more recently than the retention are never deleted, since a writer may be about
/// to commit them. As Spark, a full vacuum also removes directories left without files (not hidden ones). The log
/// itself is not touched (see <see cref="LogCleanup"/>).
/// </summary>
public static class Vacuum
{
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="snapshot">The latest state of the table.</param>
    /// <param name="retention">How long removed files are kept; the table's retention when null.</param>
    /// <param name="enforceRetention">Refuse a retention shorter than the table's (which would break time travel and
    /// may delete files concurrent writers are still committing).</param>
    /// <param name="dryRun">Only report what would be deleted.</param>
    /// <param name="mode">Which files to consider: by default every file under the table, as Spark does.</param>
    /// <param name="now">The current time; the clock when null.</param>
    /// <exception cref="DeltaException">The retention is too short, or the table cannot be written by this kernel.</exception>
    public static VacuumResult Run(
        IWritableFileSystem fileSystem, Snapshot snapshot, TimeSpan? retention = null, bool enforceRetention = true, bool dryRun = false,
        VacuumMode mode = VacuumMode.Full, DateTimeOffset? now = null) =>
        DualMode.Sync(RunAsync(fileSystem, snapshot, retention, enforceRetention, dryRun, mode, now, async: false, default));

    /// <inheritdoc cref="Run"/>
    public static async ValueTask<VacuumResult> RunAsync(IWritableFileSystem fileSystem, Snapshot snapshot, TimeSpan? retention, bool enforceRetention, bool dryRun, VacuumMode mode, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(snapshot);
        // vacuumProtocolCheck: a vacuum is a write, so every writer feature of the table must be understood.
        TableFeatures.EnsureWritable(snapshot.Protocol, snapshot.Metadata);

        TimeSpan tableRetention = Checkpoints.Retention(snapshot.Metadata);
        TimeSpan keep = retention ?? tableRetention;
        if (keep < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(retention), "The retention cannot be negative.");
        if (enforceRetention && keep < tableRetention)
            throw new DeltaException(
                $"A retention of {keep.TotalHours:0.##} hours is shorter than the table's {tableRetention.TotalHours:0.##} hours " +
                $"({Checkpoints.TombstoneRetentionKey}). It would break time travel and may delete files of writes still in progress. " +
                "Turn the retention check off to do it anyway.");
        DateTimeOffset clock = now ?? DateTimeOffset.UtcNow;
        long cutoff = (clock - keep).ToUnixTimeMilliseconds();

        // Everything the latest version and unexpired removes still point at (a remove without a time has expired: Spark
        // reads it as time 0).
        HashSet<string> referenced = new(StringComparer.Ordinal);
        foreach (AddAction file in snapshot.Files) Reference(referenced, file.DecodedPath, file.DeletionVector);
        foreach (RemoveAction removed in snapshot.Tombstones)
        {
            if ((removed.DeletionTimestamp ?? 0) >= cutoff)
                Reference(referenced, Uri.UnescapeDataString(removed.Path), removed.DeletionVector);
        }

        List<(string Path, long Size)> victims = [];
        long? lastOutsideRetention = null;
        if (mode == VacuumMode.Full)
        {
            bool icebergMetadata = IcebergCompat.UniformIceberg(snapshot.Metadata.Configuration);
            foreach (FileEntry entry in await fileSystem.ListAllAsync("", async, cancellationToken).ConfigureAwait(false))
            {
                if (IsHidden(entry.Path, snapshot.PartitionColumns, icebergMetadata) || referenced.Contains(entry.Path)) continue;
                if (entry.LastModified.ToUnixTimeMilliseconds() >= cutoff) continue; // maybe a write about to commit
                victims.Add((entry.Path, entry.Size));
            }
        }
        else
        {
            // As Spark: the files a lite vacuum deletes are those removed by the commits made before the retention
            // (since the last vacuum's), as their actions name them.
            CommitTimeline timeline = await CommitTimeline.LoadAsync(fileSystem, snapshot.Metadata, async, cancellationToken).ConfigureAwait(false);
            lastOutsideRetention = await timeline.VersionAtOrBeforeAsync(DateTimeOffset.FromUnixTimeMilliseconds(cutoff), async, cancellationToken).ConfigureAwait(false);
            if (lastOutsideRetention is long end)
            {
                long? lastVacuumed = await LastVacuumedAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
                if (timeline.EarliestVersion != 0 && !(lastVacuumed >= timeline.EarliestVersion))
                    throw new DeltaException(
                        "VACUUM LITE cannot delete all eligible files as some files are not referenced by the Delta log: the log starts at " +
                        $"version {timeline.EarliestVersion}, and no vacuum recorded how far it read the log since then. Please run VACUUM FULL.");
                long start = Math.Min(snapshot.Version, lastVacuumed + 1 ?? timeline.EarliestVersion);
                HashSet<string> seen = new(StringComparer.Ordinal);
                // Each commit where the timeline has it: a catalog's ratified commits not yet published are read too.
                for (long version = start; version <= end; version++)
                {
                    if (await ActionParser.ParseFileAsync(fileSystem, timeline.PathOf(version), async, cancellationToken).ConfigureAwait(false) is not { } actions) continue;
                    foreach (DeltaAction action in actions)
                    {
                        (string Path, long Size, DeletionVectorDescriptor? Vector)? removed = action switch
                        {
                            RemoveAction r => (r.Path, r.Size ?? 0, r.DeletionVector),
                            CdcAction c => (c.Path, c.Size, null),
                            _ => null,
                        };
                        if (removed is not var (encoded, size, vector)) continue;
                        string path = Uri.UnescapeDataString(encoded);
                        if (!IsInside(path)) continue;
                        if (!referenced.Contains(path) && seen.Add(path) && await fileSystem.ExistsAsync(path, async, cancellationToken).ConfigureAwait(false)) victims.Add((path, size));
                        if (VectorFile(vector) is string file && !referenced.Contains(file) && seen.Add(file) && await fileSystem.ExistsAsync(file, async, cancellationToken).ConfigureAwait(false))
                            victims.Add((file, 0));
                    }
                }
            }
        }
        victims.Sort(static (a, b) => string.CompareOrdinal(a.Path, b.Path));
        long bytes = victims.Sum(v => v.Size);
        if (dryRun) return new VacuumResult([.. victims.Select(v => v.Path)], bytes, DryRun: true);
        // Directories that hold no file (any more): deepest first, so a parent empties after its children.
        string[] emptyCandidates = mode == VacuumMode.Full
            ? [.. fileSystem.ListDirectories("").Where(d => !IsHidden(d, snapshot.PartitionColumns, IcebergCompat.UniformIceberg(snapshot.Metadata.Configuration)))
                .OrderByDescending(d => d.Count(c => c == '/')).ThenBy(d => d, StringComparer.Ordinal)]
            : [];
        if (victims.Count == 0)
        {
            int emptied = emptyCandidates.Count(fileSystem.DeleteDirectoryIfEmpty);
            await RecordAsync(fileSystem, lastOutsideRetention, async, cancellationToken).ConfigureAwait(false);
            return new VacuumResult([], 0, DryRun: false, emptied);
        }

        // As Spark: a commit before and after, without actions, so the history shows the vacuum.
        static string Millis(TimeSpan t) => ((long)t.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);
        await Transaction.Start(fileSystem, snapshot, "VACUUM START")
            .WithParameter("retentionCheckEnabled", enforceRetention ? "true" : "false")
            .WithParameter("specifiedRetentionMillis", Millis(keep))
            .WithParameter("defaultRetentionMillis", Millis(tableRetention))
            .WithMetric("numFilesToDelete", victims.Count)
            .WithMetric("sizeOfDataToDelete", bytes)
            .CommitAsync(clock, async, cancellationToken).ConfigureAwait(false);

        var deleted = new List<string>(victims.Count);
        long deletedBytes = 0;
        foreach (var (path, size) in victims)
        {
            if (!(await fileSystem.DeleteAsync(path, async, cancellationToken).ConfigureAwait(false))) continue;
            deleted.Add(path);
            deletedBytes += size;
        }

        int directories = emptyCandidates.Count(fileSystem.DeleteDirectoryIfEmpty);

        // (The files are gone: where the table was altered meanwhile, that is told of the table as it is now.)
        Snapshot? known = snapshot;
        await ConflictRetry.RunAsync(async (async, ct) =>
        {
            Snapshot table = known ?? await Snapshot.LoadAsync(fileSystem, null, async, ct).ConfigureAwait(false);
            known = null;
            return await Transaction.Start(fileSystem, table, "VACUUM END")
                .WithParameter("status", "COMPLETED")
                .WithMetric("numDeletedFiles", deleted.Count)
                .WithMetric("numVacuumedDirectories", directories)
                .CommitAsync(clock, async, ct).ConfigureAwait(false);
        }, ConflictRetry.DefaultAttempts, async, cancellationToken).ConfigureAwait(false);
        await RecordAsync(fileSystem, lastOutsideRetention, async, cancellationToken).ConfigureAwait(false);
        return new VacuumResult(deleted, deletedBytes, DryRun: false, directories);
    }

    /// <summary>Where Spark keeps how far the last vacuum read the log (<c>latestCommitVersionOutsideOfRetentionWindow</c>).</summary>
    internal const string LastVacuumInfoPath = $"{LogFile.LogDirectory}/_last_vacuum_info";

    /// <summary>The last commit before the retention that the last vacuum read; null when none is recorded (a full vacuum records none) or the record is unreadable.</summary>
    private static async ValueTask<long?> LastVacuumedAsync(IFileSystem fileSystem, bool async, CancellationToken cancellationToken)
    {
        using FileBytes? bytes = await fileSystem.ReadFileAsync(LastVacuumInfoPath, async, cancellationToken).ConfigureAwait(false);
        if (bytes is null) return null;
        return Version(bytes.Memory.Span);

        static long? Version(ReadOnlySpan<byte> json)
        {
            try
            {
                Span<JsonSlot> f = stackalloc JsonSlot[1];
                return JsonFields.TryObject(json, LastVacuumNames, f) && JsonFields.TryInt64(json, f[0], out long version) ? version : null;
            }
            catch (JsonSyntaxException)
            {
                return null; // as Spark: a corrupt record is none
            }
        }
    }

    private static readonly byte[][] LastVacuumNames = JsonFields.Names("latestCommitVersionOutsideOfRetentionWindow");

    /// <summary>Records how far this vacuum read the log, as Spark does after every vacuum (a full vacuum: nothing).</summary>
    private static ValueTask RecordAsync(IWritableFileSystem fileSystem, long? lastOutsideRetention, bool async, CancellationToken cancellationToken) =>
        fileSystem.OverwriteAsync(LastVacuumInfoPath, lastOutsideRetention is long version
            ? Encoding.UTF8.GetBytes(string.Create(CultureInfo.InvariantCulture, $"{{\"latestCommitVersionOutsideOfRetentionWindow\":{version}}}"))
            : "{}"u8.ToArray(), async, cancellationToken);

    private static void Reference(HashSet<string> referenced, string path, DeletionVectorDescriptor? vector)
    {
        referenced.Add(path);
        if (VectorFile(vector) is string file) referenced.Add(file);
    }

    /// <summary>The table-relative file of a deletion vector stored in a file under the table (storage type u).</summary>
    private static string? VectorFile(DeletionVectorDescriptor? vector) =>
        vector is { StorageType: "u" } ? vector.FilePath() : null;

    /// <summary>
    /// A path under the table root: not an absolute one pointing elsewhere (a shallow clone's files are the source's,
    /// <c>file:/dir/f</c> as Spark writes a local one).
    /// </summary>
    private static bool IsInside(string path) => !StorageLocations.IsAbsolute(path);

    /// <summary>
    /// Files a vacuum never touches, as Spark's <c>isHiddenDirectory</c> judges every directory and file name of a path:
    /// a name starting with <c>_</c> or <c>.</c> (the log among them), except change data (<c>_change_data</c>), indexes
    /// (<c>_delta_index</c>) and partition directories (<c>partitionColumn=</c>); and, on a UniForm Iceberg table, the
    /// Iceberg metadata (<c>metadata</c>).
    /// </summary>
    internal static bool IsHidden(string path, IReadOnlyList<string> partitionColumns, bool icebergMetadata)
    {
        foreach (string name in path.Split('/'))
        {
            if (icebergMetadata && name == "metadata") return true;
            if (name.Length == 0 || name[0] is not ('_' or '.')) continue;
            if (name.StartsWith("_delta_index", StringComparison.Ordinal) || name.StartsWith("_change_data", StringComparison.Ordinal)) continue;
            if (partitionColumns.Any(c => name.StartsWith(c + "=", StringComparison.Ordinal))) continue;
            return true;
        }
        return false;
    }

}
