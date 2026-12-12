using System.Globalization;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;

/// <summary>The snapshots and refs an expiry removes.</summary>
/// <param name="Snapshots">The snapshots removed.</param>
/// <param name="Refs">The branches and tags removed (too old).</param>
internal sealed record ExpiryPlan(IReadOnlySet<long> Snapshots, IReadOnlyList<string> Refs)
{
    public bool IsEmpty => Snapshots.Count == 0 && Refs.Count == 0;
}

/// <summary>What an expiry did: the snapshots and refs it removed, and the files it deleted.</summary>
internal sealed record ExpiredSnapshots(IReadOnlyList<long> Snapshots, IReadOnlyList<string> Refs, IReadOnlyList<string> Files);

/// <summary>
/// Expires a table's old snapshots, as Iceberg's Java library does (<c>RemoveSnapshots</c>, 1.12, the
/// <c>expire_snapshots</c> procedure): the snapshots no ref keeps are removed by one commit, then the files only they
/// reached are deleted (manifest lists, manifests, data and delete files, statistics files).
/// </summary>
/// <remarks>
/// Which snapshots stay (<see cref="Plan"/>): every branch keeps its head and the ancestors that are younger than the
/// cutoff or among its newest <c>min-snapshots-to-keep</c>, a branch's own settings first (its
/// <c>max-snapshot-age-ms</c> and <c>min-snapshots-to-keep</c> win over the call's), then the call's, then the table's
/// (<c>history.expire.max-snapshot-age-ms</c>, five days; <c>history.expire.min-snapshots-to-keep</c>, one); every tag
/// keeps its snapshot; a ref other than <c>main</c> older than its <c>max-ref-age-ms</c> (else the table's
/// <c>history.expire.max-ref-age-ms</c>, else never) is removed; a snapshot no ref reaches stays while younger than the
/// cutoff. Nothing to remove commits nothing. A table whose <c>gc.enabled</c> is not true is refused, as Java refuses it.
/// </remarks>
internal static class ExpireSnapshots
{
    /// <summary>The age past which snapshots expire when neither the call nor the table says (five days, as Java's).</summary>
    public static readonly TimeSpan DefaultMaxSnapshotAge = TimeSpan.FromDays(5);

    /// <summary>The snapshots and refs <paramref name="m"/> loses at <paramref name="nowMs"/>.</summary>
    /// <param name="m">The table's metadata.</param>
    /// <param name="nowMs">Now (milliseconds since the epoch).</param>
    /// <param name="olderThan">The age past which snapshots expire; null for the table's.</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps; null for the table's.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="retainLast"/> is less than 1, or <paramref name="olderThan"/> is negative.</exception>
    public static ExpiryPlan Plan(TableMetadata m, long nowMs, TimeSpan? olderThan, int? retainLast)
    {
        if (retainLast is < 1)
            throw new ArgumentOutOfRangeException(nameof(retainLast), retainLast, "A branch keeps at least its newest snapshot: retainLast is 1 or more.");
        if (olderThan < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(olderThan), olderThan, "olderThan is an age: zero or more.");
        long cutoff = nowMs - (long)(olderThan ?? Millis(m, "history.expire.max-snapshot-age-ms") ?? DefaultMaxSnapshotAge).TotalMilliseconds;
        int minimum = retainLast ?? (int?)Number(m, "history.expire.min-snapshots-to-keep") ?? 1;
        long maxRefAge = Number(m, "history.expire.max-ref-age-ms") ?? long.MaxValue;

        Dictionary<long, Snapshot> byId = m.Snapshots.ToDictionary(static s => s.SnapshotId);
        List<string> removedRefs = [];
        List<SnapshotRef> kept = [];
        foreach (SnapshotRef r in m.Refs.Values)
        {
            bool keep = r.Name == "main"
                        || byId.TryGetValue(r.SnapshotId, out Snapshot? at) && nowMs - at.TimestampMs <= (r.MaxRefAgeMs ?? maxRefAge);
            if (keep) kept.Add(r);
            else removedRefs.Add(r.Name);
        }

        HashSet<long> retained = [], reached = [];
        foreach (SnapshotRef r in kept)
        {
            if (r.IsTag)
            {
                retained.Add(r.SnapshotId);
                reached.Add(r.SnapshotId);
                continue;
            }
            long branchCutoff = r.MaxSnapshotAgeMs is long age ? nowMs - age : cutoff;
            int branchMinimum = r.MinSnapshotsToKeep ?? minimum;
            int keptHere = 0;
            bool keeping = true;
            for (Snapshot? s = byId.GetValueOrDefault(r.SnapshotId); s is not null; s = s.ParentSnapshotId is long p ? byId.GetValueOrDefault(p) : null)
            {
                reached.Add(s.SnapshotId);
                keeping &= keptHere < branchMinimum || s.TimestampMs >= branchCutoff;
                if (!keeping) continue;
                retained.Add(s.SnapshotId);
                keptHere++;
            }
        }
        // Snapshots no ref reaches (a dropped branch's, a rolled-back main's) stay while young.
        foreach (Snapshot s in m.Snapshots)
        {
            if (!reached.Contains(s.SnapshotId) && s.TimestampMs >= cutoff) retained.Add(s.SnapshotId);
        }
        return new ExpiryPlan(m.Snapshots.Select(static s => s.SnapshotId).Where(id => !retained.Contains(id)).ToHashSet(), removedRefs);
    }

    /// <summary>
    /// Expires the snapshots of the table <paramref name="target"/> holds (see the class): one commit (tried again as
    /// the table's <c>commit.retry.*</c> say when another writer commits first), then the files only the removed
    /// snapshots reached are deleted, best effort, every one tried.
    /// </summary>
    /// <param name="target">The table.</param>
    /// <param name="reader">Reads the table's manifest lists and manifests (by their locations).</param>
    /// <param name="place">Where a file (by its location) is deleted: its store and path there; null when it is out of reach.</param>
    /// <param name="nowMs">Now (milliseconds since the epoch).</param>
    /// <param name="olderThan">The age past which snapshots expire; null for the table's.</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps; null for the table's.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels the expiry until its commit is sent; the files are then deleted whatever it says.</param>
    /// <returns>What was removed; nothing when nothing expired.</returns>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is not true, the commit failed, or files of the
    /// removed snapshots could not be deleted (the snapshots are removed: those files are orphan files now).</exception>
    public static async ValueTask<ExpiredSnapshots> RunAsync(ICommitTarget target, IFileSystem reader, Func<string, (IWritableFileSystem FileSystem, string Path)?> place,
        long nowMs, TimeSpan? olderThan, int? retainLast, bool async, CancellationToken cancellationToken)
    {
        RetryPolicy retry = RetryPolicy.Of(target.Metadata.Properties);
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            RefuseWithoutGc(m, target.Name, "Snapshots of");
            ExpiryPlan plan = Plan(m, nowMs, olderThan, retainLast);
            if (plan.IsEmpty) return new ExpiredSnapshots([], [], []);
            List<string> doomed = await UnreachableAsync(m, plan.Snapshots, reader, async, cancellationToken).ConfigureAwait(false);
            List<TableUpdate> updates = [.. plan.Refs.Select(static r => new TableUpdate.RemoveRef(r))];
            if (plan.Snapshots.Count > 0) updates.Add(new TableUpdate.RemoveSnapshots(plan.Snapshots));
            var change = new TableChange(updates,
                [.. m.Refs.Values.OrderBy(static r => r.Name, StringComparer.Ordinal).Select(static r => new RefRequirement(r.Name, r.SnapshotId))]);
            cancellationToken.ThrowIfCancellationRequested();
            if (await target.TryCommitAsync(change, async).ConfigureAwait(false))
            {
                await DeleteAsync(doomed, place, target.Name, $"The snapshots of the table {target.Name} expired", async, CancellationToken.None).ConfigureAwait(false);
                return new ExpiredSnapshots([.. plan.Snapshots], plan.Refs, doomed);
            }
            if (attempt > retry.Retries)
                throw new IcebergException($"The expiry of snapshots of the table {target.Name} failed {attempt} times: other writers committed first each time.");
            await DualMode.Delay(retry.Wait(attempt), async, cancellationToken).ConfigureAwait(false);
            await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The files only <paramref name="removed"/> reach: their manifest lists, the manifests no kept snapshot lists, the
    /// files those manifests name that no kept snapshot holds (live), and the removed snapshots' statistics files.
    /// </summary>
    internal static async ValueTask<List<string>> UnreachableAsync(TableMetadata m, IReadOnlySet<long> removed, IFileSystem reader, bool async,
        CancellationToken cancellationToken)
    {
        HashSet<string> keptManifests = new(StringComparer.Ordinal), keptLists = new(StringComparer.Ordinal);
        Dictionary<string, ManifestFile> goneManifests = new(StringComparer.Ordinal);
        List<string> goneLists = [];
        List<ManifestFile> kept = [];
        foreach (Snapshot s in m.Snapshots.Where(s => !removed.Contains(s.SnapshotId)))
        {
            if (s.ManifestList is { } list) keptLists.Add(list);
            foreach (ManifestFile manifest in await ManifestsOfAsync(reader, s, async, cancellationToken).ConfigureAwait(false))
            {
                if (keptManifests.Add(manifest.Path)) kept.Add(manifest);
            }
        }
        foreach (Snapshot s in m.Snapshots.Where(s => removed.Contains(s.SnapshotId)))
        {
            if (s.ManifestList is { } list && !keptLists.Contains(list)) goneLists.Add(list);
            foreach (ManifestFile manifest in await ManifestsOfAsync(reader, s, async, cancellationToken).ConfigureAwait(false))
            {
                if (!keptManifests.Contains(manifest.Path)) goneManifests.TryAdd(manifest.Path, manifest);
            }
        }

        HashSet<string> candidates = new(StringComparer.Ordinal);
        foreach (ManifestFile manifest in goneManifests.Values)
        {
            foreach (ContentFile f in await ManifestReader.ReadEntriesAsync(reader, manifest, null, async, cancellationToken).ConfigureAwait(false)) candidates.Add(f.FilePath);
        }
        if (candidates.Count > 0)
        {
            foreach (ManifestFile manifest in kept)
            {
                foreach (ContentFile f in await ManifestReader.ReadEntriesAsync(reader, manifest, null, async, cancellationToken).ConfigureAwait(false))
                {
                    if (f.Status != EntryStatus.Deleted) candidates.Remove(f.FilePath);
                }
                if (candidates.Count == 0) break;
            }
        }

        HashSet<string> keptStatistics = new(m.Statistics.Where(s => !removed.Contains(s.SnapshotId)).Select(static s => s.Path), StringComparer.Ordinal);
        return
        [
            .. candidates.Order(StringComparer.Ordinal), .. goneManifests.Keys.Order(StringComparer.Ordinal), .. goneLists,
            .. m.Statistics.Where(s => removed.Contains(s.SnapshotId) && !keptStatistics.Contains(s.Path)).Select(static s => s.Path).Distinct(StringComparer.Ordinal),
        ];
    }

    /// <summary>The manifests of a snapshot: its list's, or (format version 1) those it names inline.</summary>
    internal static async ValueTask<IReadOnlyList<ManifestFile>> ManifestsOfAsync(IFileSystem reader, Snapshot s, bool async, CancellationToken cancellationToken) =>
        s.ManifestList is { } list ? await ManifestReader.ReadListAsync(reader, list, async, cancellationToken).ConfigureAwait(false)
            : [.. (s.Manifests ?? []).Select(static path => ManifestReader.Inline(path, 0))];

    /// <summary>
    /// Deletes files no metadata reaches any more, best effort, every one tried (a file that is gone already is fine);
    /// <paramref name="cancellationToken"/> stops it between two files (those deleted stay deleted).
    /// </summary>
    /// <exception cref="IcebergException">Files could not be deleted (out of reach, or their deletion failed).</exception>
    internal static async ValueTask DeleteAsync(IReadOnlyList<string> files, Func<string, (IWritableFileSystem FileSystem, string Path)?> place, string table,
        string done, bool async, CancellationToken cancellationToken)
    {
        List<(string File, string Why)> failed = [];
        foreach (string file in files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (place(file) is not var (fileSystem, path))
            {
                failed.Add((file, "it lies outside the storage the table is reached through"));
                continue;
            }
            try
            {
                await fileSystem.DeleteAsync(path, async, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                failed.Add((file, e.Message));
            }
        }
        if (failed.Count == 0) return;
        string shown = string.Join("; ", failed.Take(3).Select(static f => $"'{f.File}': {f.Why}"));
        throw new IcebergException(string.Create(CultureInfo.InvariantCulture,
            $"{done}, but {failed.Count} of the {files.Count} files to delete could not be deleted ({shown}{(failed.Count > 3 ? "; ..." : "")}). They are orphan files "
            + $"of the table {table} now: check that its storage lets these files be deleted, then remove its orphan files."));
    }

    /// <summary>
    /// Refuses a table whose <c>gc.enabled</c> is set to anything but <c>true</c> (any case), as Java's library reads
    /// it (<c>Boolean.parseBoolean</c>: "0", "no" or " true" disable it too).
    /// </summary>
    /// <exception cref="IcebergException">The table's <c>gc.enabled</c> is not true.</exception>
    internal static void RefuseWithoutGc(TableMetadata m, string table, string what)
    {
        if (m.Properties.TryGetValue("gc.enabled", out string? gc) && !gc.Equals("true", StringComparison.OrdinalIgnoreCase))
            throw new IcebergException($"{what} the table {table} are not deleted: its property gc.enabled is '{gc}', which is not true (its files may be "
                                       + "other tables' too, and deleting them could break those). Set gc.enabled to true if no other table uses its files.");
    }

    private static long? Number(TableMetadata m, string key) =>
        m.Properties.TryGetValue(key, out string? v) && long.TryParse(v.Trim(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long n) ? n : null;

    private static TimeSpan? Millis(TableMetadata m, string key) => Number(m, key) is long ms ? TimeSpan.FromMilliseconds(ms) : null;
}
