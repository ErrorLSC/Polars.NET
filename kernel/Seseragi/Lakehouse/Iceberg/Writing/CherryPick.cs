using System.Globalization;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>The snapshot summary members of write-audit-publish and cherry-picks (Java's <c>WapUtil</c>, <c>SnapshotSummary</c>).</summary>
internal static class Wap
{
    /// <summary>The id a staged snapshot was written under.</summary>
    public const string StagedKey = "wap.id";

    /// <summary>The id of the staged snapshot a cherry-pick published.</summary>
    public const string PublishedKey = "published-wap-id";

    /// <summary>The snapshot a cherry-pick copied.</summary>
    public const string SourceKey = "source-snapshot-id";

    /// <summary>The id <paramref name="s"/> was staged under, or null.</summary>
    public static string? StagedId(Snapshot s) => s.Summary.GetValueOrDefault(StagedKey);

    /// <summary>The id of the staged snapshot <paramref name="s"/> published, or null.</summary>
    public static string? PublishedId(Snapshot s) => s.Summary.GetValueOrDefault(PublishedKey);

    /// <summary>The first snapshot of the table staged under <paramref name="wapId"/> or publishing it, or null.</summary>
    public static Snapshot? Holding(TableMetadata m, string wapId) =>
        m.Snapshots.FirstOrDefault(s => StagedId(s) == wapId || PublishedId(s) == wapId);

    /// <summary>Refuses to stage a snapshot under <paramref name="wapId"/> when a snapshot of the table has it already (staged or published).</summary>
    /// <exception cref="IcebergException">One has.</exception>
    public static void CheckNew(TableMetadata m, string wapId, string name)
    {
        if (Holding(m, wapId) is not { } holding) return;
        // Published: a copy names it, or main reached the staged snapshot itself (a fast-forward).
        HashSet<long> main = [.. CherryPick.Ancestors(m, m.CurrentSnapshot).Select(static s => s.SnapshotId)];
        bool published = m.Snapshots.Any(s => PublishedId(s) == wapId || (StagedId(s) == wapId && main.Contains(s.SnapshotId)));
        throw new IcebergException($"The snapshot {holding.SnapshotId} of the table {name} has the write-audit-publish id '{wapId}' already "
                                   + $"({(published ? "published" : "staged")}): stage this write under another id.");
    }
}

/// <summary>
/// Applies a snapshot's changes to <c>main</c>, as Iceberg's Java library cherry-picks (<c>CherryPickOperation</c>, 1.12;
/// Spark's <c>cherrypick_snapshot</c> and, by its write-audit-publish id, <c>publish_changes</c>). A snapshot whose parent
/// is <c>main</c>'s snapshot (both none on a table without one) is fast-forwarded: <c>main</c> moves to it, whatever its
/// operation, and no snapshot is made. Otherwise only an <c>append</c> and a dynamic partition overwrite
/// (<c>replace-partitions</c>) are applied, as a new snapshot on <c>main</c> that adds the data files the picked one added
/// (each with its own partition spec; new sequence numbers and row ids) and, for the overwrite, removes those it removed;
/// its summary names the snapshot (<c>source-snapshot-id</c>) and the id it was staged under (<c>published-wap-id</c>).
/// Refused: a snapshot in <c>main</c>'s history or picked into it before, one whose write-audit-publish id <c>main</c>'s
/// history holds already (append and overwrite), an overwrite of partitions that a snapshot of <c>main</c> added files to
/// after the overwrite's parent (or whose parent is not in <c>main</c>'s history), and any other operation off
/// <c>main</c>'s snapshot. The rules are checked on the table as every attempt of the commit finds it.
/// </summary>
internal static class CherryPick
{
    /// <summary>Cherry-picks a snapshot onto <c>main</c> (see the class).</summary>
    /// <param name="target">The table.</param>
    /// <param name="files">The storage of the table's files, rooted at <see cref="TableLocations.Root"/> of its metadata.</param>
    /// <param name="snapshotId">The snapshot to pick; null to pick the one staged under <paramref name="wapId"/>.</param>
    /// <param name="wapId">The write-audit-publish id of the snapshot to pick (exactly one snapshot staged under it); null with <paramref name="snapshotId"/>.</param>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels until the commit is sent (the manifests written are then deleted).</param>
    /// <returns><c>main</c>'s snapshot after the commit: the picked one (fast-forward) or the new one.</returns>
    /// <exception cref="IcebergException">The snapshot is not one the rules let onto <c>main</c>, or the commit failed.</exception>
    public static async ValueTask<Snapshot> RunAsync(ICommitTarget target, IWritableFileSystem files, long? snapshotId, string? wapId, bool async,
        CancellationToken cancellationToken)
    {
        if ((snapshotId is null) == (wapId is null)) throw new ArgumentException("A cherry-pick names its snapshot by its id or by its write-audit-publish id.");
        string name = target.Name;
        RetryPolicy retry = RetryPolicy.Of(target.Metadata.Properties);
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            if (m.FormatVersion is not (2 or 3))
                throw new IcebergException($"The table {name} is of format version {m.FormatVersion}; snapshots are cherry-picked here on version 2 and 3 tables.");
            Snapshot picked = snapshotId is long id
                ? m.FindSnapshot(id) ?? throw new IcebergException($"The table {name} keeps no snapshot {id} to cherry-pick (Iceberg.Snapshots lists those it keeps).")
                : Staged(m, wapId!, name);
            Pick pick = Rules(m, picked, name);
            if (!pick.FastForward)
            {
                TableLocations locations = TableLocations.Of(m);
                SnapshotChange change = await ChangeAsync(files, locations, m, picked, pick, name, async, cancellationToken).ConfigureAwait(false);
                try
                {
                    return await SnapshotProducer.CommitAsync(target, files, locations, change, async, cancellationToken).ConfigureAwait(false);
                }
                catch (IcebergCommitConflictException)
                {
                    // Only an overwrite's files can conflict (those it removes gone, or deletes added to them): picking it again would not help.
                    throw new IcebergException($"The snapshot {picked.SnapshotId} replaces data files that main of the table {name} no longer holds as it "
                                               + "read them (another writer removed or changed them since): its overwrite cannot be applied to main. Write "
                                               + "the overwrite again on the table as it is now.");
                }
            }
            cancellationToken.ThrowIfCancellationRequested();
            var forward = new TableChange([TableChange.Moved(m, "main", picked.SnapshotId)], TableChange.RefsAsSeen(m, "main"));
            if (await target.TryCommitAsync(forward, async).ConfigureAwait(false)) return picked;
            if (attempt > retry.Retries)
                throw new IcebergException($"The cherry-pick to the table {name} failed {attempt} times: other writers committed first each time.");
            await DualMode.Delay(retry.Wait(attempt), async, cancellationToken).ConfigureAwait(false);
            await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>How a snapshot goes onto <c>main</c>: fast-forwarded, or applied as a new snapshot (an overwrite's partitions replaced).</summary>
    private readonly record struct Pick(bool FastForward, bool ReplacesPartitions);

    /// <summary>The one snapshot staged under <paramref name="wapId"/> (Spark's <c>publish_changes</c> looks among all the table's snapshots).</summary>
    private static Snapshot Staged(TableMetadata m, string wapId, string name)
    {
        List<Snapshot> staged = [.. m.Snapshots.Where(s => Wap.StagedId(s) == wapId)];
        return staged switch
        {
            [var one] => one,
            [] => throw new IcebergException($"No snapshot of the table {name} is staged under the write-audit-publish id '{wapId}' (Iceberg.Snapshots lists "
                                             + $"each one's {Wap.StagedKey} in its summary)."),
            _ => throw new IcebergException($"{staged.Count} snapshots of the table {name} are staged under the write-audit-publish id '{wapId}' "
                                            + $"({string.Join(", ", staged.Select(static s => s.SnapshotId))}): cherry-pick the one to publish by its id."),
        };
    }

    /// <summary>The rules of a cherry-pick on the table as <paramref name="m"/> holds it (see the class), but the partitions an overwrite replaces.</summary>
    private static Pick Rules(TableMetadata m, Snapshot picked, string name)
    {
        long id = picked.SnapshotId;
        Snapshot? current = m.CurrentSnapshot;
        List<Snapshot> history = Ancestors(m, current);
        if (history.Any(s => s.SnapshotId == id))
            throw new IcebergException($"The snapshot {id} is in the history of main already (the table {name}'s current snapshot or one of its "
                                       + "ancestors): there is nothing to cherry-pick.");
        bool fastForward = picked.ParentSnapshotId == current?.SnapshotId;
        bool replaces = picked.Operation == "overwrite"
                        && bool.TryParse(picked.Summary.GetValueOrDefault("replace-partitions"), out bool replace) && replace;
        if (picked.Operation == "append" || replaces)
        {
            if (Wap.StagedId(picked) is { Length: > 0 } wapId
                && history.FirstOrDefault(s => Wap.StagedId(s) == wapId || Wap.PublishedId(s) == wapId) is { } published)
                throw new IcebergException($"The write-audit-publish id '{wapId}' of the snapshot {id} was published already: main's snapshot "
                                           + $"{published.SnapshotId} holds it, so its changes are in the table {name}.");
        }
        else if (!fastForward)
            throw new IcebergException($"The snapshot {id} of the table {name} ({picked.Operation}) cannot be cherry-picked: main has moved on from "
                                       + $"its parent {Text(picked.ParentSnapshotId)}, and only an append or a dynamic partition overwrite is applied "
                                       + "onto a later snapshot (publish other changes while main is still at their parent).");
        if (!fastForward)
        {
            string source = id.ToString(CultureInfo.InvariantCulture);
            if (history.FirstOrDefault(s => s.Summary.GetValueOrDefault(Wap.SourceKey) == source) is { } copy)
                throw new IcebergException($"The snapshot {id} was cherry-picked into main already: main's snapshot {copy.SnapshotId} of the table "
                                           + $"{name} holds its changes.");
            if (replaces && picked.ParentSnapshotId is long parent && history.All(s => s.SnapshotId != parent))
                throw new IcebergException($"The snapshot {id} overwrites partitions of the snapshot {parent}, which is not in the history of main of "
                                           + $"the table {name}: its overwrite cannot be applied to main.");
        }
        return new Pick(fastForward, replaces);

        static string Text(long? id) => id?.ToString(CultureInfo.InvariantCulture) ?? "(none)";
    }

    /// <summary>The snapshot <paramref name="from"/> and its ancestors, newest first, as far as the table keeps them.</summary>
    internal static List<Snapshot> Ancestors(TableMetadata m, Snapshot? from)
    {
        List<Snapshot> found = [];
        for (Snapshot? s = from; s is not null && found.Count <= m.Snapshots.Count; s = s.ParentSnapshotId is long p ? m.FindSnapshot(p) : null)
            found.Add(s);
        return found;
    }

    /// <summary>
    /// The new snapshot of a picked one that is not fast-forwarded: the data files it added (and for a partition
    /// overwrite, removed), its summary members, and the rules checked again on the table as each attempt finds it.
    /// </summary>
    private static async ValueTask<SnapshotChange> ChangeAsync(IWritableFileSystem files, TableLocations locations, TableMetadata m, Snapshot picked, Pick pick,
        string name, bool async, CancellationToken cancellationToken)
    {
        (List<ContentFile> added, List<ContentFile> removed) = await OwnDataFilesAsync(files, locations, m, picked, async, cancellationToken).ConfigureAwait(false);
        HashSet<string> removedPaths = new(removed.Select(static f => f.FilePath), StringComparer.Ordinal);
        HashSet<string> replaced = pick.ReplacesPartitions ? [.. added.Select(Key)] : [];
        long id = picked.SnapshotId;
        return new SnapshotChange
        {
            Operation = picked.Operation,
            Added = added,
            Removes = removedPaths.Count == 0 ? null : f => removedPaths.Contains(f.FilePath),
            // The files it removed must still be the table's (Java's failMissingDeletePaths).
            Required = removedPaths.Count == 0 ? null : removedPaths,
            BaseSnapshotId = m.CurrentSnapshotId,
            SummaryProperties =
            [
                new(Wap.SourceKey, id.ToString(CultureInfo.InvariantCulture)),
                .. Wap.StagedId(picked) is { Length: > 0 } wapId ? [new KeyValuePair<string, string>(Wap.PublishedKey, wapId)] : (KeyValuePair<string, string>[])[],
            ],
            // Every attempt, the first too: main as it is then (a pick that main's moving made a fast-forward is still applied as a new snapshot).
            Check = async (now, run, token) =>
            {
                Snapshot again = now.FindSnapshot(id) ?? throw new IcebergException($"The snapshot {id} of the table {name} was expired while it was cherry-picked.");
                Rules(now, again, name);
                if (replaced.Count > 0) await CheckReplacedAsync(files, locations, now, again, replaced, name, run, token).ConfigureAwait(false);
            },
        };

        static string Key(ContentFile f) => $"{f.SpecId}\u0002{PartitionKeys.TupleKey(f.Partition)}";
    }

    /// <summary>
    /// Refuses an overwrite of partitions that a snapshot of <c>main</c> after the overwrite's parent added data files to
    /// (Java's <c>validateReplacedPartitions</c>): publishing it would drop their rows.
    /// </summary>
    private static async ValueTask CheckReplacedAsync(IWritableFileSystem files, TableLocations locations, TableMetadata m, Snapshot picked,
        HashSet<string> replaced, string name, bool async, CancellationToken cancellationToken)
    {
        foreach (Snapshot s in Ancestors(m, m.CurrentSnapshot))
        {
            if (s.SnapshotId == picked.ParentSnapshotId) return;
            (List<ContentFile> added, _) = await OwnDataFilesAsync(files, locations, m, s, async, cancellationToken).ConfigureAwait(false);
            if (added.FirstOrDefault(f => replaced.Contains($"{f.SpecId}\u0002{PartitionKeys.TupleKey(f.Partition)}")) is { } changed)
                throw new IcebergException($"The snapshot {picked.SnapshotId} overwrites partitions of the table {name} that main's snapshot {s.SnapshotId} "
                                           + $"added files to since ({changed.FilePath}): publishing it would drop their rows. Write the overwrite again on "
                                           + "the table as it is now.");
        }
    }

    /// <summary>The data files <paramref name="s"/> itself added and removed (its own manifests' entries of its id).</summary>
    private static async ValueTask<(List<ContentFile> Added, List<ContentFile> Removed)> OwnDataFilesAsync(IFileSystem files, TableLocations locations, TableMetadata m, Snapshot s,
        bool async, CancellationToken cancellationToken)
    {
        List<ContentFile> added = [], removed = [];
        if (s.ManifestList is not { } list) return (added, removed);
        foreach (ManifestFile manifest in await ManifestReader.ReadListAsync(files, locations.Relative(list), async, cancellationToken).ConfigureAwait(false))
        {
            if (manifest.Content != ManifestContent.Data || manifest.AddedSnapshotId != s.SnapshotId || manifest is { AddedFiles: 0, DeletedFiles: 0 }) continue;
            foreach (ContentFile f in await ManifestReader.ReadEntriesAsync(files, manifest with { Path = locations.Relative(manifest.Path) }, m, async, cancellationToken)
                         .ConfigureAwait(false))
            {
                if (f.SnapshotId != s.SnapshotId) continue;
                if (f.Status == EntryStatus.Added) added.Add(f);
                else if (f.Status == EntryStatus.Deleted) removed.Add(f);
            }
        }
        return (added, removed);
    }
}
