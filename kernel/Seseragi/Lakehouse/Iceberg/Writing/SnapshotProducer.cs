using System.Buffers.Binary;
using System.Security.Cryptography;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// Makes snapshots (format version 2 or 3: row ids assigned, <see cref="RowIds"/>) and commits them to a table: a new snapshot on <c>main</c> whose manifest list
/// holds the new manifests of the files added and the current snapshot's manifests, then made the table's through its
/// <see cref="ICommitTarget"/> (a path's next metadata file created only if no other writer created it first, a
/// catalog's commit); otherwise the table is read again and the snapshot made anew on what it holds now (the new
/// manifests are kept: their entries inherit their sequence numbers), up to <c>commit.retry.num-retries</c> times with
/// waits between <c>commit.retry.min-wait-ms</c> and <c>commit.retry.max-wait-ms</c>. What a snapshot changes comes
/// from a <see cref="SnapshotOperation"/>.
/// </summary>
internal static class SnapshotProducer
{
    /// <summary>
    /// Appends <paramref name="files"/> (paths absolute, under the table's location) as one snapshot (operation
    /// <c>append</c>); with none, nothing is committed.
    /// </summary>
    /// <returns>The snapshot committed, or null when there was nothing to commit.</returns>
    /// <exception cref="IcebergException">The commit failed: other writers committed first every time it was tried, or
    /// the table changed into one this writer does not commit to.</exception>
    public static Snapshot? Append(IWritableFileSystem fileSystem, PathTable table, string location, IReadOnlyList<ContentFile> files,
        IWritableFileSystem? filesStore = null) =>
        DualMode.Sync(AppendAsync(fileSystem, table, location, files, filesStore, async: false, default));

    /// <inheritdoc cref="Append"/>
    public static async ValueTask<Snapshot?> AppendAsync(IWritableFileSystem fileSystem, PathTable table, string location, IReadOnlyList<ContentFile> files,
        IWritableFileSystem? filesStore, bool async, CancellationToken cancellationToken) =>
        files.Count == 0
            ? null
            : await CommitAsync(fileSystem, table, location, new SnapshotChange { Added = files }, filesStore, async, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Commits <paramref name="change"/> to the table at a path (see <see cref="Commit(ICommitTarget, IWritableFileSystem, TableLocations, SnapshotChange)"/>):
    /// its next metadata file created only if no other writer created it first.
    /// </summary>
    /// <param name="fileSystem">The table's storage (rooted at its location).</param>
    /// <param name="table">The table as the change was made on (stays the caller's).</param>
    /// <param name="location">Where the table was opened.</param>
    /// <param name="change">The change.</param>
    /// <param name="filesStore">The storage rooted at <see cref="TableLocations.Root"/>, when the table's properties place
    /// its files outside its location; null for <paramref name="fileSystem"/>.</param>
    public static Snapshot Commit(IWritableFileSystem fileSystem, PathTable table, string location, SnapshotChange change, IWritableFileSystem? filesStore = null) =>
        DualMode.Sync(CommitAsync(fileSystem, table, location, change, filesStore, async: false, default));

    /// <inheritdoc cref="Commit(IWritableFileSystem, PathTable, string, SnapshotChange, IWritableFileSystem?)"/>
    public static async ValueTask<Snapshot> CommitAsync(IWritableFileSystem fileSystem, PathTable table, string location, SnapshotChange change,
        IWritableFileSystem? filesStore, bool async, CancellationToken cancellationToken)
    {
        TableLocations locations = TableLocations.Of(table.Metadata);
        if (filesStore is null && !PathTables.SameLocation(locations.Root, table.Metadata.Location))
            throw new InvalidOperationException($"The table at {location} places its files under {locations.Root}: give the storage rooted there.");
        using var target = new PathTarget(fileSystem, table, location);
        return await CommitAsync(target, filesStore ?? fileSystem, locations, change, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Commits <paramref name="change"/> as one snapshot on <c>main</c> of <paramref name="target"/>, as Java's library
    /// lays it out: the data manifests (a new one of the data files added first, then the current snapshot's in their
    /// order), then the delete manifests (new ones of the delete files added, one per partition spec, first); each
    /// current manifest that holds a removed file rewritten in its place (the removed entries <c>DELETED</c> with their
    /// sequence numbers, the others <c>EXISTING</c>), one with no live file left out.
    /// Each attempt chooses the removed files on the table as it finds it; one another writer beat is made again on the
    /// table as it is then (<c>commit.retry.*</c>), after checking the change still holds there.
    /// </summary>
    /// <param name="target">The table, as the change was made on.</param>
    /// <param name="files">The storage of the table's files, rooted at <see cref="TableLocations.Root"/>.</param>
    /// <param name="locations">Where the table's new files go.</param>
    /// <param name="change">The change.</param>
    /// <returns>The snapshot committed.</returns>
    /// <exception cref="IcebergCommitConflictException">Another writer's commit conflicts with the change (see
    /// <see cref="SnapshotChange"/>): the change is to be made again on the table as it is now.</exception>
    /// <exception cref="IcebergCommitStateUnknownException">Whether the catalog committed is not known: the files written are
    /// kept (they may be the table's).</exception>
    /// <exception cref="IcebergException">The commit failed: other writers committed first every time it was tried, or
    /// the table changed into one this writer does not commit to.</exception>
    public static Snapshot Commit(ICommitTarget target, IWritableFileSystem files, TableLocations locations, SnapshotChange change) =>
        DualMode.Sync(CommitAsync(target, files, locations, change, async: false, default));

    /// <inheritdoc cref="Commit(ICommitTarget, IWritableFileSystem, TableLocations, SnapshotChange)"/>
    /// <param name="target">The table.</param>
    /// <param name="files">The storage of the table's files.</param>
    /// <param name="locations">Where the table's new files go.</param>
    /// <param name="change">What the snapshot changes.</param>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">
    /// Cancels the commit until a snapshot is offered to the table (its files then removed); an offered snapshot is not
    /// cancelled: it either becomes the table's or not.
    /// </param>
    public static async ValueTask<Snapshot> CommitAsync(ICommitTarget target, IWritableFileSystem files, TableLocations locations, SnapshotChange change,
        bool async, CancellationToken cancellationToken)
    {
        TableMetadata m = target.Metadata;
        // The schema the files were written by: the table's, or the one the change's schema change makes current with it.
        TableMetadata written = change.SchemaChange?.WithSchema(m) ?? m;
        IcebergSchema schema = written.CurrentSchema;
        IReadOnlyList<ContentFile> added = change.Added;
        long snapshotId = NewSnapshotId(m);
        string commitId = Guid.NewGuid().ToString();
        string name = target.Name;
        List<string> ours = [], attemptFiles = []; // the commit's manifest of added files; an attempt's list and rewritten manifests
        try
        {
            // The commit's manifests of the data files added: one per partition spec (a file keeps its own: a cherry-picked
            // one may have been written by a spec the table has since replaced).
            List<ManifestFile> addedManifests = [];
            foreach (IGrouping<int, ContentFile> bySpec in added.GroupBy(static f => f.SpecId).OrderBy(static g => g.Key))
            {
                PartitionSpec spec = m.Spec(bySpec.Key);
                List<ContentFile> data = [.. bySpec];
                string location = locations.MetadataFile($"{commitId}-m{ours.Count}.avro");
                ours.Add(locations.Relative(location));
                long manifestLength = await ManifestWriter.WriteManifestAsync(files, locations.Relative(location), written, spec,
                    [.. data.Select(f => new ManifestEntry(EntryStatus.Added, snapshotId, change.AddedDataSequenceNumber, null, f, change.KeepsFirstRowIds))], ManifestContent.Data, m.FormatVersion, async, cancellationToken).ConfigureAwait(false);
                // Its sequence numbers are the snapshot's, set at each attempt (its files' data sequence number the change's, when it gives one).
                addedManifests.Add(new ManifestFile(location, manifestLength, spec.SpecId, ManifestContent.Data, 0, 0, snapshotId,
                    data.Count, 0, 0, data.Sum(static f => f.RecordCount), 0, 0, PartitionSummaries.Of(ManifestWriter.PartitionType(spec, written), data), null));
            }
            // The commit's manifests of the delete files added: one per partition spec (a delete file takes its data file's).
            List<ManifestFile> addedDeleteManifests = [];
            foreach (IGrouping<int, ContentFile> bySpec in change.AddedDeletes.GroupBy(static f => f.SpecId))
            {
                PartitionSpec deleteSpec = m.Spec(bySpec.Key);
                List<ContentFile> deletes = [.. bySpec];
                string location = locations.MetadataFile($"{commitId}-m{ours.Count}.avro");
                ours.Add(locations.Relative(location));
                long manifestLength = await ManifestWriter.WriteManifestAsync(files, locations.Relative(location), written, deleteSpec,
                    [.. deletes.Select(f => new ManifestEntry(EntryStatus.Added, snapshotId, null, null, f))], ManifestContent.Deletes, m.FormatVersion, async, cancellationToken).ConfigureAwait(false);
                addedDeleteManifests.Add(new ManifestFile(location, manifestLength, deleteSpec.SpecId, ManifestContent.Deletes, 0, 0, snapshotId,
                    deletes.Count, 0, 0, deletes.Sum(static f => f.RecordCount), 0, 0, PartitionSummaries.Of(ManifestWriter.PartitionType(deleteSpec, written), deletes), null));
            }
            RetryPolicy retry = RetryPolicy.Of(m.Properties);
            for (int attempt = 1; ; attempt++)
            {
                TableMetadata now = target.Metadata;
                if (now.CurrentSchemaId != m.CurrentSchemaId || now.DefaultSpecId != m.DefaultSpecId)
                    throw new IcebergException($"The table {name} changed its schema or partitioning while this write ran; write again.");
                if (now.FormatVersion != m.FormatVersion)
                    throw new IcebergException($"The table {name} was upgraded to format version {now.FormatVersion} while this write ran; write again.");
                long sequence = change.SequenceNumber ?? now.LastSequenceNumber + 1;
                if (sequence <= now.LastSequenceNumber)
                    throw new IcebergException($"The snapshot's sequence number {sequence} is not above the table {name}'s last one ({now.LastSequenceNumber}).");
                Snapshot? parent = Head(now, change.Branch, name);
                if (parent is not null && parent.ManifestList is null)
                    throw new IcebergException($"The current snapshot of the table {name} lists its manifests inline (format version 1); it cannot be written to.");
                IReadOnlyList<ManifestFile> manifests = parent?.ManifestList is { } list ? await ManifestReader.ReadListAsync(files, locations.Relative(list), async, cancellationToken).ConfigureAwait(false) : [];
                if (attempt > 1) await CommitValidation.ValidateAsync(files, locations, now, change, manifests, name, async, cancellationToken).ConfigureAwait(false);
                if (change.WapId is { } wapId) Wap.CheckNew(now, wapId, name);
                if (change.Check is { } check) await check(now, async, cancellationToken).ConfigureAwait(false);

                // The manifests of this attempt, as Java lists them: the data manifests (the one added first), then the
                // delete manifests (those added first); the current ones kept, rewritten without the removed files, or left out.
                List<ManifestFile> listed = [.. addedManifests.Select(a => a with { SequenceNumber = sequence, MinSequenceNumber = change.AddedDataSequenceNumber ?? sequence })];
                List<ManifestFile> deleteManifests = [.. addedDeleteManifests.Select(d => d with { SequenceNumber = sequence, MinSequenceNumber = sequence })];
                List<ContentFile> removed = [], removedDeletes = [];
                int kept = 0, rewritten = 0;
                HashSet<string>? removedPaths = null;
                // The data manifests first: the deletion vectors of the data files they remove go too (Java's dangling DVs).
                foreach (ManifestFile manifest in manifests.OrderBy(static f => f.Content == ManifestContent.Data ? 0 : 1))
                {
                    // A manifest of deleted entries only (removed by an earlier snapshot) is not carried on.
                    if (manifest is { AddedFiles: 0, ExistingFiles: 0 }) continue;
                    bool data = manifest.Content == ManifestContent.Data;
                    List<ManifestFile> into = data ? listed : deleteManifests;
                    // Only version 3 tables hold deletion vectors: a v2 commit reads no delete manifest for them.
                    if (!data && removedPaths is null && removed.Count > 0 && now.FormatVersion >= 3) removedPaths = [.. removed.Select(static f => f.FilePath)];
                    Func<ContentFile, bool>? removes = data ? change.Removes : Dangling(change.RemovesDeletes, removedPaths);
                    if (removes is null)
                    {
                        into.Add(manifest);
                        kept++;
                        continue;
                    }
                    IReadOnlyList<ContentFile> entries = await ManifestReader.ReadEntriesAsync(files, manifest with { Path = locations.Relative(manifest.Path) }, now, async, cancellationToken).ConfigureAwait(false);
                    List<ContentFile> live = [.. entries.Where(static e => e.Status != EntryStatus.Deleted)];
                    List<ContentFile> gone = [.. live.Where(removes)];
                    if (gone.Count == 0)
                    {
                        into.Add(manifest);
                        kept++;
                        continue;
                    }
                    string location = locations.MetadataFile($"{Guid.NewGuid()}-m{rewritten + 1}.avro");
                    attemptFiles.Add(locations.Relative(location));
                    into.Add(await RewriteAsync(files, locations, now, manifest, location, live, gone, snapshotId, sequence, async, cancellationToken).ConfigureAwait(false));
                    (data ? removed : removedDeletes).AddRange(gone);
                    rewritten++;
                }
                listed.AddRange(deleteManifests);
                // Row lineage (v3): the snapshot's first row id is the table's next one as this attempt finds it.
                long? firstRowId = RowIds.First(now), addedRows = RowIds.Assign(listed, firstRowId);
                if (change.Required is { } required && removed.Count < required.Count)
                    throw new IcebergCommitConflictException($"A file this change removes is no longer in the table {name}: another writer removed it.");
                if (change.RequiredDeletes is { } requiredDeletes && removedDeletes.Count < requiredDeletes.Count)
                    throw new IcebergCommitConflictException($"A delete file this change replaces is no longer in the table {name}: another writer removed it.");

                string listLocation = locations.MetadataFile($"snap-{snapshotId}-{attempt}-{commitId}.avro");
                attemptFiles.Add(locations.Relative(listLocation));
                await ManifestWriter.WriteListAsync(files, locations.Relative(listLocation), snapshotId, parent?.SnapshotId, sequence, listed, now.FormatVersion, firstRowId,
                    async, cancellationToken).ConfigureAwait(false);

                long timestamp = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), now.LastUpdatedMs);
                var snapshot = new Snapshot(snapshotId, parent?.SnapshotId, sequence, timestamp, listLocation, null,
                    SnapshotSummary.Of(parent, change, removed, removedDeletes, addedManifests.Count + addedDeleteManifests.Count + rewritten, kept, rewritten),
                    schema.SchemaId, firstRowId, addedRows);
                cancellationToken.ThrowIfCancellationRequested();
                // A staged snapshot is added alone: no ref moves to it.
                TableChange commit = change.SchemaChange is { } evolve
                    ? new TableChange([.. evolve.Updates, new TableUpdate.AddSnapshot(snapshot), .. change.WapId is null ? [TableChange.Moved(now, change.Branch, snapshotId)] : (TableUpdate[])[]],
                        [.. evolve.Requirements, .. TableChange.RefsAsSeen(now, change.Branch)])
                    : change.WapId is null ? TableChange.Snapshot(snapshot, now, change.Branch) : TableChange.Staged(snapshot, now, change.Branch);
                if (change.MinNextRowId is long minNextRowId) commit = commit with { Updates = [.. commit.Updates, new TableUpdate.RaiseNextRowId(minNextRowId)] };
                if (await target.TryCommitAsync(commit, async).ConfigureAwait(false)) return snapshot;
                // Another writer committed first: this attempt's list and rewritten manifests are not the table's.
                foreach (string file in attemptFiles) await files.DeleteAsync(file, async, CancellationToken.None).ConfigureAwait(false);
                attemptFiles.Clear();
                if (attempt > retry.Retries)
                    throw new IcebergException($"The commit to the table {name} failed {attempt} times: other writers committed first each time.");
                await DualMode.Delay(retry.Wait(attempt), async, cancellationToken).ConfigureAwait(false);
                await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception e) when (e is not IcebergCommitStateUnknownException)
        {
            // Nothing of this commit is the table's yet: its manifests and lists go (whatever stopped it, a cancellation too).
            foreach (string file in ours.Concat(attemptFiles)) await files.DeleteAsync(file, async, CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Whether a live delete file goes: one the change removes, or a deletion vector of a data file it removes (Java's
    /// <c>ManifestFilterManager</c> drops such "dangling" vectors in the same commit; position delete files stay).
    /// </summary>
    private static Func<ContentFile, bool>? Dangling(Func<ContentFile, bool>? removes, HashSet<string>? removedPaths) =>
        removedPaths is null ? removes
        : d => removes?.Invoke(d) == true || (DeletionVectorFiles.IsVector(d) && d.ReferencedDataFile is { } referenced && removedPaths.Contains(referenced));

    /// <summary>
    /// A manifest written again without <paramref name="gone"/>: those entries <c>DELETED</c> by this snapshot, the
    /// other live ones <c>EXISTING</c>, each with its sequence numbers and the snapshot that added it.
    /// </summary>
    private static async ValueTask<ManifestFile> RewriteAsync(IWritableFileSystem files, TableLocations locations, TableMetadata m, ManifestFile manifest, string location, List<ContentFile> live, List<ContentFile> gone, long snapshotId, long sequence, bool async, CancellationToken cancellationToken)
    {
        HashSet<ContentFile> removed = new(gone, ReferenceEqualityComparer.Instance);
        List<ManifestEntry> entries = [];
        List<ContentFile> existing = [];
        foreach (ContentFile f in live)
        {
            if (removed.Contains(f))
            {
                entries.Add(new ManifestEntry(EntryStatus.Deleted, snapshotId, f.DataSequenceNumber, f.FileSequenceNumber, f));
                continue;
            }
            entries.Add(new ManifestEntry(EntryStatus.Existing, f.SnapshotId ?? manifest.AddedSnapshotId ?? snapshotId, f.DataSequenceNumber, f.FileSequenceNumber, f));
            existing.Add(f);
        }
        PartitionSpec spec = m.Spec(manifest.SpecId);
        long length = await ManifestWriter.WriteManifestAsync(files, locations.Relative(location), m, spec, entries, manifest.Content, m.FormatVersion, async, cancellationToken).ConfigureAwait(false);
        return new ManifestFile(location, length, manifest.SpecId, manifest.Content, sequence,
            existing.Count == 0 ? sequence : existing.Min(static f => f.DataSequenceNumber), snapshotId,
            0, existing.Count, gone.Count, 0, existing.Sum(static f => f.RecordCount), gone.Sum(static f => f.RecordCount),
            PartitionSummaries.Of(ManifestWriter.PartitionType(spec, m), live), null);
    }

    /// <summary>
    /// The snapshot of <paramref name="branch"/>, which a snapshot committed to it descends from: <c>main</c>'s the current
    /// one (null: the table has none); another branch's must exist and be a branch.
    /// </summary>
    /// <exception cref="IcebergException">The table has no such branch, or it is a tag.</exception>
    internal static Snapshot? Head(TableMetadata m, string branch, string name)
    {
        if (branch == "main") return m.CurrentSnapshot;
        if (!m.Refs.TryGetValue(branch, out SnapshotRef? r))
            throw new IcebergException($"The table {name} has no branch '{branch}' to write to: make it first (Iceberg.CreateBranch).");
        if (r.IsTag) throw new IcebergException($"'{branch}' is a tag of the table {name}, not a branch: a tag names one snapshot, and nothing is written to it.");
        return m.FindSnapshot(r.SnapshotId)
               ?? throw new IcebergException($"The branch '{branch}' of the table {name} names snapshot {r.SnapshotId}, which the table does not keep.");
    }

    /// <summary>A snapshot id none of the table's snapshots has: random, positive.</summary>
    internal static long NewSnapshotId(TableMetadata m)
    {
        Span<byte> bytes = stackalloc byte[8];
        while (true)
        {
            RandomNumberGenerator.Fill(bytes);
            long id = BinaryPrimitives.ReadInt64LittleEndian(bytes) & long.MaxValue;
            if (id != 0 && m.FindSnapshot(id) is null) return id;
        }
    }
}

/// <summary>
/// What a snapshot changes: the data files it adds, the live data files it removes (chosen on the table as each attempt
/// of the commit finds it), and what makes a later attempt (another writer committed first) a conflict.
/// </summary>
internal sealed record SnapshotChange
{
    /// <summary>The operation the summary names; null: <c>append</c> when nothing is removed, <c>delete</c> when nothing is added, else <c>overwrite</c>.</summary>
    public string? Operation { get; init; }

    /// <summary>The data files added (paths absolute, under the table's location).</summary>
    public IReadOnlyList<ContentFile> Added { get; init; } = [];

    /// <summary>Whether a live data file is removed; null: none is.</summary>
    public Func<ContentFile, bool>? Removes { get; init; }

    /// <summary>The delete files added (paths absolute, under the table's location; each of its data files' partition spec and partition).</summary>
    public IReadOnlyList<ContentFile> AddedDeletes { get; init; } = [];

    /// <summary>
    /// Whether a live delete file is removed (one whose rows a delete file added holds again); null: none is. One that
    /// another writer removed meanwhile is not looked for (its rows are deleted either way).
    /// </summary>
    public Func<ContentFile, bool>? RemovesDeletes { get; init; }

    /// <summary>
    /// The delete files <see cref="RemovesDeletes"/> must find (Java's <c>validateDeletedFiles</c>): fewer found is a
    /// conflict. Null: one gone meanwhile is not looked for.
    /// </summary>
    public IReadOnlySet<string>? RequiredDeletes { get; init; }

    /// <summary>
    /// Whether a delete file another writer added since <see cref="BaseSnapshotId"/> conflicts with the change (Java's
    /// <c>validateNoConflictingDeleteFiles</c>); null: none does.
    /// </summary>
    public Func<ContentFile, bool>? ConflictsWithDeletes { get; init; }

    /// <summary>
    /// The data files whose rows <see cref="AddedDeletes"/> delete by position: another writer having removed one since
    /// <see cref="BaseSnapshotId"/> is a conflict (Java's <c>validateDataFilesExist</c>). Null: none.
    /// </summary>
    public IReadOnlySet<string>? MustExist { get; init; }

    /// <summary>
    /// The files <see cref="Removes"/> must find (the change read them): fewer found, or a delete file another writer
    /// added since <see cref="BaseSnapshotId"/>, is a conflict. Null when the change read nothing.
    /// </summary>
    public IReadOnlySet<string>? Required { get; init; }

    /// <summary>The snapshot the change was made on (null: the table had none).</summary>
    public long? BaseSnapshotId { get; init; }

    /// <summary>
    /// The data files <see cref="AddedDeletes"/> add deletion vectors for: another writer having added one for any of
    /// them since <see cref="BaseSnapshotId"/> is a conflict (a data file has at most one; Java's <c>validateAddedDVs</c>).
    /// Null: none.
    /// </summary>
    public IReadOnlySet<string>? VectorsFor { get; init; }

    /// <summary>Whether a data file another writer added since <see cref="BaseSnapshotId"/> conflicts with the change; null: none does.</summary>
    public Func<ContentFile, bool>? ConflictsWith { get; init; }

    /// <summary>
    /// The data sequence number of the data files added (Java's <c>RewriteFiles.dataSequenceNumber</c>): a rewrite's
    /// files keep the sequence number of the snapshot it read, so that the delete files committed after it (equality
    /// deletes) still apply to their rows; null for the new snapshot's. With one, only position delete files that may
    /// delete rows of a removed file conflict (<see cref="ConflictsWithDeletes"/>), not every delete file added.
    /// </summary>
    public long? AddedDataSequenceNumber { get; init; }

    /// <summary>
    /// The schema change committed with the snapshot (one commit: a write that evolves the table's schema); its files
    /// were written by the schema it makes current. Null: none.
    /// </summary>
    public TableChange? SchemaChange { get; init; }

    /// <summary>Whether the summary says the partitions of the files added were replaced (<c>replace-partitions</c>).</summary>
    public bool ReplacePartitions { get; init; }

    /// <summary>
    /// The branch the snapshot is committed to (its parent the branch's snapshot; <c>main</c>'s makes it the table's
    /// current one); a branch other than <c>main</c> exists already.
    /// </summary>
    public string Branch { get; init; } = "main";

    /// <summary>
    /// The id of write-audit-publish under which the snapshot is staged (Java's <c>stageOnly</c>, Spark's <c>spark.wap.id</c>):
    /// added to the table with <c>wap.id</c> in its summary, its parent <see cref="Branch"/>'s snapshot, but no ref moved
    /// to it (<see cref="CherryPick"/> publishes it). No snapshot of the table may have the id already (staged or
    /// published). Null: the snapshot is committed to <see cref="Branch"/>.
    /// </summary>
    public string? WapId { get; init; }

    /// <summary>
    /// The snapshot's sequence number (above the table's last one): a Delta table's Iceberg metadata takes the Delta
    /// version, as Delta's converter does. Null: the table's last one plus one.
    /// </summary>
    public long? SequenceNumber { get; init; }

    /// <summary>
    /// Whether the data files added keep their own first row ids (<see cref="ContentFile.FirstRowId"/>, written in their
    /// entries) instead of inheriting the manifest's: a Delta table's files keep their Delta row ids. The manifest still
    /// takes a range of row ids from the snapshot's, as Java's library assigns them.
    /// </summary>
    public bool KeepsFirstRowIds { get; init; }

    /// <summary>The least next row id the commit leaves the table (format version 3; a Delta table's row id high water mark plus one). Null: none.</summary>
    public long? MinNextRowId { get; init; }

    /// <summary>Further members of the summary, after its operation (a cherry-pick's <c>source-snapshot-id</c>, <c>published-wap-id</c>).</summary>
    public IReadOnlyList<KeyValuePair<string, string>> SummaryProperties { get; init; } = [];

    /// <summary>
    /// Checks the change on the table as each attempt of the commit finds it, the first one too (a cherry-pick's rules):
    /// throws when it does not hold there. Null: none.
    /// </summary>
    public Func<TableMetadata, bool, CancellationToken, ValueTask>? Check { get; init; }
}
