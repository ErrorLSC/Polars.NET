using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>A table at a path as a write finds it: its metadata, the file read, and that file's JSON (in native memory: dispose it).</summary>
/// <param name="metadata">The metadata.</param>
/// <param name="version">The version of the metadata file (<c>vN.metadata.json</c>).</param>
/// <param name="json">The file's JSON (decompressed); a table with a long history has a large one.</param>
internal sealed class PathTable(TableMetadata metadata, int version, NativeBufferWriter json) : IDisposable
{
    public TableMetadata Metadata { get; } = metadata;

    public int Version { get; } = version;

    /// <summary>The file's JSON.</summary>
    public ReadOnlySpan<byte> Text => json.WrittenSpan;

    public void Dispose() => json.Dispose();
}

/// <summary>
/// Commits to tables at a path (format version 2): a new snapshot on <c>main</c> whose manifest list holds a new
/// manifest of the files added and the current snapshot's manifests, then the next metadata file created only if no
/// other writer created it first; otherwise the table is read again and the snapshot made anew on what it holds now
/// (the manifest is kept: its entries inherit their sequence numbers), up to <c>commit.retry.num-retries</c> times
/// with waits between <c>commit.retry.min-wait-ms</c> and <c>commit.retry.max-wait-ms</c>.
/// </summary>
internal static class PathCommits
{
    /// <summary>The table at the root of <paramref name="fileSystem"/>, checked to be one this writer commits to.</summary>
    /// <param name="fileSystem">The table's storage.</param>
    /// <param name="location">Where the table was opened (its location in the metadata must be this one).</param>
    /// <returns>Null when there is no table; the caller disposes the table.</returns>
    /// <exception cref="IcebergException">The table is not of format version 2, its current metadata file is not a
    /// path table's (<c>vN.metadata.json</c>), or its metadata names another location.</exception>
    public static PathTable? Load(IFileSystem fileSystem, string location)
    {
        TableMetadata metadata;
        string path;
        try
        {
            (metadata, path) = MetadataFiles.Load(fileSystem);
        }
        catch (IcebergTableNotFoundException)
        {
            return null;
        }
        if (metadata.FormatVersion != MetadataJson.FormatVersion)
            throw new IcebergException(metadata.FormatVersion < MetadataJson.FormatVersion
                ? $"The table at {location} is of format version {metadata.FormatVersion}; this writer writes version 2 tables only. Upgrade it in "
                  + "place first (set its property format-version to 2, as Spark's ALTER TABLE ... SET TBLPROPERTIES ('format-version'='2') does: "
                  + "it rewrites no data, and cannot be undone)."
                : $"The table at {location} is of format version {metadata.FormatVersion}; this writer writes version 2 tables only.");
        int version = MetadataFiles.Version(path[(path.LastIndexOf('/') + 1)..])
            ?? throw new IcebergException($"The current metadata file of the table at {location} is '{path}', which a catalog names: write the table "
                                          + "through its catalog, not at its path.");
        if (!SameLocation(metadata.Location, location))
            throw new IcebergException($"The table at {location} names its location '{metadata.Location}' in its metadata; a table is written where its "
                                       + "metadata says it is.");
        return new PathTable(metadata, version, MetadataFiles.Read(fileSystem, path)!);
    }

    /// <summary>Whether a metadata location names the directory a table was opened at (<c>file:</c> forms of a local path alike).</summary>
    internal static bool SameLocation(string metadataLocation, string opened)
    {
        return Plain(metadataLocation) == Plain(opened);

        static string Plain(string location)
        {
            string l = location.Trim().TrimEnd('/');
            if (l.StartsWith("file:", StringComparison.Ordinal)) l = "/" + l["file:".Length..].TrimStart('/');
            return l;
        }
    }

    /// <summary>
    /// Appends <paramref name="files"/> (paths absolute, under the table's location) as one snapshot (operation
    /// <c>append</c>); with none, nothing is committed.
    /// </summary>
    /// <returns>The snapshot committed, or null when there was nothing to commit.</returns>
    /// <exception cref="IcebergException">The commit failed: other writers committed first every time it was tried, or
    /// the table changed into one this writer does not commit to.</exception>
    public static Snapshot? Append(IWritableFileSystem fileSystem, PathTable table, string location, IReadOnlyList<ContentFile> files,
        IWritableFileSystem? filesStore = null) =>
        files.Count == 0 ? null : Commit(fileSystem, table, location, new SnapshotChange { Added = files }, filesStore);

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
    public static Snapshot Commit(IWritableFileSystem fileSystem, PathTable table, string location, SnapshotChange change, IWritableFileSystem? filesStore = null)
    {
        TableLocations locations = TableLocations.Of(table.Metadata);
        if (filesStore is null && !SameLocation(locations.Root, table.Metadata.Location))
            throw new InvalidOperationException($"The table at {location} places its files under {locations.Root}: give the storage rooted there.");
        using var target = new PathTarget(fileSystem, table, location);
        return Commit(target, filesStore ?? fileSystem, locations, change);
    }

    /// <summary>
    /// Commits <paramref name="change"/> as one snapshot on <c>main</c> of <paramref name="target"/>, as Java's library
    /// lays it out: a new manifest of the files added first in the manifest list, then the current snapshot's
    /// manifests in their order, each that holds a removed file rewritten in its place (the removed entries
    /// <c>DELETED</c> with their sequence numbers, the others <c>EXISTING</c>), a manifest with no live file left out.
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
    public static Snapshot Commit(ICommitTarget target, IWritableFileSystem files, TableLocations locations, SnapshotChange change)
    {
        TableMetadata m = target.Metadata;
        IcebergSchema schema = m.CurrentSchema;
        PartitionSpec spec = m.Spec(m.DefaultSpecId);
        IReadOnlyList<ContentFile> added = change.Added;
        long snapshotId = NewSnapshotId(m);
        string commitId = Guid.NewGuid().ToString();
        string name = target.Name;
        List<string> ours = [], attemptFiles = []; // the commit's manifest of added files; an attempt's list and rewritten manifests
        try
        {
            ManifestFile? addedManifest = null;
            if (added.Count > 0)
            {
                string location = locations.MetadataFile($"{commitId}-m0.avro");
                ours.Add(locations.Relative(location));
                long manifestLength = ManifestWriter.WriteManifest(files, locations.Relative(location), schema, spec,
                    [.. added.Select(f => new ManifestEntry(EntryStatus.Added, snapshotId, null, null, f))]);
                // Its sequence numbers are the snapshot's, set at each attempt.
                addedManifest = new ManifestFile(location, manifestLength, spec.SpecId, ManifestContent.Data, 0, 0, snapshotId,
                    added.Count, 0, 0, added.Sum(static f => f.RecordCount), 0, 0, Summaries(spec, schema, added), null);
            }
            RetryPolicy retry = RetryPolicy.Of(m.Properties);
            for (int attempt = 1; ; attempt++)
            {
                TableMetadata now = target.Metadata;
                if (now.CurrentSchemaId != m.CurrentSchemaId || now.DefaultSpecId != m.DefaultSpecId)
                    throw new IcebergException($"The table {name} changed its schema or partitioning while this write ran; write again.");
                long sequence = now.LastSequenceNumber + 1;
                Snapshot? parent = now.CurrentSnapshot;
                if (parent is not null && parent.ManifestList is null)
                    throw new IcebergException($"The current snapshot of the table {name} lists its manifests inline (format version 1); it cannot be written to.");
                IReadOnlyList<ManifestFile> manifests = parent?.ManifestList is { } list ? ManifestReader.ReadList(files, locations.Relative(list)) : [];
                if (attempt > 1) Validate(files, locations, now, change, manifests, name);

                // The manifests of this attempt: the current ones kept, rewritten without the removed files, or left out.
                List<ManifestFile> listed = addedManifest is null ? [] : [addedManifest with { SequenceNumber = sequence, MinSequenceNumber = sequence }];
                List<ContentFile> removed = [];
                int kept = 0, rewritten = 0;
                foreach (ManifestFile manifest in manifests)
                {
                    // A data manifest of deleted entries only (removed by an earlier snapshot) is not carried on.
                    if (manifest.Content == ManifestContent.Data && manifest is { AddedFiles: 0, ExistingFiles: 0 }) continue;
                    if (change.Removes is null || manifest.Content != ManifestContent.Data)
                    {
                        listed.Add(manifest);
                        kept++;
                        continue;
                    }
                    IReadOnlyList<ContentFile> entries = ManifestReader.ReadEntries(files, manifest with { Path = locations.Relative(manifest.Path) });
                    List<ContentFile> live = [.. entries.Where(static e => e.Status != EntryStatus.Deleted)];
                    List<ContentFile> gone = [.. live.Where(change.Removes)];
                    if (gone.Count == 0)
                    {
                        listed.Add(manifest);
                        kept++;
                        continue;
                    }
                    string location = locations.MetadataFile($"{Guid.NewGuid()}-m{rewritten + 1}.avro");
                    attemptFiles.Add(locations.Relative(location));
                    listed.Add(Rewrite(files, locations, now, manifest, location, live, gone, snapshotId, sequence));
                    removed.AddRange(gone);
                    rewritten++;
                }
                if (change.Required is { } required && removed.Count < required.Count)
                    throw new IcebergCommitConflictException($"A file this change removes is no longer in the table {name}: another writer removed it.");

                string listLocation = locations.MetadataFile($"snap-{snapshotId}-{attempt}-{commitId}.avro");
                attemptFiles.Add(locations.Relative(listLocation));
                ManifestWriter.WriteList(files, locations.Relative(listLocation), snapshotId, parent?.SnapshotId, sequence, listed);

                long timestamp = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), now.LastUpdatedMs);
                var snapshot = new Snapshot(snapshotId, parent?.SnapshotId, sequence, timestamp, listLocation, null,
                    Summary(parent, change, removed, (addedManifest is null ? 0 : 1) + rewritten, kept, rewritten), schema.SchemaId, null, null);
                if (target.TryCommit(snapshot)) return snapshot;
                // Another writer committed first: this attempt's list and rewritten manifests are not the table's.
                foreach (string file in attemptFiles) files.Delete(file);
                attemptFiles.Clear();
                if (attempt > retry.Retries)
                    throw new IcebergException($"The commit to the table {name} failed {attempt} times: other writers committed first each time.");
                Thread.Sleep(retry.Wait(attempt));
                target.Refresh();
            }
        }
        catch (Exception e) when (e is not IcebergCommitStateUnknownException)
        {
            // Nothing of this commit is the table's yet: its manifests and lists go.
            foreach (string file in ours.Concat(attemptFiles)) files.Delete(file);
            throw;
        }
    }

    /// <summary>
    /// A manifest written again without <paramref name="gone"/>: those entries <c>DELETED</c> by this snapshot, the
    /// other live ones <c>EXISTING</c>, each with its sequence numbers and the snapshot that added it.
    /// </summary>
    private static ManifestFile Rewrite(IWritableFileSystem files, TableLocations locations, TableMetadata m, ManifestFile manifest, string location,
        List<ContentFile> live, List<ContentFile> gone, long snapshotId, long sequence)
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
        long length = ManifestWriter.WriteManifest(files, locations.Relative(location), m.CurrentSchema, spec, entries);
        return new ManifestFile(location, length, manifest.SpecId, ManifestContent.Data, sequence,
            existing.Count == 0 ? sequence : existing.Min(static f => f.DataSequenceNumber), snapshotId,
            0, existing.Count, gone.Count, 0, existing.Sum(static f => f.RecordCount), gone.Sum(static f => f.RecordCount),
            Summaries(spec, m.CurrentSchema, live), null);
    }

    /// <summary>
    /// Checks <paramref name="change"/> on the table as a later attempt finds it: no data file another writer added
    /// since the change's base conflicts with it, nor any delete file another writer added when the change removes
    /// files it read (their rows might have been deleted meanwhile).
    /// </summary>
    private static void Validate(IFileSystem files, TableLocations locations, TableMetadata now, SnapshotChange change, IReadOnlyList<ManifestFile> manifests,
        string name)
    {
        if (change.ConflictsWith is null && change.Required is null) return;
        // The snapshots committed since the base: the current one's ancestors after it.
        HashSet<long> newer = [];
        for (Snapshot? s = now.CurrentSnapshot; s is not null && s.SnapshotId != change.BaseSnapshotId; s = s.ParentSnapshotId is long p ? now.FindSnapshot(p) : null)
            newer.Add(s.SnapshotId);
        if (newer.Count == 0) return;
        foreach (ManifestFile manifest in manifests)
        {
            if (manifest.AddedSnapshotId is long by && !newer.Contains(by)) continue;
            foreach (ContentFile f in ManifestReader.ReadEntries(files, manifest with { Path = locations.Relative(manifest.Path) }))
            {
                if (f.Status == EntryStatus.Deleted || f.SnapshotId is not long id || !newer.Contains(id)) continue;
                if (f.Content == FileContent.Data && change.ConflictsWith?.Invoke(f) == true)
                    throw new IcebergCommitConflictException($"Another writer added a data file to the table {name} that may hold rows this change "
                                                             + $"is for ({f.FilePath}).");
                if (f.Content != FileContent.Data && change.Required is { Count: > 0 })
                    throw new IcebergCommitConflictException($"Another writer added deletes to the table {name} while this change rewrote its files.");
            }
        }
    }

    internal static int PreviousVersionsMax(TableMetadata m) =>
        m.Properties.TryGetValue("write.metadata.previous-versions-max", out string? v) && int.TryParse(v, NumberStyles.None, CultureInfo.InvariantCulture, out int n)
            ? n
            : MetadataJson.DefaultPreviousVersionsMax;

    /// <summary>A snapshot id none of the table's snapshots has: random, positive.</summary>
    private static long NewSnapshotId(TableMetadata m)
    {
        Span<byte> bytes = stackalloc byte[8];
        while (true)
        {
            RandomNumberGenerator.Fill(bytes);
            long id = BinaryPrimitives.ReadInt64LittleEndian(bytes) & long.MaxValue;
            if (id != 0 && m.FindSnapshot(id) is null) return id;
        }
    }

    /// <summary>
    /// The summary of a snapshot, as Java's library writes it: its operation (<see cref="SnapshotChange.Operation"/>),
    /// the files added and removed, the partitions they are in, the manifests made, kept and replaced, and the table's
    /// totals (the parent's, changed by the files; a total the parent does not tell is left out).
    /// </summary>
    private static Dictionary<string, string> Summary(Snapshot? parent, SnapshotChange change, IReadOnlyList<ContentFile> removed,
        int created, int keptManifests, int replaced)
    {
        IReadOnlyList<ContentFile> files = change.Added;
        long records = files.Sum(static f => f.RecordCount), bytes = files.Sum(static f => f.FileSizeInBytes);
        long removedRecords = removed.Sum(static f => f.RecordCount), removedBytes = removed.Sum(static f => f.FileSizeInBytes);
        string operation = change.Operation ?? (removed.Count == 0 ? "append" : files.Count == 0 ? "delete" : "overwrite");
        var summary = new Dictionary<string, string>(StringComparer.Ordinal) { ["operation"] = operation };
        if (change.ReplacePartitions) summary["replace-partitions"] = "true";
        if (files.Count > 0)
        {
            summary["added-data-files"] = Text(files.Count);
            summary["added-records"] = Text(records);
            summary["added-files-size"] = Text(bytes);
        }
        if (removed.Count > 0)
        {
            summary["deleted-data-files"] = Text(removed.Count);
            summary["deleted-records"] = Text(removedRecords);
            summary["removed-files-size"] = Text(removedBytes);
        }
        summary["changed-partition-count"] = Text(files.Concat(removed).Select(static f => $"{f.SpecId}\u0002{string.Join("\u0001", f.Partition.Select(Key))}").Distinct().Count());
        summary["manifests-created"] = Text(created);
        summary["manifests-kept"] = Text(keptManifests);
        summary["manifests-replaced"] = Text(replaced);
        Total("total-records", records - removedRecords);
        Total("total-files-size", bytes - removedBytes);
        Total("total-data-files", files.Count - removed.Count);
        Total("total-delete-files", 0);
        Total("total-position-deletes", 0);
        Total("total-equality-deletes", 0);
        return summary;

        void Total(string key, long change)
        {
            if (parent is null) summary[key] = Text(change);
            else if (parent.Summary.TryGetValue(key, out string? was) && long.TryParse(was, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long total))
                summary[key] = Text(total + change);
        }

        static string Key(object? value) => value switch
        {
            null => "\u0000",
            byte[] b => Convert.ToHexString(b),
            IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString() ?? "",
        };
    }

    private static string Text(long value) => value.ToString(CultureInfo.InvariantCulture);

    // ------------------------------------------------------------------ partition summaries

    /// <summary>A manifest's summary of each partition field over its files: nulls, NaN (floats), and the bounds of the values.</summary>
    internal static IReadOnlyList<FieldSummary> Summaries(PartitionSpec spec, IcebergSchema schema, IReadOnlyList<ContentFile> files)
    {
        var summaries = new FieldSummary[spec.Fields.Count];
        for (int i = 0; i < summaries.Length; i++)
        {
            IcebergPrimitive type = ManifestWriter.ResultType(spec.Fields[i], schema);
            bool nulls = false, nan = false;
            byte[]? lower = null, upper = null;
            foreach (ContentFile file in files)
            {
                object? value = file.Partition[i];
                if (value is null)
                {
                    nulls = true;
                    continue;
                }
                if (value is float.NaN or double.NaN)
                {
                    nan = true;
                    continue;
                }
                byte[] bytes = SingleValue(value);
                if (lower is null || DataFileMetrics.Compare(bytes, lower, type.Kind) < 0) lower = bytes;
                if (upper is null || DataFileMetrics.Compare(bytes, upper, type.Kind) > 0) upper = bytes;
            }
            summaries[i] = new FieldSummary(nulls, type.Kind is PrimitiveKind.Float or PrimitiveKind.Double ? nan : false, lower, upper);
        }
        return summaries;
    }

    /// <summary>A partition value in Iceberg's single-value serialization.</summary>
    internal static byte[] SingleValue(object value)
    {
        switch (value)
        {
            case int i:
            {
                var b = new byte[4];
                BinaryPrimitives.WriteInt32LittleEndian(b, i);
                return b;
            }
            case long l:
            {
                var b = new byte[8];
                BinaryPrimitives.WriteInt64LittleEndian(b, l);
                return b;
            }
            case float f:
            {
                var b = new byte[4];
                BinaryPrimitives.WriteSingleLittleEndian(b, f);
                return b;
            }
            case double d:
            {
                var b = new byte[8];
                BinaryPrimitives.WriteDoubleLittleEndian(b, d);
                return b;
            }
            case bool bo:
                return [(byte)(bo ? 1 : 0)];
            case string s:
                return Encoding.UTF8.GetBytes(s);
            case byte[] bytes:
                return bytes;
            case IcebergDecimal dec:
                return DataFileMetrics.MinimalBigEndian(dec.Unscaled);
            default:
                throw new IcebergException($"A partition value {value} ({value.GetType().Name}) has no single-value serialization.");
        }
    }
}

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

    /// <summary>
    /// The files <see cref="Removes"/> must find (the change read them): fewer found, or a delete file another writer
    /// added since <see cref="BaseSnapshotId"/>, is a conflict. Null when the change read nothing.
    /// </summary>
    public IReadOnlySet<string>? Required { get; init; }

    /// <summary>The snapshot the change was made on (null: the table had none).</summary>
    public long? BaseSnapshotId { get; init; }

    /// <summary>Whether a data file another writer added since <see cref="BaseSnapshotId"/> conflicts with the change; null: none does.</summary>
    public Func<ContentFile, bool>? ConflictsWith { get; init; }

    /// <summary>Whether the summary says the partitions of the files added were replaced (<c>replace-partitions</c>).</summary>
    public bool ReplacePartitions { get; init; }
}

/// <summary>Another writer's commit conflicts with a change being committed: the change is to be made again on the table as it is now.</summary>
internal sealed class IcebergCommitConflictException(string message) : IcebergException(message);

/// <summary>
/// The table a snapshot is committed to: its metadata as an attempt finds it, and how a snapshot made on that
/// metadata becomes the table's (a path's next metadata file, a catalog's commit).
/// </summary>
internal interface ICommitTarget : IDisposable
{
    /// <summary>The table, as messages name it.</summary>
    string Name { get; }

    /// <summary>The table's metadata as the current attempt finds it.</summary>
    TableMetadata Metadata { get; }

    /// <summary>
    /// Makes <paramref name="snapshot"/> (made on <see cref="Metadata"/>; its parent the current snapshot) the table's
    /// current one: false when another writer committed first (<see cref="Refresh"/> then reads the table as it is).
    /// </summary>
    /// <exception cref="IcebergCommitStateUnknownException">Whether the commit took is not known.</exception>
    bool TryCommit(Snapshot snapshot);

    /// <summary>Reads the table as it is now.</summary>
    void Refresh();
}

/// <summary>A table at a path as a commit target: its next metadata file (<c>vN.metadata.json</c>) created only if no other writer created it first.</summary>
internal sealed class PathTarget(IWritableFileSystem fileSystem, PathTable table, string location) : ICommitTarget
{
    private readonly PathTable _given = table;
    private PathTable _current = table;

    public string Name => $"at {location}";

    public TableMetadata Metadata => _current.Metadata;

    public bool TryCommit(Snapshot snapshot)
    {
        TableMetadata now = _current.Metadata;
        string previous = $"{now.Location.TrimEnd('/')}/{PathTables.MetadataPath(_current.Version)}";
        using NativeBufferWriter json = MetadataJson.Commit(_current.Text, new SnapshotCommit(snapshot, previous, now.LastUpdatedMs), PathCommits.PreviousVersionsMax(now));
        if (!fileSystem.TryCreate(PathTables.MetadataPath(_current.Version + 1), json.WrittenMemory)) return false;
        PathTables.WriteHint(fileSystem, _current.Version + 1);
        return true;
    }

    public void Refresh()
    {
        PathTable again = PathCommits.Load(fileSystem, location) ?? throw new IcebergException($"The table at {location} is gone.");
        if (!ReferenceEquals(_current, _given)) _current.Dispose();
        _current = again;
    }

    /// <summary>Disposes the tables read again; the one given stays its owner's.</summary>
    public void Dispose()
    {
        if (!ReferenceEquals(_current, _given)) _current.Dispose();
    }
}

/// <summary>Whether a catalog committed a change is not known (it answered 5xx, or not at all): the files written are kept.</summary>
internal sealed class IcebergCommitStateUnknownException(string message, Exception? inner = null) : IcebergException(message, inner);

