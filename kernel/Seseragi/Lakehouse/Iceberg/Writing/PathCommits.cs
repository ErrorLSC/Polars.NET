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
    public static Snapshot? Append(IWritableFileSystem fileSystem, PathTable table, string location, IReadOnlyList<ContentFile> files) =>
        files.Count == 0 ? null : Commit(fileSystem, table, location, new SnapshotChange { Added = files });

    /// <summary>
    /// Commits <paramref name="change"/> as one snapshot on <c>main</c>, as Java's library lays it out: a new manifest of
    /// the files added first in the manifest list, then the current snapshot's manifests in their order, each that
    /// holds a removed file rewritten in its place (the removed entries <c>DELETED</c> with their sequence numbers, the
    /// others <c>EXISTING</c>), a manifest with no live file left out. Each attempt chooses the removed files on the
    /// table as it finds it; a later attempt (another writer committed first) checks the change still holds there.
    /// </summary>
    /// <returns>The snapshot committed.</returns>
    /// <remarks>The tables read again for later attempts are disposed here; <paramref name="table"/> stays the caller's.</remarks>
    /// <exception cref="IcebergCommitConflictException">Another writer's commit conflicts with the change (see
    /// <see cref="SnapshotChange"/>): the change is to be made again on the table as it is now.</exception>
    /// <exception cref="IcebergException">The commit failed: other writers committed first every time it was tried, or
    /// the table changed into one this writer does not commit to.</exception>
    public static Snapshot Commit(IWritableFileSystem fileSystem, PathTable table, string location, SnapshotChange change)
    {
        TableMetadata m = table.Metadata;
        IcebergSchema schema = m.CurrentSchema;
        PartitionSpec spec = m.Spec(m.DefaultSpecId);
        IReadOnlyList<ContentFile> files = change.Added;
        long snapshotId = NewSnapshotId(m);
        string commitId = Guid.NewGuid().ToString();
        string tableRoot = m.Location.TrimEnd('/');
        List<string> ours = [], attemptFiles = []; // the commit's manifest of added files; an attempt's list and rewritten manifests
        PathTable current = table;
        try
        {
            ManifestFile? added = null;
            if (files.Count > 0)
            {
                string manifestRelative = $"metadata/{commitId}-m0.avro";
                ours.Add(manifestRelative);
                long manifestLength = ManifestWriter.WriteManifest(fileSystem, manifestRelative, schema, spec,
                    [.. files.Select(f => new ManifestEntry(EntryStatus.Added, snapshotId, null, null, f))]);
                // Its sequence numbers are the snapshot's, set at each attempt.
                added = new ManifestFile($"{tableRoot}/{manifestRelative}", manifestLength, spec.SpecId, ManifestContent.Data, 0, 0, snapshotId,
                    files.Count, 0, 0, files.Sum(static f => f.RecordCount), 0, 0, Summaries(spec, schema, files), null);
            }
            RetryPolicy retry = RetryPolicy.Of(m.Properties);
            for (int attempt = 1; ; attempt++)
            {
                TableMetadata now = current.Metadata;
                if (now.CurrentSchemaId != m.CurrentSchemaId || now.DefaultSpecId != m.DefaultSpecId)
                    throw new IcebergException($"The table at {location} changed its schema or partitioning while this write ran; write again.");
                long sequence = now.LastSequenceNumber + 1;
                Snapshot? parent = now.CurrentSnapshot;
                if (parent is not null && parent.ManifestList is null)
                    throw new IcebergException($"The current snapshot of the table at {location} lists its manifests inline (format version 1); it cannot be written to.");
                IReadOnlyList<ManifestFile> manifests = parent?.ManifestList is { } list ? ManifestReader.ReadList(fileSystem, Relative(now, list)) : [];
                if (attempt > 1) Validate(fileSystem, now, change, manifests, location);

                // The manifests of this attempt: the current ones kept, rewritten without the removed files, or left out.
                List<ManifestFile> listed = added is null ? [] : [added with { SequenceNumber = sequence, MinSequenceNumber = sequence }];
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
                    IReadOnlyList<ContentFile> entries = ManifestReader.ReadEntries(fileSystem, manifest);
                    List<ContentFile> live = [.. entries.Where(static e => e.Status != EntryStatus.Deleted)];
                    List<ContentFile> gone = [.. live.Where(change.Removes)];
                    if (gone.Count == 0)
                    {
                        listed.Add(manifest);
                        kept++;
                        continue;
                    }
                    string relative = $"metadata/{Guid.NewGuid()}-m{rewritten + 1}.avro";
                    attemptFiles.Add(relative);
                    listed.Add(Rewrite(fileSystem, now, manifest, relative, live, gone, snapshotId, sequence));
                    removed.AddRange(gone);
                    rewritten++;
                }
                if (change.Required is { } required && removed.Count < required.Count)
                    throw new IcebergCommitConflictException($"A file this change removes is no longer in the table at {location}: another writer removed it.");

                string listRelative = $"metadata/snap-{snapshotId}-{attempt}-{commitId}.avro";
                attemptFiles.Add(listRelative);
                ManifestWriter.WriteList(fileSystem, listRelative, snapshotId, parent?.SnapshotId, sequence, listed);

                long timestamp = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), now.LastUpdatedMs);
                var snapshot = new Snapshot(snapshotId, parent?.SnapshotId, sequence, timestamp, $"{tableRoot}/{listRelative}", null,
                    Summary(parent, change, removed, (added is null ? 0 : 1) + rewritten, kept, rewritten), schema.SchemaId, null, null);
                string previous = $"{now.Location.TrimEnd('/')}/{PathTables.MetadataPath(current.Version)}";
                using NativeBufferWriter json = MetadataJson.Commit(current.Text, new SnapshotCommit(snapshot, previous, now.LastUpdatedMs), PreviousVersionsMax(now));
                if (fileSystem.TryCreate(PathTables.MetadataPath(current.Version + 1), json.WrittenMemory))
                {
                    PathTables.WriteHint(fileSystem, current.Version + 1);
                    return snapshot;
                }
                // Another writer committed this version first: this attempt's list and rewritten manifests are not the table's.
                foreach (string file in attemptFiles) fileSystem.Delete(file);
                attemptFiles.Clear();
                if (attempt > retry.Retries)
                    throw new IcebergException($"The commit to the table at {location} failed {attempt} times: other writers committed first each time.");
                Thread.Sleep(retry.Wait(attempt));
                PathTable again = Load(fileSystem, location) ?? throw new IcebergException($"The table at {location} is gone.");
                if (!ReferenceEquals(current, table)) current.Dispose();
                current = again;
            }
        }
        catch
        {
            // Nothing of this commit is the table's yet: its manifests and lists go.
            foreach (string file in ours.Concat(attemptFiles)) fileSystem.Delete(file);
            throw;
        }
        finally
        {
            if (!ReferenceEquals(current, table)) current.Dispose();
        }
    }

    /// <summary>
    /// A manifest written again without <paramref name="gone"/>: those entries <c>DELETED</c> by this snapshot, the
    /// other live ones <c>EXISTING</c>, each with its sequence numbers and the snapshot that added it.
    /// </summary>
    private static ManifestFile Rewrite(IWritableFileSystem fileSystem, TableMetadata m, ManifestFile manifest, string relative,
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
        long length = ManifestWriter.WriteManifest(fileSystem, relative, m.CurrentSchema, spec, entries);
        return new ManifestFile($"{m.Location.TrimEnd('/')}/{relative}", length, manifest.SpecId, ManifestContent.Data, sequence,
            existing.Count == 0 ? sequence : existing.Min(static f => f.DataSequenceNumber), snapshotId,
            0, existing.Count, gone.Count, 0, existing.Sum(static f => f.RecordCount), gone.Sum(static f => f.RecordCount),
            Summaries(spec, m.CurrentSchema, live), null);
    }

    /// <summary>
    /// Checks <paramref name="change"/> on the table as a later attempt finds it: no data file another writer added
    /// since the change's base conflicts with it, nor any delete file another writer added when the change removes
    /// files it read (their rows might have been deleted meanwhile).
    /// </summary>
    private static void Validate(IFileSystem fileSystem, TableMetadata now, SnapshotChange change, IReadOnlyList<ManifestFile> manifests, string location)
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
            foreach (ContentFile f in ManifestReader.ReadEntries(fileSystem, manifest))
            {
                if (f.Status == EntryStatus.Deleted || f.SnapshotId is not long id || !newer.Contains(id)) continue;
                if (f.Content == FileContent.Data && change.ConflictsWith?.Invoke(f) == true)
                    throw new IcebergCommitConflictException($"Another writer added a data file to the table at {location} that may hold rows this change "
                                                             + $"is for ({f.FilePath}).");
                if (f.Content != FileContent.Data && change.Required is { Count: > 0 })
                    throw new IcebergCommitConflictException($"Another writer added deletes to the table at {location} while this change rewrote its files.");
            }
        }
    }

    /// <summary>A file path the metadata names, relative to the table's root.</summary>
    private static string Relative(TableMetadata metadata, string path)
    {
        string root = metadata.Location.TrimEnd('/') + "/";
        return path.StartsWith(root, StringComparison.Ordinal) ? path[root.Length..] : path;
    }

    private static int PreviousVersionsMax(TableMetadata m) =>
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
