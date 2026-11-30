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
    /// <remarks>The tables read again for later attempts are disposed here; <paramref name="table"/> stays the caller's.</remarks>
    /// <exception cref="IcebergException">The commit failed: other writers committed first every time it was tried, or
    /// the table changed into one this writer does not commit to.</exception>
    public static Snapshot? Append(IWritableFileSystem fileSystem, PathTable table, string location, IReadOnlyList<ContentFile> files)
    {
        if (files.Count == 0) return null;
        TableMetadata m = table.Metadata;
        IcebergSchema schema = m.CurrentSchema;
        PartitionSpec spec = m.Spec(m.DefaultSpecId);
        long snapshotId = NewSnapshotId(m);
        string commitId = Guid.NewGuid().ToString();
        string manifestRelative = $"metadata/{commitId}-m0.avro";
        string manifestPath = $"{m.Location.TrimEnd('/')}/{manifestRelative}";
        List<string> ours = [manifestRelative];
        PathTable current = table;
        try
        {
            long manifestLength = ManifestWriter.WriteManifest(fileSystem, manifestRelative, schema, spec,
                [.. files.Select(f => new ManifestEntry(EntryStatus.Added, snapshotId, null, null, f))]);
            IReadOnlyList<FieldSummary> partitions = Summaries(spec, schema, files);
            RetryPolicy retry = RetryPolicy.Of(m.Properties);
            for (int attempt = 1; ; attempt++)
            {
                TableMetadata now = current.Metadata;
                if (now.CurrentSchemaId != m.CurrentSchemaId || now.DefaultSpecId != m.DefaultSpecId)
                    throw new IcebergException($"The table at {location} changed its schema or partitioning while this write ran; write again.");
                long sequence = now.LastSequenceNumber + 1;
                Snapshot? parent = now.CurrentSnapshot;
                IReadOnlyList<ManifestFile> kept = parent?.ManifestList is { } list ? ManifestReader.ReadList(fileSystem, Relative(now, list)) : [];
                if (parent is not null && parent.ManifestList is null)
                    throw new IcebergException($"The current snapshot of the table at {location} lists its manifests inline (format version 1); it cannot be appended to.");
                ManifestFile added = new(manifestPath, manifestLength, spec.SpecId, ManifestContent.Data, sequence, sequence, snapshotId,
                    files.Count, 0, 0, files.Sum(static f => f.RecordCount), 0, 0, partitions, null);
                string listRelative = $"metadata/snap-{snapshotId}-{attempt}-{commitId}.avro";
                ours.Add(listRelative);
                ManifestWriter.WriteList(fileSystem, listRelative, snapshotId, parent?.SnapshotId, sequence, [added, .. kept]);

                long timestamp = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), now.LastUpdatedMs);
                var snapshot = new Snapshot(snapshotId, parent?.SnapshotId, sequence, timestamp, $"{m.Location.TrimEnd('/')}/{listRelative}", null,
                    Summary(parent, files, kept.Count, spec), schema.SchemaId, null, null);
                string previous = $"{now.Location.TrimEnd('/')}/{PathTables.MetadataPath(current.Version)}";
                using NativeBufferWriter json = MetadataJson.Commit(current.Text, new SnapshotCommit(snapshot, previous, now.LastUpdatedMs), PreviousVersionsMax(now));
                if (fileSystem.TryCreate(PathTables.MetadataPath(current.Version + 1), json.WrittenMemory))
                {
                    PathTables.WriteHint(fileSystem, current.Version + 1);
                    return snapshot;
                }
                // Another writer committed this version first: this attempt's list is not the table's.
                fileSystem.Delete(listRelative);
                ours.Remove(listRelative);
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
            // Nothing of this commit is the table's yet: its manifest and lists go.
            foreach (string file in ours) fileSystem.Delete(file);
            throw;
        }
        finally
        {
            if (!ReferenceEquals(current, table)) current.Dispose();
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
    /// The summary of an append, as Java's library writes it: what was added, the manifests made and kept, and the
    /// table's totals (the parent's totals plus the files added; a total the parent does not tell is left out).
    /// </summary>
    private static Dictionary<string, string> Summary(Snapshot? parent, IReadOnlyList<ContentFile> files, int keptManifests, PartitionSpec spec)
    {
        long records = files.Sum(static f => f.RecordCount), bytes = files.Sum(static f => f.FileSizeInBytes);
        int partitions = spec.Fields.Count == 0 ? 1 : files.Select(static f => string.Join("\u0001", f.Partition.Select(Key))).Distinct().Count();
        var summary = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["operation"] = "append",
            ["added-data-files"] = Text(files.Count),
            ["added-records"] = Text(records),
            ["added-files-size"] = Text(bytes),
            ["changed-partition-count"] = Text(partitions),
            ["manifests-created"] = "1",
            ["manifests-kept"] = Text(keptManifests),
            ["manifests-replaced"] = "0",
        };
        Total("total-records", records);
        Total("total-files-size", bytes);
        Total("total-data-files", files.Count);
        Total("total-delete-files", 0);
        Total("total-position-deletes", 0);
        Total("total-equality-deletes", 0);
        return summary;

        void Total(string key, long added)
        {
            if (parent is null) summary[key] = Text(added);
            else if (parent.Summary.TryGetValue(key, out string? was) && long.TryParse(was, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long total))
                summary[key] = Text(total + added);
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
