using System.Globalization;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Delta.Uniform;

/// <summary>
/// Converts a Delta commit of a table with UniForm Iceberg into Iceberg metadata, as Delta's Iceberg converter does
/// before a catalog commit (<c>IcebergConverter.convertUncommitedTxn</c>, Delta 4.4): on the Iceberg metadata the
/// catalog last recorded, the Delta commits since then are replayed and the commit itself added, each as Iceberg
/// changes (one snapshot per commit that changes files, its sequence number the Delta version), all in one new metadata
/// file <c>metadata/NNNNN-uuid.metadata.json</c> (NNNNN one above the last one's). A table without Iceberg metadata
/// (its version 0, or one whose metadata is gone or too far behind) gets new metadata holding every live file.
/// </summary>
internal static class UniformConversion
{
    /// <summary>The most Delta commits replayed onto the last Iceberg metadata; further behind, the metadata is made anew (Delta's default).</summary>
    public const int MaxCommitsToReplay = 100;

    private const string DeltaVersionProperty = "delta-version", BaseDeltaVersionProperty = "base-delta-version",
        DeltaTimestampProperty = "delta-timestamp", HighWaterMarkProperty = "delta-high-water-mark", NameMappingProperty = "schema.name-mapping.default";

    /// <summary>The properties copied (without the prefix) from the Delta table's to the Iceberg table's.</summary>
    private const string CopiedPrefix = "delta.universalformat.config.iceberg.";

    /// <summary>The Iceberg metadata a conversion made, and the files it wrote (relative to the table: removed when the commit does not happen).</summary>
    public sealed record Result(UniformIcebergMetadata Metadata, IReadOnlyList<string> Files);

    /// <summary>A Delta commit to convert.</summary>
    /// <param name="Version">Its version.</param>
    /// <param name="Actions">Its actions.</param>
    public sealed record Commit(long Version, IReadOnlyList<DeltaAction> Actions);

    /// <summary>
    /// Converts <paramref name="commit"/> (not yet ratified) onto <paramref name="last"/>, the Iceberg metadata the
    /// catalog last recorded.
    /// </summary>
    /// <param name="table">The table's storage, rooted at its location.</param>
    /// <param name="location">The table's location, as its catalog gives it.</param>
    /// <param name="last">The Iceberg metadata the catalog last recorded; null when it has none.</param>
    /// <param name="commit">The commit.</param>
    /// <param name="metadata">The table's metadata after the commit.</param>
    /// <param name="highWaterMark">The table's row id high water mark after the commit; null when it has none.</param>
    /// <param name="timestamp">The commit's timestamp (in-commit timestamp), in milliseconds since the epoch.</param>
    /// <param name="readCommit">Reads a ratified commit of the table by version (null: it cannot be read).</param>
    /// <param name="liveFiles">The table's live files after the commit, for metadata made anew; null when not known.</param>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">Cancels the conversion; its files are then removed.</param>
    /// <exception cref="DeltaException">The commit cannot be held by Iceberg metadata (a changed partitioning, an inline
    /// deletion vector, rows in the version 0 of a table, a file without a row count, …).</exception>
    public static async ValueTask<Result> ConvertAsync(
        IWritableFileSystem table, string location, UniformIcebergMetadata? last, Commit commit, MetadataAction metadata, long? highWaterMark,
        long timestamp, Func<long, bool, CancellationToken, ValueTask<List<DeltaAction>?>> readCommit,
        Func<bool, CancellationToken, ValueTask<IReadOnlyList<AddAction>?>>? liveFiles, bool async, CancellationToken cancellationToken)
    {
        int formatVersion = IcebergCompat.EnabledVersion(metadata.Configuration) >= 3 ? 3 : 2;
        string tableName = HadoopPaths.Of(location);
        List<string> written = [];
        Pending? target = null;
        try
        {
            // The Iceberg metadata the catalog recorded, and the commits since then, when they can be read.
            (Pending Target, int Number)? based = last is null ? null : await LoadAsync(table, location, last, tableName, async, cancellationToken).ConfigureAwait(false);
            target = based?.Target;
            List<Commit>? replayed = based is null ? null : await ReplayedAsync(last!, commit, readCommit, async, cancellationToken).ConfigureAwait(false);
            int number;
            if (based is { } b && replayed is not null)
            {
                (target, number) = (b.Target, b.Number + 1);
                PartitionSpec spec = Partitioning(b.Target.Metadata, metadata);
                var files = new UniformFiles(location, metadata, spec);
                foreach (Commit c in replayed) await ApplyAsync(b.Target, table, files, c, formatVersion, async, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                target?.Dispose();
                target = null;
                number = based?.Number + 1 ?? NumberOf(last?.MetadataLocation) + 1;
                target = New(tableName, metadata, formatVersion, timestamp);
                PartitionSpec spec = target.Metadata.Spec(target.Metadata.DefaultSpecId);
                var files = new UniformFiles(location, metadata, spec);
                if (commit.Version == 0)
                {
                    if (commit.Actions.OfType<AddAction>().Any())
                        throw new DeltaException("A table with UniForm Iceberg is created without rows (as Delta Spark's converter takes it): create it, then write to it.");
                }
                else
                {
                    IReadOnlyList<AddAction> live = (liveFiles is null ? null : await liveFiles(async, cancellationToken).ConfigureAwait(false))
                        ?? throw new DeltaException($"The Iceberg metadata of version {commit.Version} cannot be made: the table's files at that version are not known here.");
                    await AllFilesAsync(target, table, files, live, commit.Version, formatVersion, async, cancellationToken).ConfigureAwait(false);
                }
            }
            Schemas(target, metadata);
            // The metadata log is cut here, as the conversion leaves the properties: a commit that mends a wrong setting goes through.
            var final = new TableChange(Final(target.Metadata, metadata, commit.Version, last, highWaterMark, formatVersion), []);
            target.Apply(final, MetadataJson.PreviousVersionsMax(final.PropertiesAfter(target.Metadata.Properties)));

            string name = $"metadata/{number:D5}-{Guid.NewGuid()}.metadata.json";
            written.AddRange(await OursAsync(table, target, async, cancellationToken).ConfigureAwait(false));
            if (!await table.TryCreateAsync(name, target.Json, async, CancellationToken.None).ConfigureAwait(false))
                throw new DeltaException($"The Iceberg metadata file {name} exists already.");
            written.Add(name);
            return new Result(
                new UniformIcebergMetadata(HadoopPaths.Resolve(location, name), commit.Version, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), last?.ConvertedDeltaVersion),
                written);
        }
        catch
        {
            // Nothing of this conversion is the table's: the manifests and lists of its snapshots go (best effort).
            if (target is not null)
            {
                try
                {
                    foreach (string file in await OursAsync(table, target, async, CancellationToken.None).ConfigureAwait(false))
                        await table.DeleteAsync(file, async, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    System.Diagnostics.Trace.TraceWarning($"Could not remove the files of a failed Iceberg conversion: {e.Message}");
                }
            }
            throw;
        }
        finally
        {
            target?.Dispose();
        }
    }

    /// <summary>
    /// Converts a new table's version 0 (written at <paramref name="location"/>, not yet registered) into the table's
    /// first Iceberg metadata (<c>metadata/00000-uuid.metadata.json</c>, no snapshot), as Delta Spark does before it
    /// registers a table with UniForm Iceberg; null when the table does not have UniForm Iceberg on.
    /// </summary>
    /// <exception cref="DeltaException">Version 0 has rows (Delta Spark's converter cannot create the table either).</exception>
    public static async ValueTask<Result?> ConvertVersion0Async(IWritableFileSystem table, string location, bool async, CancellationToken cancellationToken)
    {
        List<DeltaAction> actions = await ActionParser.ParseFileAsync(table, LogFile.CommitPath(0), async, cancellationToken).ConfigureAwait(false)
                                    ?? throw new DeltaException($"Version 0 of the table at {location} was not written.");
        MetadataAction metadata = actions.OfType<MetadataAction>().Single();
        if (!IcebergCompat.UniformIceberg(metadata.Configuration)) return null;
        long? mark = actions.OfType<DomainMetadataAction>().LastOrDefault(static d => d.Domain == RowTracking.Domain) is { } domain
            ? RowTracking.HighWaterMark(domain)
            : null;
        CommitInfoAction info = actions.OfType<CommitInfoAction>().First();
        return await ConvertAsync(table, location, null, new Commit(0, actions), metadata, mark, info.InCommitTimestamp ?? info.Timestamp ?? 0,
            static (_, _, _) => ValueTask.FromResult<List<DeltaAction>?>(null), null, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Removes the files of a conversion whose commit did not happen (another writer took the version).</summary>
    public static async ValueTask DeleteAsync(IWritableFileSystem table, Result result, bool async)
    {
        foreach (string file in result.Files)
        {
            try
            {
                await table.DeleteAsync(file, async, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                // Best effort: a file left behind is an orphan of the Iceberg table, harmless to readers.
                System.Diagnostics.Trace.TraceWarning($"Could not remove {file} of an Iceberg conversion whose commit did not happen: {e.Message}");
            }
        }
    }

    /// <summary>The recorded metadata and its number, or null when it cannot be read (it is then made anew).</summary>
    private static async ValueTask<(Pending, int)?> LoadAsync(IWritableFileSystem table, string location, UniformIcebergMetadata last, string tableName,
        bool async, CancellationToken cancellationToken)
    {
        string root = HadoopPaths.Of(location) + "/", file = HadoopPaths.Of(last.MetadataLocation);
        if (!file.StartsWith(root, StringComparison.Ordinal)) return null;
        using FileBytes? bytes = await table.ReadFileAsync(file[root.Length..], async, cancellationToken).ConfigureAwait(false);
        if (bytes is null) return null;
        try
        {
            return (new Pending(tableName, bytes.Memory.Span, file), NumberOf(file));
        }
        catch (IcebergException e)
        {
            // Metadata that cannot be read is made anew (the catalog does not check what it records).
            System.Diagnostics.Trace.TraceWarning($"The Iceberg metadata {file} cannot be read ({e.Message}); it is made anew.");
            return null;
        }
    }

    /// <summary>The commits after the recorded one, and the commit itself; null when one cannot be read or they are too many.</summary>
    private static async ValueTask<List<Commit>?> ReplayedAsync(UniformIcebergMetadata last, Commit commit,
        Func<long, bool, CancellationToken, ValueTask<List<DeltaAction>?>> readCommit, bool async, CancellationToken cancellationToken)
    {
        if (last.ConvertedDeltaVersion >= commit.Version) throw new DeltaException(
            $"The catalog records Iceberg metadata of version {last.ConvertedDeltaVersion}, not before this commit's version {commit.Version}.");
        if (commit.Version - last.ConvertedDeltaVersion - 1 > MaxCommitsToReplay) return null;
        List<Commit> commits = [];
        for (long v = last.ConvertedDeltaVersion + 1; v < commit.Version; v++)
        {
            List<DeltaAction>? actions = await readCommit(v, async, cancellationToken).ConfigureAwait(false);
            if (actions is null) return null;
            commits.Add(new Commit(v, actions));
        }
        commits.Add(commit);
        return commits;
    }

    /// <summary>The Iceberg metadata number of a metadata file (<c>NNNNN-uuid.metadata.json</c>); -1 for none.</summary>
    private static int NumberOf(string? metadataLocation)
    {
        if (metadataLocation is null) return -1;
        string name = metadataLocation[(metadataLocation.LastIndexOf('/') + 1)..];
        int dash = name.IndexOf('-');
        return dash > 0 && int.TryParse(name.AsSpan(0, dash), NumberStyles.None, CultureInfo.InvariantCulture, out int n) ? n : -1;
    }

    /// <summary>New Iceberg metadata of the table: its schema and partitioning, no snapshot.</summary>
    private static Pending New(string tableName, MetadataAction metadata, int formatVersion, long timestamp)
    {
        IcebergSchema schema = UniformSchema.Of(metadata, 0);
        var properties = new Dictionary<string, string>(StringComparer.Ordinal) { ["write.parquet.compression-codec"] = "zstd" };
        var table = new NewTableMetadata(Guid.NewGuid().ToString(), tableName, schema, UniformSchema.LastColumnId(metadata, schema),
            UniformSchema.Spec(metadata, schema), new SortOrder(0, []), properties, timestamp, formatVersion);
        using NativeBufferWriter json = MetadataJson.Create(table);
        return new Pending(tableName, json.WrittenSpan, null);
    }

    /// <summary>The table's partition spec, which the Delta table's partitioning must still match (IcebergCompat keeps it).</summary>
    private static PartitionSpec Partitioning(TableMetadata m, MetadataAction metadata)
    {
        PartitionSpec spec = m.Spec(m.DefaultSpecId);
        if (!UniformSchema.SamePartitioning(spec, UniformSchema.Spec(metadata, UniformSchema.Of(metadata, 0))))
            throw new DeltaException("The table's partition columns changed since its Iceberg metadata was made; UniForm Iceberg keeps them.");
        return spec;
    }

    /// <summary>Makes the Delta schema the Iceberg table's current one: a schema it had again, else a new one.</summary>
    private static void Schemas(Pending target, MetadataAction metadata)
    {
        TableMetadata m = target.Metadata;
        IcebergSchema schema = UniformSchema.Of(metadata, m.Schemas.Max(static s => s.SchemaId) + 1);
        if (TableEditor.SameStruct(m.CurrentSchema.Struct, schema.Struct)) return;
        int lastColumnId = Math.Max(m.LastColumnId, UniformSchema.LastColumnId(metadata, schema));
        TableUpdate[] updates = m.Schemas.FirstOrDefault(s => TableEditor.SameStruct(s.Struct, schema.Struct)) is { } had
            ? [new TableUpdate.SetCurrentSchema(had.SchemaId)]
            : [new TableUpdate.AddSchema(schema, lastColumnId), new TableUpdate.SetCurrentSchema(TableUpdate.LastAdded)];
        target.Apply(new TableChange(updates, []));
    }

    /// <summary>One Delta commit: its schema change, then its files as one snapshot (Delta's converter's choice of operation).</summary>
    private static async ValueTask ApplyAsync(Pending target, IWritableFileSystem table, UniformFiles files, Commit commit, int formatVersion,
        bool async, CancellationToken cancellationToken)
    {
        if (commit.Actions.OfType<MetadataAction>().LastOrDefault() is { } metadata) Schemas(target, metadata);
        long? mark = commit.Actions.OfType<DomainMetadataAction>().LastOrDefault(d => d.Domain == RowTracking.Domain) is { } domain
            ? RowTracking.HighWaterMark(domain)
            : null;
        if (Change(files, commit, formatVersion >= 3 && mark is long m ? m + 1 : null) is { } change)
            await SnapshotProducer.CommitAsync(target, table, TableLocations.Of(target.Metadata), change, async, cancellationToken).ConfigureAwait(false);
        else
            target.Apply(new TableChange([new TableUpdate.SetLastSequenceNumber(commit.Version)], []));
    }

    /// <summary>Every live file of the table as one snapshot (new metadata of a table that has rows).</summary>
    private static async ValueTask AllFilesAsync(Pending target, IWritableFileSystem table, UniformFiles files, IReadOnlyList<AddAction> live,
        long version, int formatVersion, bool async, CancellationToken cancellationToken)
    {
        if (live.Count == 0)
        {
            target.Apply(new TableChange([new TableUpdate.SetLastSequenceNumber(version)], []));
            return;
        }
        var change = new SnapshotChange
        {
            Operation = "append",
            Added = [.. live.Select(files.DataFile)],
            AddedDeletes = [.. live.Where(static a => a.DeletionVector is not null).Select(a => files.DeleteFile(a.Path, a.PartitionValues, a.DeletionVector!))],
            SequenceNumber = version,
            KeepsFirstRowIds = formatVersion >= 3,
        };
        await SnapshotProducer.CommitAsync(target, table, TableLocations.Of(target.Metadata), change, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The snapshot a Delta commit makes, as Delta's converter chooses it (<c>IcebergConverter</c>): files added only
    /// (data changed) an append, removed only a delete, both an overwrite, both without data changing a replace; with
    /// deletion vectors a row delta, in which an add and a remove of the same file change only its deletion vector.
    /// Null when the commit changes no file (or adds files without data changing).
    /// </summary>
    /// <exception cref="DeltaException">The commit's files change data and not (Delta's converter refuses it too).</exception>
    private static SnapshotChange? Change(UniformFiles files, Commit commit, long? minNextRowId)
    {
        List<AddAction> adds = [.. commit.Actions.OfType<AddAction>()];
        List<RemoveAction> removes = [.. commit.Actions.OfType<RemoveAction>()];
        if (adds.Count == 0 && removes.Count == 0) return null;
        bool changes = adds.Any(static a => a.DataChange) || removes.Any(static r => r.DataChange);
        bool keeps = adds.Any(static a => !a.DataChange) || removes.Any(static r => !r.DataChange);
        if (changes && keeps)
            throw new DeltaException($"Version {commit.Version} adds or removes files that change data together with files that do not; UniForm Iceberg cannot convert it.");
        if (adds.Count > 0 && removes.Count == 0 && !changes) return null;
        bool vectors = adds.Any(static a => a.DeletionVector is not null) || removes.Any(static r => r.DeletionVector is not null);

        List<ContentFile> added = [], addedDeletes = [];
        HashSet<string> removedData = new(StringComparer.Ordinal), removedDeletes = new(StringComparer.Ordinal);
        string operation;
        // Without data changing, adds and removes with vectors stay a replace while they add no more deleted rows than they remove.
        bool rowDelta = vectors && (changes || adds.Count == 0
                                    || adds.Sum(static a => a.DeletionVector?.Cardinality ?? 0) > removes.Sum(static r => r.DeletionVector?.Cardinality ?? 0));
        if (!rowDelta)
        {
            foreach (AddAction add in adds)
            {
                added.Add(files.DataFile(add));
                if (add.DeletionVector is { } dv) addedDeletes.Add(files.DeleteFile(add.Path, add.PartitionValues, dv));
            }
            foreach (RemoveAction remove in removes)
            {
                removedData.Add(files.PathOf(remove.Path));
                if (remove.DeletionVector is { } dv) removedDeletes.Add(Key(files.DeleteFile(remove.Path, remove.PartitionValues, dv)));
            }
            operation = adds.Count == 0 ? "delete" : removes.Count == 0 ? "append" : !changes ? "replace" : "overwrite";
        }
        else
        {
            // An add and a remove of the same file cancel out: only their deletion vectors change.
            HashSet<string> addedPaths = [.. adds.Select(static a => a.Path)], removedPaths = [.. removes.Select(static r => r.Path)];
            foreach (AddAction add in adds)
            {
                if (!removedPaths.Contains(add.Path)) added.Add(files.DataFile(add));
                if (add.DeletionVector is { } dv) addedDeletes.Add(files.DeleteFile(add.Path, add.PartitionValues, dv));
            }
            foreach (RemoveAction remove in removes)
            {
                if (!addedPaths.Contains(remove.Path)) removedData.Add(files.PathOf(remove.Path));
                if (remove.DeletionVector is { } dv) removedDeletes.Add(Key(files.DeleteFile(remove.Path, remove.PartitionValues, dv)));
            }
            // Java's BaseRowDelta.operation.
            operation = added.Count > 0 && addedDeletes.Count == 0 && removedData.Count == 0 ? "append"
                : addedDeletes.Count > 0 && added.Count == 0 ? "delete"
                : "overwrite";
        }
        return new SnapshotChange
        {
            Operation = operation,
            Added = added,
            Removes = removedData.Count == 0 ? null : f => removedData.Contains(f.FilePath),
            AddedDeletes = addedDeletes,
            RemovesDeletes = removedDeletes.Count == 0 ? null : d => removedDeletes.Contains(Key(d)),
            SequenceNumber = commit.Version,
            KeepsFirstRowIds = true,
            MinNextRowId = minNextRowId,
        };

        static string Key(ContentFile d) => $"{d.ReferencedDataFile}\n{d.FilePath}\n{d.ContentOffset}";
    }

    /// <summary>
    /// The updates every conversion ends with (Delta's <c>IcebergConversionTransaction.commit</c>): the Delta version,
    /// timestamp and high water mark, the version converted before, the name mapping, the copied and computed
    /// properties; the Delta version as last sequence number; the next row id above the high water mark.
    /// </summary>
    private static List<TableUpdate> Final(TableMetadata m, MetadataAction metadata, long version, UniformIcebergMetadata? last, long? highWaterMark,
        int formatVersion)
    {
        // A table's version 0 is converted with a high water mark of 0 (as Delta Spark's create does: next row id 1);
        // later commits of a table without row ids with none (-1, Delta's missing mark).
        if (highWaterMark is null && version == 0) highWaterMark = 0;
        var properties = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            [DeltaVersionProperty] = version.ToString(CultureInfo.InvariantCulture),
            // As Delta's converter writes it: the timestamp of a commit not made yet is not known to it.
            [DeltaTimestampProperty] = "-1",
            [NameMappingProperty] = UniformSchema.NameMapping(m.CurrentSchema),
        };
        if (last is not null) properties[BaseDeltaVersionProperty] = last.ConvertedDeltaVersion.ToString(CultureInfo.InvariantCulture);
        if (formatVersion >= 3) properties[HighWaterMarkProperty] = (highWaterMark ?? -1).ToString(CultureInfo.InvariantCulture);
        foreach (var (key, value) in metadata.Configuration)
        {
            if (key.StartsWith(CopiedPrefix, StringComparison.OrdinalIgnoreCase)) properties[key[CopiedPrefix.Length..]] = value;
        }
        if (MaxSnapshotAgeMs(metadata.Configuration) is long age) properties["history.expire.max-snapshot-age-ms"] = age.ToString(CultureInfo.InvariantCulture);

        List<TableUpdate> updates = [new TableUpdate.SetProperties(properties)];
        if (last is null && m.Properties.ContainsKey(BaseDeltaVersionProperty)) updates.Add(new TableUpdate.RemoveProperties([BaseDeltaVersionProperty]));
        updates.Add(new TableUpdate.SetLastSequenceNumber(version));
        if (formatVersion >= 3 && highWaterMark is long mark) updates.Add(new TableUpdate.RaiseNextRowId(mark + 1));
        return updates;
    }

    /// <summary>
    /// Iceberg's snapshot retention from Delta's (Delta's <c>RetentionPeriodComputer</c>): the shorter of the log and
    /// deleted-file retentions the table sets, when below Iceberg's default.
    /// </summary>
    private static long? MaxSnapshotAgeMs(IReadOnlyDictionary<string, string> configuration)
    {
        long? log = Ms(LogCleanup.RetentionKey), files = Ms(Checkpoints.TombstoneRetentionKey);
        long? shorter = (log, files) switch
        {
            (long a, long b) => Math.Min(a, b),
            _ => log ?? files,
        };
        return shorter < (long)ExpireSnapshots.DefaultMaxSnapshotAge.TotalMilliseconds ? shorter : null;

        long? Ms(string key) =>
            configuration.TryGetValue(key, out string? text) && Intervals.TryRead(text, out TimeSpan value) ? (long)value.TotalMilliseconds : null;
    }

    /// <summary>
    /// The manifests and lists of the snapshots the conversion added (relative to the table): each snapshot's list,
    /// and the manifests of the list the snapshot itself added.
    /// </summary>
    private static async ValueTask<List<string>> OursAsync(IWritableFileSystem table, Pending target, bool async, CancellationToken cancellationToken)
    {
        HashSet<long> had = [.. target.Original?.Snapshots.Select(static s => s.SnapshotId) ?? []];
        TableLocations locations = TableLocations.Of(target.Metadata);
        List<string> files = [];
        foreach (Iceberg.Metadata.Snapshot snapshot in target.Metadata.Snapshots)
        {
            if (had.Contains(snapshot.SnapshotId) || snapshot.ManifestList is not { } list) continue;
            string relative = locations.Relative(list);
            files.Add(relative);
            IReadOnlyList<ManifestFile> manifests;
            try
            {
                manifests = await ManifestReader.ReadListAsync(table, relative, async, cancellationToken).ConfigureAwait(false);
            }
            catch (IcebergException)
            {
                continue; // a list not written: nothing of it to remove
            }
            files.AddRange(manifests.Where(f => f.AddedSnapshotId == snapshot.SnapshotId).Select(f => locations.Relative(f.Path)));
        }
        return files;
    }

    /// <summary>
    /// The Iceberg metadata of a conversion as it goes: each change applied to it in memory (the first one logs the
    /// metadata file it was made on); written once, at the end.
    /// </summary>
    private sealed class Pending : ICommitTarget
    {
        private readonly string _previousFile;
        private readonly long _previousUpdatedMs;
        private NativeBufferWriter _json;
        private bool _logged;

        public Pending(string name, ReadOnlySpan<byte> json, string? previousFile)
        {
            Name = name;
            _json = new NativeBufferWriter(json.Length);
            json.CopyTo(_json.GetSpan(json.Length));
            _json.Advance(json.Length);
            try
            {
                Metadata = MetadataParser.Parse(_json.WrittenSpan);
            }
            catch
            {
                _json.Dispose();
                throw;
            }
            Original = previousFile is null ? null : Metadata;
            _previousFile = previousFile ?? "";
            _previousUpdatedMs = Metadata.LastUpdatedMs;
            _logged = previousFile is null;
        }

        public string Name { get; }

        public TableMetadata Metadata { get; private set; }

        /// <summary>The metadata the conversion was made on; null for new metadata.</summary>
        public TableMetadata? Original { get; }

        public ReadOnlyMemory<byte> Json => _json.WrittenMemory;

        /// <summary>Applies a change; the metadata log is cut to <paramref name="previousVersionsMax"/> entries, if it is given.</summary>
        public void Apply(TableChange change, int previousVersionsMax = int.MaxValue)
        {
            long updated = change.Added?.TimestampMs ?? Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), Metadata.LastUpdatedMs);
            NativeBufferWriter next = MetadataJson.Commit(_json.WrittenSpan, new MetadataCommit(change, _logged ? null : _previousFile, _previousUpdatedMs, updated), previousVersionsMax);
            _json.Dispose();
            _json = next;
            _logged = true;
            Metadata = MetadataParser.Parse(_json.WrittenSpan);
        }

        public ValueTask<bool> TryCommitAsync(TableChange change, bool async)
        {
            Apply(change);
            return ValueTask.FromResult(true);
        }

        public ValueTask RefreshAsync(bool async, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public void Dispose() => _json.Dispose();
    }
}
