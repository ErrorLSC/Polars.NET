using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Skipping;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>The state of a table at one version: its protocol, metadata and the data files that make it up.</summary>
public sealed class Snapshot
{
    private StructType? _schema;

    /// <summary>The table version.</summary>
    public required long Version { get; init; }
    /// <summary>The protocol in force.</summary>
    public required ProtocolAction Protocol { get; init; }
    /// <summary>The metadata in force.</summary>
    public required MetadataAction Metadata { get; init; }
    /// <summary>The data files of the table, oldest first.</summary>
    public required IReadOnlyList<AddAction> Files { get; init; }
    /// <summary>The latest version each writing application recorded, by application id.</summary>
    public required IReadOnlyDictionary<string, TxnAction> AppTransactions { get; init; }
    /// <summary>The live domain metadata, by domain.</summary>
    public required IReadOnlyDictionary<string, DomainMetadataAction> DomainMetadata { get; init; }
    /// <summary>
    /// The removed files whose removal is still in force, from the commits and checkpoint read (a checkpoint keeps
    /// only those not yet expired). A checkpoint written from this snapshot carries the unexpired ones.
    /// </summary>
    public IReadOnlyList<RemoveAction> Tombstones { get; init; } = [];

    /// <summary>The modification time of the commit file of this version.</summary>
    public required DateTimeOffset CommitFileTime { get; init; }

    /// <summary>The table schema.</summary>
    public StructType Schema => _schema ??= StructType.Parse(Metadata.SchemaString);

    /// <summary>The partition columns in order, by logical name.</summary>
    public IReadOnlyList<string> PartitionColumns => Metadata.PartitionColumns;

    /// <summary>
    /// How columns are found in the data files. Unless it is <see cref="Delta.ColumnMappingMode.None"/>, a data file
    /// names its columns by <see cref="StructField.PhysicalName"/> (and <see cref="StructField.FieldId"/>), and the
    /// partition values and statistics in the log are keyed by physical names too.
    /// </summary>
    public ColumnMappingMode ColumnMappingMode => TableFeatures.ColumnMappingModeOf(Metadata);

    /// <summary>The partition values of a file keyed by logical column name, whatever the column mapping mode.</summary>
    public Dictionary<string, string?> PartitionValuesOf(AddAction file)
    {
        ArgumentNullException.ThrowIfNull(file);
        return LogicalPartitionValues(file.PartitionValues);
    }

    /// <summary>
    /// Partition values as the log writes them (keyed by physical name under column mapping), keyed by logical
    /// column name instead. A column the log gives no value for is null.
    /// </summary>
    public Dictionary<string, string?> LogicalPartitionValues(IReadOnlyDictionary<string, string?> logged)
    {
        ArgumentNullException.ThrowIfNull(logged);
        var values = new Dictionary<string, string?>(PartitionColumns.Count, StringComparer.Ordinal);
        foreach (string column in PartitionColumns)
        {
            string key = Schema.Field(column)?.PhysicalName ?? column;
            values[column] = logged.TryGetValue(key, out string? value) ? value : null;
        }
        return values;
    }

    /// <summary>
    /// The data files that can hold a row matching a predicate, judged by partition values and file statistics.
    /// Files are left out only when it is certain they hold none.
    /// </summary>
    public List<AddAction> FilesMatching(Predicate predicate) => FilesMatching(new Skipping.FileFilter(Schema, PartitionColumns, predicate));

    /// <summary>
    /// The data files that can hold a row a filter of the query compiler's IR keeps (columns by logical name), judged
    /// by partition values and file statistics. Files are left out only when it is certain they hold none.
    /// </summary>
    public List<AddAction> FilesMatching(Kaminari.Samidare.IR.ScalarExpr filter) =>
        FilesMatching(new Skipping.FileFilter(Schema, PartitionColumns, filter));

    private List<AddAction> FilesMatching(Skipping.FileFilter filter) => filter.Matching(Files);

    /// <summary>Reads the table at its latest version, or at <paramref name="version"/>.</summary>
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="version">The version to read, or null for the latest.</param>
    /// <exception cref="DeltaTableNotFoundException">The location holds no Delta table.</exception>
    /// <exception cref="DeltaProtocolException">The table needs a feature this kernel does not implement.</exception>
    /// <exception cref="DeltaException">The version does not exist or the log is not valid.</exception>
    public static Snapshot Load(IFileSystem fileSystem, long? version = null) => Load(fileSystem, version, useCheckpoints: true);

    /// <summary>
    /// Reads the table; without <paramref name="useCheckpoints"/> from the commits alone (which works only while the
    /// log still starts at version 0): tests compare the two.
    /// </summary>
    internal static Snapshot Load(IFileSystem fileSystem, long? version, bool useCheckpoints) =>
        DualMode.Sync(LoadAsync(fileSystem, version, useCheckpoints, async: false, default));

    /// <inheritdoc cref="Load(IFileSystem, long?)"/>
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="version">The version to read, or null for the latest.</param>
    /// <param name="async">Whether to run asynchronously (false: on the calling thread, complete when it returns).</param>
    /// <param name="cancellationToken">Cancels the reading.</param>
    public static ValueTask<Snapshot> LoadAsync(IFileSystem fileSystem, long? version, bool async, CancellationToken cancellationToken) =>
        LoadAsync(fileSystem, version, useCheckpoints: true, async, cancellationToken);

    private static async ValueTask<Snapshot> LoadAsync(IFileSystem fileSystem, long? version, bool useCheckpoints, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        LogSegment segment = await LogSegment.FindAsync(fileSystem, version, useCheckpoints, async, cancellationToken).ConfigureAwait(false);
        return await LoadSegmentAsync(fileSystem, segment, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The table at the version a segment of its log ends at.</summary>
    internal static async ValueTask<Snapshot> LoadSegmentAsync(IFileSystem fileSystem, LogSegment segment, bool async, CancellationToken cancellationToken)
    {
        LogReplay replay = await ReplayAsync(fileSystem, segment, CheckpointContent.All, async, cancellationToken).ConfigureAwait(false);
        return new Snapshot
        {
            Version = segment.Version,
            Protocol = replay.Protocol!,
            Metadata = replay.Metadata!,
            Files = replay.ActiveFiles(),
            AppTransactions = replay.AppTransactions,
            DomainMetadata = replay.LiveDomainMetadata(),
            Tombstones = replay.Tombstones,
            CommitFileTime = segment.LastModified,
        };
    }

    /// <summary>
    /// The protocol and metadata of the table at its latest version, or at <paramref name="version"/>, without its
    /// files: a checkpoint is read for its protocol and metadata columns only.
    /// </summary>
    /// <exception cref="DeltaTableNotFoundException">The location holds no Delta table.</exception>
    /// <exception cref="DeltaProtocolException">The table needs a feature this kernel does not implement.</exception>
    /// <exception cref="DeltaException">The version does not exist or the log is not valid.</exception>
    internal static TableHead LoadHead(IFileSystem fileSystem, long? version = null) =>
        DualMode.Sync(LoadHeadAsync(fileSystem, version, async: false, default));

    /// <inheritdoc cref="LoadHead"/>
    internal static async ValueTask<TableHead> LoadHeadAsync(IFileSystem fileSystem, long? version, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        LogSegment segment = await LogSegment.FindAsync(fileSystem, version, useCheckpoints: true, async, cancellationToken).ConfigureAwait(false);
        LogReplay replay = await ReplayAsync(fileSystem, segment, CheckpointContent.ProtocolAndMetadata, async, cancellationToken).ConfigureAwait(false);
        return new TableHead(segment.Version, replay.Protocol!, replay.Metadata!);
    }

    /// <summary>Replays a segment of the log and checks that the result can be read.</summary>
    private static async ValueTask<LogReplay> ReplayAsync(IFileSystem fileSystem, LogSegment segment, CheckpointContent content, bool async, CancellationToken cancellationToken)
    {
        // Newest first: the commits from the last one back, then the checkpoint they build on.
        var replay = new LogReplay();
        for (int i = segment.Commits.Count - 1; i >= 0; i--)
        {
            LogFile commit = segment.Commits[i];
            replay.Apply(await ActionParser.ParseFileAsync(fileSystem, commit.Entry.Path, async, cancellationToken).ConfigureAwait(false)
                ?? throw new DeltaException($"The commit of version {commit.Version} disappeared while reading the log."));
        }
        foreach (LogFile file in segment.Checkpoint)
        {
            await ApplyCheckpointFileAsync(fileSystem, replay, file, content, async, cancellationToken).ConfigureAwait(false);
        }

        ProtocolAction protocol = replay.Protocol ?? throw new DeltaException("The log holds no protocol action.");
        MetadataAction metadata = replay.Metadata ?? throw new DeltaException("The log holds no metaData action.");
        TableFeatures.EnsureReadable(protocol, metadata);
        // Recent commits of a catalog-managed table may be known to its catalog only: reading it by path could miss
        // them, so it is read through the catalog or not at all.
        if (CatalogManaged.IsCatalogManaged(protocol) && CatalogManaged.CatalogOf(fileSystem) is null)
            throw new DeltaProtocolException(
                "The table is catalog-managed (catalogManaged): it is read and written through the catalog that manages it, not by its path.");
        if (TableFeatures.ColumnMappingModeOf(metadata) != ColumnMappingMode.None) EnsureMapped(StructType.Parse(metadata.SchemaString));
        return replay;
    }

    /// <summary>Under column mapping every field, nested ones included, must carry a physical name and an id.</summary>
    private static void EnsureMapped(DeltaType type)
    {
        switch (type)
        {
            case StructType s:
                foreach (StructField field in s.Fields)
                {
                    if (!field.Metadata.ContainsKey(StructField.PhysicalNameKey) || field.FieldId is null)
                        throw new DeltaException($"The table uses column mapping but the column '{field.Name}' has no physical name or id.");
                    EnsureMapped(field.Type);
                }
                break;
            case ArrayType a:
                EnsureMapped(a.ElementType);
                break;
            case MapType m:
                EnsureMapped(m.KeyType);
                EnsureMapped(m.ValueType);
                break;
        }
    }

    /// <summary>
    /// Reads the table as it was at a point in time: the latest version committed at or before
    /// <paramref name="timestamp"/>. A time after the last commit gives the latest version.
    /// </summary>
    /// <exception cref="DeltaException">The time is before the earliest commit still in the log.</exception>
    public static Snapshot LoadAsOf(IFileSystem fileSystem, DateTimeOffset timestamp) =>
        DualMode.Sync(LoadAsOfAsync(fileSystem, timestamp, async: false, default));

    /// <inheritdoc cref="LoadAsOf"/>
    public static async ValueTask<Snapshot> LoadAsOfAsync(IFileSystem fileSystem, DateTimeOffset timestamp, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        CommitTimeline timeline = await CommitTimeline.LoadAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
        long version = await timeline.VersionAsOfAsync(timestamp, async, cancellationToken).ConfigureAwait(false);
        return await LoadAsync(fileSystem, version, async, cancellationToken).ConfigureAwait(false);
    }

    private static async ValueTask ApplyCheckpointFileAsync(IFileSystem fileSystem, LogReplay replay, LogFile file, CheckpointContent content, bool async,
        CancellationToken cancellationToken)
    {
        string path = file.Entry.Path;
        List<DeltaAction> actions;
        if (path.EndsWith(".json", StringComparison.Ordinal))
        {
            actions = await ActionParser.ParseFileAsync(fileSystem, path, async, cancellationToken).ConfigureAwait(false)
                ?? throw new DeltaException($"The checkpoint {path} disappeared while reading the log.");
        }
        else
        {
            actions = await CheckpointReader.ReadAsync(fileSystem, path, file.Entry.Size, content, async, cancellationToken).ConfigureAwait(false);
        }
        replay.Apply(actions);
        if (content != CheckpointContent.All) return;

        // A V2 checkpoint keeps its file actions in sidecar files.
        foreach (DeltaAction action in actions)
        {
            if (action is not SidecarAction sidecar) continue;
            // A sidecar is a file name inside _delta_log/_sidecars, or an absolute URI; both encoded, as the log writes paths.
            string sidecarPath = Uri.UnescapeDataString(sidecar.Path);
            if (!StorageLocations.IsAbsolute(sidecarPath)) sidecarPath = $"{LogFile.LogDirectory}/_sidecars/{sidecarPath}";
            replay.Apply(await CheckpointReader.ReadAsync(fileSystem, sidecarPath, sidecar.SizeInBytes, CheckpointContent.All, async, cancellationToken)
                .ConfigureAwait(false));
        }
    }
}

/// <summary>The protocol and metadata of a table at one version, without its files.</summary>
internal sealed record TableHead(long Version, ProtocolAction Protocol, MetadataAction Metadata)
{
    private StructType? _schema;

    /// <summary>The table schema.</summary>
    public StructType Schema => _schema ??= StructType.Parse(Metadata.SchemaString);

    /// <summary>How columns are found in the data files.</summary>
    public ColumnMappingMode ColumnMappingMode => TableFeatures.ColumnMappingModeOf(Metadata);
}
