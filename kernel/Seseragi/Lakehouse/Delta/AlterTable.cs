using System.Collections.Frozen;
using System.Globalization;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// Changes the table properties and the protocol of a table, as Spark's <c>ALTER TABLE … SET TBLPROPERTIES</c>:
/// properties that turn a feature on bring the feature into the protocol, <c>delta.feature.&lt;name&gt;</c> adds a
/// feature, <c>delta.minReaderVersion</c> / <c>delta.minWriterVersion</c> raise the versions. The protocol is
/// never lowered.
/// </summary>
public static partial class AlterTable
{
    /// <summary>The operation name recorded in <c>commitInfo</c>, as Spark records it.</summary>
    public const string Operation = "SET TBLPROPERTIES";

    private const string FeaturePrefix = "delta.feature.";
    private const string ConstraintPrefix = Constraints.ConfigurationPrefix;
    private const string MinReaderVersionKey = "delta.minReaderVersion";
    private const string MinWriterVersionKey = "delta.minWriterVersion";
    private const string IgnoreProtocolDefaultsKey = "delta.ignoreProtocolDefaults";

    /// <summary>The table properties Delta defines, by any case, to their canonical spelling.</summary>
    private static readonly FrozenDictionary<string, string> KnownKeys = ((string[])
    [
        TableFeatures.AppendOnlyKey, TableFeatures.EnableDeletionVectorsKey, TableFeatures.ColumnMappingModeKey,
        SchemaEvolution.MaxColumnIdKey, ChangeFeed.EnableKey, SchemaEvolution.EnableTypeWideningKey,
        CommitTimeline.InCommitTimestampsKey, CommitTimeline.EnablementVersionKey, CommitTimeline.EnablementTimestampKey,
        Checkpoints.IntervalKey, Checkpoints.TombstoneRetentionKey, Checkpoints.PolicyKey, LogCleanup.RetentionKey, LogCleanup.EnabledKey, LogCleanup.TruncateHistoryRetentionKey,
        "delta.checkpointRetentionDuration", "delta.sampleRetentionDuration",
        CheckpointStatistics.WriteJsonKey, CheckpointStatistics.WriteStructKey, "delta.targetFileSize",
        "delta.tuneFileSizesForRewrites", FileStatistics.NumIndexedColsKey, FileStatistics.StatsColumnsKey,
        "delta.isolationLevel", FilePrefixes.RandomizeKey, FilePrefixes.LengthKey, "delta.setTransactionRetentionDuration",
        "delta.compatibility.symlinkFormatManifest.enabled", "delta.autoOptimize.optimizeWrite", "delta.autoOptimize.autoCompact",
        RowTracking.EnableKey, RowTracking.SuspendedKey, TableFeatures.RequireCheckpointProtectionBeforeVersionKey, IcebergCompat.EnableV1Key, IcebergCompat.EnableV2Key, IcebergCompat.EnableV3Key, IcebergCompat.EnabledFormatsKey, IcebergCompat.AtomicConversionKey,
    ]).ToFrozenDictionary(static k => k, StringComparer.OrdinalIgnoreCase);

    /// <summary>Properties that turn a feature on: true brings the feature into the protocol.</summary>
    private static readonly FrozenDictionary<string, string> EnablingKeys = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [TableFeatures.AppendOnlyKey] = TableFeatures.AppendOnly,
        [TableFeatures.EnableDeletionVectorsKey] = TableFeatures.DeletionVectors,
        [ChangeFeed.EnableKey] = TableFeatures.ChangeDataFeed,
        [SchemaEvolution.EnableTypeWideningKey] = TableFeatures.TypeWidening,
        [CommitTimeline.InCommitTimestampsKey] = TableFeatures.InCommitTimestamp,
        [RowTracking.EnableKey] = RowTracking.Feature,
        [IcebergCompat.EnableV1Key] = IcebergCompat.V1Feature,
        [IcebergCompat.EnableV2Key] = IcebergCompat.V2Feature,
        [IcebergCompat.EnableV3Key] = IcebergCompat.V3Feature,
    }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>
    /// The features that <see cref="AddFeatures"/> also turns on, since adding them is asking to use them: the
    /// property that makes writers use the feature is set to true unless the table already sets it.
    /// </summary>
    private static readonly FrozenDictionary<string, string> TurnedOnWhenAdded = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [TableFeatures.DeletionVectors] = TableFeatures.EnableDeletionVectorsKey,
        [TableFeatures.ChangeDataFeed] = ChangeFeed.EnableKey,
        [TableFeatures.AppendOnly] = TableFeatures.AppendOnlyKey,
    }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>
    /// Sets table properties, bringing the features they turn on into the protocol. Returns the version committed,
    /// or null when nothing changes.
    /// </summary>
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="table">The latest state of the table.</param>
    /// <param name="properties">The properties to set.</param>
    /// <param name="refuseUnknown">Refuse a <c>delta.</c> property Delta does not define; otherwise it is stored as given.</param>
    /// <param name="now">The writer's clock; the current time when null.</param>
    /// <exception cref="DeltaException">A property cannot be set on this table, or the table cannot be written by this kernel.</exception>
    public static long? SetProperties(
        IWritableFileSystem fileSystem, Snapshot table, IReadOnlyDictionary<string, string> properties, bool refuseUnknown = true,
        DateTimeOffset? now = null) =>
        DualMode.Sync(SetPropertiesAsync(fileSystem, table, properties, refuseUnknown, now, async: false, default));

    /// <inheritdoc cref="SetProperties"/>
    public static async ValueTask<long?> SetPropertiesAsync(IWritableFileSystem fileSystem, Snapshot table, IReadOnlyDictionary<string, string> properties, bool refuseUnknown, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(properties);
        var change = new Change(table);
        List<KeyValuePair<string, string>> recorded = [];
        foreach (var (key, value) in properties)
        {
            ArgumentNullException.ThrowIfNull(value, nameof(properties));
            recorded.Add(new(change.Apply(key, value, refuseUnknown), value));
        }
        // Spark checks the retentions set together (not against the table's other properties).
        Intervals.ValidateSet(recorded.GroupBy(p => p.Key).ToDictionary(g => g.Key, g => g.Last().Value));
        return await change.CommitAsync(fileSystem, recorded, now, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// A new table's protocol properties applied to <paramref name="protocol"/>, as Spark's CREATE TABLE takes them
    /// (<c>Protocol.forNewTable</c>): <c>delta.feature.&lt;name&gt;=supported</c> lists the feature,
    /// <c>delta.minReaderVersion</c> and <c>delta.minWriterVersion</c> raise the versions, and the result is the lowest
    /// protocol that says so (<see cref="TableFeatures.Normalized"/>). None of them, nor
    /// <c>delta.ignoreProtocolDefaults</c>, stays a table property: <paramref name="kept"/> holds the others.
    /// Returns <paramref name="protocol"/> itself when there is none.
    /// </summary>
    /// <exception cref="DeltaException">A feature is unknown or not supported, or a value is not one its key takes.</exception>
    public static ProtocolAction WithProtocolProperties(
        ProtocolAction protocol, IReadOnlyDictionary<string, string> configuration, out Dictionary<string, string> kept)
    {
        ArgumentNullException.ThrowIfNull(protocol);
        ArgumentNullException.ThrowIfNull(configuration);
        kept = new Dictionary<string, string>(StringComparer.Ordinal);
        List<string> features = [];
        int? reader = null, writer = null;
        bool any = false;
        foreach (var (key, value) in configuration)
        {
            if (key.StartsWith(FeaturePrefix, StringComparison.OrdinalIgnoreCase)) features.Add(FeatureOf(key, value));
            else if (key.Equals(MinReaderVersionKey, StringComparison.OrdinalIgnoreCase)) reader = Math.Max(reader ?? 0, Version(key, value, 1, TableFeatures.MaxReaderVersion));
            else if (key.Equals(MinWriterVersionKey, StringComparison.OrdinalIgnoreCase)) writer = Math.Max(writer ?? 0, Version(key, value, 2, TableFeatures.MaxWriterVersion));
            else if (!key.Equals(IgnoreProtocolDefaultsKey, StringComparison.OrdinalIgnoreCase))
            {
                kept[key] = value;
                continue;
            }
            any = true;
        }
        return any ? TableFeatures.Normalized(TableFeatures.WithFeatures(TableFeatures.WithVersions(protocol, reader, writer), features)) : protocol;
    }

    /// <summary>The feature a <c>delta.feature.&lt;name&gt;</c> property adds; its value must be <c>supported</c>.</summary>
    private static string FeatureOf(string key, string value) =>
        value.Equals("supported", StringComparison.OrdinalIgnoreCase) || value.Equals("enabled", StringComparison.OrdinalIgnoreCase)
            ? FeatureToAdd(key[FeaturePrefix.Length..])
            : throw new DeltaException($"The property {key} takes 'supported', not '{value}'.");

    private static int Version(string key, string value, int lowest, int highest) =>
        int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int version) && version >= lowest && version <= highest
            ? version
            : throw new DeltaException($"The property {key} takes a version from {lowest} to {highest}, not '{value}'.");

    /// <summary>
    /// The feature a name given to add stands for. Refused: one this kernel does not know, and IcebergCompatV1, which it
    /// reads and keeps on tables upgraded from it but does not write.
    /// </summary>
    private static string FeatureToAdd(string name)
    {
        string feature = TableFeatures.SupportedFeatureNamed(name)
                         ?? throw new DeltaException($"The table feature '{name}' is unknown or not supported by this kernel.");
        return feature == IcebergCompat.V1Feature
            ? throw new DeltaException($"The table feature '{name}' (IcebergCompatV1) is not written by this kernel: use {IcebergCompat.V2Feature} or {IcebergCompat.V3Feature}.")
            : feature;
    }

    /// <summary>
    /// Adds table features to the protocol. Deletion vectors, the change data feed and append-only are also turned
    /// on (their property set to true) unless the table sets the property already. Returns the version committed,
    /// or null when the table has the features already.
    /// </summary>
    /// <param name="fileSystem">The table storage.</param>
    /// <param name="table">The latest state of the table.</param>
    /// <param name="features">Feature names, matched without regard to case.</param>
    /// <param name="allowProtocolIncrease">Allow raising the reader or writer version; otherwise refuse when the
    /// table's versions do not let the feature be listed.</param>
    /// <param name="now">The writer's clock; the current time when null.</param>
    /// <exception cref="DeltaException">A feature is not one this kernel supports, or the protocol would have to be raised when that is not allowed.</exception>
    public static long? AddFeatures(
        IWritableFileSystem fileSystem, Snapshot table, IEnumerable<string> features, bool allowProtocolIncrease = true,
        DateTimeOffset? now = null) =>
        DualMode.Sync(AddFeaturesAsync(fileSystem, table, features, allowProtocolIncrease, now, async: false, default));

    /// <inheritdoc cref="AddFeatures"/>
    public static async ValueTask<long?> AddFeaturesAsync(IWritableFileSystem fileSystem, Snapshot table, IEnumerable<string> features, bool allowProtocolIncrease, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(features);
        var change = new Change(table);
        List<KeyValuePair<string, string>> recorded = [];
        foreach (string name in features)
        {
            string feature = FeatureToAdd(name);
            recorded.Add(new(FeaturePrefix + feature.ToLowerInvariant(), "supported"));
            change.Features.Add(feature);
            if (TurnedOnWhenAdded.TryGetValue(feature, out string? key) && !table.Metadata.Configuration.ContainsKey(key))
                recorded.Add(new(change.Apply(key, "true", refuseUnknown: true), "true"));
        }
        if (recorded.Count == 0) throw new ArgumentException("No feature to add.", nameof(features));

        ProtocolAction protocol = change.Protocol();
        if (!allowProtocolIncrease
            && (protocol.MinReaderVersion > table.Protocol.MinReaderVersion || protocol.MinWriterVersion > table.Protocol.MinWriterVersion))
            throw new DeltaException(
                $"Adding the feature needs protocol version {protocol.MinReaderVersion}/{protocol.MinWriterVersion} (reader/writer); " +
                $"the table is at {table.Protocol.MinReaderVersion}/{table.Protocol.MinWriterVersion} and raising it is not allowed.");
        return await change.CommitAsync(fileSystem, recorded, now, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The first commit of an upgrade to an IcebergCompat version, as Spark's <c>REORG TABLE … APPLY (UPGRADE
    /// UNIFORM(ICEBERG_COMPAT_VERSION = n))</c> makes it: the version on (the one before off), column mapping by name,
    /// deletion vectors off for version 2, the protocol at reader 3 / writer 7, and
    /// <see cref="IcebergCompat.AtomicConversionKey"/> as on a new table, recorded as
    /// <see cref="IcebergCompat.UpgradeOperation"/>. The files are rewritten after it (they get the version's tag);
    /// UniForm Iceberg is turned on last. Returns the version committed, or null when the table has the version on already.
    /// </summary>
    /// <exception cref="DeltaException">The version is not 2 (Delta upgrades to 2 only), or the table cannot take it.</exception>
    public static long? UpgradeUniformProperties(IWritableFileSystem fileSystem, Snapshot table, int version, DateTimeOffset? now = null) =>
        DualMode.Sync(UpgradeUniformPropertiesAsync(fileSystem, table, version, now, async: false, default));

    /// <inheritdoc cref="UpgradeUniformProperties"/>
    public static async ValueTask<long?> UpgradeUniformPropertiesAsync(IWritableFileSystem fileSystem, Snapshot table, int version, DateTimeOffset? now, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(table);
        if (version != 2)
            throw new DeltaException(version >= 3
                ? $"An upgrade reaches IcebergCompatV2 only (as Delta's REORG … UPGRADE UNIFORM); IcebergCompatV{version} is set when a table is created " +
                  $"(the property delta.enableIcebergCompatV{version})."
                : $"An upgrade reaches IcebergCompatV2 only, not version {version}.");
        if (CatalogManaged.IsCatalogManaged(table.Protocol))
            throw new DeltaException(
                "The table is managed by its catalog: this kernel does not write UniForm Iceberg to such a table yet (the catalog keeps the " +
                "Iceberg metadata with each commit). Upgrade it with Spark.");
        int? current = IcebergCompat.EnabledVersion(table.Metadata.Configuration);
        if (current == version) return null;

        List<KeyValuePair<string, string>> properties = [new(IcebergCompat.EnableV2Key, "true")];
        // Column mapping by name (a table mapping by id keeps it: IcebergCompat takes either).
        if (table.ColumnMappingMode == ColumnMappingMode.None) properties.Add(new(TableFeatures.ColumnMappingModeKey, "name"));
        if (current is int old) properties.Add(new($"delta.enableIcebergCompatV{old}", "false"));
        properties.Add(new(TableFeatures.EnableDeletionVectorsKey, "false"));
        if (table.Protocol.MinWriterVersion < 7) properties.Add(new(MinWriterVersionKey, "7"));
        if (table.Protocol.MinReaderVersion < 3) properties.Add(new(MinReaderVersionKey, "3"));

        var change = new Change(table);
        List<KeyValuePair<string, string>> recorded = [];
        foreach (var (key, value) in properties) recorded.Add(new(change.Apply(key, value, refuseUnknown: true), value));
        // As on CREATE: the atomic conversion property, the table's own value kept.
        change.SetIfAbsent(IcebergCompat.AtomicConversionKey, "true");
        return await change.CommitAsync(fileSystem, recorded, now, async, cancellationToken, IcebergCompat.UpgradeOperation).ConfigureAwait(false);
    }

    /// <summary>
    /// Changes the clustering columns, as Spark's <c>ALTER TABLE … CLUSTER BY (…)</c> / <c>CLUSTER BY NONE</c> (empty):
    /// one commit naming the new columns (and bringing the clustering feature in when the table has none). Data
    /// already clustered stays as it is until an OPTIMIZE FULL. Returns the version committed, or null for
    /// <c>NONE</c> on a table that is not clustered.
    /// </summary>
    /// <exception cref="DeltaException">The table is partitioned, or the columns cannot cluster it.</exception>
    public static long? ClusterBy(IWritableFileSystem fileSystem, Snapshot table, IReadOnlyList<string> columns, DateTimeOffset? now = null) =>
        DualMode.Sync(ClusterByAsync(fileSystem, table, columns, now, async: false, default));

    /// <inheritdoc cref="ClusterBy"/>
    public static async ValueTask<long?> ClusterByAsync(IWritableFileSystem fileSystem, Snapshot table, IReadOnlyList<string> columns, DateTimeOffset? now, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(columns);
        if (table.PartitionColumns.Count > 0) throw new DeltaException("ALTER TABLE CLUSTER BY cannot be applied to a partitioned table.");
        IReadOnlyList<string[]>? current = Clustering.PhysicalColumns(table.DomainMetadata);
        if (columns.Count == 0 && current is null) return null;

        string[] old = current is null ? [] : [.. Clustering.Fields(table.Schema, current).Select(Clustering.LogicalName)];
        List<StructField[]> resolved = Clustering.Resolve(table.Schema, columns, [], table.Metadata.Configuration);
        var transaction = Transaction.Start(fileSystem, table, ClusterByOperation)
            .WithParameter("oldClusteringColumns", string.Join(',', old))
            .WithParameter("newClusteringColumns", string.Join(',', resolved.Select(Clustering.LogicalName)));
        ProtocolAction protocol = TableFeatures.WithFeatures(table.Protocol, [Clustering.Feature]);
        if (!ReferenceEquals(protocol, table.Protocol)) transaction.SetProtocol(protocol);
        transaction.Add(Clustering.DomainFor(resolved.Select(Clustering.PhysicalPath)));
        return await transaction.CommitAsync(now, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The operation name of <see cref="ClusterBy"/> in <c>commitInfo</c>, as Spark records it.</summary>
    public const string ClusterByOperation = "CLUSTER BY";

    /// <summary>What one alteration changes, gathered property by property.</summary>
    private sealed class Change(Snapshot table)
    {
        private readonly Dictionary<string, string> _configuration = new(table.Metadata.Configuration, StringComparer.Ordinal);
        private int? _readerVersion;
        private int? _writerVersion;
        private bool _nameMapping;

        public List<string> Features { get; } = [];

        /// <summary>Takes in one property; returns the key as recorded in the commit.</summary>
        public string Apply(string key, string value, bool refuseUnknown)
        {
            if (key.StartsWith(FeaturePrefix, StringComparison.OrdinalIgnoreCase))
            {
                Features.Add(FeatureOf(key, value));
                return key.ToLowerInvariant(); // as Spark records it
            }
            if (key.StartsWith(ConstraintPrefix, StringComparison.OrdinalIgnoreCase))
                throw new DeltaException(ConstraintPropertyRefused(key));
            if (key.Equals(MinReaderVersionKey, StringComparison.OrdinalIgnoreCase))
            {
                _readerVersion = Math.Max(_readerVersion ?? 0, Version(key, value, 1, TableFeatures.MaxReaderVersion));
                return MinReaderVersionKey;
            }
            if (key.Equals(MinWriterVersionKey, StringComparison.OrdinalIgnoreCase))
            {
                _writerVersion = Math.Max(_writerVersion ?? 0, Version(key, value, 2, TableFeatures.MaxWriterVersion));
                return MinWriterVersionKey;
            }

            string? known = KnownKeys.GetValueOrDefault(key);
            if (known is null)
            {
                if (refuseUnknown && key.StartsWith("delta.", StringComparison.OrdinalIgnoreCase))
                    throw new DeltaException($"The table property '{key}' is not one Delta defines: check its spelling, or pass refuseUnknown: false to store it as given.");
                _configuration[key] = value;
                return key;
            }

            if (EnablingKeys.TryGetValue(known, out string? feature))
            {
                if (!bool.TryParse(value, out bool on))
                    throw new DeltaException($"The property {known} takes true or false, not '{value}'.");
                if (on)
                {
                    if (!TableFeatures.SupportedWriterFeatures.Contains(feature))
                        throw new DeltaException($"The property {known} turns on the table feature '{feature}', which this kernel does not support.");
                    Features.Add(feature);
                }
            }
            else if (known == RowTracking.SuspendedKey)
            {
                if (!bool.TryParse(value, out _)) throw new DeltaException($"The property {known} takes true or false, not '{value}'.");
            }
            else if (known == TableFeatures.ColumnMappingModeKey)
            {
                MappingMode(value);
            }
            else if (known is FilePrefixes.RandomizeKey or FilePrefixes.LengthKey)
            {
                FilePrefixes.Validate(known, value);
            }
            else if (Intervals.Keys.Contains(known))
            {
                Intervals.Validate(known, value);
            }
            else if (known == Checkpoints.PolicyKey)
            {
                if (value == "v2") Features.Add(TableFeatures.V2Checkpoint);
                else if (value != "classic") throw new DeltaException($"The property {known} takes 'classic' or 'v2', not '{value}'.");
            }
            _configuration[known] = value;
            return known;
        }

        private void MappingMode(string value)
        {
            ColumnMappingMode from = table.ColumnMappingMode;
            ColumnMappingMode to = value switch
            {
                "none" => ColumnMappingMode.None,
                "name" => ColumnMappingMode.Name,
                "id" => ColumnMappingMode.Id,
                _ => throw new DeltaException($"The property {TableFeatures.ColumnMappingModeKey} takes none, name or id, not '{value}'."),
            };
            if (from == to) return;
            // Spark allows none → name only (name → none rewrites every file, which this kernel does not do).
            if (from != ColumnMappingMode.None || to != ColumnMappingMode.Name)
                throw new DeltaException($"Changing the column mapping mode from '{Name(from)}' to '{value}' is not supported.");
            _nameMapping = true;
            Features.Add(TableFeatures.ColumnMapping);

            static string Name(ColumnMappingMode mode) => mode.ToString().ToLowerInvariant();
        }

        /// <summary>The protocol after the change: never lower than the table's.</summary>
        public ProtocolAction Protocol() =>
            // The versions given are within the kernel's (Version refuses others): WithVersions does not refuse them.
            TableFeatures.WithFeatures(TableFeatures.WithVersions(table.Protocol, _readerVersion, _writerVersion), Features);

        /// <summary>Sets a property the change does not set and the table does not have.</summary>
        public void SetIfAbsent(string key, string value) => _configuration.TryAdd(key, value);

        /// <summary>Commits the change; null when there is none.</summary>

        public async ValueTask<long?> CommitAsync(IWritableFileSystem fileSystem, List<KeyValuePair<string, string>> recorded, DateTimeOffset? now, bool async,
            CancellationToken cancellationToken, string operation = Operation)
        {
            IcebergCompatChanges();
            ProtocolAction protocol = Protocol();
            MetadataAction current = table.Metadata;
            DateTimeOffset clock = now ?? DateTimeOffset.UtcNow;

            if (TableFeatures.IsTrue(_configuration, CommitTimeline.InCommitTimestampsKey) && !TableFeatures.IsTrue(current.Configuration, CommitTimeline.InCommitTimestampsKey))
            {
                // Turned on now: in-commit timestamps start with this commit, after the time of the one before.
                CommitTimeline timeline = await CommitTimeline.LoadAsync(fileSystem, current, async, cancellationToken).ConfigureAwait(false);
                long previous = (await timeline.TimestampOfAsync(table.Version, async, cancellationToken).ConfigureAwait(false)).ToUnixTimeMilliseconds();
                long timestamp = Math.Max(clock.ToUnixTimeMilliseconds(), previous + 1);
                _configuration[CommitTimeline.EnablementVersionKey] = (table.Version + 1).ToString(CultureInfo.InvariantCulture);
                _configuration[CommitTimeline.EnablementTimestampKey] = timestamp.ToString(CultureInfo.InvariantCulture);
                clock = DateTimeOffset.FromUnixTimeMilliseconds(timestamp);
            }

            // Row tracking coming in names its materialized columns (as Spark); turned on, every file must have its
            // row ids: files without are added again (dataChange false) and the commit gives them ids. Spark takes
            // three commits (protocol, backfill, property); here it is one, so no reader sees a half-done state.
            bool trackingOn = TableFeatures.IsTrue(_configuration, RowTracking.EnableKey);
            if (trackingOn || (Features.Contains(RowTracking.Feature) && !RowTracking.IsSupported(table.Protocol)))
            {
                foreach (var (key, value) in RowTracking.WithMaterializedColumnNames(_configuration)) _configuration.TryAdd(key, value);
            }
            List<AddAction> backfill = trackingOn && !RowTracking.IsEnabled(table.Protocol, table.Metadata)
                ? [.. table.Files.Where(f => f.BaseRowId is null).Select(static f => f.With(dataChange: false, baseRowId: null, defaultRowCommitVersion: null))]
                : [];

            MetadataAction metadata = current.With(configuration: _configuration);
            if (_nameMapping) metadata = SchemaEvolution.WithNameMapping(metadata);
            metadata = SchemaEvolution.WithIcebergNestedIds(metadata); // IcebergCompat 2 and 3 turned on: list and map ids

            bool protocolChanges = !ReferenceEquals(protocol, table.Protocol);
            bool metadataChanges = metadata.SchemaString != current.SchemaString || !SameConfiguration(metadata.Configuration, current.Configuration);
            if (!protocolChanges && !metadataChanges) return null;

            var transaction = Transaction.Start(fileSystem, table, operation)
                .WithParameter("properties", JsonText.Object(recorded));
            if (protocolChanges) transaction.SetProtocol(protocol);
            if (metadataChanges) transaction.SetMetadata(metadata);
            foreach (AddAction add in backfill) transaction.Add(add);
            return await transaction.CommitAsync(clock, async, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// What IcebergCompat does on its own when the properties change, as Delta: turning version 3 on turns row
        /// tracking on unless the properties set it; turning compat off takes iceberg out of the UniForm formats.
        /// </summary>
        private void IcebergCompatChanges()
        {
            int? before = IcebergCompat.EnabledVersion(table.Metadata.Configuration);
            int? after = IcebergCompat.EnabledVersion(_configuration);
            if (after >= 3 && !(before >= 3) && !_configuration.ContainsKey(RowTracking.EnableKey))
                Apply(RowTracking.EnableKey, "true", refuseUnknown: true);
            if (before is not null && after is null && IcebergCompat.UniformIceberg(_configuration))
            {
                string[] rest = [.. _configuration[IcebergCompat.EnabledFormatsKey].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                    .Where(f => !f.Equals("iceberg", StringComparison.OrdinalIgnoreCase))];
                if (rest.Length == 0) _configuration.Remove(IcebergCompat.EnabledFormatsKey);
                else _configuration[IcebergCompat.EnabledFormatsKey] = string.Join(',', rest);
            }
        }



        private static bool SameConfiguration(IReadOnlyDictionary<string, string> a, IReadOnlyDictionary<string, string> b) =>
            a.Count == b.Count && a.All(kv => b.TryGetValue(kv.Key, out string? v) && v == kv.Value);
    }
}
