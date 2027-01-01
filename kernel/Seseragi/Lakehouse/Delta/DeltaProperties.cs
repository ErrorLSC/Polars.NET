using System.Collections.Frozen;
using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Delta.Log;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// The table properties Delta defines, taken alike where a table is made and where it is altered: how each is spelled, which values it takes, and which table feature it brings into the protocol.
/// </summary>
internal static class DeltaProperties
{
    /// <summary>The prefix of a property that asks for a table feature by its name. Like the three below it goes into the protocol and is none of the table's own.</summary>
    public const string FeaturePrefix = "delta.feature.";

    /// <summary>The prefix of what a table with UniForm says of its Iceberg metadata; any setting of Iceberg's may follow.</summary>
    private const string IcebergSettingPrefix = "delta.universalFormat.config.iceberg.";

    /// <summary>The property that raises the reader version.</summary>
    public const string MinReaderVersionKey = "delta.minReaderVersion";

    /// <summary>The property that raises the writer version.</summary>
    public const string MinWriterVersionKey = "delta.minWriterVersion";

    /// <summary>The property by which Spark leaves out its session's defaults, of which there are none here; taken where a table is made.</summary>
    public const string IgnoreProtocolDefaultsKey = "delta.ignoreProtocolDefaults";

    /// <summary>The table properties Delta defines, by any case, to their canonical spelling.</summary>
    private static readonly FrozenDictionary<string, string> Known = ((string[])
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

    /// <summary>The properties that bring a feature into the protocol when they are on, in the order a new table's protocol lists the features.</summary>
    private static readonly (string Key, string Feature)[] Bringing =
    [
        (TableFeatures.AppendOnlyKey, TableFeatures.AppendOnly), (ChangeFeed.EnableKey, TableFeatures.ChangeDataFeed),
        (TableFeatures.EnableDeletionVectorsKey, TableFeatures.DeletionVectors), (TableFeatures.ColumnMappingModeKey, TableFeatures.ColumnMapping),
        (SchemaEvolution.EnableTypeWideningKey, TableFeatures.TypeWidening), (CommitTimeline.InCommitTimestampsKey, TableFeatures.InCommitTimestamp),
        (Checkpoints.PolicyKey, TableFeatures.V2Checkpoint), (RowTracking.EnableKey, RowTracking.Feature),
        (IcebergCompat.EnableV1Key, IcebergCompat.V1Feature), (IcebergCompat.EnableV2Key, IcebergCompat.V2Feature), (IcebergCompat.EnableV3Key, IcebergCompat.V3Feature),
    ];

    /// <summary>The feature a property brings in with this value; null for none.</summary>
    /// <param name="key">The property, in Delta's spelling.</param>
    /// <param name="value">Its value.</param>
    public static string? FeatureOf(string key, string value)
    {
        bool isOn = key switch
        {
            TableFeatures.ColumnMappingModeKey => TableFeatures.ModeNamed(value) is ColumnMappingMode.Name or ColumnMappingMode.Id,
            Checkpoints.PolicyKey => Checkpoints.IsV2(value),
            _ => value.Equals("true", StringComparison.OrdinalIgnoreCase),
        };
        return isOn ? Array.Find(Bringing, b => b.Key == key).Feature : null;
    }

    /// <summary>The features the properties of a table bring in.</summary>
    public static IEnumerable<string> FeaturesOf(IReadOnlyDictionary<string, string> configuration) =>
        Bringing.Where(b => configuration.TryGetValue(b.Key, out string? value) && FeatureOf(b.Key, value) is not null).Select(static b => b.Feature);

    /// <summary>The properties given for a table that is made, each as <see cref="Checked(string, string, bool)"/> has it and the retentions against one another; those that go into the protocol as they are.</summary>
    /// <param name="given">The properties; null for none.</param>
    /// <param name="refuseUnknown">Whether a <c>delta.</c> property Delta does not define is refused, or stored as given.</param>
    /// <exception cref="DeltaException">A property is refused.</exception>
    public static Dictionary<string, string> Checked(IReadOnlyDictionary<string, string>? given, bool refuseUnknown)
    {
        Dictionary<string, string> result = new(StringComparer.Ordinal);
        foreach (var (key, value) in given ?? EmptyMap.Instance)
        {
            ArgumentNullException.ThrowIfNull(value, nameof(given));
            result[IsOfProtocol(key) ? key : Checked(key, value, refuseUnknown)] = value;
        }
        Intervals.ValidateSet(result);
        return result;

        static bool IsOfProtocol(string key) => key.StartsWith(FeaturePrefix, StringComparison.OrdinalIgnoreCase) || key.Equals(MinReaderVersionKey, StringComparison.OrdinalIgnoreCase)
            || key.Equals(MinWriterVersionKey, StringComparison.OrdinalIgnoreCase) || key.Equals(IgnoreProtocolDefaultsKey, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>A property in Delta's spelling, its value looked at; one Delta does not define as it is given.</summary>
    /// <param name="key">The property, none that goes into the protocol.</param>
    /// <param name="value">The value it is to have.</param>
    /// <param name="refuseUnknown">Whether a <c>delta.</c> property Delta does not define is refused.</param>
    /// <exception cref="DeltaException">It is unknown, a constraint, or does not take the value.</exception>
    public static string Checked(string key, string value, bool refuseUnknown)
    {
        if (key.StartsWith(Constraints.ConfigurationPrefix, StringComparison.OrdinalIgnoreCase)) throw new DeltaException(AlterTable.ConstraintPropertyRefused(key));
        if (Known.GetValueOrDefault(key) is not { } known)
        {
            return refuseUnknown && key.StartsWith("delta.", StringComparison.OrdinalIgnoreCase) && !key.StartsWith(IcebergSettingPrefix, StringComparison.OrdinalIgnoreCase)
                ? throw new DeltaException($"The table property '{key}' is not one Delta defines: check its spelling. (A property of your own has another prefix than 'delta.'.)")
                : key;
        }
        if (known == TableFeatures.ColumnMappingModeKey)
        {
            if (TableFeatures.ModeNamed(value) is null) throw new DeltaException($"The property {known} takes none, name or id, not '{value}'.");
        }
        else if (known == Checkpoints.PolicyKey)
        {
            if (value is not ("classic" or "v2")) throw new DeltaException($"The property {known} takes 'classic' or 'v2', not '{value}'.");
        }
        else if (known == RowTracking.SuspendedKey || Array.Exists(Bringing, b => b.Key == known))
        {
            if (!value.Equals("true", StringComparison.OrdinalIgnoreCase) && !value.Equals("false", StringComparison.OrdinalIgnoreCase))
                throw new DeltaException($"The property {known} takes true or false, not '{value}'.");
        }
        else if (Intervals.Keys.Contains(known)) Intervals.Validate(known, value);
        else FilePrefixes.Validate(known, value);
        return known;
    }

    /// <summary>The feature a <c>delta.feature.&lt;name&gt;</c> property adds; its value must be <c>supported</c>.</summary>
    public static string FeatureNamed(string key, string value) =>
        value.Equals("supported", StringComparison.OrdinalIgnoreCase) || value.Equals("enabled", StringComparison.OrdinalIgnoreCase)
            ? FeatureToAdd(key[FeaturePrefix.Length..])
            : throw new DeltaException($"The property {key} takes 'supported', not '{value}'.");

    /// <summary>A version a <c>delta.minReaderVersion</c> or <c>delta.minWriterVersion</c> property gives.</summary>
    public static int Version(string key, string value, int lowest, int highest) =>
        int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int version) && version >= lowest && version <= highest
            ? version
            : throw new DeltaException($"The property {key} takes a version from {lowest} to {highest}, not '{value}'.");

    /// <summary>
    /// The feature a name given to add stands for. Refused: one this kernel does not know, and IcebergCompatV1, which it
    /// reads and keeps on tables upgraded from it but does not write.
    /// </summary>
    public static string FeatureToAdd(string name)
    {
        string feature = TableFeatures.SupportedFeatureNamed(name)
                         ?? throw new DeltaException($"The table feature '{name}' is unknown or not supported by this kernel.");
        return feature == IcebergCompat.V1Feature
            ? throw new DeltaException($"The table feature '{name}' (IcebergCompatV1) is not written by this kernel: use {IcebergCompat.V2Feature} or {IcebergCompat.V3Feature}.")
            : feature;
    }
}
