using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta.Actions;

/// <summary>One action of the transaction log.</summary>
public abstract class DeltaAction
{
    private protected DeltaAction() { }
}

/// <summary>The protocol versions and table features a reader and a writer must implement.</summary>
public sealed class ProtocolAction : DeltaAction
{
    /// <summary>The lowest reader version that may read the table.</summary>
    public required int MinReaderVersion { get; init; }
    /// <summary>The lowest writer version that may write the table.</summary>
    public required int MinWriterVersion { get; init; }
    /// <summary>Reader table features; null when the reader version is below 3.</summary>
    public IReadOnlyList<string>? ReaderFeatures { get; init; }
    /// <summary>Writer table features; null when the writer version is below 7.</summary>
    public IReadOnlyList<string>? WriterFeatures { get; init; }
}

/// <summary>The table metadata: schema, partitioning and configuration.</summary>
public sealed class MetadataAction : DeltaAction
{
    /// <summary>The table id.</summary>
    public required string Id { get; init; }
    /// <summary>The table name, if set.</summary>
    public string? Name { get; init; }
    /// <summary>The table description, if set.</summary>
    public string? Description { get; init; }
    /// <summary>The data file format, in practice <c>parquet</c>.</summary>
    public string FormatProvider { get; init; } = "parquet";
    /// <summary>Format options.</summary>
    public IReadOnlyDictionary<string, string> FormatOptions { get; init; } = EmptyMap.Instance;
    /// <summary>The schema as JSON text.</summary>
    public required string SchemaString { get; init; }
    /// <summary>The partition columns in order.</summary>
    public IReadOnlyList<string> PartitionColumns { get; init; } = [];
    /// <summary>Table properties.</summary>
    public IReadOnlyDictionary<string, string> Configuration { get; init; } = EmptyMap.Instance;
    /// <summary>Creation time in milliseconds since the epoch, if recorded.</summary>
    public long? CreatedTime { get; init; }

    /// <summary>The same metadata with the parts given replaced (null: kept).</summary>
    internal MetadataAction With(string? schemaString = null, IReadOnlyList<string>? partitionColumns = null, IReadOnlyDictionary<string, string>? configuration = null) => new()
    {
        Id = Id, Name = Name, Description = Description, FormatProvider = FormatProvider, FormatOptions = FormatOptions,
        SchemaString = schemaString ?? SchemaString, PartitionColumns = partitionColumns ?? PartitionColumns,
        Configuration = configuration ?? Configuration, CreatedTime = CreatedTime,
    };
}

/// <summary>Adds a data file to the table.</summary>
public sealed class AddAction : DeltaAction
{
    /// <summary>The path as written in the log: relative to the table root and URL-encoded, or an absolute URI.</summary>
    public required string Path { get; init; }
    /// <summary>Partition column to value; a null value is a null partition.</summary>
    public IReadOnlyDictionary<string, string?> PartitionValues { get; init; } = EmptyMap.Nullable;
    /// <summary>File size in bytes.</summary>
    public long Size { get; init; }
    /// <summary>File modification time in milliseconds since the epoch.</summary>
    public long ModificationTime { get; init; }
    /// <summary>False when the action only rearranges existing data.</summary>
    public bool DataChange { get; init; } = true;
    /// <summary>File statistics as JSON text, if present.</summary>
    public string? Stats
    {
        // Read from the log, the statistics are kept as UTF-8 (StatsText) and made a string only when asked for.
        get => _stats ??= _statsText is { } text ? System.Text.Encoding.UTF8.GetString(text.Span) : null;
        init
        {
            _stats = value;
            _statsText = null;
        }
    }

    /// <summary>
    /// The statistics as UTF-8 JSON text, when they were read as such (a commit's line); null otherwise (then see
    /// <see cref="Stats"/>). File skipping reads them without making a string.
    /// </summary>
    internal ReadOnlyMemory<byte>? StatsText
    {
        get => _statsText;
        init
        {
            _statsText = value;
            _stats = null;
        }
    }

    private string? _stats;
    private ReadOnlyMemory<byte>? _statsText;

    /// <summary>
    /// The same file with its data change and row ids given (every other field kept; the statistics in the form they
    /// are held, UTF-8 or a string).
    /// </summary>
    internal AddAction With(bool dataChange, long? baseRowId, long? defaultRowCommitVersion) => new()
    {
        Path = Path, PartitionValues = PartitionValues, Size = Size, ModificationTime = ModificationTime, DataChange = dataChange,
        HeldStats = (_stats, _statsText), Tags = Tags, DeletionVector = DeletionVector, BaseRowId = baseRowId,
        DefaultRowCommitVersion = defaultRowCommitVersion, ClusteringProvider = ClusteringProvider,
    };

    /// <summary>
    /// The remove of this file as Spark writes one: with its extended metadata (partition values, size, deletion vector,
    /// row tracking fields), at <paramref name="deletionTimestamp"/> (milliseconds since the epoch).
    /// </summary>
    public RemoveAction ToRemove(long deletionTimestamp, bool dataChange = true) => new()
    {
        Path = Path, DeletionTimestamp = deletionTimestamp, DataChange = dataChange, ExtendedFileMetadata = true,
        PartitionValues = PartitionValues, Size = Size, Tags = Tags, DeletionVector = DeletionVector, BaseRowId = BaseRowId,
        DefaultRowCommitVersion = DefaultRowCommitVersion,
    };

    /// <summary>The statistics as another add holds them (a copy keeps their form).</summary>
    private (string? Text, ReadOnlyMemory<byte>? Utf8) HeldStats
    {
        init => (_stats, _statsText) = value;
    }

    /// <summary>File tags, if present.</summary>
    public IReadOnlyDictionary<string, string?>? Tags { get; init; }
    /// <summary>The deletion vector of the file, if it has one.</summary>
    public DeletionVectorDescriptor? DeletionVector { get; init; }
    /// <summary>The first row id of the file under row tracking.</summary>
    public long? BaseRowId { get; init; }
    /// <summary>The version that first added the file under row tracking.</summary>
    public long? DefaultRowCommitVersion { get; init; }
    /// <summary>The clustering implementation that wrote the file, if any.</summary>
    public string? ClusteringProvider { get; init; }

    /// <summary>The path with URL encoding removed.</summary>
    public string DecodedPath => Uri.UnescapeDataString(Path);

    private static readonly byte[][] RecordsName = JsonFields.Names("numRecords");

    /// <summary>How many rows the file has, those a deletion vector marks among them; null when its statistics do not tell. (Read anew at each call, without a string made of the statistics.)</summary>
    internal long? NumRecords => ReadStats(static json =>
    {
        Span<JsonSlot> found = stackalloc JsonSlot[1];
        return JsonFields.TryObject(json, RecordsName, found, FileStats.MaxDepth) && JsonFields.TryInt64(json, found[0], out long records) ? records : (long?)null;
    });

    /// <summary>The statistics' text read, in the form it is held; the default when there is none, or it is no JSON.</summary>
    internal T? ReadStats<T>(JsonUtf8Reader<T> read)
    {
        try
        {
            return _statsText is { } text ? read(text.Span) : _stats is { Length: > 0 } json ? JsonFields.ReadText(json, read) : default;
        }
        catch (JsonSyntaxException)
        {
            return default;
        }
    }

    private FileStats? _parsedStats;
    private bool _statsParsed;

    /// <summary>The statistics parsed from <see cref="Stats"/>, or null when there are none.</summary>
    public FileStats? ParsedStats
    {
        get
        {
            if (!_statsParsed)
            {
                _parsedStats = FileStats.Parse(Stats);
                _statsParsed = true;
            }
            return _parsedStats;
        }
    }
}

/// <summary>Removes a data file from the table.</summary>
public sealed class RemoveAction : DeltaAction
{
    /// <summary>The path as written in the log.</summary>
    public required string Path { get; init; }
    /// <summary>When the file was removed, in milliseconds since the epoch.</summary>
    public long? DeletionTimestamp { get; init; }
    /// <summary>False when the action only rearranges existing data.</summary>
    public bool DataChange { get; init; } = true;
    /// <summary>Whether the fields below were written.</summary>
    public bool ExtendedFileMetadata { get; init; }
    /// <summary>Partition values of the removed file, if written.</summary>
    public IReadOnlyDictionary<string, string?>? PartitionValues { get; init; }
    /// <summary>Size of the removed file, if written.</summary>
    public long? Size { get; init; }
    /// <summary>Tags of the removed file, if written.</summary>
    public IReadOnlyDictionary<string, string?>? Tags { get; init; }
    /// <summary>The deletion vector the removed file had, if any.</summary>
    public DeletionVectorDescriptor? DeletionVector { get; init; }
    /// <summary>The first row id of the file under row tracking.</summary>
    public long? BaseRowId { get; init; }
    /// <summary>The version that first added the file under row tracking.</summary>
    public long? DefaultRowCommitVersion { get; init; }
}

/// <summary>Adds a change data file, read only by change data feed queries.</summary>
public sealed class CdcAction : DeltaAction
{
    /// <summary>The path as written in the log.</summary>
    public required string Path { get; init; }
    /// <summary>Partition column to value.</summary>
    public IReadOnlyDictionary<string, string?> PartitionValues { get; init; } = EmptyMap.Nullable;
    /// <summary>File size in bytes.</summary>
    public long Size { get; init; }
    /// <summary>File tags, if present.</summary>
    public IReadOnlyDictionary<string, string?>? Tags { get; init; }
}

/// <summary>The progress of an application writing to the table.</summary>
public sealed class TxnAction : DeltaAction
{
    /// <summary>The application id.</summary>
    public required string AppId { get; init; }
    /// <summary>The application's own version.</summary>
    public required long Version { get; init; }
    /// <summary>When it was last updated, in milliseconds since the epoch.</summary>
    public long? LastUpdated { get; init; }
}

/// <summary>Configuration of a named domain.</summary>
public sealed class DomainMetadataAction : DeltaAction
{
    /// <summary>The domain name.</summary>
    public required string Domain { get; init; }
    /// <summary>The configuration text.</summary>
    public required string Configuration { get; init; }
    /// <summary>True when this action removes the domain.</summary>
    public bool Removed { get; init; }
}

/// <summary>Provenance of a commit. Its content is free-form; the fields here are the ones the protocol gives meaning.</summary>
public sealed class CommitInfoAction : DeltaAction
{
    /// <summary>The whole action as JSON text.</summary>
    public required string Json { get; init; }
    /// <summary>The writer's clock at commit, in milliseconds since the epoch, if written.</summary>
    public long? Timestamp { get; init; }
    /// <summary>The in-commit timestamp, if the feature is on.</summary>
    public long? InCommitTimestamp { get; init; }
    /// <summary>The operation name, if written.</summary>
    public string? Operation { get; init; }
}

/// <summary>Points from a V2 checkpoint at a sidecar file holding file actions.</summary>
public sealed class SidecarAction : DeltaAction
{
    /// <summary>The file name inside <c>_delta_log/_sidecars</c>, or an absolute URI.</summary>
    public required string Path { get; init; }
    /// <summary>The file size in bytes.</summary>
    public long SizeInBytes { get; init; }
    /// <summary>The file modification time in milliseconds since the epoch.</summary>
    public long ModificationTime { get; init; }
}

/// <summary>Describes a V2 checkpoint.</summary>
public sealed class CheckpointMetadataAction : DeltaAction
{
    /// <summary>The version the checkpoint was taken at.</summary>
    public required long Version { get; init; }
}
