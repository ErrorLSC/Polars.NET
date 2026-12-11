using System.Buffers.Text;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta.Actions;

/// <summary>Reads the actions of a JSON commit file: one action per line.</summary>
/// <remarks>
/// Lines are read token by token (<see cref="JsonTokenReader"/>) with the rules of a JSON document reader: a line is
/// one valid JSON value (nested at most 64 levels deep); of an action's fields named more than once the last counts; a
/// field of another kind than the protocol's reads as absent, except an integer that is not a whole 64-bit number, a
/// list item that is not a string, which are errors. A line that is not UTF-8 is refused (strings are checked). A large
/// commit is read in parts on several threads.
/// </remarks>
public static class ActionParser
{
    /// <summary>The deepest nesting of a line (as a JSON document reader allows it).</summary>
    private const int MaxDepth = 64;

    /// <summary>Commits larger than this are cut at lines into parts of about this size, read on several threads.</summary>
    private const int PartBytes = 1 << 20;

    /// <summary>
    /// Reads all actions of a commit file of the storage (read into native memory, freed once parsed), or null when it
    /// does not exist.
    /// </summary>
    /// <exception cref="DeltaException">A line is not valid JSON or an action lacks a required field.</exception>
    public static List<DeltaAction>? ParseFile(IFileSystem fileSystem, string path) => DualMode.Sync(ParseFileAsync(fileSystem, path, async: false, default));

    /// <inheritdoc cref="ParseFile"/>
    public static async ValueTask<List<DeltaAction>?> ParseFileAsync(IFileSystem fileSystem, string path, bool async, CancellationToken cancellationToken)
    {
        using FileBytes? content = await fileSystem.ReadFileAsync(path, async, cancellationToken).ConfigureAwait(false);
        try
        {
            return content is null ? null : ParseCommit(content.Memory);
        }
        catch (DeltaException e) when (e.GetType() == typeof(DeltaException))
        {
            throw new DeltaException($"{path}: {e.Message}", e); // the file the line is in
        }
    }

    /// <summary>Reads all actions of a commit file. Lines holding an action this kernel does not know are skipped.</summary>
    /// <exception cref="DeltaException">A line is not valid JSON or an action lacks a required field.</exception>
    public static List<DeltaAction> ParseCommit(ReadOnlyMemory<byte> content)
    {
        if (content.Length <= 2 * PartBytes)
        {
            List<DeltaAction> actions = [];
            ParseLines(content.Span, 0, content.Length, actions);
            return actions;
        }
        // Parts cut after a newline, read side by side; the first failing part (in the file's order) fails the commit.
        List<(int Start, int Length)> parts = [];
        ReadOnlySpan<byte> span = content.Span;
        for (int start = 0; start < span.Length;)
        {
            int end = Math.Min(span.Length, start + PartBytes);
            if (end < span.Length)
            {
                int newline = span[end..].IndexOf((byte)'\n');
                end = newline < 0 ? span.Length : end + newline + 1;
            }
            parts.Add((start, end - start));
            start = end;
        }
        var results = new List<DeltaAction>[parts.Count];
        var failures = new Exception?[parts.Count];
        WorkGroup.For(0, parts.Count, Environment.ProcessorCount, i =>
        {
            try
            {
                List<DeltaAction> part = [];
                ParseLines(content.Span, parts[i].Start, parts[i].Length, part);
                results[i] = part;
            }
            catch (DeltaException e)
            {
                failures[i] = e;
            }
        });
        if (failures.FirstOrDefault(static f => f is not null) is { } failure) ExceptionDispatchInfo.Capture(failure).Throw();
        List<DeltaAction> all = new(results.Sum(static r => r.Count));
        foreach (List<DeltaAction> part in results) all.AddRange(part);
        return all;
    }

    /// <summary>Reads one action. Returns null for an action this kernel does not know.</summary>
    /// <exception cref="DeltaException">The line is not one valid JSON object or the action lacks a required field.</exception>
    public static DeltaAction? ParseLine(ReadOnlyMemory<byte> line)
    {
        List<DeltaAction> actions = [];
        int records = ParseLines(line.Span, 0, line.Length, actions);
        if (records != 1) throw new DeltaException("A log line is not valid JSON: it holds no value, or several.");
        return actions.Count == 0 ? null : actions[0];
    }

    // The actions of whole lines (blank lines skipped) of the commit's bytes from start: the lines read. A refusal names
    // the line of the commit it is about.
    private static int ParseLines(ReadOnlySpan<byte> commit, int start, int length, List<DeltaAction> actions)
    {
        ReadOnlySpan<byte> lines = commit.Slice(start, length);
        var reader = JsonTokenReader.Lines(lines);
        // The statistics of these lines take fewer bytes than the lines: a small commit's arena stays small.
        using var shared = new SharedValues(Math.Min(ByteArena.DefaultFirstChunkBytes, lines.Length));
        int records = 0;
        try
        {
            while (reader.NextRecord())
            {
                records++;
                if (ReadLine(ref reader, shared) is { } action) actions.Add(action);
            }
            return records;
        }
        catch (JsonSyntaxException e)
        {
            throw AtLine(commit, start + e.Position, $"A log line is not valid JSON: {e.Message}", e);
        }
        catch (Exception e) when (e is InvalidOperationException or FormatException)
        {
            throw AtLine(commit, start + reader.BytesConsumed, $"A log action has a field of the wrong type: {e.Message}", e);
        }
        catch (DeltaException e) when (e.GetType() == typeof(DeltaException))
        {
            throw AtLine(commit, start + reader.BytesConsumed, e.Message, e);
        }

        // The line holding a byte of the commit (counted from 1), in front of the refusal: counted only when refused.
        static DeltaException AtLine(ReadOnlySpan<byte> commit, int at, string message, Exception inner) =>
            new($"Line {commit[..Math.Clamp(at, 0, commit.Length)].Count((byte)'\n') + 1}: {message}", inner);
    }

    // One line (the reader before its first token): its action, the first of its fields that is an object and names an
    // action this kernel knows; the rest of the line read through.
    private static DeltaAction? ReadLine(ref JsonTokenReader reader, SharedValues shared)
    {
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            if (reader.TokenType is JsonTokenType.StartArray) JsonFields.Skip(ref reader, MaxDepth);
            reader.Read();
            throw new DeltaException("A log line is not a JSON object.");
        }
        DeltaAction? action = null;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            int kind = action is null ? JsonFields.IndexOfName(in reader, Kinds) : -1;
            reader.Read();
            if (kind >= 0 && reader.TokenType == JsonTokenType.StartObject) action = ReadAction(kind, ref reader, shared);
            else JsonFields.Skip(ref reader, MaxDepth);
        }
        reader.Read(); // nothing else on the line
        return action;
    }

    // The action kinds, as the fields of a line name them.
    private static readonly byte[][] Kinds =
        JsonFields.Names("sidecar", "checkpointMetadata", "add", "remove", "metaData", "protocol", "txn", "cdc", "domainMetadata", "commitInfo");

    // The action of kind (an index of Kinds), the reader on its object's start (left on its end).
    private static DeltaAction ReadAction(int kind, ref JsonTokenReader reader, SharedValues shared)
    {
        ReadOnlySpan<byte> source = reader.Source;
        int start = reader.TokenStartIndex;
        switch (kind)
        {
            case 0:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[SidecarFields.Length];
                JsonFields.Collect(ref reader, SidecarFields, f, MaxDepth);
                return new SidecarAction
                {
                    Path = Required(source, f[0], "path", "sidecar"),
                    SizeInBytes = Long(source, f[1]) ?? 0,
                    ModificationTime = Long(source, f[2]) ?? 0,
                };
            }
            case 1:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[CheckpointMetadataFields.Length];
                JsonFields.Collect(ref reader, CheckpointMetadataFields, f, MaxDepth);
                return new CheckpointMetadataAction { Version = Long(source, f[0]) ?? throw Missing("version", "checkpointMetadata") };
            }
            case 2:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[AddFields.Length];
                JsonFields.Collect(ref reader, AddFields, f, MaxDepth);
                return new AddAction
                {
                    Path = Required(source, f[0], "path", "add"),
                    PartitionValues = shared.PartitionValues(source, f[1]) ?? EmptyMap.Nullable,
                    Size = Long(source, f[2]) ?? 0,
                    ModificationTime = Long(source, f[3]) ?? 0,
                    DataChange = Bool(f[4], true),
                    StatsText = f[5].Type == JsonTokenType.String ? Utf8(source, f[5], shared.Texts) : (ReadOnlyMemory<byte>?)null,
                    Tags = NullableMap(source, f[6]),
                    DeletionVector = ReadDeletionVector(source, f[7]),
                    BaseRowId = Long(source, f[8]),
                    DefaultRowCommitVersion = Long(source, f[9]),
                    ClusteringProvider = Str(source, f[10]),
                };
            }
            case 3:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[RemoveFields.Length];
                JsonFields.Collect(ref reader, RemoveFields, f, MaxDepth);
                return new RemoveAction
                {
                    Path = Required(source, f[0], "path", "remove"),
                    DeletionTimestamp = Long(source, f[1]),
                    DataChange = Bool(f[2], true),
                    ExtendedFileMetadata = Bool(f[3], false),
                    PartitionValues = NullableMap(source, f[4]),
                    Size = Long(source, f[5]),
                    DeletionVector = ReadDeletionVector(source, f[6]),
                    BaseRowId = Long(source, f[7]),
                    DefaultRowCommitVersion = Long(source, f[8]),
                };
            }
            case 4:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[MetadataFields.Length];
                JsonFields.Collect(ref reader, MetadataFields, f, MaxDepth);
                string provider = "parquet";
                IReadOnlyDictionary<string, string> formatOptions = EmptyMap.Instance;
                if (f[3].Type == JsonTokenType.StartObject)
                {
                    Span<JsonSlot> format = stackalloc JsonSlot[FormatFields.Length];
                    JsonFields.Collect(source, f[3], FormatFields, format, "metaData.format");
                    provider = Str(source, format[0]) ?? provider;
                    formatOptions = Map(source, format[1]);
                }
                return new MetadataAction
                {
                    Id = Required(source, f[0], "id", "metaData"),
                    Name = Str(source, f[1]),
                    Description = Str(source, f[2]),
                    FormatProvider = provider,
                    FormatOptions = formatOptions,
                    SchemaString = Required(source, f[4], "schemaString", "metaData"),
                    PartitionColumns = Strings(source, f[5], "partitionColumns") ?? [],
                    Configuration = Map(source, f[6]),
                    CreatedTime = Long(source, f[7]),
                };
            }
            case 5:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[ProtocolFields.Length];
                JsonFields.Collect(ref reader, ProtocolFields, f, MaxDepth);
                return new ProtocolAction
                {
                    MinReaderVersion = ActionValues.Int32(Long(source, f[0]) ?? throw Missing("minReaderVersion", "protocol"), "minReaderVersion", "protocol"),
                    MinWriterVersion = ActionValues.Int32(Long(source, f[1]) ?? throw Missing("minWriterVersion", "protocol"), "minWriterVersion", "protocol"),
                    ReaderFeatures = Strings(source, f[2], "readerFeatures"),
                    WriterFeatures = Strings(source, f[3], "writerFeatures"),
                };
            }
            case 6:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[TxnFields.Length];
                JsonFields.Collect(ref reader, TxnFields, f, MaxDepth);
                return new TxnAction
                {
                    AppId = Required(source, f[0], "appId", "txn"),
                    Version = Long(source, f[1]) ?? throw Missing("version", "txn"),
                    LastUpdated = Long(source, f[2]),
                };
            }
            case 7:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[CdcFields.Length];
                JsonFields.Collect(ref reader, CdcFields, f, MaxDepth);
                return new CdcAction
                {
                    Path = Required(source, f[0], "path", "cdc"),
                    PartitionValues = NullableMap(source, f[1]) ?? EmptyMap.Nullable,
                    Size = Long(source, f[2]) ?? 0,
                    Tags = NullableMap(source, f[3]),
                };
            }
            case 8:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[DomainMetadataFields.Length];
                JsonFields.Collect(ref reader, DomainMetadataFields, f, MaxDepth);
                return new DomainMetadataAction
                {
                    Domain = Required(source, f[0], "domain", "domainMetadata"),
                    Configuration = Str(source, f[1]) ?? "",
                    Removed = Bool(f[2], false),
                };
            }
            default:
            {
                Span<JsonSlot> f = stackalloc JsonSlot[CommitInfoFields.Length];
                JsonFields.Collect(ref reader, CommitInfoFields, f, MaxDepth);
                return new CommitInfoAction
                {
                    Json = Encoding.UTF8.GetString(source[start..reader.BytesConsumed]),
                    Timestamp = Long(source, f[0]),
                    InCommitTimestamp = Long(source, f[1]),
                    Operation = Str(source, f[2]),
                };
            }
        }
    }

    private static readonly byte[][] SidecarFields = JsonFields.Names("path", "sizeInBytes", "modificationTime");
    private static readonly byte[][] CheckpointMetadataFields = JsonFields.Names("version");
    private static readonly byte[][] AddFields = JsonFields.Names("path", "partitionValues", "size", "modificationTime", "dataChange", "stats", "tags",
        "deletionVector", "baseRowId", "defaultRowCommitVersion", "clusteringProvider");
    private static readonly byte[][] RemoveFields = JsonFields.Names("path", "deletionTimestamp", "dataChange", "extendedFileMetadata", "partitionValues",
        "size", "deletionVector", "baseRowId", "defaultRowCommitVersion");
    private static readonly byte[][] CdcFields = JsonFields.Names("path", "partitionValues", "size", "tags");
    private static readonly byte[][] MetadataFields = JsonFields.Names("id", "name", "description", "format", "schemaString", "partitionColumns",
        "configuration", "createdTime");
    private static readonly byte[][] FormatFields = JsonFields.Names("provider", "options");
    private static readonly byte[][] ProtocolFields = JsonFields.Names("minReaderVersion", "minWriterVersion", "readerFeatures", "writerFeatures");
    private static readonly byte[][] TxnFields = JsonFields.Names("appId", "version", "lastUpdated");
    private static readonly byte[][] DomainMetadataFields = JsonFields.Names("domain", "configuration", "removed");
    private static readonly byte[][] CommitInfoFields = JsonFields.Names("timestamp", "inCommitTimestamp", "operation");
    private static readonly byte[][] DeletionVectorFields = JsonFields.Names("storageType", "pathOrInlineDv", "offset", "sizeInBytes", "cardinality");

    private static DeletionVectorDescriptor? ReadDeletionVector(ReadOnlySpan<byte> source, JsonSlot slot)
    {
        if (slot.Type != JsonTokenType.StartObject) return null;
        Span<JsonSlot> f = stackalloc JsonSlot[DeletionVectorFields.Length];
        JsonFields.Collect(source, slot, DeletionVectorFields, f, "deletionVector");
        return new DeletionVectorDescriptor
        {
            StorageType = Required(source, f[0], "storageType", "deletionVector"),
            PathOrInlineDv = Required(source, f[1], "pathOrInlineDv", "deletionVector"),
            Offset = Long(source, f[2]) is long offset ? ActionValues.Int32(offset, "offset", "deletionVector", nonNegative: true) : null,
            SizeInBytes = ActionValues.Int32(Long(source, f[3]) ?? throw Missing("sizeInBytes", "deletionVector"), "sizeInBytes", "deletionVector", nonNegative: true),
            Cardinality = Long(source, f[4]) ?? throw Missing("cardinality", "deletionVector"),
        };
    }

    /// <summary>
    /// What the adds of a part of a commit share: their statistics' bytes (slices of shared chunks, no string per file),
    /// and their partition values (one read-only map for each distinct text, as files of a partition repeat it).
    /// </summary>
    private sealed class SharedValues(int firstChunkBytes) : IDisposable
    {
        private const int MostMaps = 4096;
        private ByteArrayDictionary? _mapTexts; // made at the first map
        private readonly List<IReadOnlyDictionary<string, string?>> _maps = [];

        public ByteArena Texts { get; } = new(firstChunkBytes);

        public IReadOnlyDictionary<string, string?>? PartitionValues(ReadOnlySpan<byte> source, JsonSlot slot)
        {
            if (slot.Type != JsonTokenType.StartObject) return null;
            ReadOnlySpan<byte> text = source.Slice(slot.Start, slot.Length);
            _mapTexts ??= new ByteArrayDictionary();
            int index = _mapTexts.IndexOf(text);
            if (index >= 0) return _maps[index];
            Dictionary<string, string?> map = NullableMap(source, slot)!;
            if (_maps.Count < MostMaps)
            {
                _mapTexts.GetOrAdd(text);
                _maps.Add(map);
            }
            return map;
        }

        public void Dispose() => _mapTexts?.Dispose();
    }

    // ------------------------------------------------------------------ values, as a JSON document reader reads them

    private static DeltaException Missing(string field, string action) => ActionValues.Missing(field, action);

    private static string? Str(ReadOnlySpan<byte> source, JsonSlot slot) =>
        slot.Type == JsonTokenType.String ? Text(source, slot) : null;

    private static string Required(ReadOnlySpan<byte> source, JsonSlot slot, string name, string action) => Str(source, slot) ?? throw Missing(name, action);

    // A number that must be a whole 64-bit integer (anything else is an error, as reading it as Int64 is).
    private static long? Long(ReadOnlySpan<byte> source, JsonSlot slot)
    {
        if (slot.Type != JsonTokenType.Number) return null;
        ReadOnlySpan<byte> text = source.Slice(slot.Start, slot.Length);
        if (JsonNumbers.TryInt64(text, out long value)) return value;
        if (Utf8Parser.TryParse(text, out value, out int used) && used == text.Length) return value;
        throw new FormatException($"The number {Encoding.UTF8.GetString(text)} is not a 64-bit integer.");
    }

    private static bool Bool(JsonSlot slot, bool fallback) => slot.Type switch
    {
        JsonTokenType.True => true,
        JsonTokenType.False => false,
        _ => fallback,
    };

    // An array of strings; an item of another kind, null among them, is an error.
    private static List<string>? Strings(ReadOnlySpan<byte> source, JsonSlot slot, string name)
    {
        if (slot.Type != JsonTokenType.StartArray) return null;
        var reader = JsonTokenReader.Value(source.Slice(slot.Start, slot.Length));
        reader.Read();
        List<string> list = [];
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray)
        {
            list.Add(reader.TokenType switch
            {
                JsonTokenType.String => reader.GetString()!,
                JsonTokenType.Null => throw new DeltaException($"The list '{name}' holds a null."),
                _ => throw new InvalidOperationException($"An item of the list '{name}' is a {reader.TokenType}, not a string."),
            });
        }
        return list;
    }

    private static IReadOnlyDictionary<string, string> Map(ReadOnlySpan<byte> source, JsonSlot slot)
    {
        Dictionary<string, string?>? map = NullableMap(source, slot);
        if (map is null || map.Count == 0) return EmptyMap.Instance;
        var result = new Dictionary<string, string>(map.Count, StringComparer.Ordinal);
        foreach (var (key, value) in map)
        {
            if (value is not null) result[key] = value;
        }
        return result;
    }

    // An object's fields as text: strings unescaped, null as null, anything else as written.
    private static Dictionary<string, string?>? NullableMap(ReadOnlySpan<byte> source, JsonSlot slot)
    {
        if (slot.Type != JsonTokenType.StartObject) return null;
        var reader = JsonTokenReader.Value(source.Slice(slot.Start, slot.Length));
        reader.Read();
        var map = new Dictionary<string, string?>(StringComparer.Ordinal);
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            string name = reader.GetString()!;
            reader.Read();
            int start = reader.TokenStartIndex;
            map[name] = reader.TokenType switch
            {
                JsonTokenType.Null => null,
                JsonTokenType.String => reader.GetString(),
                JsonTokenType.StartObject or JsonTokenType.StartArray => Raw(ref reader, start),
                _ => Encoding.UTF8.GetString(reader.ValueSpan),
            };
        }
        return map;

        static string Raw(ref JsonTokenReader reader, int start)
        {
            reader.Skip();
            return Encoding.UTF8.GetString(reader.Source[start..reader.BytesConsumed]);
        }
    }

    // A string's value as UTF-8 in texts: its content unescaped.
    private static ReadOnlyMemory<byte> Utf8(ReadOnlySpan<byte> source, JsonSlot slot, ByteArena texts)
    {
        ReadOnlySpan<byte> content = source.Slice(slot.Start, slot.Length);
        if (!slot.Escaped) return texts.Add(content);
        return texts.Take(JsonStrings.Unescape(content, texts.GetSpan(content.Length), slot.Start));
    }

    // A string's value: its content unescaped (into scratch written before it is read: not zeroed).
    [System.Runtime.CompilerServices.SkipLocalsInit]
    private static string Text(ReadOnlySpan<byte> source, JsonSlot slot)
    {
        ReadOnlySpan<byte> content = source.Slice(slot.Start, slot.Length);
        if (!slot.Escaped) return Encoding.UTF8.GetString(content);
        const int StackBytes = 512;
        if (content.Length <= StackBytes) return Unescaped(content, stackalloc byte[StackBytes], slot.Start);
        using var scratch = new NativeByteBuffer(content.Length, pooled: true);
        return Unescaped(content, scratch.Span, slot.Start);

        static string Unescaped(ReadOnlySpan<byte> content, Span<byte> into, int at) => Encoding.UTF8.GetString(into[..JsonStrings.Unescape(content, into, at)]);
    }
}
