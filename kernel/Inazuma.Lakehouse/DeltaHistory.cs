using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>The commits of a table as rows, the newest first: what each says of itself, under the names Spark tells it by.</summary>
internal static class DeltaHistory
{
    private const string Parameters = "operationParameters", Metrics = "operationMetrics";

    // (A null is what a writer did not say.)
    private static readonly string[] s_texts = ["userId", "userName", "operation", "isolationLevel", "userMetadata", "engineInfo"];

    private static readonly MapType s_map = new(new Field("key", StringViewType.Default, false), new Field("value", StringViewType.Default, true));

    private static readonly Schema s_schema = new(
    [
        new("version", Int64Type.Default, false),
        new("timestamp", new TimestampType(TimeUnit.Microsecond, "UTC"), false),
        new("userId", StringViewType.Default, true),
        new("userName", StringViewType.Default, true),
        new("operation", StringViewType.Default, true),
        new(Parameters, s_map, true),
        new("readVersion", Int64Type.Default, true),
        new("isolationLevel", StringViewType.Default, true),
        new("isBlindAppend", BooleanType.Default, true),
        new(Metrics, s_map, true),
        new("userMetadata", StringViewType.Default, true),
        new("engineInfo", StringViewType.Default, true),
    ], null);

    /// <summary>The commits there are now, as far back as the log has them.</summary>
    /// <param name="directory">The table's directory.</param>
    /// <param name="limit">The most there may be; null for all.</param>
    /// <param name="async">Whether the log is waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it.</param>
    /// <exception cref="DeltaTableNotFoundException">There is no table.</exception>
    public static async ValueTask<MemoryBatchSource> ReadAsync(string directory, int? limit, bool async, CancellationToken cancellationToken)
    {
        // (To the log's reader 0 is no limit.)
        List<HistoryEntry> commits = limit == 0 ? [] : await History.ReadAsync(new LocalFileSystem(directory), limit ?? 0, async, cancellationToken).ConfigureAwait(false);
        return new("history", s_schema, commits.Count == 0 ? [] : [Rows(commits)]);
    }

    private static RecordBatch Rows(List<HistoryEntry> commits)
    {
        using NativeFixedWidthBuilder<long> versions = new(Int64Type.Default), times = new(s_schema.GetFieldByName("timestamp").DataType), read = new(Int64Type.Default);
        using NativeBooleanBuilder blind = new();
        using NativeListBuilder parameters = Map(), metrics = Map();
        NativeBinaryViewBuilder[] texts = [.. s_texts.Select(static _ => new NativeBinaryViewBuilder(StringViewType.Default))];
        try
        {
            foreach (HistoryEntry commit in commits)
            {
                versions.Append(commit.Version);
                times.Append(commit.Timestamp.ToUnixTimeMilliseconds() * 1000);
                JsonFields.ReadText(commit.CommitInfo?.Json ?? "{}", Append);
            }
            Dictionary<string, NativeColumnBuilder> columns = new(StringComparer.Ordinal) { ["version"] = versions, ["timestamp"] = times, ["readVersion"] = read, ["isBlindAppend"] = blind, [Parameters] = parameters, [Metrics] = metrics };
            for (int t = 0; t < texts.Length; t++) columns.Add(s_texts[t], texts[t]);
            return new(s_schema, [.. s_schema.FieldsList.Select(f => columns[f.Name].ExportArray())], commits.Count);
        }
        finally
        {
            foreach (NativeBinaryViewBuilder text in texts) text.Dispose();
        }

        int Append(ReadOnlySpan<byte> info)
        {
            JsonSlot root = JsonFields.Root(info);
            for (int t = 0; t < texts.Length; t++) AppendText(texts[t], info, JsonFields.Member(info, root, s_texts[t]));
            if (JsonFields.TryInt64(info, JsonFields.Member(info, root, "readVersion"), out long version)) read.Append(version);
            else read.AppendNull();
            JsonTokenType isBlind = JsonFields.Member(info, root, "isBlindAppend").Type;
            if (isBlind is JsonTokenType.True or JsonTokenType.False) blind.Append(isBlind == JsonTokenType.True);
            else blind.AppendNull();
            AppendMap(parameters, info, JsonFields.Member(info, root, Parameters));
            AppendMap(metrics, info, JsonFields.Member(info, root, Metrics));
            return 0;
        }
    }

    private static NativeListBuilder Map() => new(s_map, new NativeStructBuilder(new StructType([s_map.KeyField, s_map.ValueField]), [new NativeBinaryViewBuilder(StringViewType.Default), new NativeBinaryViewBuilder(StringViewType.Default)]));

    private static void AppendMap(NativeListBuilder map, ReadOnlySpan<byte> info, JsonSlot slot)
    {
        if (slot.Type != JsonTokenType.StartObject)
        {
            map.AppendNull();
            return;
        }
        NativeStructBuilder entries = (NativeStructBuilder)map.Values;
        foreach (var (name, value) in JsonFields.Members(info, slot, "The commit info"))
        {
            ((NativeBinaryViewBuilder)entries.Children[0]).AppendUtf8(name);
            AppendText((NativeBinaryViewBuilder)entries.Children[1], info, value);
            entries.EndStruct();
        }
        map.EndList();
    }

    // (What is no text is told as it is written: true, 12, ["day"].)
    private static void AppendText(NativeBinaryViewBuilder texts, ReadOnlySpan<byte> info, JsonSlot slot)
    {
        if (!slot.IsPresent || slot.Type == JsonTokenType.Null) texts.AppendNull();
        else if (slot.Type == JsonTokenType.String) texts.AppendUtf8(JsonFields.String(info, slot, "The commit info"));
        else texts.Append(JsonFields.Text(info, slot));
    }
}
