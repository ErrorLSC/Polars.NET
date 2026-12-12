using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Polars.NET.Core.Exceptions;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Delta;

/// <summary>
/// Restore and history of a Delta table through the managed kernel (see <see cref="Kaminari.Seseragi.Lakehouse.Delta.Restore"/>
/// and <see cref="Kaminari.Seseragi.Lakehouse.Delta.History"/>). The public Delta API calls it.
/// </summary>
internal static class DeltaKernelHistory
{
    /// <summary>Brings the table back to a version, or to the version current at a time.</summary>
    public static RestoreResult Restore(
        string tablePath, long? version = null, DateTimeOffset? timestamp = null, bool ignoreMissingFiles = false,
        bool protocolDowngradeAllowed = false, CloudArgs? cloud = null) =>
        DualMode.Sync(RestoreAsync(tablePath, version, timestamp, ignoreMissingFiles, protocolDowngradeAllowed, cloud, async: false, default));

    /// <inheritdoc cref="Restore"/>
    public static async ValueTask<RestoreResult> RestoreAsync(
        string tablePath, long? version, DateTimeOffset? timestamp, bool ignoreMissingFiles, bool protocolDowngradeAllowed, CloudArgs? cloud,
        bool async, CancellationToken cancellationToken)
    {
        if (version.HasValue && timestamp.HasValue) throw new ArgumentException("Give a version or a time to restore to, not both.");
        if (!version.HasValue && !timestamp.HasValue) throw new ArgumentException("Give the version or the time to restore to.");
        DmlTable table = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
        try
        {
            Snapshot target = version is long v
                ? await Snapshot.LoadAsync(table.FileSystem, v, async, cancellationToken).ConfigureAwait(false)
                : await Snapshot.LoadAsOfAsync(table.FileSystem, timestamp!.Value, async, cancellationToken).ConfigureAwait(false);
            RestoreResult result = await Kaminari.Seseragi.Lakehouse.Delta.Restore.RunAsync(
                table.FileSystem, table.Snapshot, target, ignoreMissingFiles, protocolDowngradeAllowed, null, async, cancellationToken).ConfigureAwait(false);
            if (result.Version is long committed)
                await DeltaKernelWrite.TryCheckpointAsync(table.FileSystem, tablePath, committed, async).ConfigureAwait(false);
            return result;
        }
        finally
        {
            await table.CloseAsync(async).ConfigureAwait(false);
        }
    }

    /// <summary>The newest <paramref name="limit"/> commits (0: all), newest first.</summary>
    public static List<HistoryEntry> Read(string tablePath, int limit = 0, CloudArgs? cloud = null) =>
        DualMode.Sync(ReadAsync(tablePath, limit, cloud, async: false, default));

    /// <inheritdoc cref="Read"/>
    public static async ValueTask<List<HistoryEntry>> ReadAsync(string tablePath, int limit, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        var (fileSystem, _) = await TableStorage.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
        try
        {
            return await History.ReadAsync(fileSystem, limit, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }
    }

    /// <summary>
    /// The history as a JSON array, one object per commit: its <c>commitInfo</c> fields, with <c>version</c> and
    /// <c>timestamp</c> (milliseconds, the protocol's commit time) set by the log.
    /// </summary>
    /// <param name="entries">The commits.</param>
    /// <param name="renameCollisions">Rename an <c>operationParameters</c> / <c>operationMetrics</c> field that has
    /// the name of a top-level field (a RESTORE's <c>version</c>) to <c>operationParameters.version</c>, so that the
    /// objects can be flattened into one row.</param>
    public static string ToJson(IEnumerable<HistoryEntry> entries, bool renameCollisions = false)
    {
        using var buffer = new NativeBufferWriter(1024);
        using (var json = new Utf8JsonWriter(buffer, Kaminari.Seseragi.Lakehouse.Delta.Actions.ActionWriter.JsonOptions))
        {
            json.WriteStartArray();
            foreach (HistoryEntry entry in entries)
            {
                json.WriteStartObject();
                json.WriteNumber("version", entry.Version);
                json.WriteNumber("timestamp", entry.Timestamp.ToUnixTimeMilliseconds());
                if (entry.CommitInfo is not null)
                {
                    JsonFields.ReadText(entry.CommitInfo.Json, (Writer: json, Rename: renameCollisions), static (info, s) =>
                    {
                        WriteInfo(s.Writer, info, s.Rename);
                        return 0;
                    });
                }
                json.WriteEndObject();
            }
            json.WriteEndArray();
        }
        return System.Text.Encoding.UTF8.GetString(buffer.WrittenSpan);

        // The commit info's fields but version and timestamp, values as written.
        static void WriteInfo(Utf8JsonWriter json, ReadOnlySpan<byte> info, bool renameCollisions)
        {
            (string Name, JsonSlot Value)[] members = JsonFields.Members(info, JsonFields.Root(info), "The commit info");
            var topLevel = new HashSet<string>(StringComparer.Ordinal) { "version", "timestamp" };
            foreach (var (name, _) in members) topLevel.Add(name);
            foreach (var (name, value) in members)
            {
                if (name is "version" or "timestamp") continue;
                json.WritePropertyName(name);
                if (!renameCollisions || name is not ("operationParameters" or "operationMetrics") || value.Type != JsonTokenType.StartObject)
                {
                    JsonFields.WriteRaw(json, info, value);
                    continue;
                }
                json.WriteStartObject();
                foreach (var (field, fieldValue) in JsonFields.Members(info, value, name))
                {
                    json.WritePropertyName(topLevel.Contains(field) ? name + "." + field : field);
                    JsonFields.WriteRaw(json, info, fieldValue);
                }
                json.WriteEndObject();
            }
        }
    }
}
