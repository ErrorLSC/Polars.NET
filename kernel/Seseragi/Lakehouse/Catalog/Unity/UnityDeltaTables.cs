using System.Net;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Uniform;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Catalog.Unity;

/// <summary>A Delta table as Unity Catalog's Delta API (<c>/delta/v1</c>) describes it.</summary>
/// <param name="TableUuid">The table's id in the catalog (also its <c>io.unitycatalog.tableId</c> property).</param>
/// <param name="LatestVersion">The table's latest version.</param>
/// <param name="Commits">The ratified commits the catalog holds.</param>
/// <param name="Location">The table's location (a URI, <c>file:///…</c> for a local one).</param>
/// <param name="Uniform">The Iceberg metadata the catalog recorded with the table's last converted commit (UniForm Iceberg); null for none.</param>
public sealed record UnityDeltaTable(string TableUuid, long LatestVersion, IReadOnlyList<RatifiedCommit> Commits, string? Location = null,
    UniformIcebergMetadata? Uniform = null);

public sealed partial class UnityCatalogClient
{
    // ------------------------------------------------------------------
    // Delta API (catalog-managed tables)
    // ------------------------------------------------------------------

    /// <summary>Loads a Delta table through the Delta API: its id, latest version and the commits the catalog holds.</summary>
    public UnityDeltaTable LoadDeltaTable(string catalogName, string schemaName, string tableName) =>
        DualMode.Sync(LoadDeltaTableAsync(catalogName, schemaName, tableName, async: false, default));

    /// <inheritdoc cref="LoadDeltaTable"/>
    internal async ValueTask<UnityDeltaTable> LoadDeltaTableAsync(string catalogName, string schemaName, string tableName, bool async, CancellationToken ct)
    {
        using HttpAnswer answer = await SendCore(HttpMethod.Get, DeltaTablePath(catalogName, schemaName, tableName), null, async, ct).ConfigureAwait(false);
        return Read(answer, ReadDeltaTable);
    }

    /// <summary>Sends a Delta API table update (<c>requirements</c> and <c>updates</c>, as JSON).</summary>
    /// <exception cref="CatalogException">The catalog refused it (with its status code) or could not be reached.</exception>
    public void UpdateDeltaTable(string catalogName, string schemaName, string tableName, ReadOnlyMemory<byte> update) =>
        DualMode.Sync(UpdateDeltaTableAsync(catalogName, schemaName, tableName, update, async: false, default));

    /// <inheritdoc cref="UpdateDeltaTable"/>
    internal ValueTask UpdateDeltaTableAsync(string catalogName, string schemaName, string tableName, ReadOnlyMemory<byte> update, bool async,
        CancellationToken ct) =>
        SendOnly(HttpMethod.Post, DeltaTablePath(catalogName, schemaName, tableName), update, async, ct);

    private static string DeltaTablePath(string catalogName, string schemaName, string tableName) =>
        $"/delta/v1/catalogs/{Escape(catalogName)}/schemas/{Escape(schemaName)}/tables/{Escape(tableName)}";

    private static readonly byte[][] DeltaTableNames = JsonFields.Names("metadata", "latest-table-version", "commits", "uniform");

    private static readonly byte[][] DeltaMetadataNames = JsonFields.Names("table-uuid", "location");

    private static readonly byte[][] UniformNames = JsonFields.Names("iceberg");

    private static readonly byte[][] UniformIcebergNames = JsonFields.Names(
        "metadata-location", "converted-delta-version", "converted-delta-timestamp", "base-converted-delta-version");

    private static readonly byte[][] CommitNames = JsonFields.Names("version", "file-name", "file-size", "file-modification-timestamp");

    private static UnityDeltaTable ReadDeltaTable(ReadOnlySpan<byte> s, JsonSlot root)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[DeltaTableNames.Length];
        CatalogJson.Fields(s, root, DeltaTableNames, f);
        if (!CatalogJson.IsObject(f[0])) throw new CatalogException("The catalog response has no 'metadata' object.");
        long latest = CatalogJson.Long(s, f[1]) ?? throw new CatalogException("The catalog response has no 'latest-table-version'.");
        List<RatifiedCommit> commits = [];
        Span<JsonSlot> c = stackalloc JsonSlot[CommitNames.Length];
        foreach (JsonSlot commit in CatalogJson.Items(s, f[2]))
        {
            CatalogJson.Fields(s, commit, CommitNames, c);
            commits.Add(new RatifiedCommit(
                Long(s, c[0], "version"), CatalogJson.Required(s, c[1], "file-name"), Long(s, c[2], "file-size"),
                DateTimeOffset.FromUnixTimeMilliseconds(Long(s, c[3], "file-modification-timestamp"))));
        }
        Span<JsonSlot> m = stackalloc JsonSlot[DeltaMetadataNames.Length];
        CatalogJson.Fields(s, f[0], DeltaMetadataNames, m);
        return new UnityDeltaTable(CatalogJson.Required(s, m[0], "table-uuid"), latest, commits, CatalogJson.Str(s, m[1]), Uniform(s, f[3]));

        static long Long(ReadOnlySpan<byte> s, JsonSlot slot, string name) =>
            CatalogJson.Long(s, slot) ?? throw new CatalogException($"The catalog response has no '{name}' number.");

        // "uniform": {"iceberg": {"metadata-location", "converted-delta-version", "converted-delta-timestamp", "base-converted-delta-version"}}
        static UniformIcebergMetadata? Uniform(ReadOnlySpan<byte> s, JsonSlot uniform)
        {
            if (!CatalogJson.IsObject(uniform)) return null;
            Span<JsonSlot> u = stackalloc JsonSlot[UniformNames.Length];
            CatalogJson.Fields(s, uniform, UniformNames, u);
            if (!CatalogJson.IsObject(u[0])) return null;
            Span<JsonSlot> i = stackalloc JsonSlot[UniformIcebergNames.Length];
            CatalogJson.Fields(s, u[0], UniformIcebergNames, i);
            return CatalogJson.Str(s, i[0]) is { } location
                ? new UniformIcebergMetadata(location, Long(s, i[1], "converted-delta-version"), CatalogJson.Long(s, i[2]) ?? 0, CatalogJson.Long(s, i[3]))
                : null;
        }
    }
}

/// <summary>
/// Unity Catalog as the managing catalog of one catalog-managed Delta table: reads its commits and ratifies new ones
/// through the Delta API, as Delta Spark does.
/// </summary>
/// <param name="client">The catalog client.</param>
/// <param name="catalogName">The table's catalog.</param>
/// <param name="schemaName">The table's schema.</param>
/// <param name="tableName">The table's name.</param>
public sealed class UnityCatalogCommitter(UnityCatalogClient client, string catalogName, string schemaName, string tableName) : ICatalogCommitter
{
    /// <summary>The domains whose configuration the catalog keeps a copy of (Spark sends these).</summary>
    private const string ClusteringDomain = "delta.clustering";

    private string? _tableUuid;

    /// <inheritdoc/>
    public async ValueTask<CatalogLog> GetLogAsync(bool async, CancellationToken cancellationToken)
    {
        UnityDeltaTable table = await LoadAsync(async, cancellationToken).ConfigureAwait(false);
        return new CatalogLog(table.LatestVersion, table.Commits, table.Location, table.Uniform);
    }

    private async ValueTask<UnityDeltaTable> LoadAsync(bool async, CancellationToken cancellationToken)
    {
        UnityDeltaTable table = await client.LoadDeltaTableAsync(catalogName, schemaName, tableName, async, cancellationToken).ConfigureAwait(false);
        _tableUuid = table.TableUuid;
        return table;
    }

    /// <inheritdoc/>
    /// <remarks>
    /// A request whose answer is lost (a broken connection, a server error) or that was not worked on (408, 429) is sent
    /// again as it was: the catalog takes the same commit twice as once. When that does not settle it either, the outcome
    /// is unknown.
    /// </remarks>
    public async ValueTask<CatalogCommitOutcome> RatifyAsync(CatalogCommit commit, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(commit);
        // Refused here, before the catalog sees it: the catalog itself would take it (see UnityManagedTables).
        if (commit.Metadata is { } metadata && UnityManagedTables.BrokenRequirement(commit.ReadMetadata.Configuration, metadata.Configuration) is { } broken)
            throw new CatalogCommitRejectedException(
                $"The commit of version {commit.Version} of {catalogName}.{schemaName}.{tableName} is refused: {broken}");
        using NativeBufferWriter request = UpdateRequest(_tableUuid ?? (await LoadAsync(async, cancellationToken).ConfigureAwait(false)).TableUuid, commit);
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                await client.UpdateDeltaTableAsync(catalogName, schemaName, tableName, request.WrittenMemory, async, cancellationToken).ConfigureAwait(false);
                return CatalogCommitOutcome.Ratified;
            }
            catch (CatalogException e) when (e.StatusCode == HttpStatusCode.Conflict)
            {
                return CatalogCommitOutcome.Conflict;
            }
            catch (CatalogException e) when (attempt == 0 && e.StatusCode is { } status && (int)status is >= 400 and < 500 and not (408 or 429))
            {
                throw new CatalogCommitRejectedException(
                    $"Unity Catalog refused the commit of version {commit.Version} of {catalogName}.{schemaName}.{tableName}: {e.Message}", e);
            }
            catch (CatalogException e) when (attempt == 0)
            {
                System.Diagnostics.Trace.TraceWarning($"The commit of version {commit.Version} got no answer ({e.Message}); sending it again.");
            }
            catch (CatalogException e)
            {
                throw new CatalogCommitOutcomeUnknownException(
                    $"Whether Unity Catalog took the commit of version {commit.Version} of {catalogName}.{schemaName}.{tableName} is not known: {e.Message}", e);
            }
        }
    }

    /// <summary>
    /// The Delta API update that ratifies the commit: the commit, how far the log is published, and what the commit
    /// changes of what the catalog keeps (properties, columns, partitioning, comment, protocol, clustering).
    /// </summary>
    internal static NativeBufferWriter UpdateRequest(string tableUuid, CatalogCommit commit) =>
        UnityCatalogClient.WriteJson(w =>
        {
            w.WriteStartArray("requirements");
            w.WriteStartObject();
            w.WriteString("type", "assert-table-uuid");
            w.WriteString("uuid", tableUuid);
            w.WriteEndObject();
            w.WriteEndArray();

            w.WriteStartArray("updates");
            w.WriteStartObject();
            w.WriteString("action", "add-commit");
            w.WriteStartObject("commit");
            w.WriteNumber("version", commit.Version);
            w.WriteNumber("timestamp", commit.Timestamp);
            w.WriteString("file-name", commit.FileName);
            w.WriteNumber("file-size", commit.Size);
            w.WriteNumber("file-modification-timestamp", commit.ModificationTime.ToUnixTimeMilliseconds());
            w.WriteEndObject();
            if (commit.Uniform is { } uniform)
            {
                // As Delta Spark sends it: the catalog requires it of every commit of a table with UniForm Iceberg.
                w.WriteStartObject("uniform");
                WriteUniform(w, uniform);
                w.WriteEndObject();
            }
            w.WriteEndObject();

            if (commit.LatestPublishedVersion >= 0)
            {
                w.WriteStartObject();
                w.WriteString("action", "set-latest-backfilled-version");
                w.WriteNumber("latest-published-version", commit.LatestPublishedVersion);
                w.WriteEndObject();
            }
            if (commit.Metadata is { } metadata) WriteMetadataChanges(w, commit.ReadMetadata, metadata);
            if (commit.Protocol is { } protocol && !SameProtocol(commit.ReadProtocol, protocol))
            {
                w.WriteStartObject();
                w.WriteString("action", "set-protocol");
                w.WritePropertyName("protocol");
                WriteProtocol(w, protocol);
                w.WriteEndObject();
            }
            WriteDomainChanges(w, commit.Domains);
            w.WriteEndArray();
        });

    /// <summary>The <c>iceberg</c> member of a <c>uniform</c> object, as Delta Spark writes it.</summary>
    internal static void WriteUniform(Utf8JsonWriter w, UniformIcebergMetadata uniform)
    {
        w.WriteStartObject("iceberg");
        w.WriteString("metadata-location", uniform.MetadataLocation);
        w.WriteNumber("converted-delta-version", uniform.ConvertedDeltaVersion);
        w.WriteNumber("converted-delta-timestamp", uniform.ConvertedDeltaTimestamp);
        if (uniform.BaseConvertedDeltaVersion is long baseVersion) w.WriteNumber("base-converted-delta-version", baseVersion);
        w.WriteEndObject();
    }

    private static void WriteMetadataChanges(Utf8JsonWriter w, MetadataAction before, MetadataAction after)
    {
        List<KeyValuePair<string, string>> set = [.. after.Configuration.Where(p => !before.Configuration.TryGetValue(p.Key, out string? old) || old != p.Value)];
        if (set.Count > 0)
        {
            w.WriteStartObject();
            w.WriteString("action", "set-properties");
            w.WriteStartObject("updates");
            foreach (var (key, value) in set) w.WriteString(key, value);
            w.WriteEndObject();
            w.WriteEndObject();
        }
        List<string> removed = [.. before.Configuration.Keys.Where(k => !after.Configuration.ContainsKey(k))];
        if (removed.Count > 0)
        {
            w.WriteStartObject();
            w.WriteString("action", "remove-properties");
            w.WriteStartArray("removals");
            foreach (string key in removed) w.WriteStringValue(key);
            w.WriteEndArray();
            w.WriteEndObject();
        }
        if (after.SchemaString != before.SchemaString)
        {
            w.WriteStartObject();
            w.WriteString("action", "set-columns");
            w.WritePropertyName("columns");
            w.WriteRawValue(after.SchemaString);
            w.WriteEndObject();
        }
        if (!after.PartitionColumns.SequenceEqual(before.PartitionColumns, StringComparer.Ordinal))
        {
            w.WriteStartObject();
            w.WriteString("action", "set-partition-columns");
            w.WriteStartArray("partition-columns");
            foreach (string column in after.PartitionColumns) w.WriteStringValue(column);
            w.WriteEndArray();
            w.WriteEndObject();
        }
        if (after.Description != before.Description && after.Description is not null)
        {
            w.WriteStartObject();
            w.WriteString("action", "set-table-comment");
            w.WriteString("comment", after.Description);
            w.WriteEndObject();
        }
    }

    private static bool SameProtocol(ProtocolAction a, ProtocolAction b) =>
        a.MinReaderVersion == b.MinReaderVersion && a.MinWriterVersion == b.MinWriterVersion
        && (a.ReaderFeatures ?? []).Order(StringComparer.Ordinal).SequenceEqual((b.ReaderFeatures ?? []).Order(StringComparer.Ordinal), StringComparer.Ordinal)
        && (a.WriterFeatures ?? []).Order(StringComparer.Ordinal).SequenceEqual((b.WriterFeatures ?? []).Order(StringComparer.Ordinal), StringComparer.Ordinal);

    /// <summary>A protocol as the Delta API takes it (an update's <c>set-protocol</c>, a managed table's creation).</summary>
    internal static void WriteProtocol(Utf8JsonWriter w, ProtocolAction protocol)
    {
        w.WriteStartObject();
        w.WriteNumber("min-reader-version", protocol.MinReaderVersion);
        w.WriteNumber("min-writer-version", protocol.MinWriterVersion);
        w.WriteStartArray("reader-features");
        foreach (string feature in protocol.ReaderFeatures ?? []) w.WriteStringValue(feature);
        w.WriteEndArray();
        w.WriteStartArray("writer-features");
        foreach (string feature in protocol.WriterFeatures ?? []) w.WriteStringValue(feature);
        w.WriteEndArray();
        w.WriteEndObject();
    }

    /// <summary>The clustering domain, as Spark sends it: its configuration as an object, without the domain name.</summary>
    private static void WriteDomainChanges(Utf8JsonWriter w, IReadOnlyList<DomainMetadataAction> domains)
    {
        DomainMetadataAction? clustering = domains.LastOrDefault(d => d.Domain == ClusteringDomain);
        if (clustering is null) return;
        w.WriteStartObject();
        if (clustering.Removed)
        {
            w.WriteString("action", "remove-domain-metadata");
            w.WriteStartArray("domains");
            w.WriteStringValue(ClusteringDomain);
            w.WriteEndArray();
        }
        else
        {
            w.WriteString("action", "set-domain-metadata");
            w.WriteStartObject("updates");
            w.WriteStartObject(ClusteringDomain);
            CatalogJson.CopyMembers(w, clustering.Configuration, except: "domainName");
            w.WriteEndObject();
            w.WriteEndObject();
        }
        w.WriteEndObject();
    }
}
