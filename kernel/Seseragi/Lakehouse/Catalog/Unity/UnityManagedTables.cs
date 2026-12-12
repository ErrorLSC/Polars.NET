using System.Collections.Frozen;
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

/// <summary>
/// A managed table the catalog staged (Delta API <c>staging-tables</c>): where to write its version 0, with what, and
/// what the catalog asks of that version. The table exists for the catalog once it is created
/// (<see cref="UnityCatalogClient.CreateDeltaTable"/>) from the version 0 written at <see cref="Location"/>.
/// </summary>
/// <param name="TableId">The table's id (also its <c>io.unitycatalog.tableId</c> property).</param>
/// <param name="Location">Where the table lives.</param>
/// <param name="Credentials">Credentials for writing version 0 there.</param>
/// <param name="RequiredProtocol">The protocol version 0 must have at least.</param>
/// <param name="SuggestedReaderFeatures">Reader features the catalog suggests.</param>
/// <param name="SuggestedWriterFeatures">Writer features the catalog suggests.</param>
/// <param name="RequiredProperties">Properties version 0 must set (a null value: any value).</param>
/// <param name="SuggestedProperties">Properties the catalog suggests (a null value: the writer picks it).</param>
public sealed record UnityStagingTable(
    string TableId,
    string Location,
    TemporaryCredentials Credentials,
    ProtocolAction RequiredProtocol,
    IReadOnlyList<string> SuggestedReaderFeatures,
    IReadOnlyList<string> SuggestedWriterFeatures,
    IReadOnlyDictionary<string, string?> RequiredProperties,
    IReadOnlyDictionary<string, string?> SuggestedProperties)
{
    /// <summary>
    /// A suggestion Delta Spark does not take: the property is not one Delta defines, and the files keep the writer's
    /// codec (Spark's files stay Snappy).
    /// </summary>
    private const string CompressionCodecKey = "delta.parquet.compression.codec";

    /// <summary>
    /// The properties of version 0, as Delta Spark sets them: the suggested ones (those with a value), the caller's
    /// over them, then the required ones.
    /// </summary>
    /// <exception cref="CatalogException">A property of the caller contradicts a required one.</exception>
    public Dictionary<string, string> TableProperties(IReadOnlyDictionary<string, string>? properties)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (key, value) in SuggestedProperties)
        {
            if (value is not null && key != CompressionCodecKey) result[key] = value;
        }
        foreach (var (key, value) in properties ?? EmptyMap.Instance) result[key] = value;
        foreach (var (key, value) in RequiredProperties)
        {
            if (value is null) continue;
            // As a commit checks them: case aside.
            if (properties is not null && properties.TryGetValue(key, out string? given) && !string.Equals(given, value, StringComparison.OrdinalIgnoreCase))
                throw new CatalogException(
                    $"The catalog requires the table property '{key}'='{value}', but '{key}'='{given}' was given. Leave it out.");
            result[key] = value;
        }
        return result;
    }

    /// <summary>
    /// The features version 0 needs on top of what its schema and properties bring: the required ones, and the
    /// suggested ones this kernel writes (Delta Spark lists the suggested features even when a property turns their
    /// use off, such as column mapping mode none).
    /// </summary>
    /// <exception cref="CatalogException">The catalog requires a feature this kernel does not write.</exception>
    public IReadOnlyList<string> Features()
    {
        string[] required = [.. TableFeatures.ReaderFeaturesOf(RequiredProtocol), .. TableFeatures.WriterFeaturesOf(RequiredProtocol)];
        string[] unsupported = [.. required.Distinct().Where(f => !TableFeatures.SupportedWriterFeatures.Contains(f))];
        if (unsupported.Length > 0)
            throw new CatalogException($"The catalog requires table features this kernel does not write: {string.Join(", ", unsupported)}.");
        IEnumerable<string> suggested = SuggestedReaderFeatures.Concat(SuggestedWriterFeatures).Where(TableFeatures.SupportedWriterFeatures.Contains);
        return [.. required.Concat(suggested).Distinct(StringComparer.Ordinal)];
    }
}

public sealed partial class UnityCatalogClient
{
    /// <summary>Whether the Delta API knows the table.</summary>
    /// <exception cref="CatalogException">The catalog could not answer.</exception>
    public bool DeltaTableExists(string catalogName, string schemaName, string tableName) =>
        DualMode.Sync(DeltaTableExistsCore(catalogName, schemaName, tableName, false, default));

    /// <inheritdoc cref="DeltaTableExists"/>
    internal async ValueTask<bool> DeltaTableExistsCore(string catalogName, string schemaName, string tableName, bool async, CancellationToken ct)
    {
        try
        {
            await SendOnly(HttpMethod.Get, DeltaTablePath(catalogName, schemaName, tableName), null, async, ct).ConfigureAwait(false);
            return true;
        }
        catch (CatalogException e) when (e.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }
    }

    /// <summary>Stages a managed table (Delta API <c>staging-tables</c>): its id, location and what version 0 needs.</summary>
    /// <exception cref="CatalogException">The catalog refused it or could not be reached.</exception>
    public UnityStagingTable CreateStagingTable(string catalogName, string schemaName, string tableName) =>
        DualMode.Sync(CreateStagingTableCore(catalogName, schemaName, tableName, false, default));

    /// <inheritdoc cref="CreateStagingTable"/>
    internal async ValueTask<UnityStagingTable> CreateStagingTableCore(string catalogName, string schemaName, string tableName, bool async, CancellationToken ct)
    {
        using NativeBufferWriter body = WriteJson(w => w.WriteString("name", tableName));
        using HttpAnswer answer = await SendCore(HttpMethod.Post, $"{DeltaSchemaPath(catalogName, schemaName)}/staging-tables", body.WrittenMemory, async, ct)
            .ConfigureAwait(false);
        return Read(answer, ReadStagingTable);
    }

    /// <summary>Creates (registers) a managed table whose version 0 was written at its staged location.</summary>
    /// <param name="catalogName">The table's catalog.</param>
    /// <param name="schemaName">The table's schema.</param>
    /// <param name="request">The request (JSON), as <c>UnityManagedTables.CreateRequest</c> writes it.</param>
    /// <exception cref="CatalogException">The catalog refused it (with its status code) or could not be reached.</exception>
    public void CreateDeltaTable(string catalogName, string schemaName, ReadOnlyMemory<byte> request) =>
        DualMode.Sync(CreateDeltaTableCore(catalogName, schemaName, request, false, default));

    /// <inheritdoc cref="CreateDeltaTable"/>
    internal ValueTask CreateDeltaTableCore(string catalogName, string schemaName, ReadOnlyMemory<byte> request, bool async, CancellationToken ct) =>
        SendOnly(HttpMethod.Post, $"{DeltaSchemaPath(catalogName, schemaName)}/tables", request, async, ct);

    /// <summary>
    /// Fresh credentials for a staged table (Delta API <c>staging-tables/{id}/credentials</c>), for the writes of its
    /// version 0 that outlast the ones the staging gave: those for <paramref name="location"/>.
    /// </summary>
    /// <exception cref="CatalogException">The catalog refused it or could not be reached.</exception>
    public TemporaryCredentials GetStagingTableCredentials(string tableId, string location) =>
        DualMode.Sync(GetStagingTableCredentialsCore(tableId, location, false, default));

    /// <inheritdoc cref="GetStagingTableCredentials"/>
    internal async ValueTask<TemporaryCredentials> GetStagingTableCredentialsCore(string tableId, string location, bool async, CancellationToken ct)
    {
        using HttpAnswer answer = await SendCore(HttpMethod.Get, $"/delta/v1/staging-tables/{Escape(tableId)}/credentials", null, async, ct)
            .ConfigureAwait(false);
        ReadOnlySpan<byte> s = answer.Body;
        return StagingCredentials(s, CatalogJson.Root(s), location);
    }

    private static string DeltaSchemaPath(string catalogName, string schemaName) =>
        $"/delta/v1/catalogs/{Escape(catalogName)}/schemas/{Escape(schemaName)}";

    private static readonly byte[][] StagingNames = JsonFields.Names(
        "table-id", "location", "required-protocol", "suggested-protocol", "required-properties", "suggested-properties");

    private static readonly byte[][] ProtocolNames = JsonFields.Names("min-reader-version", "min-writer-version", "reader-features", "writer-features");

    /// <summary>A staging-tables response (the object in <paramref name="root"/>).</summary>
    internal static UnityStagingTable ReadStagingTable(ReadOnlySpan<byte> s, JsonSlot root)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[StagingNames.Length];
        CatalogJson.Fields(s, root, StagingNames, f);
        string location = CatalogJson.Required(s, f[1], "location");
        if (!CatalogJson.IsObject(f[2])) throw new CatalogException("The catalog response has no 'required-protocol' object.");
        Span<JsonSlot> required = stackalloc JsonSlot[ProtocolNames.Length];
        CatalogJson.Fields(s, f[2], ProtocolNames, required);
        Span<JsonSlot> suggested = stackalloc JsonSlot[ProtocolNames.Length];
        CatalogJson.Fields(s, f[3], ProtocolNames, suggested); // none when it is not an object
        return new UnityStagingTable(
            CatalogJson.Required(s, f[0], "table-id"),
            location,
            StagingCredentials(s, root, location),
            new ProtocolAction
            {
                MinReaderVersion = CatalogJson.Int(s, required[0]) ?? 1,
                MinWriterVersion = CatalogJson.Int(s, required[1]) ?? 2,
                ReaderFeatures = CatalogJson.Strings(s, required[2]),
                WriterFeatures = CatalogJson.Strings(s, required[3]),
            },
            CatalogJson.Strings(s, suggested[2]),
            CatalogJson.Strings(s, suggested[3]),
            CatalogJson.NullableMap(s, f[4]),
            CatalogJson.NullableMap(s, f[5]));
    }

    private static readonly byte[][] StorageCredentialsNames = JsonFields.Names("storage-credentials");

    private static readonly byte[][] StorageCredentialNames = JsonFields.Names("prefix", "config", "expiration-time-ms");

    private static readonly byte[][] StorageConfigNames = JsonFields.Names(
        "s3.access-key-id", "s3.secret-access-key", "s3.session-token", "azure.sas-token", "gcs.oauth-token");

    /// <summary>
    /// The Delta API's credentials for <paramref name="location"/>: of those whose prefix covers it, the one with the
    /// longest prefix (as the API asks); none on local storage, where the catalog vends an empty configuration.
    /// </summary>
    private static TemporaryCredentials StagingCredentials(ReadOnlySpan<byte> s, JsonSlot root, string location)
    {
        Span<JsonSlot> list = stackalloc JsonSlot[1];
        CatalogJson.Fields(s, root, StorageCredentialsNames, list);
        Span<JsonSlot> credential = stackalloc JsonSlot[StorageCredentialNames.Length];
        JsonSlot config = default, expires = default;
        int bestLength = -1;
        foreach (JsonSlot item in CatalogJson.Items(s, list[0]))
        {
            CatalogJson.Fields(s, item, StorageCredentialNames, credential);
            string prefix = CatalogJson.Str(s, credential[0]) ?? "";
            if (location.StartsWith(prefix, StringComparison.Ordinal) && prefix.Length > bestLength)
            {
                (config, expires) = (credential[1], credential[2]);
                bestLength = prefix.Length;
            }
        }
        if (!CatalogJson.IsObject(config)) return new TemporaryCredentials { Kind = CredentialKind.None };
        DateTimeOffset? expiresAt = CatalogJson.Millis(s, expires);
        Span<JsonSlot> c = stackalloc JsonSlot[StorageConfigNames.Length];
        CatalogJson.Fields(s, config, StorageConfigNames, c);
        if (CatalogJson.Str(s, c[0]) is { } keyId)
        {
            return new TemporaryCredentials
            {
                Kind = CredentialKind.Aws,
                AwsAccessKeyId = keyId,
                AwsSecretAccessKey = CatalogJson.Required(s, c[1], "s3.secret-access-key"),
                AwsSessionToken = CatalogJson.Str(s, c[2]),
                ExpiresAt = expiresAt,
            };
        }
        if (CatalogJson.Str(s, c[3]) is { } sas)
            return new TemporaryCredentials { Kind = CredentialKind.Azure, AzureSasToken = sas, ExpiresAt = expiresAt };
        if (CatalogJson.Str(s, c[4]) is { } token)
            return new TemporaryCredentials { Kind = CredentialKind.Gcp, GcpOauthToken = token, ExpiresAt = expiresAt };
        return new TemporaryCredentials { Kind = CredentialKind.None, ExpiresAt = expiresAt };
    }
}

/// <summary>Requests of the Delta API that create managed tables.</summary>
public static class UnityManagedTables
{
    /// <summary>The domains whose configuration the catalog keeps (the Delta API names these two).</summary>
    private static readonly string[] KeptDomains = ["delta.clustering", "delta.rowTracking"];

    /// <summary>The key of the catalog's id of the table, which never changes.</summary>
    public const string TableIdKey = "io.unitycatalog.tableId";

    /// <summary>
    /// The properties the catalog requires of a managed table, with their values: those Unity Catalog 0.7 stages a table
    /// with (<c>required-properties</c>) and validates on later commits. The catalog checks them only on a commit that
    /// also changes the protocol, so one that breaks them otherwise would be taken, and the table's next protocol
    /// change refused.
    /// </summary>
    private static readonly FrozenDictionary<string, string> RequiredProperties = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["delta.enableInCommitTimestamps"] = "true",
        ["delta.enableDeletionVectors"] = "true",
        ["delta.checkpointPolicy"] = "v2",
        ["delta.checkpoint.writeStatsAsJson"] = "true",
        ["delta.checkpoint.writeStatsAsStruct"] = "true",
    }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>
    /// Why a commit changing a managed table's properties from <paramref name="before"/> to <paramref name="after"/>
    /// breaks what the catalog requires (a required property set to another value or removed, or the catalog's table
    /// id changed); null when it does not. Properties the commit leaves as they were are not judged.
    /// </summary>
    public static string? BrokenRequirement(IReadOnlyDictionary<string, string> before, IReadOnlyDictionary<string, string> after)
    {
        ArgumentNullException.ThrowIfNull(before);
        ArgumentNullException.ThrowIfNull(after);
        before.TryGetValue(TableIdKey, out string? id);
        after.TryGetValue(TableIdKey, out string? newId);
        if (id is not null && newId != id)
            return $"The table property '{TableIdKey}' is the catalog's id of the table, which cannot change (it is '{id}').";
        foreach (var (key, required) in RequiredProperties)
        {
            before.TryGetValue(key, out string? old);
            if (!after.TryGetValue(key, out string? value))
            {
                if (old is not null) return $"The catalog requires the table property '{key}'='{required}' of a managed table, which cannot be removed.";
                continue;
            }
            if (value != old && !string.Equals(value, required, StringComparison.OrdinalIgnoreCase))
                return $"The catalog requires the table property '{key}'='{required}' of a managed table, but '{key}'='{value}' was given. Leave it out.";
        }
        return null;
    }

    /// <summary>
    /// The request that creates a table from the version 0 written at <paramref name="location"/>, as Delta Spark sends
    /// it: the columns, partitioning, protocol and properties of that version, the configuration of its clustering and
    /// row tracking domains, its in-commit timestamp, and (UniForm Iceberg) the Iceberg metadata converted from it. In
    /// native memory: the caller disposes it.
    /// </summary>
    internal static NativeBufferWriter CreateRequest(
        string tableName, string location, MetadataAction metadata, ProtocolAction protocol,
        IEnumerable<DomainMetadataAction> domains, long lastCommitTimestamp, UniformIcebergMetadata? uniform = null)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(protocol);
        ArgumentNullException.ThrowIfNull(domains);
        DomainMetadataAction[] kept = [.. domains.Where(d => !d.Removed && KeptDomains.Contains(d.Domain))];
        return UnityCatalogClient.WriteJson(w =>
        {
            w.WriteString("name", tableName);
            w.WriteString("location", location);
            w.WriteString("table-type", "MANAGED");
            if (metadata.Description is { } comment) w.WriteString("comment", comment);
            w.WritePropertyName("columns");
            w.WriteRawValue(metadata.SchemaString);
            w.WriteStartArray("partition-columns");
            foreach (string column in metadata.PartitionColumns) w.WriteStringValue(column);
            w.WriteEndArray();
            w.WriteStartObject("protocol");
            w.WriteNumber("min-reader-version", protocol.MinReaderVersion);
            w.WriteNumber("min-writer-version", protocol.MinWriterVersion);
            w.WriteStartArray("reader-features");
            foreach (string feature in protocol.ReaderFeatures ?? []) w.WriteStringValue(feature);
            w.WriteEndArray();
            w.WriteStartArray("writer-features");
            foreach (string feature in protocol.WriterFeatures ?? []) w.WriteStringValue(feature);
            w.WriteEndArray();
            w.WriteEndObject();
            w.WriteStartObject("properties");
            foreach (var (key, value) in metadata.Configuration) w.WriteString(key, value);
            w.WriteEndObject();
            if (kept.Length > 0)
            {
                w.WriteStartObject("domain-metadata");
                foreach (DomainMetadataAction domain in kept)
                {
                    // The configuration as an object, without the domain name (as Spark sends it).
                    w.WriteStartObject(domain.Domain);
                    CatalogJson.CopyMembers(w, domain.Configuration, except: "domainName");
                    w.WriteEndObject();
                }
                w.WriteEndObject();
            }
            w.WriteNumber("last-commit-timestamp-ms", lastCommitTimestamp);
            if (uniform is not null)
            {
                w.WriteStartObject("uniform");
                UnityCatalogCommitter.WriteUniform(w, uniform);
                w.WriteEndObject();
            }
        });
    }
}
