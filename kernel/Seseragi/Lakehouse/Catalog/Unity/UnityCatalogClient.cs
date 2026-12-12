using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Lakehouse.Catalog.Unity;

/// <summary>
/// A client for the Unity Catalog REST API: catalogs, schemas, tables and temporary table credentials.
/// Every operation has a blocking form and an <c>Async</c> form. The client is safe to share between threads.
/// </summary>
public sealed partial class UnityCatalogClient : IDisposable
{
    private const string ApiRoot = "/api/2.1/unity-catalog";

    private readonly string _baseUrl;
    private readonly CatalogTransport _transport;
    private volatile bool _disposed;

    /// <summary>Creates a client for one workspace.</summary>
    /// <param name="workspaceUrl">The workspace or server URL, for example <c>https://adb-123.azuredatabricks.net</c>.</param>
    /// <param name="bearerToken">A personal access token or OAuth token; null or empty for an open server.</param>
    /// <param name="httpClient">An HTTP client to send through. The caller keeps ownership of it. When null the client makes its own.</param>
    public UnityCatalogClient(string workspaceUrl, string? bearerToken, HttpClient? httpClient = null)
    {
        if (string.IsNullOrWhiteSpace(workspaceUrl))
            throw new ArgumentException("The workspace URL is required.", nameof(workspaceUrl));

        _baseUrl = workspaceUrl.TrimEnd('/') + ApiRoot;
        _transport = new CatalogTransport(string.IsNullOrEmpty(bearerToken) ? null : new BearerAuth(bearerToken), httpClient, explain: Explain,
            unauthorized: string.IsNullOrEmpty(bearerToken)
                ? "The catalog asks for a token: give one (a Databricks personal access token, or the server's)."
                : "The catalog refused the token given: check that it is valid, not expired, and of this workspace.");
    }

    // ------------------------------------------------------------------
    // Catalogs
    // ------------------------------------------------------------------

    /// <summary>Lists all catalogs.</summary>
    public List<CatalogInfo> ListCatalogs() =>
        DualMode.Sync(ListCore("/catalogs", "catalogs", ReadCatalog, false, default));

    /// <inheritdoc cref="ListCatalogs()"/>
    public Task<List<CatalogInfo>> ListCatalogsAsync(CancellationToken cancellationToken = default) =>
        ListCore("/catalogs", "catalogs", ReadCatalog, true, cancellationToken).AsTask();

    /// <summary>Creates a catalog.</summary>
    public CatalogInfo CreateCatalog(string catalogName, string? comment = null, string? storageRoot = null) =>
        DualMode.Sync(CreateCatalogCore(catalogName, comment, storageRoot, false, default));

    /// <inheritdoc cref="CreateCatalog(string, string?, string?)"/>
    public Task<CatalogInfo> CreateCatalogAsync(string catalogName, string? comment = null, string? storageRoot = null, CancellationToken cancellationToken = default) =>
        CreateCatalogCore(catalogName, comment, storageRoot, true, cancellationToken).AsTask();

    /// <summary>Deletes a catalog. With <paramref name="force"/> it is deleted even when not empty.</summary>
    public void DeleteCatalog(string catalogName, bool force = false) =>
        DualMode.Sync(SendOnly(HttpMethod.Delete, $"/catalogs/{Escape(catalogName)}?force={Bool(force)}", null, false, default));

    /// <inheritdoc cref="DeleteCatalog(string, bool)"/>
    public Task DeleteCatalogAsync(string catalogName, bool force = false, CancellationToken cancellationToken = default) =>
        SendOnly(HttpMethod.Delete, $"/catalogs/{Escape(catalogName)}?force={Bool(force)}", null, true, cancellationToken).AsTask();

    // ------------------------------------------------------------------
    // Schemas
    // ------------------------------------------------------------------

    /// <summary>Lists the schemas of a catalog.</summary>
    public List<SchemaInfo> ListSchemas(string catalogName) =>
        DualMode.Sync(ListCore($"/schemas?catalog_name={Escape(catalogName)}", "schemas", ReadSchema, false, default));

    /// <inheritdoc cref="ListSchemas(string)"/>
    public Task<List<SchemaInfo>> ListSchemasAsync(string catalogName, CancellationToken cancellationToken = default) =>
        ListCore($"/schemas?catalog_name={Escape(catalogName)}", "schemas", ReadSchema, true, cancellationToken).AsTask();

    /// <summary>Creates a schema in a catalog.</summary>
    public SchemaInfo CreateSchema(string catalogName, string schemaName, string? comment = null, string? storageRoot = null) =>
        DualMode.Sync(CreateSchemaCore(catalogName, schemaName, comment, storageRoot, false, default));

    /// <inheritdoc cref="CreateSchema(string, string, string?, string?)"/>
    public Task<SchemaInfo> CreateSchemaAsync(string catalogName, string schemaName, string? comment = null, string? storageRoot = null, CancellationToken cancellationToken = default) =>
        CreateSchemaCore(catalogName, schemaName, comment, storageRoot, true, cancellationToken).AsTask();

    /// <summary>Deletes a schema. With <paramref name="force"/> it is deleted even when not empty.</summary>
    public void DeleteSchema(string catalogName, string schemaName, bool force = false) =>
        DualMode.Sync(SendOnly(HttpMethod.Delete, $"/schemas/{FullName(catalogName, schemaName)}?force={Bool(force)}", null, false, default));

    /// <inheritdoc cref="DeleteSchema(string, string, bool)"/>
    public Task DeleteSchemaAsync(string catalogName, string schemaName, bool force = false, CancellationToken cancellationToken = default) =>
        SendOnly(HttpMethod.Delete, $"/schemas/{FullName(catalogName, schemaName)}?force={Bool(force)}", null, true, cancellationToken).AsTask();

    // ------------------------------------------------------------------
    // Tables
    // ------------------------------------------------------------------

    /// <summary>Lists the tables of a schema.</summary>
    public List<TableInfo> ListTables(string catalogName, string schemaName) =>
        DualMode.Sync(ListCore(TablesQuery(catalogName, schemaName), "tables", ReadTable, false, default));

    /// <inheritdoc cref="ListTables(string, string)"/>
    public Task<List<TableInfo>> ListTablesAsync(string catalogName, string schemaName, CancellationToken cancellationToken = default) =>
        ListCore(TablesQuery(catalogName, schemaName), "tables", ReadTable, true, cancellationToken).AsTask();

    /// <summary>Gets one table.</summary>
    public TableInfo GetTable(string catalogName, string schemaName, string tableName) =>
        DualMode.Sync(GetTableCore(catalogName, schemaName, tableName, false, default));

    /// <inheritdoc cref="GetTable(string, string, string)"/>
    public Task<TableInfo> GetTableAsync(string catalogName, string schemaName, string tableName, CancellationToken cancellationToken = default) =>
        GetTableCore(catalogName, schemaName, tableName, true, cancellationToken).AsTask();

    /// <summary>Registers a table.</summary>
    /// <param name="catalogName">The catalog to create the table in.</param>
    /// <param name="schemaName">The schema to create the table in.</param>
    /// <param name="tableName">The table name.</param>
    /// <param name="tableType">See <see cref="UnityTableTypes"/>.</param>
    /// <param name="dataSourceFormat">See <see cref="UnityDataSourceFormats"/>; null leaves it out.</param>
    /// <param name="columns">The columns; null leaves the schema to the service.</param>
    /// <param name="storageLocation">The data location, required for external tables.</param>
    /// <param name="comment">A comment for the table.</param>
    /// <param name="properties">Table properties.</param>
    public TableInfo CreateTable(
        string catalogName, string schemaName, string tableName,
        string tableType,
        string? dataSourceFormat = null,
        IReadOnlyList<ColumnInfo>? columns = null,
        string? storageLocation = null,
        string? comment = null,
        IEnumerable<KeyValuePair<string, string>>? properties = null) =>
        DualMode.Sync(CreateTableCore(catalogName, schemaName, tableName, tableType, dataSourceFormat, columns, storageLocation, comment, properties,
            false, default));

    /// <inheritdoc cref="CreateTable"/>
    public Task<TableInfo> CreateTableAsync(
        string catalogName, string schemaName, string tableName,
        string tableType,
        string? dataSourceFormat = null,
        IReadOnlyList<ColumnInfo>? columns = null,
        string? storageLocation = null,
        string? comment = null,
        IEnumerable<KeyValuePair<string, string>>? properties = null,
        CancellationToken cancellationToken = default) =>
        CreateTableCore(catalogName, schemaName, tableName, tableType, dataSourceFormat, columns, storageLocation, comment, properties, true, cancellationToken)
            .AsTask();

    /// <summary>Removes a table from the catalog.</summary>
    public void DeleteTable(string catalogName, string schemaName, string tableName) =>
        DualMode.Sync(DeleteTableCore(catalogName, schemaName, tableName, false, default));

    /// <inheritdoc cref="DeleteTable(string, string, string)"/>
    internal ValueTask DeleteTableCore(string catalogName, string schemaName, string tableName, bool async, CancellationToken ct) =>
        SendOnly(HttpMethod.Delete, $"/tables/{FullName(catalogName, schemaName, tableName)}", null, async, ct);

    /// <inheritdoc cref="DeleteTable(string, string, string)"/>
    public Task DeleteTableAsync(string catalogName, string schemaName, string tableName, CancellationToken cancellationToken = default) =>
        SendOnly(HttpMethod.Delete, $"/tables/{FullName(catalogName, schemaName, tableName)}", null, true, cancellationToken).AsTask();

    // ------------------------------------------------------------------
    // Credentials
    // ------------------------------------------------------------------

    /// <summary>Asks for temporary storage credentials for a table.</summary>
    /// <param name="tableId">The <see cref="TableInfo.TableId"/> of the table.</param>
    /// <param name="write">True for read and write access, false for read only.</param>
    public TemporaryCredentials GetTableCredentials(string tableId, bool write) =>
        DualMode.Sync(GetTableCredentialsCore(tableId, write, false, default));

    /// <inheritdoc cref="GetTableCredentials(string, bool)"/>
    public Task<TemporaryCredentials> GetTableCredentialsAsync(string tableId, bool write, CancellationToken cancellationToken = default) =>
        GetTableCredentialsCore(tableId, write, true, cancellationToken).AsTask();

    /// <summary>Looks a table up and asks for temporary credentials for it, in one step.</summary>
    /// <exception cref="CatalogException">The table has no storage location, or the service vended no usable credentials.</exception>
    public TableAccess ResolveTableAccess(string catalogName, string schemaName, string tableName, bool write) =>
        DualMode.Sync(ResolveTableAccessCore(catalogName, schemaName, tableName, write, false, default));

    /// <summary>
    /// <see cref="ResolveTableAccess"/>, or null when the catalog has no such table (its lookup answers 404; a failure
    /// of the credentials call still throws).
    /// </summary>
    public TableAccess? TryResolveTableAccess(string catalogName, string schemaName, string tableName, bool write) =>
        DualMode.Sync(TryResolveTableAccessCore(catalogName, schemaName, tableName, write, false, default));

    /// <inheritdoc cref="TryResolveTableAccess"/>
    internal async ValueTask<TableAccess?> TryResolveTableAccessCore(string catalogName, string schemaName, string tableName, bool write, bool async,
        CancellationToken ct)
    {
        TableInfo table;
        try
        {
            table = await GetTableCore(catalogName, schemaName, tableName, async, ct).ConfigureAwait(false);
        }
        catch (CatalogException e) when (e.StatusCode == System.Net.HttpStatusCode.NotFound)
        {
            return null;
        }
        return Access(table, await GetTableCredentialsCore(table.TableId, write, async, ct).ConfigureAwait(false), catalogName, schemaName, tableName);
    }

    /// <inheritdoc cref="ResolveTableAccess(string, string, string, bool)"/>
    public Task<TableAccess> ResolveTableAccessAsync(string catalogName, string schemaName, string tableName, bool write, CancellationToken cancellationToken = default) =>
        ResolveTableAccessCore(catalogName, schemaName, tableName, write, true, cancellationToken).AsTask();

    /// <summary>
    /// Closes the client: every later call throws <see cref="ObjectDisposedException"/>. Connections stay with the HTTP
    /// client they belong to (the caller's, or the one shared by all catalog clients), for other clients to use.
    /// </summary>
    public void Dispose() => _disposed = true;

    // ------------------------------------------------------------------
    // Cores
    // ------------------------------------------------------------------

    private ValueTask<HttpAnswer> SendCore(HttpMethod method, string pathAndQuery, ReadOnlyMemory<byte>? body, bool async, CancellationToken ct) =>
        _disposed
            ? throw new ObjectDisposedException(nameof(UnityCatalogClient), "This Unity Catalog client is disposed: create a new one to reach the catalog.")
            : _transport.SendAsync(method, _baseUrl + pathAndQuery, body, async, ct);

    /// <summary>Sends a request whose answer is not read.</summary>
    private async ValueTask SendOnly(HttpMethod method, string pathAndQuery, ReadOnlyMemory<byte>? body, bool async, CancellationToken ct)
    {
        using HttpAnswer answer = await SendCore(method, pathAndQuery, body, async, ct).ConfigureAwait(false);
    }

    private async ValueTask<List<T>> ListCore<T>(
        string pathAndQuery, string arrayName, SlotReader<T> read, bool async, CancellationToken ct)
    {
        List<T> result = [];
        byte[][] names = JsonFields.Names(arrayName, "next_page_token");
        string? pageToken = null;
        do
        {
            string url = pageToken is null
                ? pathAndQuery
                : $"{pathAndQuery}{(pathAndQuery.Contains('?') ? '&' : '?')}page_token={Escape(pageToken)}";

            using HttpAnswer answer = await SendCore(HttpMethod.Get, url, null, async, ct).ConfigureAwait(false);
            pageToken = ReadPage(answer, names, read, result);
        }
        while (!string.IsNullOrEmpty(pageToken));

        return result;

        // The page's items into the result; the token of the next page.
        static string? ReadPage(HttpAnswer answer, byte[][] names, SlotReader<T> read, List<T> result)
        {
            ReadOnlySpan<byte> s = answer.Body;
            Span<JsonSlot> f = stackalloc JsonSlot[2];
            CatalogJson.Fields(s, CatalogJson.Root(s), names, f);
            foreach (JsonSlot item in CatalogJson.Items(s, f[0])) result.Add(read(s, item));
            return CatalogJson.Str(s, f[1]);
        }
    }

    private async ValueTask<CatalogInfo> CreateCatalogCore(string catalogName, string? comment, string? storageRoot, bool async, CancellationToken ct)
    {
        using NativeBufferWriter body = WriteJson(w =>
        {
            w.WriteString("name", catalogName);
            w.WriteString("comment", comment);
            w.WriteString("storage_root", storageRoot);
        });
        using HttpAnswer answer = await SendCore(HttpMethod.Post, "/catalogs", body.WrittenMemory, async, ct).ConfigureAwait(false);
        return Read(answer, ReadCatalog);
    }

    private async ValueTask<SchemaInfo> CreateSchemaCore(string catalogName, string schemaName, string? comment, string? storageRoot, bool async, CancellationToken ct)
    {
        using NativeBufferWriter body = WriteJson(w =>
        {
            w.WriteString("name", schemaName);
            w.WriteString("catalog_name", catalogName);
            w.WriteString("comment", comment);
            w.WriteString("storage_root", storageRoot);
        });
        using HttpAnswer answer = await SendCore(HttpMethod.Post, "/schemas", body.WrittenMemory, async, ct).ConfigureAwait(false);
        return Read(answer, ReadSchema);
    }

    private async ValueTask<TableInfo> GetTableCore(string catalogName, string schemaName, string tableName, bool async, CancellationToken ct)
    {
        using HttpAnswer answer = await SendCore(HttpMethod.Get, $"/tables/{FullName(catalogName, schemaName, tableName)}", null, async, ct).ConfigureAwait(false);
        return Read(answer, ReadTable);
    }

    internal async ValueTask<TableInfo> CreateTableCore(
        string catalogName, string schemaName, string tableName,
        string tableType, string? dataSourceFormat, IReadOnlyList<ColumnInfo>? columns,
        string? storageLocation, string? comment, IEnumerable<KeyValuePair<string, string>>? properties,
        bool async, CancellationToken ct)
    {
        using NativeBufferWriter body = WriteJson(w =>
        {
            w.WriteString("name", tableName);
            w.WriteString("catalog_name", catalogName);
            w.WriteString("schema_name", schemaName);
            w.WriteString("comment", comment);
            w.WriteString("table_type", tableType);
            if (dataSourceFormat is not null) w.WriteString("data_source_format", dataSourceFormat);

            if (columns is null)
            {
                w.WriteNull("columns");
            }
            else
            {
                w.WriteStartArray("columns");
                foreach (ColumnInfo column in columns)
                {
                    w.WriteStartObject();
                    w.WriteString("name", column.Name);
                    w.WriteString("type_name", column.TypeName);
                    w.WriteString("type_text", column.TypeText);
                    w.WriteString("type_json", column.TypeJson);
                    WriteNullableInt(w, "position", column.Position);
                    w.WriteString("comment", column.Comment);
                    WriteNullableInt(w, "partition_index", column.PartitionIndex);
                    w.WriteEndObject();
                }
                w.WriteEndArray();
            }

            w.WriteString("storage_location", storageLocation);

            w.WriteStartObject("properties");
            if (properties is not null)
            {
                foreach (var (key, value) in properties) w.WriteString(key, value);
            }
            w.WriteEndObject();
        });
        using HttpAnswer answer = await SendCore(HttpMethod.Post, "/tables", body.WrittenMemory, async, ct).ConfigureAwait(false);
        return Read(answer, ReadTable);
    }

    internal async ValueTask<TemporaryCredentials> GetTableCredentialsCore(string tableId, bool write, bool async, CancellationToken ct)
    {
        using NativeBufferWriter body = WriteJson(w =>
        {
            w.WriteString("table_id", tableId);
            w.WriteString("operation", write ? "READ_WRITE" : "READ");
        });
        using HttpAnswer answer = await SendCore(HttpMethod.Post, "/temporary-table-credentials", body.WrittenMemory, async, ct).ConfigureAwait(false);
        return Read(answer, (s, e) => ReadCredentials(s, e, $"{(write ? "writing" : "reading")} table {tableId}"));
    }

    internal async ValueTask<TableAccess> ResolveTableAccessCore(string catalogName, string schemaName, string tableName, bool write, bool async, CancellationToken ct)
    {
        TableInfo table = await GetTableCore(catalogName, schemaName, tableName, async, ct).ConfigureAwait(false);
        TemporaryCredentials credentials = await GetTableCredentialsCore(table.TableId, write, async, ct).ConfigureAwait(false);
        return Access(table, credentials, catalogName, schemaName, tableName);
    }

    private static TableAccess Access(TableInfo table, TemporaryCredentials credentials, string catalogName, string schemaName, string tableName) =>
        string.IsNullOrEmpty(table.StorageLocation)
            ? throw new CatalogException($"Table {catalogName}.{schemaName}.{tableName} has no storage location.")
            : new TableAccess { Table = table, Location = table.StorageLocation, Credentials = credentials };

    // ------------------------------------------------------------------
    // JSON
    // ------------------------------------------------------------------

    /// <summary>Reads a JSON value: the source and the value's slot of it.</summary>
    internal delegate T SlotReader<out T>(ReadOnlySpan<byte> source, JsonSlot value);

    /// <summary>A JSON object with the properties <paramref name="writeProperties"/> writes, in native memory (the caller disposes it).</summary>
    internal static NativeBufferWriter WriteJson(Action<Utf8JsonWriter> writeProperties) => CatalogJson.Write(writeProperties);

    private static void WriteNullableInt(Utf8JsonWriter writer, string name, int? value)
    {
        if (value.HasValue) writer.WriteNumber(name, value.Value);
        else writer.WriteNull(name);
    }

    /// <summary>The response object of an answer, read by <paramref name="read"/>.</summary>
    /// <exception cref="CatalogException">The answer is not a JSON object, or <paramref name="read"/> misses what it needs.</exception>
    private static T Read<T>(HttpAnswer answer, SlotReader<T> read)
    {
        ReadOnlySpan<byte> s = answer.Body;
        return read(s, CatalogJson.Root(s));
    }

    private static readonly byte[][] CatalogNames = JsonFields.Names(
        "name", "comment", "storage_location", "properties", "options", "created_at", "created_by", "updated_at", "updated_by");

    private static CatalogInfo ReadCatalog(ReadOnlySpan<byte> s, JsonSlot e)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[CatalogNames.Length];
        CatalogJson.Fields(s, e, CatalogNames, f);
        return new CatalogInfo
        {
            Name = CatalogJson.Required(s, f[0], "name"),
            Comment = CatalogJson.Str(s, f[1]),
            StorageLocation = CatalogJson.Str(s, f[2]),
            Properties = CatalogJson.Map(s, f[3]) ?? EmptyMap.Instance,
            Options = CatalogJson.Map(s, f[4]) ?? EmptyMap.Instance,
            CreatedAt = CatalogJson.Millis(s, f[5]),
            CreatedBy = CatalogJson.Str(s, f[6]),
            UpdatedAt = CatalogJson.Millis(s, f[7]),
            UpdatedBy = CatalogJson.Str(s, f[8]),
        };
    }

    private static readonly byte[][] SchemaNames = JsonFields.Names(
        "name", "comment", "storage_location", "properties", "created_at", "created_by", "updated_at", "updated_by");

    private static SchemaInfo ReadSchema(ReadOnlySpan<byte> s, JsonSlot e)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[SchemaNames.Length];
        CatalogJson.Fields(s, e, SchemaNames, f);
        return new SchemaInfo
        {
            Name = CatalogJson.Required(s, f[0], "name"),
            Comment = CatalogJson.Str(s, f[1]),
            StorageLocation = CatalogJson.Str(s, f[2]),
            Properties = CatalogJson.Map(s, f[3]) ?? EmptyMap.Instance,
            CreatedAt = CatalogJson.Millis(s, f[4]),
            CreatedBy = CatalogJson.Str(s, f[5]),
            UpdatedAt = CatalogJson.Millis(s, f[6]),
            UpdatedBy = CatalogJson.Str(s, f[7]),
        };
    }

    private static readonly byte[][] TableNames = JsonFields.Names(
        "name", "table_id", "table_type", "comment", "storage_location", "data_source_format", "columns", "properties",
        "created_at", "created_by", "updated_at", "updated_by");

    private static readonly byte[][] ColumnNames = JsonFields.Names(
        "name", "type_name", "type_text", "type_json", "position", "comment", "partition_index");

    private static TableInfo ReadTable(ReadOnlySpan<byte> s, JsonSlot e)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[TableNames.Length];
        CatalogJson.Fields(s, e, TableNames, f);

        List<ColumnInfo>? columns = null;
        if (f[6].Type == JsonTokenType.StartArray)
        {
            columns = [];
            Span<JsonSlot> c = stackalloc JsonSlot[ColumnNames.Length];
            foreach (JsonSlot column in CatalogJson.Items(s, f[6]))
            {
                CatalogJson.Fields(s, column, ColumnNames, c);
                columns.Add(new ColumnInfo
                {
                    Name = CatalogJson.Required(s, c[0], "name"),
                    TypeName = CatalogJson.Str(s, c[1]) ?? "",
                    TypeText = CatalogJson.Str(s, c[2]) ?? "",
                    TypeJson = CatalogJson.Str(s, c[3]) ?? "",
                    Position = CatalogJson.Int(s, c[4]),
                    Comment = CatalogJson.Str(s, c[5]),
                    PartitionIndex = CatalogJson.Int(s, c[6]),
                });
            }
        }

        return new TableInfo
        {
            Name = CatalogJson.Required(s, f[0], "name"),
            TableId = CatalogJson.Required(s, f[1], "table_id"),
            TableType = CatalogJson.Required(s, f[2], "table_type"),
            Comment = CatalogJson.Str(s, f[3]),
            StorageLocation = CatalogJson.Str(s, f[4]),
            DataSourceFormat = CatalogJson.Str(s, f[5]),
            Columns = columns,
            Properties = CatalogJson.Map(s, f[7]) ?? EmptyMap.Instance,
            CreatedAt = CatalogJson.Millis(s, f[8]),
            CreatedBy = CatalogJson.Str(s, f[9]),
            UpdatedAt = CatalogJson.Millis(s, f[10]),
            UpdatedBy = CatalogJson.Str(s, f[11]),
        };
    }

    private static readonly byte[][] CredentialNames = JsonFields.Names(
        "expiration_time", "aws_temp_credentials", "azure_user_delegation_sas", "gcp_oauth_token", "url");

    private static readonly byte[][] AwsNames = JsonFields.Names("access_key_id", "secret_access_key", "session_token");

    private static readonly byte[][] SasNames = JsonFields.Names("sas_token");

    private static readonly byte[][] OauthNames = JsonFields.Names("oauth_token");

    private static TemporaryCredentials ReadCredentials(ReadOnlySpan<byte> s, JsonSlot e, string what)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[CredentialNames.Length];
        CatalogJson.Fields(s, e, CredentialNames, f);
        DateTimeOffset? expiresAt = CatalogJson.Millis(s, f[0]);

        if (CatalogJson.IsObject(f[1]))
        {
            Span<JsonSlot> aws = stackalloc JsonSlot[AwsNames.Length];
            CatalogJson.Fields(s, f[1], AwsNames, aws);
            return new TemporaryCredentials
            {
                Kind = CredentialKind.Aws,
                AwsAccessKeyId = CatalogJson.Required(s, aws[0], "access_key_id"),
                AwsSecretAccessKey = CatalogJson.Required(s, aws[1], "secret_access_key"),
                AwsSessionToken = CatalogJson.Str(s, aws[2]),
                ExpiresAt = expiresAt,
            };
        }

        Span<JsonSlot> one = stackalloc JsonSlot[1];
        if (CatalogJson.IsObject(f[2]))
        {
            CatalogJson.Fields(s, f[2], SasNames, one);
            return new TemporaryCredentials
            {
                Kind = CredentialKind.Azure,
                AzureSasToken = CatalogJson.Required(s, one[0], "sas_token"),
                ExpiresAt = expiresAt,
            };
        }

        if (CatalogJson.IsObject(f[3]))
        {
            CatalogJson.Fields(s, f[3], OauthNames, one);
            return new TemporaryCredentials
            {
                Kind = CredentialKind.Gcp,
                GcpOauthToken = CatalogJson.Required(s, one[0], "oauth_token"),
                ExpiresAt = expiresAt,
            };
        }

        // Local storage needs no credentials, and the catalog vends none for it; anywhere else they must be there.
        if (CatalogJson.Str(s, f[4]) is string url && url.StartsWith("file:", StringComparison.OrdinalIgnoreCase))
            return new TemporaryCredentials { Kind = CredentialKind.None, ExpiresAt = expiresAt };
        throw new CatalogException($"The catalog vended no credentials this client uses for {what}: it takes aws_temp_credentials, "
                                   + "azure_user_delegation_sas or gcp_oauth_token (a table at a file: location needs none).");
    }

    // ------------------------------------------------------------------
    // URLs
    // ------------------------------------------------------------------

    private static string Escape(string value) => Uri.EscapeDataString(value ?? throw new ArgumentNullException(nameof(value)));

    private static string Bool(bool value) => value ? "true" : "false";

    private static string FullName(string a, string b) => $"{Escape(a)}.{Escape(b)}";

    private static string FullName(string a, string b, string c) => $"{Escape(a)}.{Escape(b)}.{Escape(c)}";

    private static string TablesQuery(string catalogName, string schemaName) =>
        $"/tables?catalog_name={Escape(catalogName)}&schema_name={Escape(schemaName)}";

    private static readonly byte[][] ErrorNames = JsonFields.Names("error_code", "message");

    /// <summary>A Unity Catalog error (<c>{"error_code": ..., "message": ...}</c>) as <c>CODE: message</c>; null for another body.</summary>
    internal static string? Explain(ReadOnlySpan<byte> body)
    {
        JsonSlot root;
        try
        {
            root = CatalogJson.Root(body);
        }
        catch (CatalogException)
        {
            return null;
        }
        Span<JsonSlot> f = stackalloc JsonSlot[ErrorNames.Length];
        CatalogJson.Fields(body, root, ErrorNames, f);
        return (CatalogJson.Str(body, f[0]), CatalogJson.Str(body, f[1])) switch
        {
            ({ } code, { } message) => $"{code}: {message}",
            (null, { } message) => message,
            ({ } code, null) => code,
            _ => null,
        };
    }
}
