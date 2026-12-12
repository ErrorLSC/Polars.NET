using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Amazon.S3;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Polars.CSharp;

namespace Polars.Integration.Tests.Fixtures;

/// <summary>
/// Apache Polaris (in memory) with MinIO as its S3 store, on one container network, and a catalog whose tables'
/// credentials Polaris vends: it asks MinIO's STS (AssumeRole) for credentials scoped to each table. The catalog lists
/// at most <see cref="PageSize"/> entries per page, so every list a client asks for comes page by page. pyiceberg writes
/// <c>sales.items</c> and <c>sales.eu.parts</c> at the start (see Python/polaris_tables.py); set
/// SESERAGI_PYICEBERG_PYTHON or keep the default (~/.cache/seseragi/iceberg-venv/bin/python).
/// </summary>
public sealed class PolarisFixture : IAsyncLifetime
{
    // Pinned: the probe facts the tests rely on (scopes, %1F separator, prefix, paging, vended keys) are these images'.
    private const string PolarisImage = "docker.io/apache/polaris@sha256:f2a9a03f4e6ef40045c629bbd0d83d404f638e5900759438f5f4b6711a93d61c"; // 1.9.1
    internal const string MinioImage = "docker.io/minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e";
    private const string MinioKey = "minioadmin";
    private const string MinioSecret = "minioadmin";
    private const string Bucket = "warehouse";

    /// <summary>The most entries the catalog lists per page.</summary>
    public const int PageSize = 2;

    /// <summary>The catalog's name, which Polaris takes as the warehouse.</summary>
    public const string Warehouse = "probe";

    private readonly INetwork _network;
    private readonly IContainer _minio;
    private readonly IContainer _polaris;

    public PolarisFixture()
    {
        _network = new NetworkBuilder().WithName($"polaris-{Guid.NewGuid():N}").Build();
        _minio = new ContainerBuilder(MinioImage)
            .WithNetwork(_network)
            .WithNetworkAliases("minio")
            .WithPortBinding(9000, true)
            .WithEnvironment("MINIO_ROOT_USER", MinioKey)
            .WithEnvironment("MINIO_ROOT_PASSWORD", MinioSecret)
            .WithCommand("server", "/data")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(9000).ForPath("/minio/health/live")))
            .Build();
        // Polaris asks MinIO for the credentials it vends with MinIO's root keys.
        _polaris = new ContainerBuilder(PolarisImage)
            .WithNetwork(_network)
            .WithPortBinding(8181, true)
            .WithPortBinding(8182, true)
            .WithEnvironment("AWS_REGION", "us-east-1")
            .WithEnvironment("AWS_ACCESS_KEY_ID", MinioKey)
            .WithEnvironment("AWS_SECRET_ACCESS_KEY", MinioSecret)
            .WithEnvironment("POLARIS_BOOTSTRAP_CREDENTIALS", "POLARIS,root,s3cr3t")
            .WithEnvironment("polaris.realm-context.realms", "POLARIS")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(8182).ForPath("/q/health")))
            .Build();
    }

    /// <summary>Polaris's URL (its management API under <c>/api/management</c>).</summary>
    private string Root => $"http://{_polaris.Hostname}:{_polaris.GetMappedPublicPort(8181)}";

    /// <summary>The catalog's URL, before <c>/v1</c>.</summary>
    public string Url => $"{Root}/api/catalog";

    /// <summary>MinIO's URL from the host, as the catalog vends it (<c>s3.endpoint</c>).</summary>
    public string StoreUrl => $"http://{_minio.Hostname}:{_minio.GetMappedPublicPort(9000)}";

    /// <summary>The credentials of Polaris's root principal, with the scope Polaris grants.</summary>
    public static IcebergRestCredentials Credentials => IcebergRestCredentials.OAuth2("root", "s3cr3t", "PRINCIPAL_ROLE:ALL");

    /// <summary>The snapshots of <c>sales.items</c>, oldest first (pyiceberg's).</summary>
    public long[] ItemsSnapshots { get; private set; } = [];

    /// <summary>The data files pyiceberg plans for a read of <c>sales.eu.parts</c> where dt is 2026-01-02.</summary>
    public int PartsJan2Files { get; private set; }

    /// <summary>A new top-level namespace name, so tests do not see each other's.</summary>
    public static string NewNamespace() => $"n{Guid.NewGuid():N}"[..12];

    /// <summary>Creates an empty table through the catalog, as any REST client would.</summary>
    /// <param name="ns">The namespace's levels.</param>
    /// <param name="table">The table name.</param>
    public async Task CreateTableAsync(string[] ns, string table)
    {
        using HttpClient http = await AdminAsync();
        string json = $$$"""
            {"name": "{{{table}}}", "schema": {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": false, "type": "long"}]}}
            """;
        using var response = await http.PostAsync($"{Url}/v1/{Warehouse}/namespaces/{string.Join("%1F", ns.Select(Uri.EscapeDataString))}/tables",
            new StringContent(json, Encoding.UTF8, "application/json"));
        response.EnsureSuccessStatusCode();
    }

    public async Task InitializeAsync()
    {
        await _network.CreateAsync();
        await _minio.StartAsync();
        using (var s3 = new AmazonS3Client(MinioKey, MinioSecret, new AmazonS3Config { ServiceURL = StoreUrl, ForcePathStyle = true, UseHttp = true }))
        {
            await s3.PutBucketAsync(Bucket);
        }
        await _polaris.StartAsync();

        // The catalog: tables under s3://warehouse/probe, credentials vended through MinIO's STS. MinIO has no KMS:
        // without kmsUnavailable Polaris asks for KMS rights too, which MinIO's STS refuses.
        using HttpClient http = await AdminAsync();
        string catalog = $$$"""
            {"catalog": {"name": "{{{Warehouse}}}", "type": "INTERNAL",
              "properties": {"default-base-location": "s3://{{{Bucket}}}/{{{Warehouse}}}",
                "polaris.config.list-pagination-enabled": "true", "polaris.config.list-pagination-max-page-size": "{{{PageSize}}}"},
              "storageConfigInfo": {"storageType": "S3", "allowedLocations": ["s3://{{{Bucket}}}/{{{Warehouse}}}"], "region": "us-east-1",
                "endpoint": "{{{StoreUrl}}}", "endpointInternal": "http://minio:9000", "pathStyleAccess": true,
                "roleArn": "arn:aws:iam::123456789012:role/polaris", "kmsUnavailable": true}
            }}
            """;
        using (var created = await http.PostAsync($"{Root}/api/management/v1/catalogs",
                   new StringContent(catalog, Encoding.UTF8, "application/json")))
        {
            created.EnsureSuccessStatusCode();
        }
        using (var granted = await http.PutAsync($"{Root}/api/management/v1/catalogs/{Warehouse}/catalog-roles/catalog_admin/grants",
                   new StringContent("""{"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}}""", Encoding.UTF8, "application/json")))
        {
            granted.EnsureSuccessStatusCode();
        }

        using JsonDocument written = JsonDocument.Parse(WriteTables());
        ItemsSnapshots = [.. written.RootElement.GetProperty("items_snapshots").EnumerateArray().Select(e => e.GetInt64())];
        PartsJan2Files = written.RootElement.GetProperty("parts_jan2_files").GetInt32();
    }

    /// <summary>
    /// The credentials of a new principal that may list namespaces and tables and read them, but not write them (a
    /// principal role of a catalog role with the read privileges only).
    /// </summary>
    public async Task<IcebergRestCredentials> ReaderAsync()
    {
        using HttpClient http = await AdminAsync();
        string name = $"reader{Guid.NewGuid():N}"[..14];
        async Task<string> Send(HttpMethod method, string path, string json)
        {
            using var request = new HttpRequestMessage(method, $"{Root}/api/management/v1/{path}") { Content = new StringContent(json, Encoding.UTF8, "application/json") };
            using HttpResponseMessage response = await http.SendAsync(request);
            string body = await response.Content.ReadAsStringAsync();
            if (!response.IsSuccessStatusCode) throw new InvalidOperationException($"{method} {path}: {(int)response.StatusCode} {body}");
            return body;
        }
        using JsonDocument principal = JsonDocument.Parse(await Send(HttpMethod.Post, "principals", $$$"""{"principal": {"name": "{{{name}}}"}}"""));
        await Send(HttpMethod.Post, "principal-roles", $$$"""{"principalRole": {"name": "{{{name}}}"}}""");
        await Send(HttpMethod.Put, $"principals/{name}/principal-roles", $$$"""{"principalRole": {"name": "{{{name}}}"}}""");
        await Send(HttpMethod.Post, $"catalogs/{Warehouse}/catalog-roles", $$$"""{"catalogRole": {"name": "{{{name}}}"}}""");
        foreach (string privilege in (string[])["NAMESPACE_LIST", "NAMESPACE_READ_PROPERTIES", "TABLE_LIST", "TABLE_READ_PROPERTIES", "TABLE_READ_DATA"])
            await Send(HttpMethod.Put, $"catalogs/{Warehouse}/catalog-roles/{name}/grants", $$$"""{"grant": {"type": "catalog", "privilege": "{{{privilege}}}"}}""");
        await Send(HttpMethod.Put, $"principal-roles/{name}/catalog-roles/{Warehouse}", $$$"""{"catalogRole": {"name": "{{{name}}}"}}""");
        JsonElement credentials = principal.RootElement.GetProperty("credentials");
        return IcebergRestCredentials.OAuth2(credentials.GetProperty("clientId").GetString()!, credentials.GetProperty("clientSecret").GetString()!, "PRINCIPAL_ROLE:ALL");
    }

    /// <summary>A client with a token of the root principal.</summary>
    private async Task<HttpClient> AdminAsync()
    {
        var http = new HttpClient();
        using var asked = await http.PostAsync($"{Url}/v1/oauth/tokens", new FormUrlEncodedContent(
            [new("grant_type", "client_credentials"), new("client_id", "root"), new("client_secret", "s3cr3t"), new("scope", "PRINCIPAL_ROLE:ALL")]));
        asked.EnsureSuccessStatusCode();
        using JsonDocument token = JsonDocument.Parse(await asked.Content.ReadAsStringAsync());
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token.RootElement.GetProperty("access_token").GetString());
        return http;
    }

    /// <summary>Runs Python/polaris_tables.py and returns its JSON line.</summary>
    private string WriteTables()
    {
        string home = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
        string python = Environment.GetEnvironmentVariable("SESERAGI_PYICEBERG_PYTHON")
                        ?? Path.Combine(home, ".cache", "seseragi", "iceberg-venv", "bin", "python");
        var start = new System.Diagnostics.ProcessStartInfo(python)
        {
            RedirectStandardOutput = true, RedirectStandardError = true, WorkingDirectory = Path.GetTempPath(),
        };
        foreach (string arg in (string[])["-I", Path.Combine(AppContext.BaseDirectory, "Python", "polaris_tables.py"), Url, Warehouse])
            start.ArgumentList.Add(arg);
        using var process = System.Diagnostics.Process.Start(start)!;
        Task<string> errors = process.StandardError.ReadToEndAsync();
        Task<string> read = process.StandardOutput.ReadToEndAsync();
        if (!process.WaitForExit(TimeSpan.FromMinutes(3)))
        {
            process.Kill(entireProcessTree: true);
            throw new TimeoutException("pyiceberg did not finish within three minutes.");
        }
        if (process.ExitCode != 0) throw new InvalidOperationException($"pyiceberg failed ({process.ExitCode}): {errors.Result[^Math.Min(4000, errors.Result.Length)..]}");
        return read.Result.Split('\n', StringSplitOptions.RemoveEmptyEntries).Last(l => l.StartsWith('{'));
    }

    public async Task DisposeAsync()
    {
        await _polaris.DisposeAsync();
        await _minio.DisposeAsync();
        await _network.DisposeAsync();
    }
}
