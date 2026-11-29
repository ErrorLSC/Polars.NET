using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;

namespace Polars.Integration.Tests.Fixtures;

/// <summary>
/// Apache Iceberg's REST catalog test server (<c>apache/iceberg-rest-fixture</c>: a JDBC catalog on SQLite) in a
/// container, its warehouse a host directory mounted at the same path inside, so the locations it hands out are valid
/// for the host's readers and writers (the kernel, Spark). It runs as the container's root: under rootless podman that
/// is the host's user, so the directories it makes stay writable for the host.
/// </summary>
public sealed class IcebergRestFixture : IAsyncLifetime
{
    // Pinned: the probe facts the tests rely on (separator %2E, errors, token endpoint) are this image's (built 2026-11-11).
    private const string Image = "docker.io/apache/iceberg-rest-fixture@sha256:87acc8ab55925152fb35ce14909f3a0683abc4c5425739266d023c36d9346d8f";
    private const int Port = 8181;

    private readonly IContainer _container;

    public IcebergRestFixture()
    {
        Warehouse = Path.Combine(Path.GetTempPath(), $"seseragi_ice_rest_{Guid.NewGuid():N}");
        Directory.CreateDirectory(Warehouse);
        if (!OperatingSystem.IsWindows()) File.SetUnixFileMode(Warehouse, (UnixFileMode)0b111_111_111);
        _container = new ContainerBuilder(Image)
            .WithPortBinding(Port, true)
            .WithEnvironment("CATALOG_WAREHOUSE", Warehouse)
            .WithCreateParameterModifier(p =>
            {
                p.User = "0";
                // :Z relabels the directory for SELinux (Fedora, podman).
                (p.HostConfig ??= new()).Binds = [$"{Warehouse}:{Warehouse}:Z"];
            })
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(Port).ForPath("/v1/config")))
            .Build();
    }

    /// <summary>The host directory the catalog keeps its tables under.</summary>
    public string Warehouse { get; }

    /// <summary>The server's URL, before <c>/v1</c> (no credentials needed; its token endpoint hands out any token).</summary>
    public string Url => $"http://{_container.Hostname}:{_container.GetMappedPublicPort(Port)}";

    /// <summary>A new top-level namespace name, so tests do not see each other's.</summary>
    public static string NewNamespace() => $"n{Guid.NewGuid():N}"[..12];

    /// <summary>Creates an empty table through the server (as any REST client would), unpartitioned, of format version 2.</summary>
    /// <param name="ns">The namespace, as its path segment (levels joined by %2E).</param>
    /// <param name="table">The table name.</param>
    public async Task CreateTableAsync(string ns, string table)
    {
        using var http = new HttpClient { BaseAddress = new Uri(Url) };
        string json = $$$"""
            {"name": "{{{table}}}", "schema": {"type": "struct", "schema-id": 0, "fields": [
              {"id": 1, "name": "id", "required": true, "type": "long"}, {"id": 2, "name": "s", "required": false, "type": "string"}]},
             "properties": {"format-version": "2"}}
            """;
        using var response = await http.PostAsync($"/v1/namespaces/{ns}/tables", new StringContent(json, Encoding.UTF8, "application/json"));
        response.EnsureSuccessStatusCode();
    }

    private readonly Lock _gate = new();
    private readonly Dictionary<string, object> _once = [];

    /// <summary>What <paramref name="make"/> makes, made once for this server (tables a test class shares).</summary>
    public T Once<T>(string key, Func<T> make) where T : class
    {
        lock (_gate)
        {
            if (!_once.TryGetValue(key, out object? made)) _once[key] = made = make();
            return (T)made;
        }
    }

    /// <summary>
    /// Runs Spark SQL (Spark 4.1 with Iceberg 1.12, the catalog as <c>rest</c>, times in UTC) and returns the rows of
    /// each query (a statement starting with <c>Q:</c>, of one string column), in order. Set SESERAGI_ICEBERG_SPARK_PYTHON
    /// and SESERAGI_SPARK_JAVA_HOME, or keep the defaults (~/.cache/seseragi/iceberg-spark41-venv/bin/python and
    /// ~/.local/jdk-21).
    /// </summary>
    public List<string[]> Spark(params string[] statements)
    {
        string home = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
        string python = Environment.GetEnvironmentVariable("SESERAGI_ICEBERG_SPARK_PYTHON")
                        ?? Path.Combine(home, ".cache", "seseragi", "iceberg-spark41-venv", "bin", "python");
        var start = new System.Diagnostics.ProcessStartInfo(python)
        {
            RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true,
            WorkingDirectory = Path.GetTempPath(),
        };
        start.ArgumentList.Add("-I");
        start.ArgumentList.Add(Path.Combine(AppContext.BaseDirectory, "Spark", "iceberg_rest.py"));
        start.ArgumentList.Add(Url);
        start.Environment["JAVA_HOME"] = Environment.GetEnvironmentVariable("SESERAGI_SPARK_JAVA_HOME") ?? Path.Combine(home, ".local", "jdk-21");
        start.Environment["SPARK_USER"] = "spark";
        start.Environment["HADOOP_USER_NAME"] = "spark";
        using var process = System.Diagnostics.Process.Start(start)!;
        process.StandardInput.Write(System.Text.Json.JsonSerializer.Serialize(statements, IcebergRestJson.Default.StringArray));
        process.StandardInput.Close();
        Task<string> errors = process.StandardError.ReadToEndAsync();
        Task<string> read = process.StandardOutput.ReadToEndAsync();
        if (!process.WaitForExit(TimeSpan.FromMinutes(10)))
        {
            process.Kill(entireProcessTree: true);
            throw new TimeoutException("Spark did not finish within ten minutes.");
        }
        string output = read.Result;
        if (process.ExitCode != 0) throw new InvalidOperationException($"Spark failed ({process.ExitCode}): {errors.Result[^Math.Min(4000, errors.Result.Length)..]}");
        return [.. output.Split('\n', StringSplitOptions.RemoveEmptyEntries).Where(l => l.StartsWith('{'))
            .Select(l => System.Text.Json.JsonDocument.Parse(l).RootElement.GetProperty("rows").EnumerateArray().Select(r => r.GetString()!).ToArray())];
    }

    public Task InitializeAsync() => _container.StartAsync();

    public async Task DisposeAsync()
    {
        await _container.DisposeAsync();
        try
        {
            Directory.Delete(Warehouse, true);
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }
}

[System.Text.Json.Serialization.JsonSerializable(typeof(string[]))]
internal sealed partial class IcebergRestJson : System.Text.Json.Serialization.JsonSerializerContext;
