using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;

namespace Polars.Integration.Tests.Fixtures;

/// <summary>
/// Iceberg's REST test server (the image of <see cref="IcebergRestFixture"/>) asking clients to plan their scans on the
/// server, and planning them asynchronously in plan tasks of two files: <c>Fixtures/Java/PlanningServer.java</c>,
/// compiled (JDK 17 target, by SESERAGI_SPARK_JAVA_HOME's javac, default ~/.local/jdk-21) against the image's own jar
/// and run in the image (its catalog, adapter, servlet and planning; only the planning behaviour and the tables'
/// <c>scan-planning-mode</c> set). The jar and the classes are kept under ~/.cache/seseragi/iceberg-planning.
/// </summary>
public sealed class IcebergPlanningFixture : IAsyncLifetime
{
    private const int Port = 8181;
    private const string Jar = "/usr/lib/iceberg-rest/iceberg-rest-adapter.jar";

    private IContainer? _container;

    /// <summary>The host directory the catalog keeps its tables under (mounted at the same path).</summary>
    public string Warehouse { get; } = Path.Combine(Path.GetTempPath(), $"seseragi_ice_plan_{Guid.NewGuid():N}");

    /// <summary>The server's URL, before <c>/v1</c>.</summary>
    public string Url => $"http://{_container!.Hostname}:{_container.GetMappedPublicPort(Port)}";

    /// <summary>Whether a javac is there to compile the server with.</summary>
    public static bool Available => File.Exists(Javac);

    private static string Javac => Path.Combine(LocalSpark.JavaHome, "bin", "javac");

    private static string Cache => Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), ".cache", "seseragi", "iceberg-planning");

    private readonly Lock _gate = new();
    private readonly Dictionary<string, object> _once = [];

    /// <summary>What <paramref name="make"/> makes, made once for this server (tables a test class shares).</summary>
    public T Once<T>(string key, Func<T> make)
    {
        lock (_gate)
        {
            if (!_once.TryGetValue(key, out object? made)) _once[key] = made = make()!;
            return (T)made;
        }
    }

    /// <summary>Runs Spark SQL against the server, as <see cref="IcebergRestFixture.Spark"/> does.</summary>
    public List<string[]> Spark(params string[] statements) => IcebergOracles.Spark("iceberg_rest.py", Url, statements);

    /// <summary>
    /// The scans the server planned since <paramref name="since"/> (UTC; default: since it started): the filter of each, as
    /// its log tells (<c>Scanning table … with filter …</c>). By time, not by counting the log's lines: the container's
    /// log (journald under podman) may drop its oldest lines while a long run logs, so a count taken earlier can exceed a later one.
    /// </summary>
    public async Task<string[]> PlannedScansAsync(DateTime since = default)
    {
        var (stdout, stderr) = await _container!.GetLogsAsync(since);
        return [.. (stdout + stderr).Split('\n').Where(l => l.Contains("SnapshotScan - Scanning table", StringComparison.Ordinal))];
    }

    public async Task InitializeAsync()
    {
        if (!Available) return;
        Directory.CreateDirectory(Warehouse);
        if (!OperatingSystem.IsWindows()) File.SetUnixFileMode(Warehouse, (UnixFileMode)0b111_111_111);
        string classes = await CompiledAsync();
        _container = new ContainerBuilder(IcebergRestFixture.Image)
            .WithPortBinding(Port, true)
            .WithEnvironment("CATALOG_WAREHOUSE", Warehouse)
            .WithEnvironment("PLANNING_ASYNC", "true")
            .WithEnvironment("PLAN_TASK_SIZE", "2")
            .WithEnvironment("SCAN_PLANNING_MODE", "server")
            .WithCommand("java", "-cp", $"{Jar}:/planning", "org.apache.iceberg.rest.PlanningServer")
            .WithCreateParameterModifier(p =>
            {
                p.User = "0";
                // The classes with a shared label (z): another fixture's container mounts them too, and a private one (Z)
                // given by the later container keeps the earlier from loading the classes it reads lazily.
                (p.HostConfig ??= new()).Binds = [$"{Warehouse}:{Warehouse}:Z", $"{classes}:/planning:ro,z"];
            })
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(Port).ForPath("/v1/config")))
            .Build();
        await _container.StartAsync();
    }

    /// <summary>The server's classes, compiled once per source and image.</summary>
    internal static async Task<string> CompiledAsync()
    {
        string source = Path.Combine(AppContext.BaseDirectory, "Fixtures", "Java", "PlanningServer.java");
        string image = IcebergRestFixture.Image[(IcebergRestFixture.Image.IndexOf('@') + 1)..].Replace(':', '-');
        string key = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(image + File.ReadAllText(source))))[..16];
        string classes = Path.Combine(Cache, key), done = Path.Combine(classes, ".done");
        if (File.Exists(done)) return classes;
        string jar = Path.Combine(Cache, image + ".jar");
        if (!File.Exists(jar))
        {
            // The image's jar, read from a container of it that does nothing.
            await using IContainer idle = new ContainerBuilder(IcebergRestFixture.Image).WithCommand("sleep", "600").Build();
            await idle.StartAsync();
            Directory.CreateDirectory(Cache);
            await File.WriteAllBytesAsync(jar + ".part", await idle.ReadFileAsync(Jar));
            File.Move(jar + ".part", jar, overwrite: true);
        }
        Directory.CreateDirectory(classes);
        var start = new ProcessStartInfo(Javac) { RedirectStandardError = true, RedirectStandardOutput = true };
        foreach (string arg in (string[])["--release", "17", "-cp", jar, "-d", classes, source]) start.ArgumentList.Add(arg);
        using Process javac = Process.Start(start)!;
        string errors = await javac.StandardError.ReadToEndAsync();
        await javac.WaitForExitAsync();
        if (javac.ExitCode != 0) throw new InvalidOperationException($"javac failed ({javac.ExitCode}): {errors}");
        if (!OperatingSystem.IsWindows())
        {
            foreach (string entry in Directory.EnumerateFileSystemEntries(classes, "*", SearchOption.AllDirectories).Append(classes))
                File.SetUnixFileMode(entry, Directory.Exists(entry) ? (UnixFileMode)0b111_101_101 : (UnixFileMode)0b110_100_100);
        }
        await File.WriteAllTextAsync(done, "");
        return classes;
    }

    public async Task DisposeAsync()
    {
        if (_container is not null) await _container.DisposeAsync();
        try
        {
            if (Directory.Exists(Warehouse)) Directory.Delete(Warehouse, true);
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }
}

/// <summary>A fact that runs only where the planning server can be compiled (see <see cref="IcebergPlanningFixture"/>).</summary>
public sealed class PlanningFactAttribute : FactAttribute
{
    public PlanningFactAttribute()
    {
        if (!IcebergPlanningFixture.Available) Skip = $"No javac to compile the planning server with (looked for {Path.Combine(LocalSpark.JavaHome, "bin", "javac")}).";
    }
}

/// <summary>
/// A <see cref="PlanningFactAttribute"/> whose test starts Spark too: off unless <see cref="SparkTests.Enabled"/>.
/// </summary>
public sealed class PlanningSparkFactAttribute : FactAttribute
{
    public PlanningSparkFactAttribute() =>
        Skip = IcebergOracles.SparkSkipReason ?? (IcebergPlanningFixture.Available ? null
            : $"No javac to compile the planning server with (looked for {Path.Combine(LocalSpark.JavaHome, "bin", "javac")}).");
}

/// <summary>
/// The planning server of <see cref="IcebergPlanningFixture"/> over a MinIO warehouse (both on one container network):
/// the catalog reads and writes its files with session credentials MinIO's STS issued (AssumeRole), loads tables
/// without credentials and vends those with its plans (<c>include-credentials</c>); clients reach MinIO at
/// <see cref="Endpoint"/>.
/// </summary>
public sealed class IcebergPlanningS3Fixture : IAsyncLifetime
{
    private const string User = "minioadmin", Password = "minioadmin";

    private INetwork? _network;
    private IContainer? _minio, _server;

    /// <summary>MinIO from the host.</summary>
    public string Endpoint => $"http://{_minio!.Hostname}:{_minio.GetMappedPublicPort(9000)}";

    /// <summary>The catalog's URL, before <c>/v1</c>.</summary>
    public string Url => $"http://{_server!.Hostname}:{_server.GetMappedPublicPort(8181)}";

    /// <summary>The bucket the warehouse is in.</summary>
    public string Bucket => "warehouse";

    /// <summary>Settings that reach MinIO with its root user's keys.</summary>
    public Polars.CSharp.CloudOptions Admin() => Options(User, Password);

    /// <summary>Settings that reach MinIO without keys: only credentials vended with plans read anything.</summary>
    public Polars.CSharp.CloudOptions Keyless() => Options(null, null);

    private Polars.CSharp.CloudOptions Options(string? key, string? secret)
    {
        var options = Polars.CSharp.CloudOptions.Aws(region: "us-east-1", accessKey: key, secretKey: secret, endpoint: Endpoint);
        options.Credentials!["aws_allow_http"] = "true";
        options.Credentials!["aws_s3_force_path_style"] = "true";
        return options;
    }

    public async Task InitializeAsync()
    {
        if (!IcebergPlanningFixture.Available) return;
        string classes = await IcebergPlanningFixture.CompiledAsync();
        _network = new NetworkBuilder().WithName($"planning-{Guid.NewGuid():N}").Build();
        await _network.CreateAsync();
        _minio = new ContainerBuilder(PolarisFixture.MinioImage)
            .WithNetwork(_network).WithNetworkAliases("minio")
            .WithEnvironment("MINIO_ROOT_USER", User).WithEnvironment("MINIO_ROOT_PASSWORD", Password)
            .WithCommand("server", "/data")
            .WithPortBinding(9000, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(9000).ForPath("/minio/health/live")))
            .Build();
        await _minio.StartAsync();
        using (var s3 = new Amazon.S3.AmazonS3Client(User, Password, new Amazon.S3.AmazonS3Config { ServiceURL = Endpoint, ForcePathStyle = true, UseHttp = true }))
            await s3.PutBucketAsync(Bucket);
        var (key, secret, token) = await SessionAsync();
        _server = new ContainerBuilder(IcebergRestFixture.Image)
            .WithNetwork(_network)
            .WithPortBinding(8181, true)
            .WithEnvironment(new Dictionary<string, string>
            {
                ["CATALOG_WAREHOUSE"] = $"s3://{Bucket}/", ["CATALOG_IO__IMPL"] = "org.apache.iceberg.aws.s3.S3FileIO",
                ["CATALOG_S3_ENDPOINT"] = "http://minio:9000", ["CATALOG_S3_PATH__STYLE__ACCESS"] = "true", ["CATALOG_CLIENT_REGION"] = "us-east-1",
                ["AWS_REGION"] = "us-east-1", ["CATALOG_S3_ACCESS__KEY__ID"] = key, ["CATALOG_S3_SECRET__ACCESS__KEY"] = secret,
                ["CATALOG_S3_SESSION__TOKEN"] = token, ["CATALOG_INCLUDE__CREDENTIALS"] = "true",
                ["SCAN_PLANNING_MODE"] = "server", ["STRIP_LOAD_CREDENTIALS"] = "true",
            })
            .WithCommand("java", "-cp", "/usr/lib/iceberg-rest/iceberg-rest-adapter.jar:/planning", "org.apache.iceberg.rest.PlanningServer")
            .WithCreateParameterModifier(p => (p.HostConfig ??= new()).Binds = [$"{classes}:/planning:ro,z"])
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(8181).ForPath("/v1/config")))
            .Build();
        await _server.StartAsync();
    }

    /// <summary>Session credentials from MinIO's STS (AssumeRole, signed with the root user's keys by curl).</summary>
    private async Task<(string Key, string Secret, string Token)> SessionAsync()
    {
        var start = new ProcessStartInfo("curl") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (string arg in (string[])["-s", "--aws-sigv4", "aws:amz:us-east-1:sts", "--user", $"{User}:{Password}",
                     "-d", "Action=AssumeRole&Version=2011-06-15&DurationSeconds=3600", Endpoint + "/"])
            start.ArgumentList.Add(arg);
        using Process curl = Process.Start(start)!;
        string xml = await curl.StandardOutput.ReadToEndAsync();
        await curl.WaitForExitAsync();
        var doc = System.Xml.Linq.XDocument.Parse(xml);
        string Value(string name) => doc.Descendants().First(e => e.Name.LocalName == name).Value;
        return (Value("AccessKeyId"), Value("SecretAccessKey"), Value("SessionToken"));
    }

    public async Task DisposeAsync()
    {
        if (_server is not null) await _server.DisposeAsync();
        if (_minio is not null) await _minio.DisposeAsync();
        if (_network is not null) await _network.DeleteAsync();
    }
}
