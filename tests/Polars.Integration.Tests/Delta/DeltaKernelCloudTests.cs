using Kaminari.Seseragi.Lakehouse.Engine;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using Polars.NET.Core.Delta;
using Pl = Polars.CSharp.Polars;
using Polars.NET.Core.Storage;

namespace Polars.Integration.Tests;

/// <summary>
/// The managed Delta kernel against an object store: the log is listed and read through the store the engine
/// uses, and the data files are scanned with the same cloud settings.
/// </summary>
public class DeltaKernelCloudTests(MinioFixture minio) : IClassFixture<MinioFixture>
{
    private CloudOptions Options()
    {
        var rawEndpoint = minio.Endpoint.Replace("http://", "").Replace("https://", "").TrimEnd('/');
        var options = CloudOptions.Aws(
            region: minio.Region,
            accessKey: minio.AccessKey,
            secretKey: minio.SecretKey,
            endpoint: $"http://{rawEndpoint}");
        options.Credentials!["aws_allow_http"] = "true";
        options.Credentials!["aws_s3_force_path_style"] = "true";
        options.Credentials!["AWS_S3_ALLOW_UNSAFE_RENAME"] = "true";
        return options;
    }

    private static CloudArgs ToArgs(CloudOptions options)
    {
        var (provider, retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(options);
        return new CloudArgs(provider.ToNative(), retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys, values);
    }

    [Fact]
    [Trait("DeltaKernel", "Cloud")]
    public void KernelScan_OnS3_MatchesTheEngine_AtEveryVersion()
    {
        var url = $"s3://{minio.BucketName}/kernel_scan_{Guid.NewGuid():N}";
        var options = Options();

        using (var first = DataFrame.FromColumns(new { Id = new[] { 1, 2, 3 }, Region = new[] { "east", "east", "west" } }))
            first.WriteDelta(url, partitionBy: Pl.Selectors.ByName("Region"), mode: DeltaSaveMode.Overwrite, cloudOptions: options);
        using (var second = DataFrame.FromColumns(new { Id = new[] { 4, 5 }, Region = new[] { "west", "north" } }))
            second.WriteDelta(url, partitionBy: Pl.Selectors.ByName("Region"), mode: DeltaSaveMode.Append, cloudOptions: options);
        Delta.Delete(url, Pl.Col("Id") < Pl.Lit(2), cloudOptions: options);

        CloudArgs args = ToArgs(options);
        using var latestEngine = LazyFrame.ScanDelta(url, cloudOptions: options).Collect();
        Assert.Equal(4, latestEngine.Height);

        long latestVersion = 0;
        for (long v = 0; v < 10; v++)
        {
            DataFrame expected;
            try
            {
                expected = LazyFrame.ScanDelta(url, version: v, cloudOptions: options).Collect();
            }
            catch (Kaminari.Seseragi.Lakehouse.Delta.DeltaException)
            {
                break; // past the latest version
            }
            latestVersion = v;

            using (expected)
            using (var viaKernel = new LazyFrame(DeltaKernelScan.Scan(url, (long)v, cloud: args)).Collect())
            {
                Assert.Equal(expected.Height, viaKernel.Height);
                using var left = viaKernel.Select(Pl.Col("Id"), Pl.Col("Region")).Sort(["Id"]);
                using var right = expected.Select(Pl.Col("Id"), Pl.Col("Region")).Sort(["Id"]);
                Assert.Equal(right["Id"].ToArray<int>(), left["Id"].ToArray<int>());
                Assert.Equal(right["Region"].ToArray<string>(), left["Region"].ToArray<string>());
            }
        }
        Assert.True(latestVersion >= 2, $"expected at least three versions, saw up to {latestVersion}");

        // The latest version without naming it, and the file system on its own.
        using var latest = new LazyFrame(DeltaKernelScan.Scan(url, cloud: args)).Collect();
        Assert.Equal(4, latest.Height);

        using var fs = new ObjectStoreFileSystem(url, args);
        Assert.Equal(ObjectStoreFileSystem.ConfiguredBackend == ObjectStoreBackend.Native ? "native" : "managed", fs.Implementation); // MinIO with static keys: the managed client, no fallback
        var log = fs.List("_delta_log");
        Assert.Contains(log, f => f.Path == "_delta_log/00000000000000000000.json");
        Assert.NotNull(fs.ReadAll("_delta_log/00000000000000000000.json"));
        Assert.Equal(10, fs.ReadRange("_delta_log/00000000000000000000.json", 0, 10)!.Length);
        Assert.Null(fs.ReadAll("_delta_log/99999999999999999999.json"));
        Assert.Empty(fs.List("no_such_directory"));

        // Listing from an offset (S3 start-after): a version prefix, and an exact name, which is included.
        string[] all = [.. log.Select(f => f.Path)];
        Assert.Equal(all.Where(p => string.CompareOrdinal(p, "_delta_log/00000000000000000001") >= 0),
            fs.List("_delta_log", "00000000000000000001").Select(f => f.Path));
        Assert.Equal(all.Where(p => string.CompareOrdinal(p, "_delta_log/00000000000000000001.json") >= 0),
            fs.List("_delta_log", "00000000000000000001.json").Select(f => f.Path));
        Assert.Empty(fs.List("_delta_log", "zzz"));

        // Absolute URIs, as the log may hold: inside the table, and in another location of the bucket.
        byte[] commit0 = fs.ReadAll("_delta_log/00000000000000000000.json")!;
        Assert.Equal(commit0, fs.ReadAll($"{url}/_delta_log/00000000000000000000.json"));
        var other = $"s3://{minio.BucketName}/kernel_other_{Guid.NewGuid():N}";
        using (var third = DataFrame.FromColumns(new { Id = new[] { 9 }, Region = new[] { "south" } }))
            third.WriteDelta(other, mode: DeltaSaveMode.Overwrite, cloudOptions: options);
        using var otherFs = new ObjectStoreFileSystem(other, args);
        Assert.Equal(otherFs.ReadAll("_delta_log/00000000000000000000.json"), fs.ReadAll($"{other}/_delta_log/00000000000000000000.json"));
        Assert.Equal(otherFs.ReadRange("_delta_log/00000000000000000000.json", 3, 7), fs.ReadRange($"{other}/_delta_log/00000000000000000000.json", 3, 7));

        // Conditional writes (If-None-Match) and kernel commits on S3.
        KernelObjectStoreCheck.PutIfAbsentHolds($"s3://{minio.BucketName}/writes", args);
    }

    [Fact]
    [Trait("DeltaKernel", "Cloud")]
    public void KernelVacuum_OnS3_ListsRecursively_AndDeletesWhatTheTableNoLongerNeeds()
    {
        KernelObjectStoreCheck.VacuumWorks($"s3://{minio.BucketName}/kernel_vacuum_{Guid.NewGuid():N}", ToArgs(Options()));
    }

    private sealed record Row(long id, string part, double x);

    private sealed record Point(long id, double x);

    private static string[] Rows(DataFrame df)
    {
        using DataFrame sorted = df.Sort(Polars.CSharp.Polars.Col("id"));
        return [.. Enumerable.Range(0, (int)sorted.Height).Select(i =>
            $"{sorted["id"].ToArray<long>()[i]}:{sorted["part"].ToArray<string>()[i]}:{sorted["x"].ToArray<double>()[i].ToString(System.Globalization.CultureInfo.InvariantCulture)}")];
    }

    private List<Amazon.S3.Model.S3Object> Objects(string prefix)
    {
        using var s3 = new Amazon.S3.AmazonS3Client(minio.AccessKey, minio.SecretKey,
            new Amazon.S3.AmazonS3Config { ServiceURL = minio.Endpoint, ForcePathStyle = true, UseHttp = true });
        return s3.ListObjectsV2Async(new Amazon.S3.Model.ListObjectsV2Request { BucketName = minio.BucketName, Prefix = prefix }).GetAwaiter().GetResult().S3Objects ?? [];
    }

    [Fact]
    [Trait("DeltaKernel", "Cloud")]
    public async Task Async_operations_on_S3_leave_the_tables_as_blocking_ones()
    {
        CloudOptions options = Options();
        var set = new Dictionary<string, Expr> { ["x"] = Polars.CSharp.Polars.Col("x") * 2.0 };
        Row[] first = [new(1, "a", 1.5), new(2, "a", 2.5), new(3, "b", -1)], source = [new(2, "a", 20), new(4, "c", 40)];
        string[] expected = ["2:a:20", "3:b:-1", "4:c:40"];
        foreach (bool async in (bool[])[false, true])
        {
            string delta = $"s3://{minio.BucketName}/kernel_async_{async}_{Guid.NewGuid():N}";
            string iceberg = $"s3://{minio.BucketName}/iceberg_async_{async}_{Guid.NewGuid():N}";
            using DataFrame rows = DataFrame.From(first), merged = DataFrame.From(source);
            if (async)
            {
                await rows.WriteDeltaAsync(delta, cloudOptions: options);
                await Delta.DeleteAsync(delta, Polars.CSharp.Polars.Col("id") == 1L, cloudOptions: options);
                await Delta.UpdateAsync(delta, Polars.CSharp.Polars.Col("part") == "a", set, cloudOptions: options);
                using (LazyFrame lf = merged.Lazy()) await lf.MergeDeltaOrdered(delta, ["id"], cloudOptions: options).ExecuteAsync();
                await Delta.OptimizeAsync(delta, cloudOptions: options);
                await Delta.VacuumAsync(delta, retentionHours: 0, enforceRetention: false, cloudOptions: options);
                await rows.WriteIcebergAsync(iceberg, cloudOptions: options);
                await Polars.CSharp.Iceberg.DeleteAsync(iceberg, Polars.CSharp.Polars.Col("id") == 1L, cloudOptions: options);
                await Polars.CSharp.Iceberg.UpdateAsync(iceberg, Polars.CSharp.Polars.Col("part") == "a", set, cloudOptions: options);
                await merged.MergeIceberg(iceberg, ["id"], cloudOptions: options).ExecuteAsync();
            }
            else
            {
                rows.WriteDelta(delta, cloudOptions: options);
                Delta.Delete(delta, Polars.CSharp.Polars.Col("id") == 1L, cloudOptions: options);
                Delta.Update(delta, Polars.CSharp.Polars.Col("part") == "a", set, cloudOptions: options);
                using (LazyFrame lf = merged.Lazy()) lf.MergeDeltaOrdered(delta, ["id"], cloudOptions: options).Execute();
                Delta.Optimize(delta, cloudOptions: options);
                Delta.Vacuum(delta, retentionHours: 0, enforceRetention: false, cloudOptions: options);
                rows.WriteIceberg(iceberg, cloudOptions: options);
                Polars.CSharp.Iceberg.Delete(iceberg, Polars.CSharp.Polars.Col("id") == 1L, cloudOptions: options);
                Polars.CSharp.Iceberg.Update(iceberg, Polars.CSharp.Polars.Col("part") == "a", set, cloudOptions: options);
                merged.MergeIceberg(iceberg, ["id"], cloudOptions: options).Execute();
            }
            using (LazyFrame scan = await LazyFrame.ScanDeltaAsync(delta, cloudOptions: options))
            using (DataFrame read = scan.Collect())
                Assert.Equal(expected, Rows(read));
            using (LazyFrame scan = await LazyFrame.ScanIcebergAsync(iceberg, cloudOptions: options))
            using (DataFrame read = scan.Collect())
                Assert.Equal(expected, Rows(read));
        }
    }

    /// <summary>Batches of 50,000 points, the pull of batch <paramref name="cancelAt"/> cancelling <paramref name="cancel"/>.</summary>
    private static IEnumerable<Apache.Arrow.RecordBatch> Batches(int count, CancellationTokenSource cancel, int cancelAt)
    {
        for (int b = 0; b < count; b++)
        {
            if (b + 1 == cancelAt) cancel.Cancel();
            using DataFrame batch = DataFrame.From(Enumerable.Range(0, 50_000).Select(i => new Point(b * 50_000L + i, i)));
            yield return batch.ToArrow();
        }
    }

    [Fact]
    [Trait("DeltaKernel", "Cloud")]
    public async Task A_write_to_S3_cancelled_while_the_engine_writes_leaves_no_object()
    {
        CloudOptions options = Options();
        using (DataFrame empty = DataFrame.From<Point>([]))
        {
            Apache.Arrow.Schema schema = empty.ToArrow().Schema;
            foreach (string format in (string[])["delta", "iceberg"])
            {
                string prefix = $"cancelled_{format}_{Guid.NewGuid():N}";
                using var cancel = new CancellationTokenSource();
                // Small files, so that some are uploaded before the cancellation is seen.
                using LazyFrame rows = LazyFrame.ScanRecordBatches(Batches(60, cancel, 12), schema);
                string table = $"s3://{minio.BucketName}/{prefix}";
                Task write = format == "delta"
                    ? rows.SinkDeltaAsync(table, approxBytesPerFile: 256 * 1024, cloudOptions: options, cancellationToken: cancel.Token)
                    : rows.SinkIcebergAsync(table, properties: new Dictionary<string, string> { ["write.target-file-size-bytes"] = "262144" },
                        cloudOptions: options, cancellationToken: cancel.Token);
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => write);
                Assert.Empty(Objects(prefix));
            }
        }
    }

    [Fact]
    [Trait("DeltaKernel", "Cloud")]
    public void KernelStreamedWrites_OnS3() =>
        KernelObjectStoreCheck.StreamedWritesWork($"s3://{minio.BucketName}/kernel_stream_{Guid.NewGuid():N}", ToArgs(Options()));
}
