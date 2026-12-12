using System.Text.Json;
using Amazon.S3;
using Amazon.S3.Model;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;
using IcebergTables = Polars.CSharp.Iceberg;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Tables whose files lie in several buckets of one store (MinIO): Iceberg tables writing their data or their manifests
/// to another bucket than their location (<c>write.data.path</c>, <c>write.metadata.path</c>), read back by pyiceberg
/// 0.12; a table pyiceberg made of files in another bucket (<c>add_files</c>), read by us; a Delta shallow clone in
/// another bucket than its source; and the refusal of files of another provider.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergMultiBucketTests(MinioFixture minio) : IClassFixture<MinioFixture>
{
    private sealed record Row(long id, string s, string part);

    private string Endpoint => $"http://{minio.Endpoint.Replace("http://", "").Replace("https://", "").TrimEnd('/')}";

    private CloudOptions Options()
    {
        var options = CloudOptions.Aws(region: minio.Region, accessKey: minio.AccessKey, secretKey: minio.SecretKey, endpoint: Endpoint);
        options.Credentials!["aws_allow_http"] = "true";
        options.Credentials!["aws_s3_force_path_style"] = "true";
        return options;
    }

    private AmazonS3Client S3() => new(minio.AccessKey, minio.SecretKey, new AmazonS3Config { ServiceURL = Endpoint, ForcePathStyle = true, UseHttp = true });

    /// <summary>A new, empty bucket.</summary>
    private string NewBucket()
    {
        string bucket = "b" + Guid.NewGuid().ToString("N")[..12];
        using AmazonS3Client s3 = S3();
        s3.PutBucketAsync(bucket).GetAwaiter().GetResult();
        return bucket;
    }

    private string[] Keys(string bucket, string prefix)
    {
        using AmazonS3Client s3 = S3();
        List<S3Object> objects = s3.ListObjectsV2Async(new ListObjectsV2Request { BucketName = bucket, Prefix = prefix }).GetAwaiter().GetResult().S3Objects ?? [];
        return [.. objects.Select(o => o.Key)];
    }

    private string[] Ours(string location)
    {
        using DataFrame read = DataFrame.ReadIceberg(location, cloudOptions: Options());
        using DataFrame sorted = read.Sort("id");
        List<Row> rows = [.. sorted.Rows<Row>()];
        return [.. rows.Select(r => $"{r.id}|{r.s}|{r.part}")];
    }

    private string[] Pyicebergs(string metadata)
    {
        using JsonDocument read = IcebergOracles.Pyiceberg("pyiceberg_buckets.py", "read", metadata, Endpoint, minio.AccessKey, minio.SecretKey);
        return [.. read.RootElement.GetProperty("rows").EnumerateArray().Select(r =>
        {
            using JsonDocument row = JsonDocument.Parse(r.GetString()!);
            return $"{row.RootElement.GetProperty("id").GetInt64()}|{row.RootElement.GetProperty("s").GetString()}|{row.RootElement.GetProperty("part").GetString()}";
        }).Order(StringComparer.Ordinal)];
    }

    private static string[] Sorted(string[] rows) => [.. rows.Order(StringComparer.Ordinal)];

    [Theory]
    [InlineData("write.data.path")]
    [InlineData("write.metadata.path")]
    public void A_table_writing_files_to_another_bucket_is_written_read_and_read_by_pyiceberg(string property)
    {
        string home = NewBucket(), other = NewBucket();
        string location = $"s3://{home}/t", elsewhere = $"s3://{other}/files";
        IcebergTables.CreateTable(location, PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")], properties: new Dictionary<string, string>
        {
            [property] = elsewhere, ["write.delete.mode"] = "merge-on-read", ["write.merge.mode"] = "merge-on-read",
        }, cloudOptions: Options());

        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "x"), new(3, "c", "y")])) rows.WriteIceberg(location, cloudOptions: Options());
        IcebergTables.Delete(location, Col("id") == 2L, cloudOptions: Options());
        using (DataFrame rows = DataFrame.From<Row>([new(3, "C", "y"), new(4, "d", "z")])) rows.MergeIceberg(location, ["id"], cloudOptions: Options()).Execute();
        // Deleted again by position: the delete file of the earlier delete is read from the other bucket and merged.
        IcebergTables.Delete(location, Col("id") == 1L, cloudOptions: Options());

        string[] expected = ["3|C|y", "4|d|z"];
        Assert.Equal(expected, Ours(location));
        string metadata = IcebergTables.Detail(location, Options()).MetadataLocation!;
        Assert.Equal(Sorted(expected), Pyicebergs(metadata));

        // The files went where the property says: data (and delete) files, or manifests, in the other bucket.
        string[] there = Keys(other, "files/"), here = Keys(home, "t/");
        if (property == "write.data.path")
        {
            Assert.Contains(there, k => k.EndsWith("-deletes.parquet", StringComparison.Ordinal));
            Assert.Contains(there, k => k.EndsWith(".parquet", StringComparison.Ordinal) && !k.Contains("-deletes", StringComparison.Ordinal));
            Assert.DoesNotContain(here, k => k.EndsWith(".parquet", StringComparison.Ordinal));
        }
        else
        {
            Assert.Contains(there, k => k.EndsWith(".avro", StringComparison.Ordinal));
            Assert.DoesNotContain(here, k => k.EndsWith(".avro", StringComparison.Ordinal));
            Assert.Contains(here, k => k.EndsWith(".parquet", StringComparison.Ordinal));
        }
    }

    /// <summary>
    /// A new metadata version of the path table at <c>s3://{bucket}/t</c> without the property <paramref name="key"/> (as
    /// another writer's property change commits it).
    /// </summary>
    private void Unset(string bucket, string key)
    {
        using AmazonS3Client s3 = S3();
        string hint = Read(s3, bucket, "t/metadata/version-hint.text").Trim();
        int version = int.Parse(hint, System.Globalization.CultureInfo.InvariantCulture);
        var metadata = System.Text.Json.Nodes.JsonNode.Parse(Read(s3, bucket, $"t/metadata/v{version}.metadata.json"))!.AsObject();
        metadata["properties"]!.AsObject().Remove(key);
        metadata["last-updated-ms"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        s3.PutObjectAsync(new PutObjectRequest { BucketName = bucket, Key = $"t/metadata/v{version + 1}.metadata.json", ContentBody = metadata.ToJsonString() }).GetAwaiter().GetResult();
        s3.PutObjectAsync(new PutObjectRequest { BucketName = bucket, Key = "t/metadata/version-hint.text", ContentBody = $"{version + 1}" }).GetAwaiter().GetResult();

        static string Read(AmazonS3Client s3, string bucket, string key)
        {
            using GetObjectResponse response = s3.GetObjectAsync(bucket, key).GetAwaiter().GetResult();
            using var reader = new StreamReader(response.ResponseStream);
            return reader.ReadToEnd();
        }
    }

    [Fact]
    public void Delete_files_in_another_bucket_than_the_one_written_to_are_read_and_merged()
    {
        string home = NewBucket(), other = NewBucket();
        string location = $"s3://{home}/t";
        IcebergTables.CreateTable(location, PolarsSchema.From<Row>(), properties: new Dictionary<string, string>
        {
            ["write.data.path"] = $"s3://{other}/files", ["write.delete.mode"] = "merge-on-read",
        }, cloudOptions: Options());
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "x"), new(3, "c", "x")])) rows.WriteIceberg(location, cloudOptions: Options());
        IcebergTables.Delete(location, Col("id") == 1L, cloudOptions: Options());

        // Now written to the table's own bucket: the earlier delete file (in the other) is read and merged into the new one.
        Unset(home, "write.data.path");
        IcebergTables.Delete(location, Col("id") == 2L, cloudOptions: Options());

        Assert.Equal(["3|c|x"], Ours(location));
        Assert.Equal(["3|c|x"], Pyicebergs(IcebergTables.Detail(location, Options()).MetadataLocation!));
        Assert.Contains(Keys(home, "t/data/"), k => k.EndsWith("-deletes.parquet", StringComparison.Ordinal));
    }

    [Fact]
    public void A_table_pyiceberg_made_of_files_in_another_bucket_is_read_and_filtered()
    {
        string home = NewBucket(), other = NewBucket();
        using JsonDocument made = IcebergOracles.Pyiceberg("pyiceberg_buckets.py", "add_files", $"s3://{home}/w", $"s3://{other}/d", Endpoint, minio.AccessKey, minio.SecretKey);
        string metadata = made.RootElement.GetProperty("metadata").GetString()!;

        Assert.Equal(["1|s1|a", "2|s2|b", "3|s3|a", "4|s4|b", "5|s5|a", "6|s6|b"], Ours(metadata));
        Assert.Equal(Sorted(Ours(metadata)), Pyicebergs(metadata));
        using DataFrame filtered = LazyFrame.ScanIceberg(metadata, cloudOptions: Options()).Filter(Col("id") >= 3L & Col("part") == "a").Collect();
        Assert.Equal([3L, 5L], filtered["id"].ToArray<long>().Order());
    }

    [Fact]
    public async Task A_read_whose_credentials_do_not_reach_a_bucket_names_the_file()
    {
        string home = NewBucket(), other = NewBucket();
        string location = $"s3://{home}/t";
        IcebergTables.CreateTable(location, PolarsSchema.From<Row>(), properties: new Dictionary<string, string> { ["write.data.path"] = $"s3://{other}/files" },
            cloudOptions: Options());
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x")])) rows.WriteIceberg(location, cloudOptions: Options());

        // Keys for the table's bucket only (as a catalog vends them for its location).
        (string key, string secret) = await minio.AddBucketUserAsync(home);
        var narrow = CloudOptions.Aws(region: minio.Region, accessKey: key, secretKey: secret, endpoint: Endpoint);
        narrow.Credentials!["aws_allow_http"] = "true";
        narrow.Credentials!["aws_s3_force_path_style"] = "true";
        Exception refused = Assert.ThrowsAny<Exception>(() => DataFrame.ReadIceberg(location, cloudOptions: narrow));
        Assert.Contains($"s3://{other}/files/", refused.Message);
        Assert.Contains("give cloudOptions whose credentials reach its bucket", refused.Message);
    }

    [Fact]
    public void A_table_writing_files_with_another_provider_is_refused()
    {
        string home = NewBucket();
        string location = $"s3://{home}/t";
        IcebergTables.CreateTable(location, PolarsSchema.From<Row>(), properties: new Dictionary<string, string> { ["write.data.path"] = "gs://elsewhere/d" },
            cloudOptions: Options());
        using DataFrame rows = DataFrame.From<Row>([new(1, "a", "x")]);
        Exception refused = Assert.ThrowsAny<Exception>(() => rows.WriteIceberg(location, cloudOptions: Options()));
        Assert.Contains("one provider", refused.Message);
        Assert.Empty(Keys(home, "t/data/"));
    }

    [Fact]
    [Trait("DeltaKernel", "Cloud")]
    public void A_Delta_shallow_clone_in_another_bucket_reads_and_deletes_its_source_files()
    {
        string home = NewBucket(), other = NewBucket();
        // The source's prefix needs escapes: the clone's log names its files by encoded URLs, read back plain.
        string source = $"s3://{home}/src dir%41#", clone = $"s3://{other}/clone";
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "x"), new(3, "c", "y")]))
            rows.WriteDelta(source, cloudOptions: Options());
        Delta.Clone(source, clone, properties: new Dictionary<string, string> { ["delta.enableDeletionVectors"] = "true" }, cloudOptions: Options());

        using (DataFrame read = DataFrame.ReadDelta(clone, cloudOptions: Options()).Sort("id"))
            Assert.Equal([1L, 2L, 3L], read["id"].ToArray<long>());
        Delta.Delete(clone, Col("id") == 2L, Options());
        using (DataFrame read = DataFrame.ReadDelta(clone, cloudOptions: Options()).Sort("id"))
            Assert.Equal([1L, 3L], read["id"].ToArray<long>());
        using (DataFrame read = DataFrame.ReadDelta(source, cloudOptions: Options()))
            Assert.Equal(3, read.Height);
    }

    [Fact]
    public async Task Expiry_and_orphan_files_of_a_table_in_a_bucket_go_through_the_store()
    {
        string bucket = NewBucket();
        string location = $"s3://{bucket}/t";
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x")])) rows.WriteIceberg(location, cloudOptions: Options());
        using (DataFrame rows = DataFrame.From<Row>([new(2, "b", "x")])) rows.WriteIceberg(location, cloudOptions: Options());
        using (DataFrame rows = DataFrame.From<Row>([new(3, "c", "y")])) rows.WriteIceberg(location, IcebergSaveMode.Overwrite, cloudOptions: Options());
        using AmazonS3Client s3 = S3();
        async Task<string[]> Keys() =>
            [.. ((await s3.ListObjectsV2Async(new ListObjectsV2Request { BucketName = bucket, Prefix = "t/" })).S3Objects ?? []).Select(static o => o.Key).Order(StringComparer.Ordinal)];
        string[] before = await Keys();

        await IcebergTables.ExpireSnapshotsAsync(location, TimeSpan.Zero, 1, Options());

        string[] gone = [.. before.Except(await Keys())];
        Assert.Equal(2, gone.Count(static k => k.Contains("/snap-", StringComparison.Ordinal)));
        Assert.Equal(2, gone.Count(static k => k.StartsWith("t/data/", StringComparison.Ordinal))); // the overwritten rows' files
        using (DataFrame read = DataFrame.ReadIceberg(location, cloudOptions: Options())) Assert.Equal([3L], read["id"].ToArray<long>());

        // Objects in a bucket cannot be made old: files of any age, through the kernel's unchecked entry.
        await s3.PutObjectAsync(new PutObjectRequest { BucketName = bucket, Key = "t/data/part=x/stray.parquet", ContentBody = "x" });
        await s3.PutObjectAsync(new PutObjectRequest { BucketName = bucket, Key = "t/data/_temporary/x", ContentBody = "x" });
        Assert.Empty(IcebergTables.FindOrphanFiles(location, cloudOptions: Options())); // all young
        var cloud = CloudOptions.ToCloudArgs(Options());
        Assert.Equal([$"{location}/data/part=x/stray.parquet"],
            await Polars.NET.Core.Iceberg.IcebergMaintenance.OrphansOfAgeAsync(location, TimeSpan.Zero, cloud, remove: false, async: true, default));
        await Polars.NET.Core.Iceberg.IcebergMaintenance.OrphansOfAgeAsync(location, TimeSpan.Zero, cloud, remove: true, async: false, default);
        string[] after = await Keys();
        Assert.DoesNotContain("t/data/part=x/stray.parquet", after);
        Assert.Contains("t/data/_temporary/x", after);
        using (DataFrame read = DataFrame.ReadIceberg(location, cloudOptions: Options())) Assert.Equal([3L], read["id"].ToArray<long>());
    }
}
