using Kaminari.Seseragi.Lakehouse.Storage;
using Polars.NET.Core;
using Polars.NET.Core.Iceberg;
using Polars.NET.Core.Storage;

namespace Polars.CSharp.Tests.IO;

/// <summary>
/// A table's object store opens in the mode of the call: an S3 bucket named without a region or an endpoint has its
/// region asked for asynchronously by an asynchronous open and on the calling thread by a blocking one, for the table's
/// bucket and for the other buckets its files lie in alike. The lookup is the test's (no network, no machine settings).
/// </summary>
public sealed class StorageOpenModeTests
{
    private sealed class LookupFailed(string bucket) : Exception($"looked up {bucket}");

    private static readonly CloudArgs Keys = CloudArgs.ForLocation("s3://table", ["aws_access_key_id", "aws_secret_access_key"], ["id", "secret"]);

    /// <summary>Runs <paramref name="body"/> with a lookup that records each question; <paramref name="fail"/>: it then fails.</summary>
    private static async Task<List<(string Bucket, bool Async)>> Asked(Func<Task> body, bool fail = false)
    {
        List<(string, bool)> asked = [];
        CloudStorage.DefaultsForTests.Value = new CloudStorage.TestDefaults(new Dictionary<string, string>(), (bucket, _, async, _) =>
        {
            lock (asked) asked.Add((bucket, async));
            return fail ? throw new LookupFailed(bucket) : ValueTask.FromResult("eu-west-3");
        });
        try
        {
            await body();
        }
        finally
        {
            CloudStorage.DefaultsForTests.Value = null;
        }
        return asked;
    }

    [Fact]
    public async Task The_store_of_a_table_asks_for_its_region_in_the_mode_of_the_open()
    {
        Assert.Equal([("table", true)], await Asked(async () =>
        {
            using ObjectStoreFileSystem store = await ObjectStoreFileSystem.OpenAsync("s3://table/t", Keys, ObjectStoreBackend.Managed);
            Assert.Equal("managed", store.Implementation);
        }));
        Assert.Equal([("table", false)], await Asked(() =>
        {
            using var store = new ObjectStoreFileSystem("s3://table/t", Keys, ObjectStoreBackend.Managed);
            return Task.CompletedTask;
        }));
        Assert.Equal([("table", true), ("table", false)], await Asked(async () =>
        {
            ((await TableStorage.OpenAsync("s3://table/t", Keys, async: true, default)).Store as IDisposable)?.Dispose();
            (TableStorage.Open("s3://table/t", Keys).Store as IDisposable)?.Dispose();
        }));
    }

    [Fact]
    public async Task Other_buckets_are_opened_in_the_mode_of_the_read_that_comes_to_them()
    {
        // A read of files in several buckets (the IO plugin's store): its calls are asynchronous.
        Assert.Equal([("other", true)], await Asked(async () =>
        {
            using var store = ManagedStores.Open(["s3://other/a.parquet"], Keys)!;
            await Assert.ThrowsAsync<LookupFailed>(async () => await store.StatAsync("s3://other/a.parquet"));
        }, fail: true));

        // An Iceberg table's files in another bucket: read in the mode of the read.
        foreach (bool async in (bool[])[true, false])
        {
            Assert.Equal([("other", async)], await Asked(async () =>
            {
                var local = new Kaminari.Seseragi.Lakehouse.Engine.LocalFileSystem(Path.GetTempPath());
                using var files = new IcebergTableFiles(local, Path.GetTempPath(), Keys, "s3://table/t");
                (var fileSystem, string path) = files.Reading("s3://other/data/f.parquet", null!);
                await Assert.ThrowsAsync<LookupFailed>(async () => await fileSystem.ReadRangeAsync(path, 0, new byte[4], null, async, default));
            }, fail: true));
        }
    }
}
