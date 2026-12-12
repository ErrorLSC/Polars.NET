using Kaminari.Seseragi.Files.IO;

namespace Seseragi.Files.Tests;

/// <summary><see cref="RoutingFileStore"/>: each URL to its bucket's store, made once when first needed, disposed with it.</summary>
public sealed class RoutingFileStoreTests
{
    private sealed class Owner : IDisposable
    {
        public int Disposed { get; private set; }

        public void Dispose() => Disposed++;
    }

    [Fact]
    public async Task Each_url_goes_to_its_buckets_store_made_once()
    {
        Dictionary<string, MemoryFileStore> stores = [];
        Dictionary<string, Owner> owners = [];
        var routing = new RoutingFileStore(bucket =>
        {
            var store = new MemoryFileStore();
            store.Add($"{bucket}/d/f.bin", new byte[bucket.Length]);
            stores.Add(bucket, store);
            owners.Add(bucket, new Owner());
            return (store, owners[bucket]);
        });

        Assert.Equal(7, (await routing.StatAsync("s3://aa/d/f.bin"))!.Value.Size);
        Assert.Equal(8, (await routing.StatAsync("s3://bbb/d/f.bin"))!.Value.Size);
        Assert.Null(await routing.StatAsync("s3://aa/d/none.bin"));
        using (FileWriteStream write = routing.OpenWrite("s3://bbb/d/g.bin", createOnly: true))
        {
            write.Write([1, 2, 3]);
            write.Commit();
        }
        Assert.Equal(3, (await stores["s3://bbb"].StatAsync("s3://bbb/d/g.bin"))!.Value.Size);
        List<string> listed = [];
        await foreach (StoredFile file in routing.ListAsync("s3://bbb/d", recursive: true)) listed.Add(file.Path);
        Assert.Equal(["s3://bbb/d/f.bin", "s3://bbb/d/g.bin"], listed.Order());
        Assert.True(await routing.DeleteAsync("s3://bbb/d/g.bin"));
        IRandomAccess? read = await routing.OpenAsync("s3://aa/d/f.bin");
        Assert.Equal(7, read!.Length);
        (read as IDisposable)?.Dispose();
        Assert.Equal(["s3://aa", "s3://bbb"], stores.Keys.Order());

        Assert.Throws<ArgumentException>(() => routing.OpenWrite("/local/f.bin", createOnly: true));
        routing.Dispose();
        routing.Dispose();
        Assert.All(owners.Values, o => Assert.Equal(1, o.Disposed));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await routing.StatAsync("s3://aa/d/f.bin"));
    }

    [Theory]
    [InlineData("s3://bucket/dir/x.parquet", "s3://bucket")]
    [InlineData("abfss://c@acct.dfs.core.windows.net/t/x", "abfss://c@acct.dfs.core.windows.net")]
    [InlineData("gs://b", "gs://b")]
    public void A_urls_bucket_is_its_scheme_and_authority(string path, string bucket) => Assert.Equal(bucket, RoutingFileStore.BucketOf(path));

    [Fact]
    public async Task A_bucket_being_made_holds_up_no_other_bucket()
    {
        using var fastMade = new ManualResetEventSlim();
        bool slowSawFast = false;
        var routing = new RoutingFileStore(bucket =>
        {
            // The slow bucket's store is made (an S3 region lookup, say) until the fast one is made beside it.
            if (bucket == "s3://slow") slowSawFast = fastMade.Wait(TimeSpan.FromSeconds(10));
            else fastMade.Set();
            return (new MemoryFileStore(), null);
        });
        var slow = new Thread(() => routing.StatAsync("s3://slow/f.bin").AsTask().GetAwaiter().GetResult());
        slow.Start();
        while (slow.ThreadState == ThreadState.Unstarted) Thread.Yield();
        Thread.Sleep(50); // the slow store is being made
        Assert.Null(await routing.StatAsync("s3://fast/f.bin"));
        slow.Join();
        Assert.True(slowSawFast);
        routing.Dispose();
    }
}
