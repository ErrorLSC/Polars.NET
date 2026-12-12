using System.Buffers;
using System.Text;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Seseragi.Lakehouse.Tests;

/// <summary><see cref="RoutingFileSystem"/>: URLs to their bucket's file system, relative to it; listings named by URL.</summary>
public class RoutingFileSystemTests
{
    [Fact]
    public void Each_url_goes_to_its_buckets_file_system_relative_to_it()
    {
        Dictionary<string, MemoryFileSystem> systems = [];
        using var routing = new RoutingFileSystem(bucket => systems[bucket] = new MemoryFileSystem().Put("d/f.txt", bucket));

        var bytes = new ArrayBufferWriter<byte>();
        Assert.True(routing.TryReadAll("s3://a/d/f.txt", bytes));
        Assert.Equal("s3://a", Encoding.UTF8.GetString(bytes.WrittenSpan));
        Assert.True(routing.TryCreate("s3://b/d/g.txt", "g"u8.ToArray()));
        Assert.False(routing.TryCreate("s3://b/d/g.txt", "again"u8.ToArray()));
        Assert.Equal(["s3://b/d/f.txt", "s3://b/d/g.txt"], routing.List("s3://b/d").Select(e => e.Path));
        Assert.Equal(["s3://a/d/f.txt"], routing.ListAll("s3://a/d").Select(e => e.Path));
        Assert.True(routing.Delete("s3://b/d/g.txt"));
        Assert.Equal(["s3://a", "s3://b"], systems.Keys.Order());
        Assert.Single(systems["s3://b"].ListAll("d"));
        Assert.Throws<ArgumentException>(() => routing.List("/local/d"));
    }

    [Fact]
    public void A_bucket_being_opened_holds_up_no_other_bucket()
    {
        using var fastOpened = new ManualResetEventSlim();
        bool slowSawFast = false;
        using var routing = new RoutingFileSystem(bucket =>
        {
            // The slow bucket's opening (an S3 region lookup, say) goes on until the fast one is opened beside it.
            if (bucket == "s3://slow") slowSawFast = fastOpened.Wait(TimeSpan.FromSeconds(10));
            else fastOpened.Set();
            return new MemoryFileSystem().Put("f.txt", bucket);
        });
        var slow = new Thread(() => routing.TryReadAll("s3://slow/f.txt", new ArrayBufferWriter<byte>()));
        slow.Start();
        while (slow.ThreadState == ThreadState.Unstarted) Thread.Yield();
        Thread.Sleep(50); // the slow opening has begun
        Assert.True(routing.TryReadAll("s3://fast/f.txt", new ArrayBufferWriter<byte>()));
        slow.Join();
        Assert.True(slowSawFast);
    }

    [Fact]
    public void A_cloud_file_systems_other_bucket_being_opened_holds_up_no_other_bucket()
    {
        using var store = new FakeS3();
        var client = new S3Client(store.BucketUrl, "us-east-1", new StaticCredential<AwsCredential>(new("AKID", "secret", null)),
            new RetrySettings(3, TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5)));
        using var fastOpened = new ManualResetEventSlim();
        bool slowSawFast = false;
        HashSet<string> schemes = ["s3"];
        var fs = new CloudFileSystem("s3://bucket/t", "bucket", "t", client, schemes, (bucket, _, _) =>
        {
            if (bucket == "slow") slowSawFast = fastOpened.Wait(TimeSpan.FromSeconds(10));
            else fastOpened.Set();
            return ValueTask.FromResult<ObjectStoreClient>(client);
        });
        var slow = new Thread(() => fs.TryReadAll("s3://slow/f.txt", new ArrayBufferWriter<byte>()));
        slow.Start();
        while (slow.ThreadState == ThreadState.Unstarted) Thread.Yield();
        Thread.Sleep(50); // the slow opening has begun
        Assert.False(fs.TryReadAll("s3://fast/f.txt", new ArrayBufferWriter<byte>()));
        slow.Join();
        Assert.True(slowSawFast);
    }

    [Fact]
    public async Task Another_bucket_is_opened_in_the_mode_of_the_read()
    {
        using var store = new FakeS3();
        var client = new S3Client(store.BucketUrl, "us-east-1", new StaticCredential<AwsCredential>(new("AKID", "secret", null)),
            new RetrySettings(0, TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5)));
        List<(string Bucket, bool Async)> opened = [];
        var fs = new CloudFileSystem("s3://bucket/t", "bucket", "t", client, new HashSet<string> { "s3" }, (bucket, async, _) =>
        {
            lock (opened) opened.Add((bucket, async));
            return ValueTask.FromResult<ObjectStoreClient>(client);
        });
        Assert.False(await fs.TryReadAllAsync("s3://a/f.txt", new ArrayBufferWriter<byte>(), async: true, default));
        Assert.False(fs.TryReadAll("s3://b/f.txt", new ArrayBufferWriter<byte>()));
        Assert.False(await fs.TryReadAllAsync("s3://a/g.txt", new ArrayBufferWriter<byte>(), async: true, default)); // opened once
        Assert.Equal([("a", true), ("b", false)], opened);
    }
}
