using System.Buffers;
using System.Text;
using Kaminari.Seseragi.Lakehouse.Engine;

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
}
