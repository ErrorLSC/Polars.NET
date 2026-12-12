using System.Text;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;
using Kaminari.Seseragi.Lakehouse.Storage.S3;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// Storage calls have one implementation for both modes: a blocking call is done on the calling thread (its task
/// complete when it returns, no wait on the thread pool), an asynchronous one is awaited through; both give the same
/// answers.
/// </summary>
public class DualModeTests
{
    private static readonly RetrySettings Fast = new(3, TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5));

    private static S3Client S3(FakeS3 store) =>
        new(store.BucketUrl, "us-east-1", new StaticCredential<AwsCredential>(new("AKID", "secret", null)), Fast);

    private static CloudFileSystem Root(FakeS3 store, int partSize = 1000) =>
        new("s3://bucket/t", "bucket", "t", S3(store), new HashSet<string> { "s3" }, (_, _, _) => throw new NotSupportedException())
        {
            UploadPartSize = partSize,
        };

    /// <summary>A blocking call's task: complete when the call returns (asserted), then its result.</summary>
    private static T Completed<T>(ValueTask<T> task)
    {
        Assert.True(task.IsCompleted, "A blocking call returned before it was done.");
        return task.Result;
    }

    private static void Completed(ValueTask task)
    {
        Assert.True(task.IsCompleted, "A blocking call returned before it was done.");
        task.GetAwaiter().GetResult();
    }

    [Fact]
    public async Task The_object_store_client_answers_alike_in_both_modes_and_blocking_calls_complete_on_the_calling_thread()
    {
        using var store = new FakeS3();
        S3Client client = S3(store);
        byte[] content = Encoding.UTF8.GetBytes("0123456789");

        foreach (bool async in (bool[])[false, true])
        {
            string key = $"t/{async}.bin";
            ValueTask<bool> created = client.PutIfAbsentAsync(key, content, async, default);
            Assert.True(async ? await created : Completed(created));
            ValueTask<bool> again = client.PutIfAbsentAsync(key, content, async, default);
            Assert.False(async ? await again : Completed(again));

            ValueTask<ObjectInfo?> head = client.HeadAsync(key, async, default);
            Assert.Equal(10, (async ? await head : Completed(head))!.Value.Size);

            var whole = new System.Buffers.ArrayBufferWriter<byte>();
            ValueTask<bool> got = client.GetAsync(key, whole, async, default);
            Assert.True(async ? await got : Completed(got));
            Assert.Equal(content, whole.WrittenSpan.ToArray());

            byte[] middle = new byte[4];
            ValueTask<RangeRead?> range = client.ReadRangeAsync(key, 3, middle, null, async, default);
            Assert.Equal(4, (async ? await range : Completed(range))!.Value.Count);
            Assert.Equal("3456"u8.ToArray(), middle);

            ValueTask<FileTail?> tail = client.GetTailAsync(key, 3, async, default);
            using (FileTail end = (async ? await tail : Completed(tail))!)
            {
                Assert.Equal("789"u8.ToArray(), end.Span.ToArray());
                Assert.Equal(10, end.Size);
            }

            ValueTask<ObjectUpload> started = client.StartUploadAsync($"t/{async}-parts.bin", create: true, async, default);
            ObjectUpload upload = async ? await started : Completed(started);
            ValueTask<UploadedPart> part = upload.PutPartAsync(0, content, async, default);
            UploadedPart first = async ? await part : Completed(part);
            ValueTask<bool> completed = upload.CompleteAsync([first], "ab"u8.ToArray(), async, default);
            Assert.True(async ? await completed : Completed(completed));
            byte[] expected = [.. content, .. "ab"u8];
            Assert.Equal(expected, store.Objects[$"t/{async}-parts.bin"]);

            ValueTask deleted = client.DeleteAsync(key, async, default);
            if (async) await deleted;
            else Completed(deleted);
            Assert.False(store.Objects.ContainsKey(key));
            ValueTask<ObjectInfo?> gone = client.HeadAsync(key, async, default);
            Assert.Null(async ? await gone : Completed(gone));
        }
    }

    [Fact]
    public async Task A_retried_request_waits_on_the_calling_thread_when_blocking_and_on_a_timer_when_not()
    {
        using var store = new FakeS3();
        S3Client client = S3(store);
        store.Refuse(r => r.Method == "PUT", times: 2);
        Completed(client.PutAsync("t/a.bin", "a"u8.ToArray(), async: false, default));
        Assert.Equal(3, store.Seen.Count(s => s.StartsWith("PUT ", StringComparison.Ordinal)));

        store.Refuse(r => r.Method == "PUT", times: 2);
        await client.PutAsync("t/b.bin", "b"u8.ToArray(), async: true, default);
        Assert.Equal(6, store.Seen.Count(s => s.StartsWith("PUT ", StringComparison.Ordinal)));
        Assert.Equal("b"u8.ToArray(), store.Objects["t/b.bin"]);
    }

    [Fact]
    public async Task A_cancelled_wait_between_retries_ends_both_modes()
    {
        using var store = new FakeS3();
        var slow = new S3Client(store.BucketUrl, "us-east-1", new StaticCredential<AwsCredential>(new("AKID", "secret", null)),
            new RetrySettings(5, TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(30)));
        store.Refuse(r => r.Method == "PUT", times: 5);
        using var cancel = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        var watch = System.Diagnostics.Stopwatch.StartNew();
        Assert.ThrowsAny<OperationCanceledException>(() => slow.PutAsync("t/a.bin", "a"u8.ToArray(), async: false, cancel.Token).GetAwaiter().GetResult());
        using var cancelAsync = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await slow.PutAsync("t/b.bin", "b"u8.ToArray(), async: true, cancelAsync.Token));
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(20), $"The waits were not cut short: {watch.Elapsed}.");
    }

    [Fact]
    public async Task The_cloud_file_system_answers_alike_in_both_modes()
    {
        using var store = new FakeS3();
        CloudFileSystem fs = Root(store);
        byte[] big = [.. Enumerable.Range(0, 2500).Select(i => (byte)i)];

        foreach (bool async in (bool[])[false, true])
        {
            string path = $"{async}/f.bin";
            ValueTask<bool> created = fs.TryCreateAsync(path, "hello"u8.ToArray(), async, default);
            Assert.True(async ? await created : Completed(created));
            ValueTask overwritten = fs.OverwriteAsync(path, "world!"u8.ToArray(), async, default);
            if (async) await overwritten;
            else Completed(overwritten);

            byte[] two = new byte[2];
            ValueTask<FileRead?> read = fs.ReadRangeAsync(path, 1, two, null, async, default);
            Assert.Equal(2, (async ? await read : Completed(read))!.Value.Count);
            Assert.Equal("or"u8.ToArray(), two);
            ValueTask<FileRead?> exists = fs.ReadRangeAsync(path, 0, Memory<byte>.Empty, null, async, default);
            Assert.Equal(0, (async ? await exists : Completed(exists))!.Value.Count);
            ValueTask<FileRead?> missing = fs.ReadRangeAsync($"{async}/none.bin", 0, two, null, async, default);
            Assert.Null(async ? await missing : Completed(missing));
            ValueTask<FileTail?> tail = fs.ReadTailAsync(path, 3, async, default);
            using (FileTail end = (async ? await tail : Completed(tail))!) Assert.Equal("ld!"u8.ToArray(), end.Span.ToArray());

            // A file of several parts, streamed and committed in the mode of the call.
            await using (FileWriteStream stream = fs.OpenWrite($"{async}/big.bin", createOnly: true))
            {
                if (async)
                {
                    await stream.WriteAsync(big);
                    Assert.True(await stream.CommitAsync());
                }
                else
                {
                    stream.Write(big);
                    Assert.True(stream.Commit());
                }
            }
            Assert.Equal(big, store.Objects[$"t/{async}/big.bin"]);

            ValueTask<bool> deleted = fs.DeleteAsync(path, async, default);
            Assert.True(async ? await deleted : Completed(deleted));
            ValueTask<bool> again = fs.DeleteAsync(path, async, default);
            Assert.False(async ? await again : Completed(again));
        }
    }

    [Fact]
    public void The_blocking_forms_call_the_file_system_blocking()
    {
        var memory = new MemoryFileSystem().Put("_delta_log/a.json", "abc");
        var fs = new StrictFileSystem(memory, asynchronous: false);
        Assert.True(fs.TryCreate("b.json", "b"u8.ToArray()));
        fs.Overwrite("b.json", "bb"u8.ToArray());
        Assert.Single(fs.List("_delta_log"));
        Assert.Equal(2, fs.ListAll("").Count);
        using (FileBytes? read = fs.ReadFile("_delta_log/a.json")) Assert.Equal(3, read!.Length);
        Assert.True(fs.Exists("b.json"));
        Span<byte> one = stackalloc byte[1];
        Assert.Equal(1, fs.ReadRange("_delta_log/a.json", 2, one));
        Assert.Equal((byte)'c', one[0]);
        Assert.Equal(-1, fs.ReadRange("none", 0, one));
        Assert.True(fs.Delete("b.json"));
        Assert.Equal(["TryCreateAsync", "OverwriteAsync", "ListAsync", "ListAllAsync", "TryReadAllAsync", "ReadRangeAsync", "ReadRangeAsync",
            "ReadRangeAsync", "DeleteAsync"], fs.Calls);

        var asyncOnly = new StrictFileSystem(memory, asynchronous: true);
        Assert.Throws<InvalidOperationException>(() => asyncOnly.List("_delta_log"));
    }

    [Fact]
    public async Task A_file_system_store_reads_asynchronously_and_its_blocking_reads_block()
    {
        string dir = Directory.CreateTempSubdirectory("dualmode").FullName;
        try
        {
            File.WriteAllBytes(Path.Combine(dir, "f.bin"), [.. Enumerable.Range(0, 100_000).Select(i => (byte)i)]);
            var store = new FileSystemStore(new StrictFileSystem(new LocalFileSystem(dir), asynchronous: true), "mem://root");
            IRandomAccess file = (await store.OpenAsync("mem://root/f.bin"))!;
            using var owner = (IDisposable)file; // the source holds the end it read
            byte[] head = new byte[4];
            Assert.Equal(4, await file.ReadAtAsync(0, head, default));
            Assert.Equal([0, 1, 2, 3], head);
            int listed = 0;
            await foreach (StoredFile _ in store.ListAsync("mem://root/", recursive: true)) listed++;
            Assert.Equal(1, listed);
            // The blocking read of a source opened asynchronously is a blocking call of the file system.
            Assert.IsType<InvalidOperationException>(Assert.Throws<IOException>(() => file.ReadAt(10, head)).InnerException);

            var blocking = new FileSystemStore(new StrictFileSystem(new LocalFileSystem(dir), asynchronous: false), "mem://root");
            IRandomAccess source = await blocking.OpenAsync(new StoredFile("mem://root/f.bin", 100_000));
            Assert.Equal(4, source.ReadAt(256, head));
            Assert.Equal([0, 1, 2, 3], head);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }
}
