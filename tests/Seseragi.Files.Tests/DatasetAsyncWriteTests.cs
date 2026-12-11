using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests;

/// <summary>
/// The asynchronous dataset writes of every format: the rows grouped and encoded on the caller's thread, the store's
/// work awaited (no hop to the thread pool: over a store whose work completes on a thread of its own, no call reaches
/// the store from the pool); a cancellation between batches or before the files are published gives the write up,
/// deleting the files it published; an asynchronous abort or dispose does too.
/// </summary>
public sealed class DatasetAsyncWriteTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("seseragi-dataset-async-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    public static TheoryData<string, bool> Writes => new()
    {
        { "parquet", false }, { "csv", false }, { "json", false }, { "ipc", false }, { "avro", false },
        { "parquet", true }, { "csv", true }, { "json", true }, { "ipc", true }, { "avro", true },
    };

    private static readonly Schema TheSchema = new(
        [new Field("id", Int64Type.Default, false), new Field("part", StringType.Default, false), new Field("text", StringType.Default, true)], null);

    private static RecordBatch Batch(long first, int rows) => new(TheSchema,
    [
        new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => first + i)).Build(PooledArrowAllocator.Instance),
        new StringArray.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => $"p{(first + i) % 4}")).Build(PooledArrowAllocator.Instance),
        new StringArray.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => $"row {first + i}")).Build(PooledArrowAllocator.Instance),
    ], rows);

    private static async IAsyncEnumerable<RecordBatch> Batches(int count, int rows)
    {
        for (int b = 0; b < count; b++)
        {
            await Task.CompletedTask; // a source completing on the caller's thread: no hop to the pool of its own
            yield return Batch((long)b * rows, rows);
        }
    }

    private static Row[] Rows(int count) => [.. Enumerable.Range(0, count).Select(i => new Row(i, $"p{i % 4}", $"row {i}"))];

    /// <summary>The options of a format's dataset write: one thread (no helper of the pool opens a file), split by part.</summary>
    private static T Options<T>(T options, IWritableFileStore store, string key = "part") where T : DatasetWriteOptions =>
        (T)((DatasetWriteOptions)options with { Store = store, PartitionBy = [key], MaxDegreeOfParallelism = 1, MaxRowsPerFile = 700 });

    private static Task<long> WriteAsync(string format, bool typed, string path, IWritableFileStore store) => (format, typed) switch
    {
        ("parquet", false) => Files(ParquetDatasetWriter.WriteAsync(path, TheSchema, Batches(4, 1000), Options(new ParquetDatasetWriteOptions(), store))),
        ("csv", false) => Files(CsvDatasetWriter.WriteAsync(path, TheSchema, Batches(4, 1000), Options(new CsvDatasetWriteOptions(), store))),
        ("json", false) => Files(JsonDatasetWriter.WriteAsync(path, TheSchema, Batches(4, 1000), Options(new JsonDatasetWriteOptions(), store))),
        ("ipc", false) => Files(IpcDatasetWriter.WriteAsync(path, TheSchema, Batches(4, 1000), Options(new IpcDatasetWriteOptions(), store))),
        ("avro", false) => Files(AvroDatasetWriter.WriteAsync(path, TheSchema, Batches(4, 1000), Options(new AvroDatasetWriteOptions(), store))),
        ("parquet", true) => Files(ParquetDatasetWriter.WriteRowsAsync(path, Rows(4000), Options(new ParquetDatasetWriteOptions(), store, "Part"))),
        ("csv", true) => Files(CsvDatasetWriter.WriteRowsAsync(path, Rows(4000), Options(new CsvDatasetWriteOptions(), store, "Part"))),
        ("json", true) => Files(JsonDatasetWriter.WriteRowsAsync(path, Rows(4000), Options(new JsonDatasetWriteOptions(), store, "Part"))),
        ("ipc", true) => Files(IpcDatasetWriter.WriteRowsAsync(path, Rows(4000), Options(new IpcDatasetWriteOptions(), store, "Part"))),
        _ => Files(AvroDatasetWriter.WriteRowsAsync(path, Rows(4000), Options(new AvroDatasetWriteOptions(), store, "Part"))),
    };

    private static async Task<long> Files<TFile>(Task<DatasetWriteResult<TFile>> write) where TFile : DatasetWrittenFile
    {
        DatasetWriteResult<TFile> result = await write.ConfigureAwait(false);
        Assert.Equal(4000, result.Files.Sum(f => f.Rows));
        return result.Files.Count;
    }

    [Theory]
    [MemberData(nameof(Writes))]
    public void An_async_write_reaches_its_store_off_the_pool(string format, bool typed)
    {
        using var store = new OffPoolStore(new LocalFileStore());
        string path = Path.Combine(_root, "d");
        long files = 0;
        Exception? failure = null;
        // Called from a thread of its own: the write continues on the store's thread after its first wait, never on the pool's.
        var caller = new Thread(() =>
        {
            try
            {
                files = WriteAsync(format, typed, path, store).GetAwaiter().GetResult();
            }
            catch (Exception e)
            {
                failure = e;
            }
        });
        caller.Start();
        Assert.True(caller.Join(TimeSpan.FromMinutes(1)), "the write did not end");
        if (failure is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
        Assert.True(files >= 8, $"{files} files"); // 4 parts, 1000 rows each in files of 700
        Assert.Contains(store.Calls, c => c.Name == "OpenWrite");
        Assert.Contains(store.Calls, c => c.Name == "ListAsync");
        Assert.True(!store.Calls.Any(c => c.OnPool), string.Join(", ", store.Calls.Select(c => $"{c.Name}{(c.OnPool ? " on the pool" : "")}")));
    }

    [Fact]
    public void A_blocking_write_reaches_its_store_off_the_pool()
    {
        // Blocking over a store whose work completes on a thread of its own: the caller waits for that thread alone
        // (a hop to the pool would show as a store call from it, and hang on a starved pool).
        using var store = new OffPoolStore(new LocalFileStore());
        string path = Path.Combine(_root, "b");
        Exception? failure = null;
        var caller = new Thread(() =>
        {
            try
            {
                using ParquetDatasetWriter writer = ParquetDatasetWriter.Create(path, TheSchema,
                    Options(new ParquetDatasetWriteOptions { ExistingData = ExistingData.ReplacePartitions }, store));
                using (RecordBatch batch = Batch(0, 4000)) writer.Write(batch);
                writer.Complete();
            }
            catch (Exception e)
            {
                failure = e;
            }
        });
        caller.Start();
        Assert.True(caller.Join(TimeSpan.FromMinutes(1)), "the write did not end");
        if (failure is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
        Assert.Contains(store.Calls, c => c.Name == "ListAsync");
        Assert.Contains(store.Calls, c => c.Name == "OpenWrite");
        Assert.True(!store.Calls.Any(c => c.OnPool), string.Join(", ", store.Calls.Select(c => $"{c.Name}{(c.OnPool ? " on the pool" : "")}")));
    }

    /// <summary>A Parquet dataset write of 1000-row files, some of them published.</summary>
    private async Task<ParquetDatasetWriter> PublishedSomeAsync(string path)
    {
        var writer = await ParquetDatasetWriter.CreateAsync(path, TheSchema, new ParquetDatasetWriteOptions { MaxRowsPerFile = 1000 });
        for (int b = 0; b < 3; b++)
        {
            using RecordBatch batch = Batch(b * 5000L, 5000);
            await writer.WriteAsync(batch);
        }
        // The files closed are published by helpers of the pool (or the thread that next waits for them): some land.
        for (var waited = System.Diagnostics.Stopwatch.StartNew(); DataFiles(path).Count == 0 && waited.Elapsed < TimeSpan.FromSeconds(10);)
            await Task.Delay(10);
        Assert.NotEmpty(DataFiles(path));
        return writer;
    }

    private static List<string> DataFiles(string path) =>
        Directory.Exists(path) ? [.. Directory.EnumerateFiles(path, "*", SearchOption.AllDirectories)] : [];

    [Fact]
    public async Task A_write_cancelled_between_batches_gives_up_and_deletes_its_files()
    {
        string path = Path.Combine(_root, "c");
        await using ParquetDatasetWriter writer = await PublishedSomeAsync(path);
        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        using RecordBatch next = Batch(15_000, 5000);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.WriteAsync(next, cancel.Token));
        Assert.Empty(DataFiles(path));
        Assert.Throws<InvalidOperationException>(() => writer.Write(next)); // given up
    }

    [Fact]
    public async Task A_completion_cancelled_before_it_publishes_gives_up_and_deletes_the_files()
    {
        string path = Path.Combine(_root, "c");
        await using ParquetDatasetWriter writer = await PublishedSomeAsync(path);
        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.CompleteAsync(cancel.Token));
        Assert.Empty(DataFiles(path));
    }

    [Fact]
    public async Task An_async_abort_deletes_the_files_published()
    {
        string path = Path.Combine(_root, "a");
        await using ParquetDatasetWriter writer = await PublishedSomeAsync(path);
        await writer.AbortAsync();
        Assert.Empty(DataFiles(path));
        Assert.False(writer.WriteId.Length == 0);
    }

    [Fact]
    public async Task An_async_dispose_of_a_write_not_completed_deletes_the_files_published()
    {
        string path = Path.Combine(_root, "a");
        ParquetDatasetWriter writer = await PublishedSomeAsync(path);
        await writer.DisposeAsync();
        Assert.Empty(DataFiles(path));
    }

    [Fact]
    public async Task A_typed_async_abort_deletes_the_files_published()
    {
        string path = Path.Combine(_root, "t");
        await using var writer = await CsvDatasetWriter<Row>.CreateAsync(path, new CsvDatasetWriteOptions { PartitionBy = ["Part"], MaxRowsPerFile = 500 });
        await writer.WriteRowsAsync(Rows(100_000)); // batches of 32Ki rows handed over: files of 500 rows closed
        for (var waited = System.Diagnostics.Stopwatch.StartNew(); DataFiles(path).Count == 0 && waited.Elapsed < TimeSpan.FromSeconds(10);)
            await Task.Delay(10);
        Assert.NotEmpty(DataFiles(path));
        await writer.AbortAsync();
        Assert.Empty(DataFiles(path));
    }

    private sealed record Row(long Id, string Part, string Text);

    /// <summary>
    /// A store standing for a remote one: its work (listing, deleting, opening) completes asynchronously on a thread of
    /// its own — not the pool's —, where its callers' continuations then run; every call is recorded with whether it came
    /// from a thread of the pool. Writes go to the inner store as they come.
    /// </summary>
    /// <remarks>
    /// A continuation registered after its task completed goes to the pool: work a caller asked for is completed only once
    /// that caller has registered every continuation of its wait (it waits, blocked, or it is the store's own thread), as
    /// a real store's latency would let it; else the caller would be seen on the pool for that alone.
    /// </remarks>
    internal sealed class OffPoolStore : IWritableFileStore, IDisposable
    {
        private readonly IWritableFileStore _inner;
        private readonly BlockingCollection<(Action Work, Thread From)> _work = [];
        private readonly Thread _thread;

        public OffPoolStore(IWritableFileStore inner)
        {
            _inner = inner;
            _thread = new Thread(() =>
            {
                foreach (var (work, from) in _work.GetConsumingEnumerable())
                {
                    for (var waited = System.Diagnostics.Stopwatch.StartNew();
                         from != Thread.CurrentThread && from.IsAlive && (from.ThreadState & ThreadState.WaitSleepJoin) == 0 && waited.Elapsed < TimeSpan.FromSeconds(10);)
                        Thread.Sleep(1);
                    work();
                }
            }) { IsBackground = true, Name = "off-pool store" };
            _thread.Start();
        }

        public ConcurrentQueue<(string Name, bool OnPool)> Calls { get; } = new();

        private void Called([CallerMemberName] string name = "") => Calls.Enqueue((name, Thread.CurrentThread.IsThreadPoolThread));

        /// <summary>Continues the awaiting method on the store's thread.</summary>
        private Hopping Hop() => new(_work);

        private readonly struct Hopping(BlockingCollection<(Action, Thread)> work) : ICriticalNotifyCompletion
        {
            public Hopping GetAwaiter() => this;

            public bool IsCompleted => false;

            public void GetResult() { }

            public void OnCompleted(Action continuation) => work.Add((continuation, Thread.CurrentThread));

            public void UnsafeOnCompleted(Action continuation) => work.Add((continuation, Thread.CurrentThread));
        }

        public bool CanList => _inner.CanList;

        // Not an async iterator: one that completes asynchronously hands its consumer's continuation to the pool.
        public IAsyncEnumerable<StoredFile> ListAsync(string prefix, bool recursive, CancellationToken cancellationToken = default)
        {
            Called();
            return new Listing(this, prefix, recursive);
        }

        private sealed class Listing(OffPoolStore store, string prefix, bool recursive) : IAsyncEnumerable<StoredFile>, IAsyncEnumerator<StoredFile>
        {
            private List<StoredFile>? _files;
            private int _at = -1;

            public StoredFile Current => _files![_at];

            public IAsyncEnumerator<StoredFile> GetAsyncEnumerator(CancellationToken cancellationToken = default) => this;

            public async ValueTask<bool> MoveNextAsync()
            {
                if (_files is null)
                {
                    await store.Hop();
                    List<StoredFile> files = [];
                    await foreach (StoredFile file in store._inner.ListAsync(prefix, recursive).ConfigureAwait(false)) files.Add(file);
                    _files = files;
                }
                return ++_at < _files.Count;
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }

        public async ValueTask<StoredFile?> StatAsync(string path, CancellationToken cancellationToken = default)
        {
            Called();
            await Hop();
            return await _inner.StatAsync(path, cancellationToken).ConfigureAwait(false);
        }

        public async ValueTask<IRandomAccess> OpenAsync(StoredFile file, CancellationToken cancellationToken = default)
        {
            Called();
            await Hop();
            return await _inner.OpenAsync(file, cancellationToken).ConfigureAwait(false);
        }

        public async ValueTask<IRandomAccess?> OpenAsync(string path, CancellationToken cancellationToken = default)
        {
            Called();
            await Hop();
            return await _inner.OpenAsync(path, cancellationToken).ConfigureAwait(false);
        }

        public FileWriteStream OpenWrite(string path, bool createOnly)
        {
            Called();
            return _inner.OpenWrite(path, createOnly);
        }

        public async ValueTask<bool> DeleteAsync(string path, CancellationToken cancellationToken = default)
        {
            Called();
            await Hop();
            return await _inner.DeleteAsync(path, cancellationToken).ConfigureAwait(false);
        }

        public void Dispose() => _work.CompleteAdding();
    }
}
