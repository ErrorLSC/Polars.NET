using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Excel;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests;

/// <summary>
/// <see cref="RecordBatchSequences"/>: each batch disposed once the next is asked for, whatever ends the sequence, and
/// every format's one-call writes done with a batch by then (its memory, poisoned when taken again, is in the file as it was).
/// </summary>
public sealed class DisposeEachTests : IDisposable
{
    private const int BatchCount = 5, BatchRows = 20_000;

    private static readonly Schema Schema = new([new Field("n", Int64Type.Default, false)], null);

    private readonly string _dir = Directory.CreateTempSubdirectory("seseragi-dispose-each").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    /// <summary>A batch that tells whether it was disposed.</summary>
    private sealed class Tracked(IArrowArray column) : RecordBatch(DisposeEachTests.Schema, [column], column.Length)
    {
        public bool Disposed { get; private set; }

        protected override void Dispose(bool disposing)
        {
            Disposed = true;
            base.Dispose(disposing);
        }
    }

    /// <summary>Batches of consecutive numbers; each one made after the ones before it were disposed.</summary>
    private static IEnumerable<RecordBatch> Batches(List<Tracked> made)
    {
        for (int i = 0; i < BatchCount; i++)
        {
            Assert.All(made, static b => Assert.True(b.Disposed));
            var batch = new Tracked(new Int64Array.Builder().AppendRange(Enumerable.Range(i * BatchRows, BatchRows).Select(static n => (long)n)).Build(PooledArrowAllocator.Instance));
            made.Add(batch);
            yield return batch;
        }
    }

    private static async IAsyncEnumerable<RecordBatch> BatchesAsync(List<Tracked> made)
    {
        foreach (RecordBatch batch in Batches(made))
        {
            await Task.Yield();
            yield return batch;
        }
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("csv")]
    [InlineData("json")]
    [InlineData("arrow")]
    [InlineData("avro")]
    [InlineData("xlsx")]
    [InlineData("dataset")]
    public async Task EveryFormatIsDoneWithABatch_WhenItAsksForTheNext(string format)
    {
        string path = Path.Combine(_dir, "a." + format), asynchronous = Path.Combine(_dir, "b." + format);
        List<Tracked> made = [], madeAsync = [];
        IEnumerable<RecordBatch> batches = Batches(made).DisposeEach();
        IAsyncEnumerable<RecordBatch> later = BatchesAsync(madeAsync).DisposeEach();
        switch (format)
        {
            case "parquet": ParquetWriter.Write(path, Schema, batches); await ParquetWriter.WriteAsync(asynchronous, Schema, later); break;
            case "csv": CsvWriter.Write(path, Schema, batches); await CsvWriter.WriteAsync(asynchronous, Schema, later); break;
            case "json": JsonWriter.Write(path, Schema, batches); await JsonWriter.WriteAsync(asynchronous, Schema, later); break;
            case "arrow": IpcWriter.Write(path, Schema, batches); await IpcWriter.WriteAsync(asynchronous, Schema, later); break;
            case "avro": AvroWriter.Write(path, Schema, batches); await AvroWriter.WriteAsync(asynchronous, Schema, later); break;
            case "xlsx": ExcelWriter.Write(path, Schema, batches); await ExcelWriter.WriteAsync(asynchronous, Schema, later); break;
            default: ParquetDatasetWriter.Write(path, Schema, batches); await ParquetDatasetWriter.WriteAsync(asynchronous, Schema, later); break;
        }
        foreach (List<Tracked> all in (List<Tracked>[])[made, madeAsync])
        {
            Assert.Equal(BatchCount, all.Count);
            Assert.All(all, static b => Assert.True(b.Disposed));
        }
        long[] expected = [.. Enumerable.Range(0, BatchCount * BatchRows).Select(static n => (long)n)];
        Assert.Equal(expected, Read(format, path));
        Assert.Equal(expected, Read(format, asynchronous));
    }

    private static long[] Read(string format, string path)
    {
        switch (format)
        {
            case "parquet": { using var file = ParquetFile.Open(path); using var reader = file.OpenReader(); return Numbers(reader.ReadBatches()); }
            case "csv": { using var reader = CsvReader.Open(path); return Numbers(reader.ReadBatches()); }
            case "json": { using var reader = JsonReader.Open(path); return Numbers(reader.ReadBatches()); }
            case "arrow": { using var file = IpcFile.Open(path); using var reader = file.OpenReader(); return Numbers(reader.ReadBatches()); }
            case "avro": { using var reader = AvroReader.Open(path); return Numbers(reader.ReadBatches()); }
            case "xlsx": { using var reader = ExcelReader.Open(path); return Numbers(reader.ReadBatches()); }
            default: { using var file = ParquetFile.Open(Assert.Single(Directory.GetFiles(path, "*.parquet", SearchOption.AllDirectories))); using var reader = file.OpenReader(); return Numbers(reader.ReadBatches()); }
        }

        static long[] Numbers(IEnumerable<RecordBatch> batches)
        {
            List<long> numbers = [];
            foreach (RecordBatch batch in batches.DisposeEach())
                numbers.AddRange(batch.Column(0) switch
                {
                    Int64Array n => n.Values.ToArray(),
                    DoubleArray d => d.Values.ToArray().Select(static v => (long)v),
                    var other => throw new InvalidOperationException(other.Data.DataType.Name),
                });
            return [.. numbers];
        }
    }

    [Fact]
    public async Task TheBatchInUse_IsDisposed_WhenTheConsumerStopsOrFails()
    {
        List<Tracked> stopped = [], failed = [], stoppedAsync = [];
        foreach (RecordBatch batch in Batches(stopped).DisposeEach())
            if (stopped.Count == 2) break;
        Assert.Throws<InvalidOperationException>(() =>
        {
            foreach (RecordBatch batch in Batches(failed).DisposeEach()) throw new InvalidOperationException("no");
        });
        await foreach (RecordBatch batch in BatchesAsync(stoppedAsync).DisposeEach())
            if (stoppedAsync.Count == 2) break;
        Assert.Equal((2, 1, 2), (stopped.Count, failed.Count, stoppedAsync.Count));
        Assert.All([.. stopped, .. failed, .. stoppedAsync], static b => Assert.True(b.Disposed));
    }

    [Fact]
    public async Task Cancellation_ReachesTheSource()
    {
        using var cancel = new CancellationTokenSource();
        List<Tracked> made = [];
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await foreach (RecordBatch batch in Source().DisposeEach().WithCancellation(cancel.Token)) cancel.Cancel();
        });
        Assert.True(Assert.Single(made).Disposed);

        async IAsyncEnumerable<RecordBatch> Source([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken token = default)
        {
            foreach (RecordBatch batch in Batches(made))
            {
                token.ThrowIfCancellationRequested();
                yield return batch;
                await Task.Delay(1, token);
            }
        }
    }

    [Fact]
    public void Null_IsRefusedAtOnce()
    {
        Assert.Throws<ArgumentNullException>(() => ((IEnumerable<RecordBatch>)null!).DisposeEach());
        Assert.Throws<ArgumentNullException>(() => ((IAsyncEnumerable<RecordBatch>)null!).DisposeEach());
    }
}
