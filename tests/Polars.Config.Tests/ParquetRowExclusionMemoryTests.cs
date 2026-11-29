using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Field = Apache.Arrow.Field;

namespace Polars.Config.Tests;

/// <summary>
/// Rows left out by key (<see cref="DatasetFile.Exclude"/>) leave no batch memory behind: keys not selected (read and
/// dropped), keys also selected (one array in both), batches of only excluded rows, an exclusion that fails, a converted
/// key, on one thread and many (process-wide counters: serial).
/// </summary>
public class ParquetRowExclusionMemoryTests
{
    private static readonly Schema FileSchema = new([new Field("id", Int32Type.Default, true), new Field("s", StringType.Default, true)], null);

    private static byte[] File(int first, int count)
    {
        var id = new Int32Array.Builder();
        var s = new StringArray.Builder();
        for (int i = first; i < first + count; i++)
        {
            id.Append(i);
            s.Append($"value {i}");
        }
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, FileSchema, new ParquetWriteOptions { RowGroupRows = 64, LeaveOpen = true }))
        {
            writer.Write(new RecordBatch(FileSchema, [id.Build(PooledArrowAllocator.Instance), s.Build(PooledArrowAllocator.Instance)], count));
            writer.Complete();
        }
        return stream.ToArray();
    }

    /// <summary>Leaves out the rows whose id (long, as the dataset types it) is below a bound; throws when asked.</summary>
    private sealed class Below(long bound, bool fail = false) : RowExclusion([["id"]])
    {
        public override void Exclude(IReadOnlyList<IArrowArray> keys, int length, Span<ulong> keep)
        {
            if (fail) throw new InvalidOperationException("The exclusion failed.");
            var id = (Int64Array)keys[0];
            for (int row = 0; row < length; row++)
            {
                if (id.GetValue(row) < bound) keep[row >> 6] &= ~(1UL << (row & 63));
            }
        }
    }

    private static long Read(MemoryFileStore store, Schema given, Below a, Below b, ParquetReadOptions options)
    {
        using ParquetDataset dataset = ParquetDataset.Open([new ParquetDatasetFile("a.parquet") { Exclude = a }, new ParquetDatasetFile("b.parquet") { Exclude = b }],
            new ParquetDatasetOptions { Store = store, Schema = given });
        using ParquetDatasetReader reader = dataset.OpenReader(options);
        long rows = 0;
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) rows += batch.Length;
        }
        return rows;
    }

    [Fact]
    public void RowsLeftOutByKey_LeaveNoBatchMemoryBehind()
    {
        var store = new MemoryFileStore();
        store.Add("a.parquet", File(0, 300));
        store.Add("b.parquet", File(300, 300));
        var asLong = new Schema([new Field("id", Int64Type.Default, true), new Field("s", StringType.Default, true)], null); // id converted
        var asInt = new Schema([new Field("id", Int32Type.Default, true), new Field("s", StringType.Default, true)], null);   // id as stored
        Read(store, asLong, new Below(100), new Below(0), new ParquetReadOptions()); // warm the pools
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        foreach (int threads in (int[])[1, 4])
        {
            foreach (string[]? columns in (string[]?[])[null, ["s"], ["id"]])
            {
                var options = new ParquetReadOptions { MaxDegreeOfParallelism = threads, Columns = columns };
                // Some rows of a, every row of b's first row groups (batches of only excluded rows), b whole.
                Assert.Equal(200 + 200, Read(store, asLong, new Below(100), new Below(400), options));
                Assert.Equal(0, Read(store, asLong, new Below(1000), new Below(1000), options));
                Assert.Throws<InvalidOperationException>(() => Read(store, asLong, new Below(0), new Below(0, fail: true), options));
                if (columns is not null) continue;
                // The key read as stored: a long key's exclusion sees an int column and fails; the batch is still freed.
                Assert.Throws<InvalidCastException>(() => Read(store, asInt, new Below(100), new Below(0), options));
            }
            // Measured before any collection: a buffer not disposed would be freed by its finalizer only.
            Assert.Equal(before, NativeBatchMemory.Live);
            Assert.Equal(owners, NativeMemoryOwner.Live);
        }
    }
}
