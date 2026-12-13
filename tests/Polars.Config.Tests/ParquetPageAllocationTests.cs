using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Writing;
using Field = Apache.Arrow.Field;
using Schema = Apache.Arrow.Schema;

namespace Polars.Config.Tests;

/// <summary>
/// A Parquet data page allocates next to nothing on the managed heap: its job and buffers come back from the pool, its
/// values from its column writer, its header and bounds go straight into native memory, its compression is the page
/// group's item itself. Twice the pages cost a few bytes a page more (the arrays of the file's page references), not
/// an object a page. The leak check's record is turned off for the count (it allocates): process-wide, so serial.
/// </summary>
public sealed class ParquetPageAllocationTests
{
    [Theory]
    [InlineData(1, false)]
    [InlineData(2, true)]
    public void A_page_allocates_next_to_nothing(int threads, bool group)
    {
        // One column of each kind (fixed width with nulls, byte arrays, booleans), pages of 100 rows; written once to
        // fill the pool, then half the rows and all of them: the bytes allocated on this thread for the extra pages
        // stay below an object a page. All run here: one column, and a budget whose threads are all taken, so no
        // helper starts (with two threads the pages are still offered to helpers and forked into the page group).
        // Helpers at work would cost this thread an event for every page it waits for: the count would be the
        // machine's load, not the code's. Zstandard: Snappy's compressor (Snappier) makes objects of its own for every
        // page.
        const int Rows = 40_000;
        var random = new Random(5);
        var longs = new Int64Array.Builder();
        var strings = new StringArray.Builder();
        var booleans = new BooleanArray.Builder();
        for (int i = 0; i < Rows; i++)
        {
            if (random.Next(5) == 0) longs.AppendNull();
            else longs.Append(random.NextInt64());
            strings.Append($"value {random.Next(100_000)}");
            booleans.Append(random.Next(2) == 0);
        }
        IArrowArray[] columns = [longs.Build(), strings.Build(), booleans.Build()];
        IArrowType[] types = [Int64Type.Default, StringType.Default, BooleanType.Default];
        // One budget for every write: a reused page offered within another budget, before an earlier helper of it
        // started, carries an object of its own (also the load's doing).
        var taken = new WorkBudget(threads);
        for (int i = 0; i < threads; i++) taken.Enter();
        bool tracked = NativeLeakTracking.Enabled;
        NativeLeakTracking.Enabled = false;
        try
        {
            for (int c = 0; c < columns.Length; c++)
            {
                var batch = new RecordBatch(new Schema([new Field($"c{c}", types[c], true)], null), [columns[c]], Rows);
                ParquetWriteOptions options = new()
                {
                    MaxDegreeOfParallelism = threads,
                    PageTiming = group ? ParquetPageTiming.AtDrain : ParquetPageTiming.Pooled,
                    PageJobs = new PageJobPool(),
                    SharedBudget = taken,
                    DataPageRows = 100,
                    Compression = new ZstandardCompression(),
                };
                Allocated(batch, options); // warm: the pool filled, the code paths compiled
                long few = Allocated(batch.Slice(0, Rows / 2), options), many = Allocated(batch, options);
                double perPage = (many - few) / (Rows / 2 / 100.0);
                // About 60 bytes a page, whatever the load: half the file's arrays of page references, half the page
                // group's queue (ConcurrentQueue never uses a segment's slots again once it was peeked at). An object a page
                // costs more: the fork of a page alone allocated some 180 bytes (item, delegate, completion source and
                // task), a page job some 500.
                Assert.True(perPage < 96, $"{types[c].Name}, {threads} threads: {perPage:F0} bytes allocated a page");
            }
        }
        finally
        {
            NativeLeakTracking.Enabled = tracked;
        }

        static long Allocated(RecordBatch batch, ParquetWriteOptions options)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            using (var writer = ParquetWriter.Create(Stream.Null, batch.Schema, options))
            {
                writer.Write(batch);
                writer.Complete();
            }
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }
}
