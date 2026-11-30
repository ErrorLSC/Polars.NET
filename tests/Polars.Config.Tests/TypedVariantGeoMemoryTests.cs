using System.Buffers;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet;

namespace Polars.Config.Tests;

/// <summary>
/// Typed rows with Variant and Wkb members: reading them allocates nothing per row beyond the row itself (the values
/// point into their batch), and every batch is freed, also when the consumer stops early on several threads (the
/// batches the rows pointed into, and those decoded ahead and dropped). Process-wide counters: serial.
/// </summary>
public class TypedVariantGeoMemoryTests
{
    public sealed record GeoRow(int Id, Variant V, Wkb G);

    public sealed record IdRow(int Id);

    private const int Rows = 20_000;

    private static byte[] File()
    {
        var names = new ArrayBufferWriter<byte>();
        VariantMetadataWriter.Write(["id", "name"], names);
        var dictionary = new VariantMetadata(names.WrittenSpan);
        using var builder = new VariantBuilder();
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter<GeoRow>.Create(stream, new ParquetWriteOptions { RowGroupRows = 2048 }))
        {
            for (int i = 0; i < Rows; i++)
            {
                builder.Clear();
                int o = builder.BeginObject();
                builder.Field(0);
                builder.Int64(i);
                builder.Field(1);
                builder.String($"a name long enough to leave the inline bytes of a view, row {i}");
                builder.EndObject(o, dictionary);
                writer.WriteRow(new GeoRow(i, new Variant(names.WrittenSpan, builder.Written),
                    new Wkb([1, 1, 0, 0, 0, .. BitConverter.GetBytes((double)i), .. BitConverter.GetBytes(1.0)])));
            }
            writer.Complete();
        }
        return stream.ToArray();
    }

    /// <summary>The bytes allocated on this thread reading every row as <typeparamref name="T"/> (single-threaded), after a warm-up read.</summary>
    private static long Allocated<T>(byte[] bytes, Action<T> touch)
    {
        // The leak check's record of each native buffer (its stack) is managed memory: not counted here (tests of this
        // project run one at a time, so the switch is this test's alone).
        bool tracked = NativeLeakTracking.Enabled;
        NativeLeakTracking.Enabled = false;
        try
        {
            for (int pass = 0; pass < 2; pass++)
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                using var file = ParquetFile.Open(bytes);
                using var reader = file.OpenReader<T>(options: new ParquetReadOptions { MaxDegreeOfParallelism = 1, BatchSize = 4096 });
                foreach (T row in reader.ReadRows()) touch(row);
                if (pass == 1) return GC.GetAllocatedBytesForCurrentThread() - before;
            }
            throw new InvalidOperationException();
        }
        finally
        {
            NativeLeakTracking.Enabled = tracked;
        }
    }

    [Fact]
    public void Values_AllocateNothingPerRow()
    {
        byte[] bytes = File();
        long sum = 0;
        long geo = Allocated<GeoRow>(bytes, row => sum += row.V.Value.Length + row.G.Bytes.Length);
        long ids = Allocated<IdRow>(bytes, row => sum += row.Id);
        // A GeoRow object is 16 bytes of header, an int, two (owner, row) pairs: 56 bytes; an IdRow 24. The rest (the
        // file, the batches' bookkeeping) is the same for both; a copy of the values would add about 150 bytes a row.
        double perRow = (geo - ids) / (double)Rows;
        Assert.True(perRow < 48, $"{perRow:F1} bytes a row more than rows of ids alone");
        Assert.True(sum > 0);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public async Task EveryBatch_IsFreed_HoweverTheRowsAreRead(int threads)
    {
        byte[] bytes = File();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        var options = new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = 1000 };
        using (var file = ParquetFile.Open(bytes))
        {
            using (var reader = file.OpenReader<GeoRow>(options: options))
            {
                int n = 0;
                foreach (GeoRow row in reader.ReadRows())
                {
                    Assert.True(row.V.AsValue().TryGetField("id", out VariantValue id));
                    Assert.Equal(row.Id, id.GetInt64());
                    if (++n == 1500) break; // stopped in the second batch, the batches decoded ahead dropped
                }
            }
            Freed();
            using (var reader = file.OpenReader<GeoRow>(options: options))
            {
                Assert.Equal(Rows, reader.ReadList().Count);
            }
            Freed();
            using (var reader = file.OpenReader<GeoRow>(options: options))
            {
                Assert.Equal(Rows, (await reader.ReadListAsync(default)).Count);
            }
            Freed();
            using (var reader = file.OpenReader<GeoRow>(options: options))
            {
                int n = 0;
                await foreach (GeoRow row in reader.ReadRowsAsync())
                {
                    if (++n == 2500) break;
                }
            }
        }
        Freed();

        // Measured after each read, before a collection can run finalizers (which would free a batch left behind).
        void Freed()
        {
            Assert.Equal(before, NativeBatchMemory.Live);
            Assert.Equal(owners, NativeMemoryOwner.Live);
        }
    }
}
