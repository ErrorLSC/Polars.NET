using Apache.Arrow;
using Apache.Arrow.Types;
using Field = Apache.Arrow.Field;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Parquet;

namespace Polars.Config.Tests;

/// <summary>
/// A read refused by <see cref="ParquetReadOptions.VerifySortingColumns"/> leaves no batch memory behind: the batches
/// assembled before the break, the batch it is in (hidden key columns too), the row groups decoded ahead on other
/// threads and the rows a filter kept in every late-materialization mode (process-wide counters: serial).
/// </summary>
public class ParquetSortingVerifyMemoryTests
{
    private static readonly Apache.Arrow.Schema Schema = new(
        [new Field("a", Int64Type.Default, true), new Field("f", Int64Type.Default, true), new Field("b", StringType.Default, true)], null);

    /// <summary>Six row groups of 1000 rows, a ascending in each but at row 700 of row group 2; f = 1 on even rows.</summary>
    private static byte[] File()
    {
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, Schema, new ParquetWriteOptions { SortingColumns = [new("a")], LeaveOpen = true }))
        {
            for (int g = 0; g < 6; g++)
            {
                var a = new Int64Array.Builder();
                var f = new Int64Array.Builder();
                var b = new StringArray.Builder();
                for (int i = 0; i < 1000; i++)
                {
                    a.Append(g == 2 && i == 700 ? -1 : i);
                    f.Append(i % 2 == 0 ? 1 : 0);
                    b.Append($"value {i}");
                }
                writer.Write(new RecordBatch(Schema, [a.Build(PooledArrowAllocator.Instance), f.Build(PooledArrowAllocator.Instance), b.Build(PooledArrowAllocator.Instance)], 1000));
                writer.EndRowGroup();
            }
            writer.Complete();
        }
        return stream.ToArray();
    }

    private static void Refused(byte[] file, ParquetReadOptions options)
    {
        using var parquet = ParquetFile.Open(file);
        using var reader = parquet.OpenReader(options with { VerifySortingColumns = true });
        var error = Assert.Throws<ParquetFormatException>(() =>
        {
            foreach (RecordBatch batch in reader.ReadBatches()) batch.Dispose();
        });
        Assert.Contains("of row group 2 sorts before the row read before it by 'a'", error.Message);
    }

    [Fact]
    public void ARefusedRead_LeavesNoBatchMemoryBehind()
    {
        byte[] file = File();
        ScalarExpr keep = ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn("f"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(1)));
        // Warm up the pools, so that blocks kept by them are not counted as left behind.
        Refused(file, new ParquetReadOptions());
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live, live = NativeMemoryPool.LiveBytes;
        foreach (int threads in (int[])[1, 4])
        {
            foreach (int batchSize in (int[])[128, 65_536])
            {
                var options = new ParquetReadOptions { MaxDegreeOfParallelism = threads, BatchSize = batchSize };
                Refused(file, options);
                Refused(file, options with { Columns = ["b"], RowIndexColumn = "i" }); // a hidden
                foreach (LateMaterialization mode in (LateMaterialization[])[LateMaterialization.Dense, LateMaterialization.Sparse, LateMaterialization.Masked])
                {
                    Refused(file, options with { Filter = keep, FilterRows = true, LateMaterialization = mode });
                    Refused(file, options with { Filter = keep, FilterRows = true, LateMaterialization = mode, Columns = ["b"] });
                }
                // Measured before any collection: a buffer not disposed would be freed by its finalizer only.
                Assert.Equal(before, NativeBatchMemory.Live);
                Assert.Equal(owners, NativeMemoryOwner.Live);
                Assert.Equal(live, NativeMemoryPool.LiveBytes); // pooled buffers too
            }
        }
    }
}
