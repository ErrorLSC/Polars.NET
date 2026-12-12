using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// The footer a writer keeps once the file is complete: its bytes are how the file ends; handed over, the taker holds
/// them (the writer no longer); kept, the metadata is read from them even after the writer is disposed.
/// </summary>
public class ParquetFooterHandoverTests
{
    private static readonly Apache.Arrow.Schema Ids = new([new Field("id", Int64Type.Default, true)], null);

    private static RecordBatch Batch(int rows) =>
        new(Ids, [new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => (long)i)).Build()], rows);

    [Fact]
    public void ATakenFooter_HoldsTheBytesEndingTheFile()
    {
        using var stream = new MemoryStream();
        var writer = ParquetWriter.Create(stream, Ids, new ParquetWriteOptions { LeaveOpen = true, RowGroupRows = 4 });
        using (RecordBatch batch = Batch(10)) writer.Write(batch);
        writer.Complete();
        ParquetFooter footer = writer.TakeFooter();
        writer.Dispose();
        byte[] file = stream.ToArray();
        int length = footer.Thrift.Length;
        Assert.True(footer.HasBytes);
        Assert.True(footer.FileTail.Span.SequenceEqual(file.AsSpan(file.Length - length - 8)));
        Assert.True(footer.Thrift.SequenceEqual(file.AsSpan(file.Length - length - 8, length)));
        Assert.Throws<InvalidOperationException>(() => writer.Metadata); // handed over
        Assert.Throws<InvalidOperationException>(writer.TakeFooter);
        Assert.Equal(10, footer.Metadata.RowCount);
        Assert.Equal(3, footer.Metadata.RowGroups.Count);

        footer.Dispose();
        Assert.False(footer.HasBytes);
        Assert.True(footer.Thrift.IsEmpty);
        Assert.Equal(10, footer.Metadata.RowCount); // parsed before: kept

        ParquetFooter unread = ParquetFooter.Of(file.AsSpan(file.Length - length - 8, length));
        unread.Dispose();
        Assert.Throws<ObjectDisposedException>(() => unread.Metadata);
        Assert.Throws<ObjectDisposedException>(() => unread.FileTail);
        Assert.Equal(10, new ParquetFooter(ParquetMetadata.FromFile(file)).Metadata.RowCount); // a footer read elsewhere
    }

    [Fact]
    public void A_footer_holds_the_exact_bounds_of_its_floats_and_doubles()
    {
        const int rows = 100;
        double[] d = [.. Enumerable.Range(0, rows).Select(i => i % 7 == 0 ? double.NaN : (i - 50) * 0.5)];
        double[] z = [.. Enumerable.Range(0, rows).Select(i => i == 77 ? -0d : i % 3 == 0 ? 0d : i)];
        float[] positiveZero = [.. Enumerable.Range(0, rows).Select(i => i % 2 == 0 ? 0f : -i)];
        float[] negativeZero = [.. Enumerable.Range(0, rows).Select(_ => -0f)];
        var schema = new Apache.Arrow.Schema([new Field("id", Int64Type.Default, true), new Field("d", DoubleType.Default, true), new Field("z", DoubleType.Default, true),
            new Field("pz", FloatType.Default, true), new Field("nz", FloatType.Default, true), new Field("nan", FloatType.Default, true),
            new Field("zf", FloatType.Default, true)], null);
        using var batch = new RecordBatch(schema, [
            new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => (long)i)).Build(),
            new DoubleArray.Builder().AppendRange(d).Build(), new DoubleArray.Builder().AppendRange(z).Build(),
            new FloatArray.Builder().AppendRange(positiveZero).Build(), new FloatArray.Builder().AppendRange(negativeZero).Build(),
            NaNsAndNulls(), new FloatArray.Builder().AppendRange(z.Select(v => (float)v)).Build()], rows);

        static FloatArray NaNsAndNulls()
        {
            var b = new FloatArray.Builder();
            for (int i = 0; i < rows; i++)
            {
                if (i % 2 == 0) b.Append(float.NaN);
                else b.AppendNull();
            }
            return b.Build();
        }

        using var stream = new MemoryStream();
        // Row groups of 40, 40 and 20 rows, written in runs of 25 (the vector kernel and value by value both).
        using (var writer = ParquetWriter.Create(stream, schema, new ParquetWriteOptions { LeaveOpen = true, RowGroupRows = 40 }))
        {
            for (int at = 0; at < rows; at += 25) writer.Write(batch.Slice(at, 25)); // slices share the batch's buffers
            writer.Complete();
            using ParquetFooter footer = writer.TakeFooter();
            FloatingBounds?[] exact = footer.Exact!;

            Assert.Equal(7, exact.Length);
            Assert.Null(exact[0]); // a long
            Assert.Equal(new FloatingBounds(-24.5, 24.5), exact[1]); // NaN left out
            Assert.True(exact[2] is { Max: 98 } zb && double.IsNegative(zb.Min) && zb.Min == 0, $"{exact[2]}"); // the -0 of the second group
            Assert.True(exact[3] is { Min: -99 } pb && pb.Max == 0 && !double.IsNegative(pb.Max), $"{exact[3]}");
            Assert.True(exact[4] is { } nb && double.IsNegative(nb.Min) && double.IsNegative(nb.Max), $"{exact[4]}"); // zeros of one sign only
            Assert.Null(exact[5]); // NaN and nulls only
            Assert.True(exact[6] is { Max: 98 } fb && double.IsNegative(fb.Min) && fb.Min == 0, $"{exact[6]}"); // floats as the doubles
            // The file's statistics are as before: no bounds for a chunk holding a NaN, zeros as -0 below and +0 above.
            Kaminari.Seseragi.Files.Parquet.Metadata.Statistics? Stats(int group, int column) => footer.Metadata.Thrift!.RowGroups[group].Columns[column].MetaData!.Statistics;
            Assert.Null(Stats(0, 1)!.MinValue);
            Assert.Equal((true, false), (float.IsNegative(BitConverter.ToSingle(Stats(0, 4)!.MinValue)), float.IsNegative(BitConverter.ToSingle(Stats(0, 4)!.MaxValue))));
        }
        Assert.Null(new ParquetFooter(ParquetMetadata.FromFile(stream.ToArray())).Exact); // a footer read elsewhere
    }

    [Fact]
    public void AFooterKept_IsReadAfterTheWriterIsDisposed()
    {
        using var stream = new MemoryStream();
        var writer = ParquetWriter.Create(stream, Ids, new ParquetWriteOptions { LeaveOpen = true });
        using (RecordBatch batch = Batch(10)) writer.Write(batch);
        writer.Dispose(); // completes the file
        Assert.Equal(10, writer.Metadata.RowCount);
        Assert.Equal(ParquetMetadata.FromFile(stream.ToArray()).RowGroups.Count, writer.Metadata.RowGroups.Count);
        Assert.Throws<InvalidOperationException>(writer.TakeFooter); // freed on dispose
    }
}
