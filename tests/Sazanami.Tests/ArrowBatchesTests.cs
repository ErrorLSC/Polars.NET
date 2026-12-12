using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;

namespace Sazanami.Tests;

/// <summary><see cref="ArrowBatches.Head"/> and <see cref="ArrowProjection.Below"/>.</summary>
public class ArrowBatchesTests
{
    private static RecordBatch Batch(int rows)
    {
        var values = new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => (long)i)).Build();
        var names = new StringArray.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => $"n{i}")).Build();
        var schema = new Schema([new Field("v", Int64Type.Default, false), new Field("s", StringType.Default, true)], null);
        return new RecordBatch(schema, [values, names], rows);
    }

    [Fact]
    public void Head_CutsEveryColumn_OverItsMemory()
    {
        using RecordBatch cut = ArrowBatches.Head(Batch(10), 4);
        Assert.Equal(4, cut.Length);
        Assert.Equal([0L, 1, 2, 3], ((Int64Array)cut.Column(0)).Values.ToArray());
        Assert.Equal(["n0", "n1", "n2", "n3"], Enumerable.Range(0, 4).Select(i => ((StringArray)cut.Column(1)).GetString(i)));
        Assert.All(cut.Arrays, a => Assert.Equal(4, a.Length));
    }

    [Theory]
    [InlineData(10)]
    [InlineData(11)]
    public void Head_OfAllRowsOrMore_IsTheBatch(int rows)
    {
        RecordBatch batch = Batch(10);
        using RecordBatch cut = ArrowBatches.Head(batch, rows);
        Assert.Same(batch, cut);
    }

    [Fact]
    public void Head_OfNoRows_IsEmpty()
    {
        using RecordBatch cut = ArrowBatches.Head(Batch(3), 0);
        Assert.Equal(0, cut.Length);
        Assert.All(cut.Arrays, a => Assert.Equal(0, a.Length));
    }

    [Fact]
    public void Below_FollowsTheStructFields()
    {
        var inner = new StructArray(new StructType([new Field("x", Int32Type.Default, true)]), 2,
            [new Int32Array.Builder().Append(7).Append(8).Build()], ArrowBuffer.Empty, 0);
        var b = new Int32Array.Builder().Append(1).Append(2).Build();
        var outer = new StructArray(new StructType([new Field("b", Int32Type.Default, true), new Field("in", inner.Data.DataType, true)]), 2,
            [b, inner], ArrowBuffer.Empty, 0);

        Assert.Same(outer, ArrowProjection.Below(outer, []));
        Assert.Equal([1, 2], ((Int32Array)ArrowProjection.Below(outer, ["b"])).Values.ToArray());
        Assert.Equal([7, 8], ((Int32Array)ArrowProjection.Below(outer, ["in", "x"])).Values.ToArray());
        Assert.Throws<ArgumentException>(() => ArrowProjection.Below(outer, ["missing"]));
    }
}
