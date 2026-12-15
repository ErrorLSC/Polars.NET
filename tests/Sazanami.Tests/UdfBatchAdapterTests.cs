using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Data.Udf;

namespace Sazanami.Tests;

/// <summary>
/// A callback of several inputs gets one row of an input the plan knows to be one value beside the rows of the others; it is
/// that value in every row. The result was as long as the first input: rows were lost, or an input read past its end.
/// </summary>
public class UdfBatchAdapterTests
{
    private static Int32Array Ints(params int[] values) => new Int32Array.Builder().AppendRange(values).Build(PooledArrowAllocator.Instance);

    private static int?[] Run(params IArrowArray[] inputs)
    {
        var adapter = ArrowUdfBatchAdapter.CreateMulti(args => (int)args[0]! * 10 + (int)args[1]!, [typeof(int), typeof(int)], typeof(int?));
        using var result = (Int32Array)adapter(inputs);
        return [.. Enumerable.Range(0, result.Length).Select(i => result.GetValue(i))];
    }

    [Fact]
    public void A_single_row_input_is_the_same_in_every_row()
    {
        using Int32Array rows = Ints(1, 2, 3), one = Ints(7);
        Assert.Equal([17, 27, 37], Run(rows, one));
        Assert.Equal([71, 72, 73], Run(one, rows));
    }

    [Fact]
    public void Inputs_of_other_lengths_are_refused()
    {
        using Int32Array three = Ints(1, 2, 3), two = Ints(1, 2);
        Assert.Throws<ArgumentException>(() => Run(three, two));
    }
}
