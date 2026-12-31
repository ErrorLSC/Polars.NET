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
        using Int32Array rows = Ints(1, 2, 3), one = Ints(7), none = Ints();
        Assert.Equal([17, 27, 37], Run(rows, one));
        Assert.Equal([71, 72, 73], Run(one, rows));
        Assert.Empty(Run(none, one)); // (a constant beside the column of an empty frame)
        Assert.Empty(Run(one, none));
    }

    /// <summary>
    /// A method over groups, called for a batch of them (a list column, which may be a slice of a longer one): each group
    /// gets its own elements, read from slices of the list's child (large groups) or from the batch's part of it read once
    /// (small groups), on one thread or several.
    /// </summary>
    [Theory]
    [InlineData(3, 1)]
    [InlineData(3, 8)]
    [InlineData(500, 1)]
    [InlineData(500, 8)]
    public void A_method_over_groups_gets_each_groups_elements_of_a_sliced_batch(int groupSize, int threads)
    {
        var random = new Random(groupSize);
        int[][] groups = [.. Enumerable.Range(0, 300).Select(g => Enumerable.Range(0, random.Next(groupSize * 2)).Select(_ => random.Next(1000)).ToArray())];
        var builder = new ListArray.Builder(Apache.Arrow.Types.Int32Type.Default);
        var values = (Int32Array.Builder)builder.ValueBuilder;
        foreach (var group in groups)
        {
            builder.Append();
            values.AppendRange(group);
        }
        using var lists = builder.Build(PooledArrowAllocator.Instance);
        // A slice is a view of the lists' memory: it is not disposed (that would free the lists').
        var batch = ArrowArrayFactory.BuildArray(lists.Data.Slice(17, 250));

        var aggregation = ArrowUdfBatchAdapter.CreateGroupAggregation(
            v => ((IEnumerable<int>)v!).Select((x, i) => x * (i + 1)).Sum(), typeof(IEnumerable<int>), typeof(int), neverEmpty: false);
        using var result = (Int32Array)aggregation.OverLists!(batch, threads);

        int[] expected = [.. groups.Skip(17).Take(250).Select(g => g.Select((x, i) => x * (i + 1)).Sum())];
        Assert.Equal(expected, Enumerable.Range(0, result.Length).Select(i => result.GetValue(i)!.Value));
    }

    [Fact]
    public void Inputs_of_other_lengths_are_refused()
    {
        using Int32Array three = Ints(1, 2, 3), two = Ints(1, 2);
        Assert.Throws<ArgumentException>(() => Run(three, two));
    }
}
