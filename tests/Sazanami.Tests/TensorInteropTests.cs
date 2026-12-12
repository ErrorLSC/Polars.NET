using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.TensorInterop;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="ArrowTensorInterop"/> on sliced arrays: a slice reads its own slots (each level's offset counted once),
/// and only the nulls among them refuse it.
/// </summary>
public class TensorInteropTests
{
    /// <summary>0, 1, 2, ..., <paramref name="count"/> - 1.</summary>
    private static Int32Array Ints(int count) => new Int32Array.Builder().AppendRange(Enumerable.Range(0, count)).Build();

    /// <summary>Row r holds <c>r * 10 + k</c> for k below <paramref name="width"/>(r); the rows in <paramref name="nullRows"/> are null.</summary>
    private static ListArray Lists(int rows, Func<int, int> width, params int[] nullRows)
    {
        var builder = new ListArray.Builder(Int32Type.Default);
        var values = (Int32Array.Builder)builder.ValueBuilder;
        for (int r = 0; r < rows; r++)
        {
            if (nullRows.Contains(r)) { builder.AppendNull(); continue; }
            builder.Append();
            for (int k = 0; k < width(r); k++) values.Append(r * 10 + k);
        }
        return builder.Build();
    }

    /// <summary>Row r holds <c>r * 10 + k</c> for k below <paramref name="size"/>.</summary>
    private static FixedSizeListArray FixedLists(int rows, int size)
    {
        var builder = new FixedSizeListArray.Builder(Int32Type.Default, size);
        var values = (Int32Array.Builder)builder.ValueBuilder;
        for (int r = 0; r < rows; r++)
        {
            builder.Append();
            for (int k = 0; k < size; k++) values.Append(r * 10 + k);
        }
        return builder.Build();
    }

    /// <summary>What rows <paramref name="offset"/> .. + <paramref name="length"/> of <see cref="Lists"/> hold, flattened.</summary>
    private static int[] Expected(int offset, int length, Func<int, int> width) =>
        [.. Enumerable.Range(offset, length).SelectMany(r => Enumerable.Range(0, width(r)).Select(k => r * 10 + k))];

    private static int Two(int _) => 2;

    private static void Reads(int[] expected, ReadOnlySpan<int> actual) => Assert.Equal(expected, actual.ToArray());

    private static void Shape(nint[] expected, ReadOnlySpan<nint> actual) => Assert.Equal(expected, actual.ToArray());

    [Theory]
    [InlineData(0, 3)]
    [InlineData(2, 3)]
    [InlineData(7, 3)]
    [InlineData(4, 0)]
    [InlineData(10, 0)]
    public void SlicedPrimitiveReadsItsOwnValues(int offset, int length)
    {
        var slice = ArrowArrayFactory.Slice(Ints(10), offset, length);

        Reads([.. Enumerable.Range(offset, length)], slice.AsReadOnlySpan<int>());
        Shape([length], slice.AsTensorSpan<int>([length]).Lengths);
    }

    [Fact]
    public void SliceOfASliceReadsItsOwnValues()
    {
        var slice = ArrowArrayFactory.Slice(ArrowArrayFactory.Slice(Ints(10), 2, 6), 1, 3);

        Reads([3, 4, 5], slice.AsReadOnlySpan<int>());
    }

    [Theory]
    [InlineData(0, 2)]
    [InlineData(1, 2)]
    [InlineData(3, 2)]
    [InlineData(2, 0)]
    [InlineData(5, 0)]
    public void SlicedListReadsItsOwnLists(int offset, int length)
    {
        var slice = ArrowArrayFactory.Slice(Lists(5, Two), offset, length);

        Reads(Expected(offset, length, Two), slice.AsReadOnlySpan<int>());
        Shape(length == 0 ? [0, 0] : [length, 2], slice.AsTensorSpan<int>().Lengths);
    }

    [Fact]
    public void SlicedListOfUnevenListsReadsItsOwnValues()
    {
        static int Width(int r) => r + 1;
        // Rows 1 and 2: five values, no whole number of columns.
        var slice = ArrowArrayFactory.Slice(Lists(6, Width), 1, 2);

        Reads(Expected(1, 2, Width), slice.AsReadOnlySpan<int>());
        Assert.Throws<InvalidOperationException>(() => slice.AsTensorSpan<int>());
        Assert.Throws<InvalidOperationException>(() => slice.AsTransposedTensorSpan<int>());
    }

    [Fact]
    public void ListOverASlicedChildReadsFromTheChildsStart()
    {
        // Offsets 0, 2, 4 into a child that is itself a slice starting at value 5.
        var child = ArrowArrayFactory.Slice(Ints(10), 5, 4);
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 2, 4]).Build();
        var list = new ListArray(new ListType(Int32Type.Default), 2, offsets, child, ArrowBuffer.Empty, 0);

        Reads([5, 6, 7, 8], list.AsReadOnlySpan<int>());
        Reads([7, 8], ArrowArrayFactory.Slice(list, 1, 1).AsReadOnlySpan<int>());
    }

    [Theory]
    [InlineData(0, 2)]
    [InlineData(1, 2)]
    [InlineData(3, 2)]
    [InlineData(2, 0)]
    public void SlicedFixedSizeListReadsItsOwnLists(int offset, int length)
    {
        static int Three(int _) => 3;
        var slice = ArrowArrayFactory.Slice(FixedLists(5, 3), offset, length);

        Reads(Expected(offset, length, Three), slice.AsReadOnlySpan<int>());
        Shape(length == 0 ? [0, 0] : [length, 3], slice.AsTensorSpan<int>().Lengths);
        if (length == 0) return;
        var transposed = slice.AsTransposedTensorSpan<int>();
        Shape([3, length], transposed.Lengths);
        Shape([1, 3], transposed.Strides);
    }

    [Fact]
    public void SlicedListOfFixedSizeListsReadsItsOwnValues()
    {
        // Three lists of two pairs each: list r holds pairs 2r and 2r + 1, pair p = [p * 10, p * 10 + 1].
        var pairs = FixedLists(6, 2);
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 2, 4, 6]).Build();
        var lists = new ListArray(new ListType(pairs.Data.DataType), 3, offsets, pairs, ArrowBuffer.Empty, 0);

        Reads([20, 21, 30, 31, 40, 41, 50, 51], ArrowArrayFactory.Slice(lists, 1, 2).AsReadOnlySpan<int>());
        Reads([40, 41, 50, 51], ArrowArrayFactory.Slice(lists, 2, 1).AsReadOnlySpan<int>());
    }

    [Fact]
    public void SlicedListOfListsReadsItsOwnValues()
    {
        // Three outer lists of two inner lists each: outer r holds inner 2r and 2r + 1, inner i = [i * 10, i * 10 + 1].
        var inner = Lists(6, Two);
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 2, 4, 6]).Build();
        var outer = new ListArray(new ListType(inner.Data.DataType), 3, offsets, inner, ArrowBuffer.Empty, 0);

        Reads([20, 21, 30, 31], ArrowArrayFactory.Slice(outer, 1, 1).AsReadOnlySpan<int>());
        Reads([20, 21, 30, 31, 40, 41, 50, 51], ArrowArrayFactory.Slice(outer, 1, 2).AsReadOnlySpan<int>());
    }

    [Fact]
    public void SlicedFixedSizeListOverASlicedChildCountsEachOffsetOnce()
    {
        // Pairs over a child that starts at value 4: pair r = [4 + 2r, 5 + 2r].
        var child = ArrowArrayFactory.Slice(Ints(20), 4, 10);
        var pairs = new FixedSizeListArray(new FixedSizeListType(Int32Type.Default, 2), 5, child, ArrowBuffer.Empty, 0);

        Reads([8, 9, 10, 11], ArrowArrayFactory.Slice(pairs, 2, 2).AsReadOnlySpan<int>());
    }

    [Fact]
    public void OnlyNullValuesInsideTheSliceRefuseIt()
    {
        var builder = new Int32Array.Builder().AppendNull();
        for (int i = 1; i < 10; i++) builder.Append(i);
        var ints = builder.AppendNull().Build();

        Reads([1, 2, 3], ArrowArrayFactory.Slice(ints, 1, 3).AsReadOnlySpan<int>());
        Assert.Throws<InvalidOperationException>(() => ArrowArrayFactory.Slice(ints, 0, 2).AsReadOnlySpan<int>());
        Assert.Throws<InvalidOperationException>(() => ArrowArrayFactory.Slice(ints, 8, 3).AsReadOnlySpan<int>());
    }

    [Fact]
    public void OnlyNullListsInsideTheSliceRefuseIt()
    {
        var lists = Lists(5, Two, 0);
        // Pairs [2r, 2r + 1] whose last row is null over valid values (AppendNull would make its values null too).
        var validity = new ArrowBuffer.BitmapBuilder().AppendRange([true, true, true, true, false]).Build();
        var fixedLists = new FixedSizeListArray(new FixedSizeListType(Int32Type.Default, 2), 5, Ints(10), validity, 1);

        Reads(Expected(1, 4, Two), ArrowArrayFactory.Slice(lists, 1, 4).AsReadOnlySpan<int>());
        Reads([0, 1, 2, 3, 4, 5, 6, 7], ArrowArrayFactory.Slice(fixedLists, 0, 4).AsReadOnlySpan<int>());
        var error = Assert.Throws<InvalidOperationException>(() => lists.AsReadOnlySpan<int>());
        Assert.Contains("lists are null", error.Message);
        error = Assert.Throws<InvalidOperationException>(() => ArrowArrayFactory.Slice(fixedLists, 3, 2).AsReadOnlySpan<int>());
        Assert.Contains("lists are null", error.Message);
    }

    [Fact]
    public void OnlyNullItemsInsideTheSliceRefuseIt()
    {
        // Pairs whose first value is null: a slice of the second pair onwards reads.
        var builder = new FixedSizeListArray.Builder(Int32Type.Default, 2);
        var values = (Int32Array.Builder)builder.ValueBuilder;
        builder.Append(); values.AppendNull(); values.Append(1);
        for (int r = 1; r < 4; r++) { builder.Append(); values.Append(r * 10); values.Append(r * 10 + 1); }
        var pairs = builder.Build();

        Reads([10, 11, 20, 21], ArrowArrayFactory.Slice(pairs, 1, 2).AsReadOnlySpan<int>());
        var error = Assert.Throws<InvalidOperationException>(() => pairs.AsReadOnlySpan<int>());
        Assert.Contains("null values", error.Message);
    }
}
