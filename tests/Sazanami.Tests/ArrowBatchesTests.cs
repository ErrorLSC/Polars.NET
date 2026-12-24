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

    // Native memory with an owner to tell when the last reference went.
    private sealed unsafe class Counted(int bytes) : System.Buffers.MemoryManager<byte>
    {
        private readonly byte* _pointer = (byte*)System.Runtime.InteropServices.NativeMemory.AllocZeroed((nuint)bytes);

        public bool Freed { get; private set; }

        public override Span<byte> GetSpan() => new(_pointer, bytes);

        public override System.Buffers.MemoryHandle Pin(int elementIndex = 0) => new(_pointer + elementIndex);

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
            if (Freed) return;
            Freed = true;
            System.Runtime.InteropServices.NativeMemory.Free(_pointer);
        }
    }

    /// <summary>
    /// What tells a buffer that counts references from an alias of the same memory: the private field Apache.Arrow keeps empty for the
    /// first. Should an upgrade rename it, this fails before a slice of freed memory is handed on.
    /// </summary>
    [Fact]
    public void HoldsItsMemory_TellsACountedBufferFromAnAlias()
    {
        Counted counted = new(80), bare = new(80);
        try
        {
            ArrowBuffer owned = Kaminari.Sazanami.Arrow.Interop.NativeBatchExport.NewBuffer(counted);
            using Int64Array held = new(owned, ArrowBuffer.Empty, 10, 0, 0);
            Assert.True(ArrowBatches.HoldsItsMemory(held.Data));
            // The slice holds the memory after its array went.
            IArrowArray slice = ArrowBatches.SliceShared(held, 2, 5);
            held.Dispose();
            Assert.False(counted.Freed);
            slice.Dispose();
            Assert.True(counted.Freed);

            // The same memory manager's memory through the public constructor: no one is told when a slice lets go, nor asked when the owner frees.
            using Int64Array alias = new(new ArrowBuffer(bare.Memory), ArrowBuffer.Empty, 10, 0, 0);
            Assert.False(ArrowBatches.HoldsItsMemory(alias.Data));
            // A validity buffer that is one, beside values that are held.
            using Int64Array mixed = new(new ArrowBuffer(new byte[80]), new ArrowBuffer(bare.Memory[..2]), 10, 0, 0);
            Assert.False(ArrowBatches.HoldsItsMemory(mixed.Data));
        }
        finally
        {
            ((IDisposable)counted).Dispose();
            ((IDisposable)bare).Dispose();
        }
    }

    [Fact]
    public void HoldsItsMemory_OfManagedAndEmptyBuffers_AndOfBuiltArrays()
    {
        using Int64Array managed = new(new ArrowBuffer(new byte[80]), ArrowBuffer.Empty, 10, 0, 0);
        Assert.True(ArrowBatches.HoldsItsMemory(managed.Data));
        using RecordBatch built = Batch(10);
        Assert.All(built.Arrays, static a => Assert.True(ArrowBatches.HoldsItsMemory(a.Data)));
        using StringViewArray views = new StringViewArray.Builder().Append("a value too long for a view").AppendNull().Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        Assert.True(ArrowBatches.HoldsItsMemory(views.Data));
    }

    /// <summary>The dictionary of an array is its memory too.</summary>
    [Fact]
    public void HoldsItsMemory_LooksAtTheDictionary()
    {
        Counted bare = new(80);
        try
        {
            using Int32Array indices = new(new ArrowBuffer(new byte[40]), ArrowBuffer.Empty, 10, 0, 0);
            using Int64Array aliased = new(new ArrowBuffer(bare.Memory), ArrowBuffer.Empty, 10, 0, 0);
            using Int64Array managed = new(new ArrowBuffer(new byte[80]), ArrowBuffer.Empty, 10, 0, 0);
            DictionaryType type = new(Int32Type.Default, Int64Type.Default, false);
            Assert.False(ArrowBatches.HoldsItsMemory(new DictionaryArray(type, indices, aliased).Data));
            Assert.True(ArrowBatches.HoldsItsMemory(new DictionaryArray(type, indices, managed).Data));
        }
        finally
        {
            ((IDisposable)bare).Dispose();
        }
    }

    [Fact]
    public void SliceShared_CountsTheNullsOfItsRows_AndStartsWhereTheArrayDoes()
    {
        var builder = new Int64Array.Builder();
        for (int i = 0; i < 200; i++)
        {
            if (i % 3 == 0) builder.AppendNull();
            else builder.Append(i);
        }
        using Int64Array whole = builder.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        using IArrowArray inner = ArrowBatches.SliceShared(whole, 10, 150);
        using IArrowArray slice = ArrowBatches.SliceShared(inner, 7, 100);
        Assert.Equal((17, 100), (slice.Data.Offset, slice.Length));
        Assert.Equal(Enumerable.Range(17, 100).Count(static i => i % 3 == 0), slice.Data.NullCount);
        Assert.Equal(Enumerable.Range(17, 100).Select(static i => i % 3 == 0 ? (long?)null : i), ((Int64Array)slice).ToList(includeNulls: true));
        // Without nulls, and of all rows, nothing is counted.
        using IArrowArray all = ArrowBatches.SliceShared(whole, 0, 200);
        Assert.Equal(whole.NullCount, all.Data.NullCount);
        using IArrowArray none = ArrowBatches.SliceShared(whole, 200, 0);
        Assert.Equal((0, 0), (none.Length, none.Data.NullCount));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowBatches.SliceShared(whole, 150, 51));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowBatches.SliceShared(whole, -1, 5));
    }

    /// <summary>A column without the rows fails the batch, and the slices made before it let go of their memory.</summary>
    [Fact]
    public void SliceShared_OfABatch_DisposesWhatItMade_WhenAColumnFails()
    {
        Counted counted = new(80);
        ArrowBuffer owned = Kaminari.Sazanami.Arrow.Interop.NativeBatchExport.NewBuffer(counted);
        Int64Array first = new(owned, ArrowBuffer.Empty, 10, 0, 0);
        using Int64Array shorter = new(new ArrowBuffer(new byte[40]), ArrowBuffer.Empty, 5, 0, 0);
        Schema schema = new([new Field("a", Int64Type.Default, true), new Field("b", Int64Type.Default, true)], null);
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowBatches.SliceShared(schema, [first, shorter], 2, 8));
        first.Dispose();
        Assert.True(counted.Freed); // the slice of the first column is gone too
        using RecordBatch none = ArrowBatches.SliceShared(new Schema([], null), [], 3, 4);
        Assert.Equal((0, 4), (none.ColumnCount, none.Length));
    }
}
