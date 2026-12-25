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

    // Strings with 32-bit offsets over buffers made here: offsets and bytes as given, a row null where `valid` says so.
    private static ArrayData Offsets(IArrowType type, int[] offsets, byte[] bytes, bool[]? valid = null, ArrowBuffer? data = null)
    {
        int rows = offsets.Length - 1;
        byte[] bits = new byte[(rows + 7) / 8];
        for (int i = 0; i < rows; i++)
        {
            if (valid is null || valid[i]) bits[i >> 3] |= (byte)(1 << (i & 7));
        }
        byte[] starts = new byte[offsets.Length * sizeof(int)];
        Buffer.BlockCopy(offsets, 0, starts, 0, starts.Length);
        return new(type, rows, valid?.Count(static v => !v) ?? 0, 0, [valid is null ? ArrowBuffer.Empty : new ArrowBuffer(bits), new ArrowBuffer(starts), data ?? new ArrowBuffer(bytes)]);
    }

    /// <summary>
    /// Any run of rows of strings with offsets as views of their own over the array's bytes: values of every length around the 12 a
    /// view holds inline, empty ones and nulls, from arrays that start at any row; the nulls counted, and their views empty.
    /// </summary>
    [Fact]
    public void ViewsShared_GivesTheRowsAsViews_OverTheArraysBytes()
    {
        Random random = new(7);
        string?[] values = [.. Enumerable.Range(0, 300).Select(i => i % 11 == 3 ? null : string.Concat(Enumerable.Range(0, i % 31).Select(j => (char)('a' + (i + j) % 26))))];
        StringArray.Builder builder = new();
        foreach (string? value in values) builder.Append(value);
        using StringArray whole = builder.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        using IArrowArray inner = ArrowBatches.SliceShared(whole, 13, 280);
        foreach (IArrowArray array in (IArrowArray[])[whole, inner])
        {
            int first = array.Data.Offset;
            foreach ((int start, int length) in ((int, int)[])[(0, array.Length), (0, 0), (array.Length, 0), (5, 64), (5, 65), (70, 1), (3, 129), .. Enumerable.Range(0, 40).Select(_ => random.Next(array.Length)).Select(s => (s, random.Next(array.Length - s + 1)))])
            {
                using StringViewArray views = (StringViewArray)ArrowBatches.ViewsShared(array, StringViewType.Default, start, length);
                Assert.Equal((length, 0), (views.Length, views.Data.Offset));
                string?[] expected = values[(first + start)..(first + start + length)];
                Assert.Equal(expected, Enumerable.Range(0, length).Select(i => views.GetString(i)));
                Assert.Equal(expected.Count(static v => v is null), views.Data.NullCount);
                Assert.Equal(views.Data.NullCount == 0, views.Data.Buffers[0].IsEmpty);
                ReadOnlySpan<Int128> made = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, Int128>(views.Data.Buffers[1].Span);
                for (int i = 0; i < length; i++)
                {
                    // A null or an empty value: the empty view. A short one: no bytes behind its own.
                    if (expected[i] is not { Length: > 0 } value) Assert.Equal(default, made[i]);
                    else if (value.Length < 12) Assert.Equal(default, made[i] >> (32 + 8 * value.Length));
                }
                if (length > 0) Assert.True(views.Data.Buffers[2].Memory.Equals(whole.Data.Buffers[2].Memory));
                Assert.True(ArrowBatches.HoldsItsMemory(views.Data));
            }
        }
    }

    /// <summary>The views hold the array's bytes after the array went, and let go of them; a row that is null has the empty view whatever bytes its offsets name.</summary>
    [Fact]
    public void ViewsShared_HoldsTheBytes_AndLooksAtNoBytesOfANull()
    {
        byte[] text = "a value of the first row, then one of the third"u8.ToArray();
        Counted counted = new(text.Length);
        text.CopyTo(counted.Memory.Span);
        ArrowBuffer owned = Kaminari.Sazanami.Arrow.Interop.NativeBatchExport.NewBuffer(counted);
        // The second row is null over 26 bytes of the data (a writer may leave such); the fourth over offsets no data has.
        BinaryArray array = new(Offsets(BinaryType.Default, [0, 24, 26, 47, 4000], text, [true, false, true, false], owned));
        BinaryViewArray views = (BinaryViewArray)ArrowBatches.ViewsShared(array, BinaryViewType.Default, 0, 4);
        array.Dispose();
        Assert.False(counted.Freed);
        Assert.Equal(2, views.NullCount);
        Assert.Equal("a value of the first row", System.Text.Encoding.UTF8.GetString(views.GetBytes(0)));
        Assert.Equal("then one of the third", System.Text.Encoding.UTF8.GetString(views.GetBytes(2)));
        ReadOnlySpan<Int128> made = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, Int128>(views.Data.Buffers[1].Span);
        Assert.Equal((default(Int128), default(Int128)), (made[1], made[3]));
        // Bits past the last row are clear, in whole words.
        Assert.Equal([0b0101, 0, 0, 0, 0, 0, 0, 0], views.Data.Buffers[0].Span.ToArray());
        views.Dispose();
        Assert.True(counted.Freed);
    }

    /// <summary>Offsets that name bytes the data does not have, or run backwards, fail by name; so do other layouts, and nothing is made of them.</summary>
    [Fact]
    public void ViewsShared_RefusesWhatItCannotRead()
    {
        byte[] text = "twelve bytes"u8.ToArray();
        using StringArray beyond = new(Offsets(StringType.Default, [0, 6, 13], text));
        Assert.Contains("outside its data buffer of 12 bytes", Assert.Throws<InvalidDataException>(() => ArrowBatches.ViewsShared(beyond, StringViewType.Default, 0, 2)).Message);
        using (IArrowArray first = ArrowBatches.ViewsShared(beyond, StringViewType.Default, 0, 1)) Assert.Equal("twelve", ((StringViewArray)first).GetString(0));
        using StringArray backwards = new(Offsets(StringType.Default, [0, 8, 3], text));
        Assert.Throws<InvalidDataException>(() => ArrowBatches.ViewsShared(backwards, StringViewType.Default, 0, 2));
        using StringArray negative = new(Offsets(StringType.Default, [-4, 3], text));
        Assert.Throws<InvalidDataException>(() => ArrowBatches.ViewsShared(negative, StringViewType.Default, 0, 1));
        // An array that says more rows than it has offsets of.
        using StringArray few = new(new ArrayData(StringType.Default, 5, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(new byte[12]), new ArrowBuffer(text)]));
        Assert.Throws<ArgumentException>(() => ArrowBatches.ViewsShared(few, StringViewType.Default, 0, 5));
        using (IArrowArray two = ArrowBatches.ViewsShared(few, StringViewType.Default, 0, 2)) Assert.Equal(2, two.Length);
        // No rows: nothing is read, not even offsets an empty array may come without.
        using StringArray empty = new(new ArrayData(StringType.Default, 0, 0, 0, [ArrowBuffer.Empty, ArrowBuffer.Empty, ArrowBuffer.Empty]));
        using (IArrowArray none = ArrowBatches.ViewsShared(empty, StringViewType.Default, 0, 0)) Assert.Equal((0, 0), (none.Length, none.Data.NullCount));
        using StringArray good = new(Offsets(StringType.Default, [0, 6, 12], text));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowBatches.ViewsShared(good, StringViewType.Default, 1, 2));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowBatches.ViewsShared(good, StringViewType.Default, -1, 1));
        Assert.Throws<ArgumentException>(() => ArrowBatches.ViewsShared(good, StringType.Default, 0, 2));
        using StringViewArray views = new StringViewArray.Builder().Append("v").Build();
        Assert.Throws<ArgumentException>(() => ArrowBatches.ViewsShared(views, StringViewType.Default, 0, 1));
        using LargeStringArray large = new(new ArrayData(LargeStringType.Default, 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(new byte[16]), new ArrowBuffer(text)]));
        Assert.Throws<ArgumentException>(() => ArrowBatches.ViewsShared(large, StringViewType.Default, 0, 1));
    }
}
