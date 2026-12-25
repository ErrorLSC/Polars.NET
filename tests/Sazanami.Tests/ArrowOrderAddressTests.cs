using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Ordering;
using static Sazanami.Tests.FilterTestData;

namespace Sazanami.Tests;

/// <summary>
/// The rows of a key read by the addresses of its buffers (<see cref="ArrowOrder.Columns"/>) against the same rows read through
/// their arrays: managed arrays without pins are read through the array (the oracle), the same arrays with pins by address, and
/// copies in native memory that ends at a guard page by address too, where a read past a buffer's last byte faults.
/// </summary>
public class ArrowOrderAddressTests
{
    /// <summary>The kinds whose values have a read by address: whole numbers and what is stored as them, floats of 4 and 8 bytes, views.</summary>
    private static bool HasAddress(ColumnKind kind) =>
        kind.Type is not (HalfFloatType or BooleanType or StringType or BinaryType or FixedSizeBinaryType) || kind.Type is Decimal32Type or Decimal64Type;

    /// <summary>
    /// A copy of <paramref name="data"/> whose buffers are native memory, each ending at a guard page, the validity and the values of
    /// <paramref name="width"/> bytes cut to the last byte their rows need.
    /// </summary>
    private static ArrayData Guarded(ArrayData data, int width, List<IDisposable> owned)
    {
        long rows = (long)data.Offset + data.Length;
        ArrowBuffer[] buffers = [.. data.Buffers.Select((buffer, b) =>
        {
            if (buffer.IsEmpty) return ArrowBuffer.Empty;
            long needed = b == 0 ? (rows + 7) >> 3 : b == 1 && width > 0 ? rows * width : buffer.Length;
            var block = GuardedMemory.Block.Copy(buffer.Span[..(int)Math.Min(needed, buffer.Length)]);
            owned.Add(block);
            return new ArrowBuffer(block.Memory);
        })];
        ArrayData? dictionary = data.Dictionary is { } d ? Guarded(d, WidthOf(d.DataType), owned) : null;
        return new ArrayData(data.DataType, data.Length, data.NullCount, data.Offset, buffers, data.Children, dictionary);
    }

    private static int WidthOf(IArrowType type) => type switch
    {
        StringViewType or BinaryViewType => 16,
        FixedWidthType f and not BooleanType => f.BitWidth / 8,
        _ => 0,
    };

    public static TheoryData<string, bool> KindsData()
    {
        var data = new TheoryData<string, bool>();
        foreach (ColumnKind kind in Kinds)
        {
            data.Add(kind.Name, false);
            if (kind.Dictionaries) data.Add(kind.Name, true);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(KindsData))]
    public void RowsReadByAddress_CompareAndAreNullAsThroughTheirArrays(string name, bool dictionary)
    {
        ColumnKind kind = Kinds.Single(k => k.Name == name);
        var random = new Random(name.GetHashCode(StringComparison.Ordinal) ^ (dictionary ? 11 : 0) ^ 20261225);
        for (int round = 0; round < 40; round++)
        {
            List<IDisposable> owned = [];
            using Pins pins = new();
            try
            {
                int n = random.Next(1, 200);
                object?[] values = Values(random, kind, n, random.Next(3) * 0.2);
                IArrowArray whole = dictionary ? BuildDictionary(random, kind, values) : Build(random, kind, values);
                // Sliced at times: the rows from an offset on.
                int start = random.Next(2) == 0 ? 0 : random.Next(n), count = n - start;
                IArrowArray array = ArrowArrayFactory.BuildArray(whole.Data.Slice(start, count));
                IArrowArray native = ArrowArrayFactory.BuildArray(Guarded(array.Data, WidthOf(array.Data.DataType), owned));
                SortKey key = new(random.Next(2) == 0, random.Next(2) == 0);
                ArrowOrder.Column through = ArrowOrder.Columns([new OrderColumn(array)])[0];
                ArrowOrder.Column pinned = ArrowOrder.Columns([new OrderColumn(array)], pins)[0];
                ArrowOrder.Column guarded = ArrowOrder.Columns([new OrderColumn(native)])[0];
                // Managed memory without pins has no address; with pins, and native memory, the kinds that can be read so are.
                Assert.False(through.ByAddress);
                Assert.True(pinned.ByAddress == (!dictionary && HasAddress(kind)), $"{name}: pinned");
                Assert.True(guarded.ByAddress == (!dictionary && HasAddress(kind)), $"{name}: native");
                ArrowOrder.Column[] ways = [through, pinned, guarded];
                for (int row = 0; row < count; row++)
                {
                    bool isNull = through.IsNull(row);
                    Assert.Equal(values[start + row] is null, isNull);
                    Assert.Equal(isNull, pinned.IsNull(row));
                    Assert.Equal(isNull, guarded.IsNull(row));
                }
                for (int t = 0; t < 4 * count; t++)
                {
                    // Every row with its neighbour once, then any two: across the ways too (one side by address, the other not).
                    int a = t < count ? t : random.Next(count), b = t < count ? (t + 1) % count : random.Next(count);
                    int expected = ArrowOrder.Compare(through, a, through, b, key);
                    ArrowOrder.Column x = ways[random.Next(3)], y = ways[random.Next(3)];
                    Assert.True(expected == ArrowOrder.Compare(x, a, y, b, key), $"{name} round {round}: rows {a} and {b}");
                    Assert.Equal(expected, ArrowOrder.Compare(pinned, a, guarded, b, key));
                    Assert.Equal(expected, ArrowOrder.Compare(guarded, a, guarded, b, key));
                }
                if (!pinned.ByAddress) continue;
                // A row that is not the array's is refused by name, not read.
                foreach (ArrowOrder.Column column in (ArrowOrder.Column[])[pinned, guarded])
                {
                    Assert.Throws<ArgumentOutOfRangeException>(() => column.IsNull(count));
                    Assert.Throws<ArgumentOutOfRangeException>(() => column.IsNull(-1));
                    if (count == 0 || column.IsNull(0)) continue;
                    Assert.Throws<ArgumentOutOfRangeException>(() => column.CompareValues(count, column, 0));
                    Assert.Throws<ArgumentOutOfRangeException>(() => column.CompareValues(0, column, count));
                    Assert.Throws<ArgumentOutOfRangeException>(() => column.CompareValues(-1, column, 0));
                    Assert.Throws<ArgumentOutOfRangeException>(() => column.CompareValues(0, column, -1));
                }
            }
            finally
            {
                foreach (IDisposable block in owned) block.Dispose();
            }
        }
    }

    [Fact]
    public void AViewOutsideItsData_IsRefusedByAddressToo_AndANullsViewIsNeverRead()
    {
        byte[] data = new byte[32];
        foreach ((int Length, int Buffer, int Offset) bad in (ValueTuple<int, int, int>[])[(20, 5, 0), (20, 0, 20), (20, 0, 13), (-3, 0, 0), (20, -1, 0), (20, 0, -4)])
        {
            byte[] views = new byte[48];
            BinaryPrimitives.WriteInt32LittleEndian(views, 1);
            views[4] = (byte)'a';
            for (int r = 1; r < 3; r++)
            {
                Span<byte> view = views.AsSpan(16 * r, 16);
                BinaryPrimitives.WriteInt32LittleEndian(view, bad.Length);
                BinaryPrimitives.WriteInt32LittleEndian(view[8..], bad.Buffer);
                BinaryPrimitives.WriteInt32LittleEndian(view[12..], bad.Offset);
            }
            using Pins pins = new();
            IArrowArray array = ArrowArrayFactory.BuildArray(new ArrayData(StringViewType.Default, 3, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(views), new ArrowBuffer(data)]));
            ArrowOrder.Column column = ArrowOrder.Columns([new OrderColumn(array)], pins)[0];
            Assert.True(column.ByAddress);
            Assert.Throws<InvalidDataException>(() => ArrowOrder.Compare(column, 0, column, 1, default));
            Assert.Throws<InvalidDataException>(() => ArrowOrder.Compare(column, 2, column, 0, default));
            // The same views under nulls: no one reads them.
            IArrowArray nulls = ArrowArrayFactory.BuildArray(new ArrayData(StringViewType.Default, 3, 2, 0, [new ArrowBuffer((byte[])[0b001]), new ArrowBuffer(views), new ArrowBuffer(data)]));
            ArrowOrder.Column under = ArrowOrder.Columns([new OrderColumn(nulls)], pins)[0];
            Assert.True(under.ByAddress);
            Assert.Equal(0, ArrowOrder.Compare(under, 1, under, 2, default));
            Assert.Equal(-1, ArrowOrder.Compare(under, 0, under, 1, default)); // nulls last
        }
        // The data's last byte is a view's last byte: read, and no further (the buffer ends at a guard page).
        using var exact = GuardedMemory.Block.Copy("0123456789abcdefghij"u8);
        byte[] last = new byte[32];
        for (int r = 0; r < 2; r++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(last.AsSpan(16 * r), 20 - 3 * r);
            BinaryPrimitives.WriteInt32LittleEndian(last.AsSpan(16 * r + 12), 3 * r);
        }
        using var lastViews = GuardedMemory.Block.Copy(last);
        IArrowArray ends = ArrowArrayFactory.BuildArray(new ArrayData(StringViewType.Default, 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(lastViews.Memory), new ArrowBuffer(exact.Memory)]));
        ArrowOrder.Column atEnd = ArrowOrder.Columns([new OrderColumn(ends)])[0];
        Assert.True(atEnd.ByAddress);
        Assert.Equal(-1, ArrowOrder.Compare(atEnd, 0, atEnd, 1, default)); // "0123…" before "3456…"
        Assert.Equal(0, ArrowOrder.Compare(atEnd, 1, atEnd, 1, default));
    }

    [Fact]
    public void ADictionarysNullValues_AreNullRows_WhereItsValuesAreReadByAddress()
    {
        // The values in native memory, the second of them null; the indices without nulls: rows 1 and 2 are null by their value.
        var values = new Int64Array.Builder().Append(7).AppendNull().Append(3).Build(PooledArrowAllocator.Instance);
        var indices = new Int32Array.Builder().AppendRange([0, 1, 1, 2]).Build(PooledArrowAllocator.Instance);
        using var array = new DictionaryArray(new DictionaryType(Int32Type.Default, Int64Type.Default, false), indices, values);
        ArrowOrder.Column column = ArrowOrder.Column.Of(new OrderColumn(array));
        Assert.Equal([false, true, true, false], Enumerable.Range(0, 4).Select(column.IsNull));
        Assert.Equal(1, ArrowOrder.Compare(column, 0, column, 3, default)); // 7 after 3
        Assert.Equal(0, ArrowOrder.Compare(column, 1, column, 2, default));
        Assert.Equal(1, ArrowOrder.Compare(column, 1, column, 0, default)); // nulls last
    }

    [Fact]
    public void AValidityShorterThanItsRows_IsReadThroughTheArray_NotByAddress()
    {
        // Nulls said, and a validity buffer that does not hold a bit for every row: no address is kept for it, and the values', which
        // hold every row, are read by address all the same.
        using var validity = GuardedMemory.Block.Copy([0b101]);
        using var numbers = GuardedMemory.Block.Copy(new byte[80]);
        IArrowArray array = ArrowArrayFactory.BuildArray(new ArrayData(Int64Type.Default, 10, 1, 0, [new ArrowBuffer(validity.Memory), new ArrowBuffer(numbers.Memory)]));
        ArrowOrder.Column column = ArrowOrder.Columns([new OrderColumn(array)])[0];
        Assert.False(column.ByAddress);
        Assert.Equal([false, true, false], Enumerable.Range(0, 3).Select(column.IsNull));
        // The same of values that end before their rows do.
        using var few = GuardedMemory.Block.Copy(new byte[72]);
        IArrowArray shortValues = ArrowArrayFactory.BuildArray(new ArrayData(Int64Type.Default, 10, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(few.Memory)]));
        Assert.False(ArrowOrder.Columns([new OrderColumn(shortValues)])[0].ByAddress);
        // And of a slice, whose bits lie from its offset on: rows 8 to 15 of a validity of one byte.
        using var eight = GuardedMemory.Block.Copy([0b11111110]);
        using var sixteen = GuardedMemory.Block.Copy(new byte[128]);
        IArrowArray sliced = ArrowArrayFactory.BuildArray(new ArrayData(Int64Type.Default, 8, 1, 8, [new ArrowBuffer(eight.Memory), new ArrowBuffer(sixteen.Memory)]));
        Assert.False(ArrowOrder.Columns([new OrderColumn(sliced)])[0].ByAddress);
    }

    [Fact]
    public void ViewsShorterThanTheirRows_OrWithDataThatHasNoAddress_AreReadThroughTheArray()
    {
        // Two rows said, and views of one.
        using var one = GuardedMemory.Block.Copy(new byte[16]);
        IArrowArray shortViews = ArrowArrayFactory.BuildArray(new ArrayData(StringViewType.Default, 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(one.Memory)]));
        Assert.False(ArrowOrder.Columns([new OrderColumn(shortViews)])[0].ByAddress);
        // The views in native memory, their data in managed memory that nothing holds in place: no row is read by address.
        byte[] views = new byte[32];
        for (int r = 0; r < 2; r++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(views.AsSpan(16 * r), 20 - 3 * r);
            BinaryPrimitives.WriteInt32LittleEndian(views.AsSpan(16 * r + 12), 3 * r);
        }
        using var native = GuardedMemory.Block.Copy(views);
        IArrowArray mixed = ArrowArrayFactory.BuildArray(new ArrayData(StringViewType.Default, 2, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(native.Memory), new ArrowBuffer("0123456789abcdefghij"u8.ToArray())]));
        ArrowOrder.Column column = ArrowOrder.Columns([new OrderColumn(mixed)])[0];
        Assert.False(column.ByAddress);
        Assert.Equal(-1, ArrowOrder.Compare(column, 0, column, 1, default)); // "0123…" before "3456…"
    }

    [Fact]
    public void ABufferThatStartsInsideItsNativeMemory_IsReadFromWhereItStarts()
    {
        // Three numbers in native memory, the array's buffer the last two of them.
        long[] numbers = [5, 1, 2];
        using var block = GuardedMemory.Block.Copy(MemoryMarshal.AsBytes(numbers.AsSpan()));
        IArrowArray array = ArrowArrayFactory.BuildArray(new ArrayData(Int64Type.Default, 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(block.Memory[8..])]));
        ArrowOrder.Column column = ArrowOrder.Columns([new OrderColumn(array)])[0];
        Assert.True(column.ByAddress);
        Assert.Equal(-1, ArrowOrder.Compare(column, 0, column, 1, default)); // 1 before 2, not 5 before 1
    }

    [Fact]
    public void AMergesKeys_AreReadByAddress_AndARowOutsideTheBatchIsRefused()
    {
        IArrowArray Longs(params long?[] rows)
        {
            var builder = new Int64Array.Builder();
            foreach (long? v in rows) _ = v is { } x ? builder.Append(x) : builder.AppendNull();
            return builder.Build(PooledArrowAllocator.Instance);
        }
        IArrowArray Texts(params string?[] rows)
        {
            var builder = new StringViewArray.Builder();
            foreach (string? v in rows) _ = v is null ? builder.AppendNull() : builder.Append(v);
            return builder.Build(PooledArrowAllocator.Instance);
        }
        using IArrowArray numbers = Longs(1, 1, null, 4), texts = Texts("a", "a longer string than a view holds", "b", null);
        MergeKeys keys = new([numbers, texts]), same = new([numbers, texts], plain: false);
        Assert.True(keys.ByAddress);
        SortKey[] order = [default, default];
        Assert.Equal(-1, keys.Compare(0, same, 1, order));
        Assert.True(keys.Ties(1, same, 1));
        Assert.True(keys.IsNull(2) && keys.IsNull(3) && !keys.IsNull(1));
        foreach (int outside in (int[])[4, -1, int.MaxValue])
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.IsNull(outside));
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.Compare(outside, same, 0, order));
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.Compare(0, same, outside, order));
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.Ties(outside, same, 0));
        }
        // Managed arrays: through the arrays without pins, by address with them.
        using Pins pins = new();
        IArrowArray managed = ArrowArrayFactory.BuildArray(new ArrayData(Int64Type.Default, 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(new byte[16])]));
        Assert.False(new MergeKeys([managed]).ByAddress);
        Assert.True(new MergeKeys([managed], pins: pins).ByAddress);
    }
}
