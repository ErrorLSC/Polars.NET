using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Arrow.Builders;
using static Sazanami.Tests.FilterTestData;

namespace Sazanami.Tests;

/// <summary><see cref="ArrowFilter"/> against a model gather, and the lifetime of the memory it shares.</summary>
public class ArrowFilterTests
{
    private static ulong[] RandomMask(Random random, int length)
    {
        var mask = new ulong[Masks.Words(length) + 1];
        int shape = random.Next(7);
        bool inRun = random.Next(2) == 0;
        for (int i = 0; i < length; i++)
        {
            bool set = shape switch
            {
                0 => false,
                1 => true,
                2 => random.Next(100) == 0,
                3 => random.Next(10) == 0,
                4 => random.Next(2) == 0,
                5 => random.Next(20) != 0,
                _ => (inRun ^= random.Next(40) == 0),
            };
            if (set) mask[i >> 6] |= 1UL << (i & 63);
        }
        // Bits past the array's rows are ignored.
        mask[^1] = ulong.MaxValue;
        if (length % 64 != 0) mask[length >> 6] |= ~Masks.LastWord(length);
        return mask;
    }

    private static bool SameValue(object? a, object? b) =>
        a is null || b is null ? a is null && b is null
        : a is double x && b is double y ? BitConverter.DoubleToInt64Bits(x) == BitConverter.DoubleToInt64Bits(y) || double.IsNaN(x) && double.IsNaN(y)
        : Compare(a, b) == 0;

    /// <summary>
    /// Leaves blocks of the native pool of the sizes a filter of <paramref name="length"/> rows takes full of 0xA5:
    /// output buffers are not zeroed, so a byte a kernel leaves unwritten shows as garbage.
    /// </summary>
    private static unsafe void Dirty(int length)
    {
        long[] sizes = [8, Masks.Words(length) * 8L, length + 1L, 2L * length, 4L * (length + 1), 8L * (length + 1), 16L * length, 32L * length, 64L * length];
        var blocks = new nint[sizes.Length];
        for (int i = 0; i < sizes.Length; i++)
        {
            byte* p = Kaminari.Sazanami.Buffers.NativeMemoryPool.Alloc(Math.Max(8, sizes[i]));
            new Span<byte>(p, (int)Math.Max(8, sizes[i])).Fill(0xA5);
            blocks[i] = (nint)p;
        }
        foreach (nint p in blocks) Kaminari.Sazanami.Buffers.NativeMemoryPool.Free((void*)p);
    }

    [Fact]
    public void RandomArrays_KeepTheSelectedRows()
    {
        var random = new Random(1114);
        int[] lengths = [0, 1, 5, 63, 64, 65, 128, 129, 300, 1000, 5000, 65536];
        for (int round = 0; round < 1200; round++)
        {
            ColumnKind kind = Kinds[random.Next(Kinds.Length)];
            int length = lengths[random.Next(lengths.Length)];
            int offset = random.Next(3) == 0 ? random.Next(1, 70) : 0;
            double nulls = random.Next(3) switch { 0 => 0, 1 => 0.1, _ => 0.6 };
            object?[] values = Values(random, kind, length + offset, nulls);
            IArrowArray whole = random.Next(5) switch
            {
                0 when kind.Dictionaries => BuildDictionary(random, kind, values),
                0 or 1 or 2 => BuildNative(kind, values),
                _ => Build(random, kind, values),
            };
            IArrowArray array = offset == 0 ? whole : ArrowArrayFactory.Slice(whole, offset, length);
            ulong[] mask = RandomMask(random, length);
            bool? share = random.Next(3) switch { 0 => true, 1 => false, _ => null };
            Dirty(length);
            using IArrowArray filtered = ArrowFilter.Filter(array, mask, share);
            int[] kept = [.. Enumerable.Range(0, length).Where(i => (mask[i >> 6] >> (i & 63) & 1) != 0)];
            string where = $"round {round}: {kind} length {length} offset {offset} kept {kept.Length}";
            Assert.True(kept.Length == filtered.Length, where);
            Assert.Equal(filtered.NullCount, Enumerable.Range(0, filtered.Length).Count(filtered.IsNull));
            if (filtered.NullCount == 0) Assert.True(filtered.Data.Buffers[0].IsEmpty, $"{where}: a validity buffer without nulls");
            // The validity's bits past the last row are clear (its buffers are not zeroed first).
            else if (filtered.Length % 8 != 0) Assert.True(filtered.Data.Buffers[0].Span[filtered.Length / 8] >> (filtered.Length % 8) == 0, $"{where}: validity bits past the last row");
            for (int j = 0; j < kept.Length; j++)
            {
                object? want = values[offset + kept[j]], got = Read(kind, filtered, j);
                Assert.True(SameValue(want, got), $"{where}: row {j} (from {kept[j]})");
                // A null view of a copy points nowhere (the input's may point into buffers the copy lacks).
                if (filtered is BinaryViewArray && share == false && want is null)
                    Assert.True(filtered.Data.Buffers[1].Span.Slice((filtered.Data.Offset + j) * 16, 16).IndexOfAnyExcept((byte)0) < 0, $"{where}: null view {j}");
            }
            whole.Dispose();
        }
    }

    private static unsafe nint Address(ArrowBuffer buffer) =>
        (nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(buffer.Span));

    private static NativeMemoryOwner Owner(ArrowBuffer buffer) =>
        MemoryMarshal.TryGetMemoryManager(buffer.Memory, out NativeBufferMemory? manager) ? manager.Owner : throw new InvalidOperationException("Not native.");

    private static object?[] LongStrings(int n) =>
        [.. Enumerable.Range(0, n).Select(i => i % 5 == 4 ? null : (object)Encoding.UTF8.GetBytes(i % 2 == 0 ? $"s{i}" : $"a long value number {i}"))];

    [Fact]
    public void Views_ShareTheirDataWhenDenseAndCopyWhenSparse()
    {
        ColumnKind kind = Kinds.Single(k => k.Name == "view");
        object?[] values = LongStrings(1000);
        using IArrowArray source = BuildNative(kind, values);
        nint data = Address(source.Data.Buffers[2]);

        ulong[] dense = new ulong[Masks.Words(1000)];
        Masks.Fill(dense, 1000, true);
        dense[0] = ~1UL; // all rows but the first
        using (IArrowArray shared = ArrowFilter.Filter(source, dense))
        {
            Assert.Equal(source.Data.Buffers.Length, shared.Data.Buffers.Length);
            Assert.Equal(data, Address(shared.Data.Buffers[2]));
            Assert.Same(Owner(source.Data.Buffers[2]), Owner(shared.Data.Buffers[2]));
        }

        ulong[] sparse = new ulong[Masks.Words(1000)];
        sparse[3] = 0b1010;
        using (IArrowArray copied = ArrowFilter.Filter(source, sparse))
        {
            Assert.Equal(2, copied.Length);
            Assert.NotEqual(data, Address(copied.Data.Buffers[2]));
            Assert.Equal(((BinaryViewArray)source).GetBytes(193).ToArray(), ((BinaryViewArray)copied).GetBytes(0).ToArray());
        }

        // Forced either way; values from managed memory are always copied.
        using (IArrowArray forced = ArrowFilter.Filter(source, sparse, shareViewData: true)) Assert.Equal(data, Address(forced.Data.Buffers[2]));
        using (IArrowArray forced = ArrowFilter.Filter(source, dense, shareViewData: false)) Assert.NotEqual(data, Address(forced.Data.Buffers[2]));
        IArrowArray managed = Build(new Random(3), kind, values);
        using IArrowArray fromManaged = ArrowFilter.Filter(managed, dense, shareViewData: true);
        Assert.Equal(1, fromManaged.Data.Buffers.Length - 2); // the kept long values, put together
        for (int i = 0; i < fromManaged.Length; i++)
            Assert.True(SameValue(values[i + 1], Read(kind, fromManaged, i)));
    }

    [Fact]
    public void SharedViews_KeepOnlyTheBuffersTheyName()
    {
        using IArrowArray source = ArrowTakeTests.ManyBufferViews(500, 40);
        ulong[] mask = new ulong[Masks.Words(500)];
        foreach (int row in (int[])[1, 2, 4, 41, 81]) mask[row >> 6] |= 1UL << (row & 63); // buffers 1, 2, 1, 1 and a null
        using var kept = (StringViewArray)ArrowFilter.Filter(source, mask, shareViewData: true);
        Assert.Equal(2 + 2, kept.Data.Buffers.Length);
        Assert.Equal(["value 1, a long one", "value 2, a long one", null, "value 41, a long one", "value 81, a long one"],
            Enumerable.Range(0, 5).Select(j => kept.IsNull(j) ? null : kept.GetString(j)));
    }

    [Fact]
    public void SharedMemory_LivesUntilTheLastArrayIsDisposed()
    {
        ColumnKind kind = Kinds.Single(k => k.Name == "view");
        object?[] values = LongStrings(200);
        IArrowArray source = BuildNative(kind, values);
        NativeMemoryOwner owner = Owner(source.Data.Buffers[2]);
        ulong[] all = new ulong[Masks.Words(200)];
        Masks.Fill(all, 200, true);
        IArrowArray filtered = ArrowFilter.Filter(source, all, shareViewData: true);
        source.Dispose();
        Assert.False(owner.IsFreed);
        for (int i = 0; i < 200; i++) Assert.True(SameValue(values[i], Read(kind, filtered, i)), $"row {i}");
        filtered.Dispose();
        Assert.True(owner.IsFreed);
    }

    private static readonly string[] Entries = ["x", "yy", "zzz"];

    [Fact]
    public void Dictionaries_AreSharedFromNativeMemory()
    {
        using var builder = new NativeDictionaryBuilder(new DictionaryType(Int32Type.Default, StringType.Default, false));
        foreach (string s in Entries) builder.Entries.Append(Encoding.UTF8.GetBytes(s));
        for (int i = 0; i < 100; i++)
        {
            if (i % 7 == 0) builder.AppendNull();
            else builder.Append(i % 3);
        }
        IArrowArray source = builder.ExportArray();
        NativeMemoryOwner owner = Owner(source.Data.Dictionary!.Buffers[2]);
        var mask = new ulong[2];
        mask[0] = 0xF0F0F0F0F0F0F0F0;
        mask[1] = 0b111;
        var filtered = (DictionaryArray)ArrowFilter.Filter(source, mask);
        Assert.Equal(Address(source.Data.Dictionary.Buffers[2]), Address(filtered.Data.Dictionary!.Buffers[2]));
        source.Dispose();
        Assert.False(owner.IsFreed);
        int[] kept = [.. Enumerable.Range(0, 100).Where(i => (mask[i >> 6] >> (i & 63) & 1) != 0)];
        Assert.Equal(kept.Length, filtered.Length);
        var strings = (StringArray)filtered.Dictionary;
        for (int j = 0; j < kept.Length; j++)
        {
            int i = kept[j];
            if (i % 7 == 0) Assert.True(filtered.IsNull(j));
            else Assert.Equal(Entries[i % 3], strings.GetString(((Int32Array)filtered.Indices).GetValue(j)!.Value));
        }
        filtered.Dispose();
        Assert.True(owner.IsFreed);
    }

    [Fact]
    public void Dictionaries_FromManagedMemoryAreCopied()
    {
        IArrowArray dictionary = Build(new Random(5), Kinds.Single(k => k.Name == "utf8"), ["a"u8.ToArray(), null, "b"u8.ToArray()]);
        var data = new ArrayData(new DictionaryType(Int16Type.Default, StringType.Default, false), 3, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes<short>([2, 1, 0]).ToArray())], [], dictionary.Data);
        using var filtered = (DictionaryArray)ArrowFilter.Filter(ArrowArrayFactory.BuildArray(data), [0b101]);
        Assert.Equal(2, filtered.Length);
        Assert.Equal([(short)2, (short)0], ((Int16Array)filtered.Indices).Values.ToArray());
        Assert.True(filtered.Dictionary.IsNull(1));
        Assert.Equal("b", ((StringArray)filtered.Dictionary).GetString(2));
    }

    [Fact]
    public void NullAndNestedArrays()
    {
        using IArrowArray nulls = ArrowFilter.Filter(new NullArray(100), [0b1011, 0]);
        Assert.Equal(3, nulls.Length);
        Assert.IsType<NullArray>(nulls);
        var list = new ListArray.Builder(Int32Type.Default);
        list.Append();
        list.Append();
        using IArrowArray lists = ArrowFilter.Filter(list.Build(), [1]); // nested arrays filter too (see below)
        Assert.Equal(1, lists.Length);
        Assert.Throws<ArgumentException>(() => ArrowFilter.Filter(new NullArray(100), [1]));
        // A null child of a struct (a JSON field that only ever held nulls) and of a list.
        var withNull = new StructType([new Field("a", Int32Type.Default, true), new Field("n", NullType.Default, true)]);
        using IArrowArray structs = ArrowFilter.Filter(new StructArray(withNull, 100, [new Int32Array.Builder().AppendRange(Enumerable.Range(0, 100)).Build(), new NullArray(100)], ArrowBuffer.Empty, 0), [0b1011, 0]);
        Assert.Equal(3, structs.Length);
        Assert.Equal(3, ((StructArray)structs).Fields[1].Length);
        Assert.Equal(3, ((Int32Array)((StructArray)structs).Fields[0]).GetValue(2));
        var nullList = new ListArray(new ListType(new Field("item", NullType.Default, true)), 2, new ArrowBuffer.Builder<int>().Append(0).Append(2).Append(5).Build(), new NullArray(5), ArrowBuffer.Empty, 0);
        using IArrowArray nullLists = ArrowFilter.Filter(nullList, [0b10]);
        Assert.Equal(3, ((ListArray)nullLists).Values.Length);
    }

    [Fact]
    public void NestedArrays_KeepTheSelectedRows_AndTheirElements()
    {
        var random = new Random(1116);
        var type = new StructType(
        [
            new Field("a", Int32Type.Default, true),
            new Field("l", new ListType(new Field("item", StringType.Default, true)), true),
            new Field("m", new MapType(StringType.Default, Int64Type.Default), true),
            new Field("f", new FixedSizeListType(new Field("item", Int16Type.Default, true), 2), true),
        ]);
        foreach (int length in (int[])[0, 1, 5, 64, 65, 200])
        {
            for (int round = 0; round < 8; round++)
            {
                var a = new Int32Array.Builder();
                var lists = new ListArray.Builder(StringType.Default);
                var maps = new MapArray.Builder(new MapType(StringType.Default, Int64Type.Default));
                var fixedValues = new Int16Array.Builder();
                var validity = new byte[(length + 7) / 8];
                var fixedValidity = new byte[(length + 7) / 8];
                for (int i = 0; i < length; i++)
                {
                    bool valid = random.Next(6) != 0;
                    if (valid) validity[i / 8] |= (byte)(1 << (i % 8));
                    a.Append(random.Next(4) == 0 ? null : i);
                    if (random.Next(5) == 0) lists.AppendNull();
                    else
                    {
                        lists.Append();
                        int n = random.Next(4);
                        for (int k = 0; k < n; k++) ((StringArray.Builder)lists.ValueBuilder).Append(random.Next(5) == 0 ? null : $"v{i}.{k}");
                    }
                    if (random.Next(5) == 0) maps.AppendNull();
                    else
                    {
                        maps.Append();
                        int n = random.Next(3);
                        for (int k = 0; k < n; k++)
                        {
                            ((StringArray.Builder)maps.KeyBuilder).Append($"k{k}");
                            ((Int64Array.Builder)maps.ValueBuilder).Append(i * 10L + k);
                        }
                    }
                    if (random.Next(5) != 0) fixedValidity[i / 8] |= (byte)(1 << (i % 8));
                    fixedValues.Append((short)i).Append((short)-i);
                }
                var fixedList = new FixedSizeListArray(new FixedSizeListType(new Field("item", Int16Type.Default, true), 2), length, fixedValues.Build(),
                    new ArrowBuffer(fixedValidity), -1);
                IArrowArray[] children = [a.Build(), lists.Build(), maps.Build(), fixedList];
                IArrowArray whole = new StructArray(type, length, children, new ArrowBuffer(validity), -1);
                int offset = length > 2 && random.Next(2) == 0 ? random.Next(1, 3) : 0;
                IArrowArray array = ArrowArrayFactory.Slice(whole, offset, length - offset);
                ulong[] mask = RandomMask(random, array.Length);
                using IArrowArray filtered = ArrowFilter.Filter(array, mask);
                string[] expected = [.. Enumerable.Range(0, array.Length).Where(i => (mask[i >> 6] >> (i & 63) & 1) != 0).Select(i => Render(array, i))];
                Assert.Equal(expected, Enumerable.Range(0, filtered.Length).Select(i => Render(filtered, i)));
            }
        }
    }

    [Fact]
    public void LargeOffsets_KeepTheSelectedRows()
    {
        var random = new Random(1121);
        foreach (int length in (int[])[0, 1, 64, 65, 300])
        {
            foreach ((string name, IArrowType type) in (ReadOnlySpan<(string, IArrowType)>)[("utf8", LargeStringType.Default), ("binary", LargeBinaryType.Default)])
            {
                ColumnKind kind = Kinds.Single(k => k.Name == name);
                object?[] values = Values(random, kind, length, 0.3);
                IArrowArray array = ArrowTakeTests.ToLarge(Build(random, kind, values), type);
                ulong[] mask = RandomMask(random, length);
                using var filtered = (LargeBinaryArray)ArrowFilter.Filter(array, mask);
                object?[] expected = [.. Enumerable.Range(0, length).Where(i => (mask[i >> 6] >> (i & 63) & 1) != 0).Select(i => values[i])];
                Assert.Equal(expected.Length, filtered.Length);
                for (int j = 0; j < expected.Length; j++)
                    Assert.True(SameValue(expected[j], filtered.IsNull(j) ? null : filtered.GetBytes(j).ToArray()), $"{name} length {length} row {j}");
            }
            // Structs of every nested layout, a large list among them.
            IArrowArray nested = ArrowTakeTests.Nested(random, length);
            ulong[] rows = RandomMask(random, length);
            using IArrowArray kept = ArrowFilter.Filter(nested, rows);
            Assert.Equal(Enumerable.Range(0, length).Where(i => (rows[i >> 6] >> (i & 63) & 1) != 0).Select(i => ArrowTakeTests.Render(nested, i)),
                Enumerable.Range(0, kept.Length).Select(i => ArrowTakeTests.Render(kept, i)));
        }
    }

    /// <summary>A row of any array as text (nested values included).</summary>
    private static string Render(IArrowArray array, int i)
    {
        if (array.IsNull(i)) return "null";
        return array switch
        {
            StructArray s => "{" + string.Join(",", s.Fields.Select(f => Render(f, i))) + "}",
            MapArray m => "{" + string.Join(",", Enumerable.Range(m.ValueOffsets[i], m.GetValueLength(i)).Select(j => $"{Render(m.Keys, j)}:{Render(m.Values, j)}")) + "}",
            ListArray l => "[" + string.Join(",", Enumerable.Range(l.ValueOffsets[i], l.GetValueLength(i)).Select(j => Render(l.Values, j))) + "]",
            FixedSizeListArray f => "[" + Render(f.Values, 2 * (f.Offset + i)) + "," + Render(f.Values, 2 * (f.Offset + i) + 1) + "]",
            StringArray s => s.GetString(i),
            Int16Array x => x.GetValue(i).ToString()!,
            Int32Array x => x.GetValue(i).ToString()!,
            Int64Array x => x.GetValue(i).ToString()!,
            _ => throw new NotSupportedException(array.GetType().Name),
        };
    }
}
