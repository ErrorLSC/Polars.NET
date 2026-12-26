using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Grouping;
using Polars.TestSupport;
using static Polars.TestSupport.NestedArrays;

namespace Sazanami.Tests;

/// <summary>
/// Lists, maps and structs as keys (<see cref="NestedKeys"/>): against a comparer written here over the values as plain
/// objects, by the rule of SEMANTICS.md ("Lists, structs and maps as values"), the bytes of two values compare as the
/// values do, are the same exactly when <see cref="NestedBlocks.Same"/> says so, and then the hashes are; the bytes read
/// back are the value; <see cref="KeyGroups"/> groups by them.
/// </summary>
public unsafe class NestedKeyTests
{
    // ---- Arrays of chosen values.

    private static IArrowArray Build(IArrowType type, IReadOnlyList<object?> values)
    {
        ArrowBuffer Validity(out int nulls)
        {
            byte[] bits = new byte[(values.Count + 7) / 8];
            nulls = 0;
            for (int i = 0; i < values.Count; i++)
            {
                if (values[i] is null) nulls++;
                else bits[i >> 3] |= (byte)(1 << (i & 7));
            }
            return new ArrowBuffer(bits);
        }

        switch (type)
        {
            case ListType list:
            {
                int[] offsets = new int[values.Count + 1];
                List<object?> items = [];
                for (int i = 0; i < values.Count; i++)
                {
                    if (values[i] is object?[] row) items.AddRange(row);
                    offsets[i + 1] = items.Count;
                }
                ArrowBuffer validity = Validity(out int nulls);
                return ArrowArrayFactory.BuildArray(new ArrayData(type, values.Count, nulls, 0, [validity, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())], [Build(list.ValueDataType, items).Data]));
            }
            case StructType fields:
            {
                IArrowArray[] children = [.. fields.Fields.Select((f, at) => Build(f.DataType, [.. values.Select(v => (v as object?[])?[at])]))];
                ArrowBuffer validity = Validity(out int nulls);
                return new StructArray(fields, values.Count, children, validity, nulls);
            }
            case BooleanType:
            {
                var b = new BooleanArray.Builder();
                foreach (object? v in values) _ = v is bool x ? b.Append(x) : b.AppendNull();
                return b.Build();
            }
            case DoubleType:
            {
                var b = new DoubleArray.Builder();
                foreach (object? v in values) _ = v is double x ? b.Append(x) : b.AppendNull();
                return b.Build();
            }
            case FloatType:
            {
                var b = new FloatArray.Builder();
                foreach (object? v in values) _ = v is float x ? b.Append(x) : b.AppendNull();
                return b.Build();
            }
            case StringType:
            {
                var b = new StringArray.Builder();
                foreach (object? v in values) _ = v is byte[] x ? b.Append(Encoding.UTF8.GetString(x)) : b.AppendNull();
                return b.Build();
            }
            case StringViewType:
            {
                var b = new StringViewArray.Builder();
                foreach (object? v in values) _ = v is byte[] x ? b.Append(Encoding.UTF8.GetString(x)) : b.AppendNull();
                return b.Build();
            }
            case Int8Type:
            {
                var b = new Int8Array.Builder();
                foreach (object? v in values) _ = v is sbyte x ? b.Append(x) : b.AppendNull();
                return b.Build();
            }
            case Int32Type:
            {
                var b = new Int32Array.Builder();
                foreach (object? v in values) _ = v is int x ? b.Append(x) : b.AppendNull();
                return b.Build();
            }
            case UInt64Type:
            {
                var b = new UInt64Array.Builder();
                foreach (object? v in values) _ = v is ulong x ? b.Append(x) : b.AppendNull();
                return b.Build();
            }
            case Decimal128Type d:
            {
                var b = new Decimal128Array.Builder(d);
                foreach (object? v in values) _ = v is decimal x ? b.Append(x) : b.AppendNull();
                return b.Build();
            }
            default:
                throw new NotSupportedException(type.Name);
        }
    }

    private static byte[] T(string text) => Encoding.UTF8.GetBytes(text);

    private static object?[] L(params object?[] items) => items;

    private const string Long = "a text that no view holds in itself";

    /// <summary>Values at the edges of the rule, each twice.</summary>
    private static readonly (IArrowType Type, object?[] Values)[] Edges =
    [
        (new ListType(DoubleType.Default),
        [
            null, L(), L([null]), L(0.0), L(-0.0), L(double.NaN), L(BitConverter.Int64BitsToDouble(0x7FF8_0000_0000_0001)), L(BitConverter.Int64BitsToDouble(unchecked((long)0xFFF8_0000_0000_0000))),
            L(double.PositiveInfinity), L(double.NegativeInfinity), L(1.5), L(1.5, null), L(1.5, 0.0), L(null, 1.5), L(-1.5), L(double.MaxValue), L(double.MinValue), L(double.Epsilon), L(-double.Epsilon), L(1.5, 1.5),
        ]),
        (new ListType(FloatType.Default), [null, L(), L(0f), L(-0f), L(float.NaN), L(float.PositiveInfinity), L(float.NegativeInfinity), L(1.5f), L(-1.5f), L(float.MaxValue), L(float.MinValue), L([null])]),
        (new ListType(StringType.Default),
        [
            null, L(), L(T("")), L(T("a")), L(T("a\0")), L(T("a\0b")), L(T("a"), T("b")), L(T("ab")), L([null]), L(T("a"), null), L(T(Long)), L(T(Long + "\0")), L(T(Long + "\0\0z")), L(T("\0")), L(T("\0\0")),
            L(T("\u0001")), L(T(""), T("")), L(T("twelve bytes")), L(T("thirteen byte")), L(T("ÿ")), L(T("a"), T("")),
        ]),
        (new ListType(StringViewType.Default), [null, L(), L(T("")), L(T("a\0")), L(T("a")), L(T(Long)), L(T(Long + "\0")), L(T(Long), null), L(T("\0")), L(T("twelve bytes")), L(T("twelve byte\0"))]),
        (new ListType(new ListType(Int32Type.Default)),
        [
            null, L(), L([null]), L([L()]), L(L(), L()), L([L([null])]), L([L(1)]), L(L(1), L()), L([L(1, 2)]), L(L(1), L(2)), L([L(-1)]), L([L(int.MinValue)]), L([L(int.MaxValue)]), L(null, L(1)), L(L(), null),
        ]),
        (new StructType([new Field("a", Int32Type.Default, true), new Field("s", new StructType([new Field("b", BooleanType.Default, true)]), true)]),
        [
            null, L(null, null), L(null, L([null])), L(1, null), L(1, L([null])), L(1, L(false)), L(1, L(true)), L(-1, L(true)), L(0, L(false)), L(null, L(true)),
        ]),
        (new ListType(Int8Type.Default), [L((sbyte)-1), L((sbyte)0), L((sbyte)1), L(sbyte.MaxValue), L(sbyte.MinValue), L(), null, L((sbyte)1, (sbyte)-1)]),
        (new ListType(UInt64Type.Default), [L(0UL), L(1UL), L(ulong.MaxValue), L(1UL << 63), L((1UL << 63) - 1), L(), L([null])]),
        (new ListType(new Decimal128Type(38, 2)), [L(0m), L(-1.5m), L(1.5m), L(79228162514264337593543950.33m), L(-79228162514264337593543950.33m), L(0.01m), L(-0.01m), L([null]), L()]),
        (new ListType(BooleanType.Default), [L(), L(true), L(false), L([null]), L(false, true), L(true, false), L(false, false), null]),
    ];

    private static IEnumerable<(IArrowType Type, IArrowArray Array)> Arrays(Random random)
    {
        foreach (var (type, values) in Edges)
        {
            object?[] twice = [.. values, .. values];
            random.Shuffle(twice);
            yield return (type, Build(type, twice));
        }
        foreach (IArrowType type in NestedArrays.Types)
        {
            IArrowArray made = NestedArrays.Make(random, type, 150);
            using (made) yield return (type, ArrowArrayFactory.Slice(made, 30, 110)); // cut out of a longer one
        }
    }

    /// <summary>Lets go of an array's buffers before the array goes, also when a check fails in between.</summary>
    private readonly struct Opened(ArrowBlocks blocks, IArrowArray array) : IDisposable
    {
        public void Dispose()
        {
            blocks.Close();
            array.Dispose();
        }
    }

    private static byte[] Bytes(in ColumnBlock block, int row, NativeArray<byte> room)
    {
        int end = NestedKeys.Encode(block, row, room, 3); // behind bytes of others
        return room.AsSpan(3, end - 3).ToArray();
    }

    [Fact]
    public void BytesHashesAndSame_AgreeWithTheRule()
    {
        var random = new Random(20261227);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        using var room = new NativeArray<byte>(16);
        int ties = 0, ordered = 0;
        foreach (var (type, array) in Arrays(random))
        {
            using (new Opened(blocks, array))
            {
                scratch.Reset();
                blocks.Open([array], views: true);
                // Two blocks of the same rows: one whole, one that starts later.
                int skip = array.Length / 3;
                ColumnBlock whole = blocks.Block(0, 0, array.Length, scratch), tail = blocks.Block(0, skip, array.Length - skip, scratch);
                object?[] models = [.. Enumerable.Range(0, array.Length).Select(i => Model(array, i))];
                byte[]?[] bytes = [.. models.Select((m, i) => m is null ? null : Bytes(whole, i, room))];
                for (int i = 0; i < array.Length; i++)
                {
                    if (models[i] is null) continue;
                    // The same value read from a block that starts elsewhere: the same bytes and hash.
                    if (i >= skip)
                    {
                        Assert.Equal(bytes[i], Bytes(tail, i - skip, room));
                        Assert.Equal(NestedKeys.Hash(whole, i), NestedKeys.Hash(tail, i - skip));
                    }
                    for (int j = 0; j < array.Length; j++)
                    {
                        if (models[j] is null) continue;
                        int wanted = Compare(models[i], models[j]), got = Math.Sign(bytes[i].AsSpan().SequenceCompareTo(bytes[j]));
                        string what = $"{type.Name}: {NestedArrays.Render(array, i)} and {NestedArrays.Render(array, j)}";
                        Assert.True(wanted == got, $"{what}: the bytes compare {got}, the values {wanted}");
                        Assert.True(NestedBlocks.Same(whole, i, whole, j) == (wanted == 0), $"{what}: Same");
                        Assert.True(NestedKeys.Matches(bytes[j], whole, i) == (wanted == 0), $"{what}: Matches");
                        if (wanted == 0) Assert.True(NestedKeys.Hash(whole, i) == NestedKeys.Hash(whole, j), $"{what}: hashes");
                        if (i != j) _ = wanted == 0 ? ties++ : ordered++;
                    }
                    // Bytes cut short or with more behind them are those of no value.
                    Assert.False(NestedKeys.Matches(bytes[i].AsSpan(0, bytes[i]!.Length - 1), whole, i));
                    Assert.False(NestedKeys.Matches([.. bytes[i]!, 0], whole, i));
                }
            }
        }
        Assert.True(ties > 500 && ordered > 50_000, $"{ties} ties, {ordered} pairs in order");
    }

    [Fact]
    public void BytesReadBack_AreTheValues()
    {
        var random = new Random(7);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        using var room = new NativeArray<byte>(16);
        using var again = new NativeArray<byte>(16);
        foreach (var (type, array) in Arrays(random))
        {
            using (new Opened(blocks, array))
            {
                scratch.Reset();
                blocks.Open([array], views: true);
                ColumnBlock whole = blocks.Block(0, 0, array.Length, scratch);
                int[] offsets = new int[array.Length + 1];
                byte[] nulls = new byte[array.Length];
                for (int i = 0; i < array.Length; i++)
                {
                    nulls[i] = array.IsNull(i) ? (byte)1 : (byte)0;
                    offsets[i + 1] = array.IsNull(i) ? offsets[i] : NestedKeys.Encode(whole, i, room, offsets[i]);
                }
                // Some of them, from anywhere.
                int from = random.Next(array.Length), count = random.Next(array.Length - from + 1);
                ColumnBlock back = NestedKeys.Decode(room.AsSpan(0, offsets[^1]), offsets.AsSpan(from, count + 1), nulls.AsSpan(from, count), type, scratch);
                Assert.Equal(count, back.Length);
                using var appender = new BlockAppender(new Schema([new Field("v", type, true)], null));
                appender.Append([back], count, scratch);
                using RecordBatch batch = appender.Take();
                for (int i = 0; i < count; i++)
                {
                    Assert.True(Compare(Model(array, from + i), Model(batch.Column(0), i)) == 0, $"{type.Name}: {NestedArrays.Render(batch.Column(0), i)}, not {NestedArrays.Render(array, from + i)}");
                    // And written again, the same bytes.
                    if (nulls[from + i] == 0) Assert.Equal(room.AsSpan(offsets[from + i], offsets[from + i + 1] - offsets[from + i]).ToArray(), Bytes(back, i, again));
                }
            }
        }
        // Bytes of another type, or cut short, are refused by name.
        Assert.Throws<InvalidDataException>(() => NestedKeys.Decode([2, 0x80], [0, 2], [0], new ListType(Int32Type.Default), scratch));
        Assert.Throws<InvalidDataException>(() => NestedKeys.Decode([7], [0, 1], [0], new ListType(Int32Type.Default), scratch));
        Assert.Throws<InvalidDataException>(() => NestedKeys.Decode([0, 0], [0, 2], [0], new ListType(Int32Type.Default), scratch));
        Assert.Throws<InvalidDataException>(() => NestedKeys.Decode([2, (byte)'a', 0], [0, 3], [0], new ListType(StringType.Default), scratch));
    }

    /// <summary>An array written by several threads, each a run of its rows: every row has its bytes, a null row none, whatever the threads.</summary>
    [Fact]
    public void ArraysWrittenByThreads_HoldEachRowsBytes()
    {
        var random = new Random(3);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        using var room = new NativeArray<byte>(16);
        foreach (IArrowType type in (IArrowType[])[NestedArrays.Types[0], NestedArrays.Types[4], NestedArrays.Types[8]])
        {
            using IArrowArray made = NestedArrays.Make(random, type, 330);
            using IArrowArray array = ArrowArrayFactory.Slice(made, 11, 300);
            blocks.Open([array], views: true);
            ColumnBlock whole = blocks.Block(0, 0, array.Length, scratch);
            foreach (int threads in (int[])[1, 3, 16])
            {
                using var bytes = (BinaryArray)NestedKeys.Encoded(array, threads, partRows: 40); // 1, 3 and 7 parts
                Assert.Equal(array.Length, bytes.Length);
                for (int i = 0; i < array.Length; i++)
                {
                    Assert.Equal(array.IsNull(i), bytes.IsNull(i));
                    if (!array.IsNull(i) && !bytes.GetBytes(i).SequenceEqual(Bytes(whole, i, room))) Assert.Fail($"{type.Name}, {threads} threads: row {i}");
                }
            }
            blocks.Close();
            scratch.Reset();
        }
    }

    /// <summary>Rows are grouped by such keys as the rule says, a null with a null (a block of nulls alone too); the keys read back are the groups' values; tables merge by them.</summary>
    [Fact]
    public void RowsAreGroupedByTheirValues()
    {
        var random = new Random(11);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        foreach (var (type, array) in Arrays(random))
        {
            using (new Opened(blocks, array))
            {
                blocks.Open([array], views: true);
                object?[] models = [.. Enumerable.Range(0, array.Length).Select(i => Model(array, i))];
                using var groups = new KeyGroups(1);
                using var other = new KeyGroups(1);
                int[] group = new int[array.Length + 5];
                for (int start = 0; start < array.Length;)
                {
                    int n = random.Next(1, array.Length - start + 1);
                    scratch.Reset();
                    groups.Assign([blocks.Block(0, start, n, scratch)], [type], group.AsSpan(start, n), scratch);
                    start += n;
                }
                // Rows that are all null come as a block of nulls too.
                scratch.Reset();
                groups.Assign([ColumnBlock.Nulls(5)], [type], group.AsSpan(array.Length, 5), scratch);
                object?[] keys = new object?[groups.Count];
                bool[] seen = new bool[groups.Count];
                for (int i = 0; i < group.Length; i++)
                {
                    object? model = i < array.Length ? models[i] : null;
                    if (!seen[group[i]]) (seen[group[i]], keys[group[i]]) = (true, model);
                    Assert.True(Compare(keys[group[i]], model) == 0, $"{type.Name}: row {i} in the group of another value");
                }
                // No two groups of one value.
                for (int g = 0; g < keys.Length; g++)
                {
                    for (int h = g + 1; h < keys.Length; h++) Assert.True(Compare(keys[g], keys[h]) != 0, $"{type.Name}: groups {g} and {h} of one value");
                }
                // The keys read back, some at a time.
                using (var appender = new BlockAppender(new Schema([new Field("v", type, true)], null)))
                {
                    for (int first = 0; first < groups.Count;)
                    {
                        int n = random.Next(1, groups.Count - first + 1);
                        scratch.Reset();
                        appender.Append([groups.Keys(0, first, n, StorageTypes.Carried(type)!.Value, scratch)], n, scratch);
                        first += n;
                    }
                    using RecordBatch batch = appender.Take();
                    for (int g = 0; g < keys.Length; g++) Assert.True(Compare(keys[g], Model(batch.Column(0), g)) == 0, $"{type.Name}: key {g} read back as {NestedArrays.Render(batch.Column(0), g)}");
                }
                // Another table of the rows backwards takes these keys in: each finds its own.
                scratch.Reset();
                int[] rows = [.. Enumerable.Range(0, array.Length).Reverse()], theirs = new int[array.Length], merged = new int[groups.Count];
                fixed (int* at = rows) other.Assign([BlockKernels.Take(blocks.Block(0, 0, array.Length, scratch), at, rows.Length, false, scratch)], [type], theirs, scratch);
                int before = other.Count;
                other.Merge(groups, merged);
                Assert.Equal(before + (models.Contains(null) ? 0 : 1), other.Count); // the null of the block of nulls alone is new, if any
                for (int i = 0; i < array.Length; i++) Assert.Equal(theirs[i], merged[group[rows[i]]]);
            }
        }
    }
}
