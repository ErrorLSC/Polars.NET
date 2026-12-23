using System.Buffers;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Ordering;
using Kaminari.Sazanami.Windowing;

namespace Sazanami.Tests;

/// <summary>The order of rows by packed keys against a comparison of every value (<see cref="ArrowOrder.Compare(ReadOnlySpan{OrderColumn}, int, ReadOnlySpan{OrderColumn}, int, ReadOnlySpan{SortKey}, out int)"/>).</summary>
public sealed class RowSortTests
{
    private sealed record Kind(IArrowType Type, Func<Random, int, object> Draw, Action<NativeColumnBuilder, object> Append);

    private static void Number<T>(NativeColumnBuilder b, object v) where T : unmanaged => ((NativeFixedWidthBuilder<T>)b).Append((T)v);

    private static void Text(NativeColumnBuilder b, object v) => ((NativeBinaryViewBuilder)b).Append((byte[])v);

    private static byte[] Utf8(string text) => System.Text.Encoding.UTF8.GetBytes(text);

    // Drawn with a number of the round, so that a column is of one sort: a small range, a large one, few values.
    private static readonly Kind[] Kinds =
    [
        new(Int32Type.Default, static (r, way) => way switch { 0 => r.Next(-3, 3), 1 => r.Next(int.MinValue, int.MaxValue), _ => 7 }, Number<int>),
        new(Int64Type.Default, static (r, way) => way switch { 0 => (long)r.Next(-1000, 1000), 1 => r.Next(5) == 0 ? (r.Next(2) == 0 ? long.MinValue : long.MaxValue) : r.NextInt64(), _ => r.NextInt64(1L << 40) }, Number<long>),
        new(UInt64Type.Default, static (r, way) => way switch { 0 => (ulong)r.Next(9), 1 => r.Next(3) == 0 ? ulong.MaxValue - (ulong)r.Next(2) : (ulong)r.Next(2), _ => (ulong)r.NextInt64() }, Number<ulong>),
        new(DoubleType.Default, static (r, way) => way switch { 0 => r.Next(6) switch { 0 => double.NaN, 1 => -double.NaN, 2 => -0.0, 3 => 0.0, 4 => double.NegativeInfinity, _ => double.PositiveInfinity }, 1 => r.NextDouble() - 0.5, _ => r.Next(-9, 9) / 4.0 }, Number<double>),
        new(FloatType.Default, static (r, way) => way == 0 ? (r.Next(3) == 0 ? float.NaN : -0f) : r.NextSingle() - 0.5f, Number<float>),
        new(Date32Type.Default, static (r, _) => r.Next(9000, 11000), Number<int>),
        new(new Decimal128Type(38, 2), static (r, way) => way switch { 0 => (Int128)r.Next(-500, 500), 1 => (Int128)r.NextInt64() * r.Next(-9, 9) * 1_000_000, _ => (Int128)r.Next(3) << 64 }, Number<Int128>),
        // Bits set at the top alone, over the whole range or a part of it.
        new(UInt64Type.Default, static (r, way) => (ulong)r.Next(way == 0 ? 4 : 1 << 16) << (way == 0 ? 62 : 48), Number<ulong>),
        new(StringViewType.Default, static (r, _) => Utf8($"Brand#{r.Next(1, 6)}{r.Next(1, 6)}"), Text),
        new(BooleanType.Default, static (r, _) => r.Next(2) == 0, static (b, v) => ((NativeBooleanBuilder)b).Append((bool)v)),
        new(NullType.Default, static (_, _) => 0, static (b, _) => b.AppendNull()),
        new(StringViewType.Default, static (r, way) => Utf8(way switch
        {
            0 => ((string[])["", "a", "a\0", "a\0\0", "ab", "b", "é"])[r.Next(7)],
            1 => $"Customer#{r.Next(100_000):000000000}",
            _ => $"the same beginning of all, {(r.Next(2) == 0 ? "" : "longer ")}{r.Next(40)}",
        }), Text),
        // Long strings, few or many of them, as offsets and data.
        new(BinaryType.Default, static (r, way) => Utf8($"{(way == 0 ? "" : "of one beginning ")}{r.Next(way == 2 ? 9000 : 300) * 7919L % 9001:0000} and then an end{(r.Next(9) == 0 ? "\0" : "")}"),
            static (b, v) => ((NativeBinaryBuilder)b).Append((byte[])v)),
        // Few or many numbers over the whole range: they leave no room for the key behind them, unless they become ranks.
        new(Int64Type.Default, static (r, way) => unchecked(r.Next(way switch { 0 => 40, 1 => 6000, _ => 100_000 }) * 0x1E37_79B9_7F4A_7C15), Number<long>),
        // Wide decimals of one upper half; bits that are the same in all, between those that are not.
        new(new Decimal128Type(38, 0), static (r, way) => ((Int128)1 << 80) + r.Next(way == 0 ? 50 : 5000), Number<Int128>),
        new(UInt64Type.Default, static (r, _) => (ulong)(uint)r.Next(16) << 60 | 0x0_0F0F_0000UL | (ulong)(uint)r.Next(16) << 32 | (uint)r.Next(16), Number<ulong>),
        // Digits with something in front, short of twelve bytes and longer; a beginning that only a late row does not have.
        new(StringViewType.Default, static (r, way) => Utf8(way switch
        {
            0 => $"k{r.Next(10_000_000):0000000}",
            1 => $"{r.Next(100):00}-{r.Next(1000)}",
            _ => r.Next(2000) == 0 ? "aa" : $"abcdefghijklm{r.Next(1000)}",
        }), Text),
    ];

    private static IArrowArray Column(Kind kind, Random random, int rows, double nulls)
    {
        using NativeColumnBuilder builder = NativeColumnBuilder.Create(kind.Type);
        int way = random.Next(3);
        for (int i = 0; i < rows; i++)
        {
            if (random.NextDouble() < nulls) builder.AppendNull();
            else kind.Append(builder, kind.Draw(random, way));
        }
        return builder.ExportArray();
    }

    [Fact]
    public void RowsInOrder_AreFoundToBe()
    {
        using IArrowArray up = Column(Kinds[1] with { Draw = static (_, _) => 0L }, new Random(1), 200_000, 0);
        using NativeColumnBuilder builder = NativeColumnBuilder.Create(Int32Type.Default);
        for (int i = 0; i < 200_000; i++) ((NativeFixedWidthBuilder<int>)builder).Append(i / 3);
        using IArrowArray steps = builder.ExportArray();
        int[] order = new int[200_000];
        foreach (int threads in (int[])[1, 4])
        {
            Assert.True(RowSort.Order([up, steps], [default, default], 200_000, order, threads));
            Assert.Equal(Enumerable.Range(0, 200_000), order);
            Assert.False(RowSort.Order([steps], [new SortKey(Descending: true)], 200_000, order, threads));
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
    private static extern ArrowBuffer OwnedBuffer(IMemoryOwner<byte> owner);

    private sealed class Owned(byte[] bytes) : IMemoryOwner<byte>
    {
        public bool Disposed { get; private set; }

        public Memory<byte> Memory => bytes;

        public void Dispose() => Disposed = true;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void KeysAreNotHeld_BySlicesOfThem(int threads)
    {
        const int Rows = 200_000;
        Owned numbers = new([.. Enumerable.Range(0, Rows).SelectMany(static i => BitConverter.GetBytes(i * 7919L % 1000))]);
        // Few strings, told apart by more than eight bytes: they become ranks.
        Owned views = new([.. Enumerable.Range(0, Rows).SelectMany(static i => (byte[])[.. BitConverter.GetBytes(12), .. Utf8($"{i * 7919L % 1000:000}-----{i * 7919L % 1000:0000}")])]);
        using (Int64Array first = new(new ArrayData(Int64Type.Default, Rows, 0, 0, [ArrowBuffer.Empty, OwnedBuffer(numbers)])))
        using (StringViewArray second = new(new ArrayData(StringViewType.Default, Rows, 0, 0, [ArrowBuffer.Empty, OwnedBuffer(views)])))
        {
            RowSort.Order([second, first], [default, default], Rows, new int[Rows], threads);
        }
        Assert.True(numbers.Disposed && views.Disposed);
    }

    /// <summary>Strings that begin with a few repeated ones, and are then many: more in a chunk than become ranks, or only in all chunks together; or too long for it.</summary>
    [Theory]
    [InlineData(200_000, 0)]
    [InlineData(3000, 0)]
    [InlineData(3000, 200)]
    [InlineData(300, 0)]
    [InlineData(300, 200)]
    public void ManyStringsBehindFew_ComeInOrder(int inChunk, int padding)
    {
        const int Rows = 200_000;
        string[] texts = [.. Enumerable.Range(0, Rows).Select(i => $"{(i < 4000 ? i % 7 : i * 7919L % inChunk + i / 65536 * inChunk):000000000}{new string('-', padding + 9)}{(i < 4000 ? i % 3 : i % 5)}")];
        using NativeColumnBuilder builder = NativeColumnBuilder.Create(StringViewType.Default);
        foreach (string text in texts) Text(builder, Utf8(text));
        using IArrowArray column = builder.ExportArray();
        int[] expected = [.. Enumerable.Range(0, Rows).OrderBy(i => texts[i], StringComparer.Ordinal)]; // stable
        foreach (int threads in (int[])[1, 4])
        {
            int[] order = new int[Rows];
            RowSort.Order([column], [default], Rows, order, threads);
            Assert.Equal(expected, order);
        }
    }

    [Fact]
    public void RowsCome_AsAComparisonPutsThem()
    {
        for (int round = 0; round < 200; round++)
        {
            Random random = new(round);
            int rows = random.Next(20) switch { 0 => 1, 1 => 200_000, < 6 => random.Next(1, 130), _ => random.Next(1, 3000) }, count = random.Next(1, 4);
            IArrowArray[] keys = [.. Enumerable.Range(0, count).Select(_ => Column(Kinds[random.Next(Kinds.Length)], random, rows, random.Next(3) * 0.1))];
            try
            {
                SortKey[] orders = [.. keys.Select(_ => new SortKey(random.Next(2) == 0, random.Next(2) == 0))];
                // A column of nulls alone orders nothing.
                var some = keys.Zip(orders).Where(static k => k.First.Data.DataType is not NullType).ToArray();
                ArrowOrder.Column[] columns = ArrowOrder.Columns([.. some.Select(static k => new OrderColumn(k.First))]);
                int[] expected = [.. Enumerable.Range(0, rows)];
                System.Array.Sort(expected, (x, y) =>
                {
                    for (int k = 0; k < columns.Length; k++)
                    {
                        int sign = ArrowOrder.Compare(columns[k], x, columns[k], y, some[k].Second);
                        if (sign != 0) return sign;
                    }
                    return x.CompareTo(y);
                });
                int[] actual = new int[random.Next(3) == 0 ? random.Next(rows + 1) : rows];
                bool inOrder = RowSort.Order(keys, orders, rows, actual, random.Next(1, 9));
                Assert.True(!inOrder || actual.Length == 0 || expected.SequenceEqual(Enumerable.Range(0, rows)));
                for (int i = 0; i < actual.Length; i++)
                {
                    if (expected[i] != actual[i]) Assert.Fail($"round {round}: row {actual[i]} at {i}, not {expected[i]}; keys {string.Join(", ", keys.Zip(orders, static (k, o) => $"{k.Data.DataType.Name} {o}"))}");
                }
            }
            finally
            {
                foreach (IArrowArray key in keys) key.Dispose();
            }
        }
    }

    /// <summary>Partitions in any order, each in the order of the other keys, where they and the runs of tied rows begin; and all of it the other way around.</summary>
    [Fact]
    public unsafe void PartitionsCome_AsAComparisonPutsThem()
    {
        for (int round = 0; round < 400; round++)
        {
            Random random = new(round);
            int rows = random.Next(20) switch { 0 => 1, 1 or 2 => 200_000, < 6 => random.Next(1, 130), _ => random.Next(1, 3000) }, by = random.Next(3), count = by + random.Next(3), threads = random.Next(1, 9);
            IArrowArray[] keys = [.. Enumerable.Range(0, count).Select(_ => Column(Kinds[random.Next(Kinds.Length)], random, rows, random.Next(3) * 0.1))];
            try
            {
                SortKey[] orders = [.. keys.Select(_ => new SortKey(random.Next(2) == 0, random.Next(2) == 0))];
                var some = keys.Zip(orders).Index().Where(static k => k.Item.First.Data.DataType is not NullType).ToArray();
                ArrowOrder.Column[] columns = ArrowOrder.Columns([.. some.Select(static k => new OrderColumn(k.Item.First))]);
                using RowPartitions partitions = RowPartitions.Of(keys.AsSpan(0, by), keys.AsSpan(by), orders.AsSpan(by), rows, threads);
                int[] order = Copy(partitions.Order, rows), starts = Copy(partitions.Starts, partitions.Count + 1), peers = Copy(partitions.PeerStarts, partitions.PeerCount + 1);
                Assert.Equal(Enumerable.Range(0, rows), order.Order());
                List<int> expectedStarts = [0], expectedPeers = [0];
                for (int i = 1; i < rows; i++)
                {
                    int key = Differ(order[i - 1], order[i], out int sign);
                    if (key >= 0 && key < by) expectedStarts.Add(i);
                    if (key >= 0) expectedPeers.Add(i);
                    if (key < 0 ? order[i - 1] > order[i] : key >= by && sign > 0) Assert.Fail($"row {order[i]} behind {order[i - 1]} at {i}; {What()}");
                }
                if (!starts.SequenceEqual([.. expectedStarts, rows])) Assert.Fail($"{partitions.Count} partitions, not {expectedStarts.Count}; {What()}");
                if (!peers.SequenceEqual([.. count > by ? expectedPeers : expectedStarts, rows])) Assert.Fail($"{partitions.PeerCount} runs of peers, not {expectedPeers.Count}; {What()}");
                // No two partitions have one key.
                if (partitions.Count <= 300)
                {
                    int[] firsts = [.. starts.Take(partitions.Count).Select(s => order[s])];
                    for (int i = 0; i < firsts.Length; i++)
                        for (int j = 0; j < i; j++)
                            if (Differ(firsts[i], firsts[j], out _) is var key && (key < 0 || key >= by)) Assert.Fail($"partitions {i} and {j} are one; {What()}");
                }
                using RowPartitions back = partitions.Reversed(threads);
                Assert.Equal(order.Reverse(), Copy(back.Order, rows));
                Assert.Equal(starts.Reverse().Select(s => rows - s), Copy(back.Starts, partitions.Count + 1));
                Assert.Equal(peers.Reverse().Select(s => rows - s), Copy(back.PeerStarts, partitions.PeerCount + 1));

                string What() => $"round {round}, {rows} rows, {threads} threads, by {by} of {string.Join(", ", keys.Zip(orders, static (k, o) => $"{k.Data.DataType.Name} {o}"))}";

                // The first key by which two rows differ; -1: none.
                int Differ(int x, int y, out int sign)
                {
                    for (int k = 0; k < columns.Length; k++)
                    {
                        if ((sign = ArrowOrder.Compare(columns[k], x, columns[k], y, some[k].Item.Second)) != 0) return some[k].Index;
                    }
                    sign = 0;
                    return -1;
                }
            }
            finally
            {
                foreach (IArrowArray key in keys) key.Dispose();
            }
        }

        static int[] Copy(int* from, int count) => new ReadOnlySpan<int>(from, count).ToArray();
    }
}
