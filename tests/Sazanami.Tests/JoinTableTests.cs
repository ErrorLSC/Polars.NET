using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Joining;

namespace Sazanami.Tests;

public sealed unsafe class JoinTableTests
{
    /// <summary>A key column: how to draw a value, and to put one in.</summary>
    private sealed record KeyType(IArrowType Type, Func<Random, object> Draw, Action<NativeColumnBuilder, object> Append);

    private static readonly string[] Texts = ["", "a", "ab", "twelve bytes", "thirteen byte", "thirteen bytE", "a value too long for a view", "a value too long for a vieW"];

    private static readonly KeyType[] Types =
    [
        new(Int64Type.Default, static r => r.Next(4) == 0 ? r.NextInt64(long.MinValue, long.MaxValue) : r.NextInt64(-20, 20), static (b, v) => ((NativeFixedWidthBuilder<long>)b).Append((long)v)),
        new(Int32Type.Default, static r => r.Next(-20, 20), static (b, v) => ((NativeFixedWidthBuilder<int>)b).Append((int)v)),
        new(Int16Type.Default, static r => (short)r.Next(-20, 20), static (b, v) => ((NativeFixedWidthBuilder<short>)b).Append((short)v)),
        new(Int8Type.Default, static r => (sbyte)r.Next(-20, 20), static (b, v) => ((NativeFixedWidthBuilder<sbyte>)b).Append((sbyte)v)),
        new(BooleanType.Default, static r => r.Next(2) == 0, static (b, v) => ((NativeBooleanBuilder)b).Append((bool)v)),
        new(DoubleType.Default, static r => r.Next(6) switch { 0 => double.NaN, 1 => -double.NaN, 2 => -0.0, 3 => 0.0, _ => r.Next(5) / 2.0 }, static (b, v) => ((NativeFixedWidthBuilder<double>)b).Append((double)v)),
        new(FloatType.Default, static r => r.Next(6) switch { 0 => float.NaN, 1 => -0f, 2 => 0f, _ => r.Next(5) / 2f }, static (b, v) => ((NativeFixedWidthBuilder<float>)b).Append((float)v)),
        new(new Decimal128Type(38, 2), static r => (Int128)r.NextInt64() * (r.Next(3) - 1) + r.Next(9), static (b, v) => ((NativeFixedWidthBuilder<Int128>)b).Append((Int128)v)),
        new(StringViewType.Default, static r => Texts[r.Next(Texts.Length)], static (b, v) => ((NativeBinaryViewBuilder)b).Append(System.Text.Encoding.UTF8.GetBytes((string)v))),
    ];

    /// <summary>The marks of a column's values are the values, and keep the rows that have one of them: negative ones and nulls too, and none of what lies beyond either end.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void MarksKeepTheRowsWithAValue(int type)
    {
        Random random = new(type);
        KeyType[] of = [Types[type]];
        object?[] Row(double nulls) => [random.NextDouble() < nulls ? null : of[0].Draw(random)];
        // (The wide ones of the 64-bit column are of the rows asked about alone.)
        List<object?[]> build = [.. Enumerable.Range(0, 30).Select(_ => Row(0.1)).Where(static r => r[0] is not long v || Math.Abs(v) < 100)], probe = [.. Enumerable.Range(0, 300).Select(_ => Row(0.1))];
        HashSet<object> values = [.. build.Select(static r => r[0]).OfType<object>()];
        using RecordBatch some = Batch(of, build), all = Batch(of, probe);
        using ArrowBlocks blocks = new(), asked = new();
        using BlockScratch scratch = new();
        blocks.Open([some.Column(0)]);
        asked.Open([all.Column(0)]);
        using KeyMarks marks = KeyMarks.Of(blocks.Block(0, 0, some.Length, scratch))!;
        Assert.Equal(values.Select(Convert.ToInt64).Order(), marks.Values());
        Assert.Equal(values.Count, marks.Distinct);
        ulong[] keep = new ulong[Masks.Words(all.Length)];
        Masks.Fill(keep, all.Length, true);
        keep[0] &= ~1UL; // (one left out already stays so)
        marks.Keep(asked.Block(0, 0, all.Length, scratch), keep);
        for (int i = 0; i < probe.Count; i++) Assert.Equal(i > 0 && probe[i][0] is { } value && values.Contains(value), (keep[i >> 6] >> i & 1) != 0);
    }

    private static RecordBatch Batch(KeyType[] types, List<object?[]> rows)
    {
        Schema schema = new([.. types.Select(static (t, i) => new Field($"k{i}", t.Type, true))], null);
        using NativeStructBuilder builder = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        foreach (object?[] row in rows)
        {
            for (int c = 0; c < types.Length; c++)
            {
                if (row[c] is { } value) types[c].Append(builder.Children[c], value);
                else builder.Children[c].AppendNull();
            }
        }
        builder.EndStructs(rows.Count);
        return builder.ExportBatch(schema);
    }

    /// <summary>The rows found for each probe row, by blocks of 2048, against <paramref name="expected"/>.</summary>
    private static void Check(KeyType[] types, List<object?[]> build, List<object?[]> probe, bool nullsEqual, int threads, Func<int, bool> wanted, Func<object?[], List<int>> expected, bool byPlace = true)
    {
        IArrowType[] keyTypes = [.. types.Select(static t => t.Type)];
        using RecordBatch builds = Batch(types, build), probes = Batch(types, probe);
        using ArrowBlocks buildBlocks = new(), probeBlocks = new();
        using BlockScratch lasting = new(), scratch = new();
        buildBlocks.Open([.. Enumerable.Range(0, types.Length).Select(builds.Column)], views: true);
        probeBlocks.Open([.. Enumerable.Range(0, types.Length).Select(probes.Column)], views: true);
        Span<ColumnBlock> keys = lasting.Rent<ColumnBlock>(types.Length);
        for (int c = 0; c < keys.Length; c++) keys[c] = buildBlocks.Block(c, 0, build.Count, lasting);
        using JoinTable table = new(new JoinKeys(keyTypes, nullsEqual), keys, build.Count, threads, byPlace);
        byte[] marks = new byte[Math.Max(1, build.Count)];
        HashSet<int> met = [];
        JoinTable.Memory memory = default;
        for (int start = 0; start < probe.Count; start += 2048)
        {
            scratch.Reset();
            int length = Math.Min(2048, probe.Count - start);
            Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(types.Length);
            for (int c = 0; c < columns.Length; c++) columns[c] = probeBlocks.Block(c, start, length, scratch);
            Span<ulong> mask = scratch.RentMask(length);
            mask.Clear();
            for (int i = 0; i < length; i++) mask[i >> 6] |= wanted(start + i) ? 1UL << (i & 63) : 0;
            int* firsts = scratch.RentPointer<int>(length), counts = scratch.RentPointer<int>(length);
            table.Find(columns, length, Masks.IsFull(mask, length) ? default : mask, ref memory, scratch, firsts, counts);
            for (int i = 0; i < length; i++)
            {
                List<int> rows = wanted(start + i) ? expected(probe[start + i]) : [];
                int[] found = [.. Enumerable.Range(0, counts[i]).Select(k => table.IsUnique ? firsts[i] : table.RowsOfKeys[firsts[i] + k])];
                if (!rows.SequenceEqual(found)) Assert.Fail($"row {start + i}: found {string.Join(", ", found.Take(9))}, not {string.Join(", ", rows.Take(9))}");
                if (counts[i] > 0) marks[firsts[i]] = 1;
                met.UnionWith(rows);
            }
        }
        // The rows of the keys marked.
        ulong[] marked = new ulong[Masks.Words(build.Count)];
        fixed (byte* first = marks) table.Marked(first, marked);
        Assert.Equal(met.Order(), Enumerable.Range(0, build.Count).Where(i => (marked[i >> 6] >> (i & 63) & 1) != 0));
    }

    private sealed class SameKey : IEqualityComparer<object?[]>
    {
        public bool Equals(object?[]? x, object?[]? y) => x!.AsSpan().SequenceEqual(y);

        public int GetHashCode(object?[] key) => key.Aggregate(0, HashCode.Combine);
    }

    [Fact]
    public void RowsAreFoundByTheirKeys()
    {
        for (int round = 0; round < 150; round++)
        {
            Random random = new(round);
            KeyType[] types = [.. Enumerable.Range(0, random.Next(1, 4)).Select(_ => Types[random.Next(Types.Length)])];
            double nulls = random.Next(3) * 0.1;
            bool nullsEqual = random.Next(2) == 0;
            object?[] Row() => [.. types.Select(t => random.NextDouble() < nulls ? null : t.Draw(random))];
            List<object?[]> build = [.. Enumerable.Range(0, random.Next(5) switch { 0 => 0, 1 => 1, 2 => random.Next(300), 3 => 3000, _ => 70_000 / types.Length }).Select(_ => Row())];
            if (random.Next(3) == 0) build = [.. build.Distinct(new SameKey())];
            List<object?[]> probe = [.. Enumerable.Range(0, random.Next(3000)).Select(_ => Row())];
            var byKey = build.Select(static (row, i) => (row, i)).GroupBy(static r => r.row, static r => r.i, new SameKey()).ToDictionary(static g => g.Key, static g => g.ToList(), new SameKey());
            int leftOut = random.Next(3);
            Check(types, build, probe, nullsEqual, random.Next(1, 6), i => leftOut == 0 || i % (leftOut + 1) != 0,
                key => !nullsEqual && key.Contains(null) ? [] : byKey.GetValueOrDefault(key) ?? [], byPlace: random.Next(2) == 0);
        }
    }

    /// <summary>One whole number of a small range, wherever the range lies in its type, by several threads, with keys once and often.</summary>
    [Fact]
    public void NumbersCloseTogether_AreFoundByPlace()
    {
        (IArrowType Type, long[] Starts, Action<NativeColumnBuilder, object> Append, Func<long, object> Of)[] kinds =
        [
            (Int64Type.Default, [long.MinValue, -5, long.MaxValue - 200_000], static (b, v) => ((NativeFixedWidthBuilder<long>)b).Append((long)v), static v => v),
            (Int32Type.Default, [int.MinValue, -100_000, int.MaxValue - 200_000], static (b, v) => ((NativeFixedWidthBuilder<int>)b).Append((int)v), static v => (int)v),
            (UInt32Type.Default, [0, int.MaxValue - 100_000L, uint.MaxValue - 200_000L], static (b, v) => ((NativeFixedWidthBuilder<uint>)b).Append((uint)v), static v => (uint)v),
            (Date32Type.Default, [-1000], static (b, v) => ((NativeFixedWidthBuilder<int>)b).Append((int)v), static v => (int)v),
        ];
        for (int round = 0; round < 16; round++)
        {
            Random random = new(round);
            var kind = kinds[round % kinds.Length];
            long start = kind.Starts[random.Next(kind.Starts.Length)];
            int range = random.Next(4) switch { 0 => 1, 1 => 3000, _ => 200_000 }, count = random.Next(3) == 0 ? 50 : 150_000;
            KeyType type = new(kind.Type, r => kind.Of(start + r.Next(range)), kind.Append);
            double nulls = random.Next(2) * 0.1;
            List<object?[]> build = random.Next(2) == 0 ? [.. Enumerable.Range(0, range).Where(_ => random.Next(3) != 0).Select(i => (object?[])[random.NextDouble() < nulls ? null : kind.Of(start + i)])]
                : [.. Enumerable.Range(0, range < 3000 ? 300 : count).Select(_ => (object?[])[random.NextDouble() < nulls ? null : type.Draw(random)])];
            // Also numbers outside the range, on the far side of the type too.
            object?[] Probe() => [random.Next(8) switch { 0 => null, 1 => kind.Of(kind.Starts[0]), 2 => kind.Of(kind.Starts[^1]), 3 when start < 0 => kind.Of(start + range), _ => type.Draw(random) }];
            List<object?[]> probe = [.. Enumerable.Range(0, 5000).Select(_ => Probe())];
            var byKey = build.Select(static (row, i) => (row, i)).GroupBy(static r => r.row, static r => r.i, new SameKey()).ToDictionary(static g => g.Key, static g => g.ToList(), new SameKey());
            Check([type], build, probe, nullsEqual: false, random.Next(1, 9), static i => i % 5 != 0, key => key.Contains(null) ? [] : byKey.GetValueOrDefault(key) ?? []);
        }
    }

    /// <summary>Keys of two columns chosen so that all have one hash: each still finds its own rows, and a key of that hash that is not there none.</summary>
    [Fact]
    public void KeysOfOneHash_AreToldApart()
    {
        KeyType[] types = [Types[0], Types[0]];
        List<object?[]> build = [.. Enumerable.Range(0, 400).Select(static i => OfOneHash(i % 150))], probe = [.. Enumerable.Range(0, 300).Select(static i => OfOneHash(i))];
        foreach (List<object?[]> side in (List<object?[]>[])[build, build[..150]])
        {
            Check(types, side, probe, false, 1, static i => i % 5 != 0, key => [.. Enumerable.Range(0, side.Count).Where(i => side[i].AsSpan().SequenceEqual(key))]);
        }

        static object?[] OfOneHash(int first) => [(long)first, (long)(42 ^ KeyGroups.Fold(KeyGroups.Fold(KeyGroups.Seed, (ulong)first), 0))];
    }

    /// <summary>Keys whose hashes share their top bits all fall into one range of the slots, which fills up: the table grows.</summary>
    [Fact]
    public void ARangeThatFillsUp_MakesTheTableGrow()
    {
        KeyType[] types = [Types[0]];
        ulong first = Inverse(0x9E37_79B9_7F4A_7C15UL), second = Inverse(0xD6E8_FEB8_6659_FD93UL);
        List<object?[]> build = [.. Enumerable.Range(0, 70_000).Select(i => (object?[])[OfHash((ulong)i << 20)])];
        Dictionary<long, int> rows = build.Select(static (row, i) => ((long)row[0]!, i)).ToDictionary();
        List<object?[]> probe = [.. build.Where(static (_, i) => i % 9 == 0), [1L], [2L]];
        Check(types, build, probe, false, 4, static _ => true, key => rows.TryGetValue((long)key[0]!, out int row) ? [row] : []);

        // What Mix makes of it: undone, step by step.
        long OfHash(ulong hash)
        {
            ulong code = hash * second;
            code ^= code >> 32;
            return (long)(code * first);
        }

        static ulong Inverse(ulong odd)
        {
            ulong x = odd;
            for (int i = 0; i < 6; i++) x *= 2 - odd * x;
            return x;
        }
    }

    [Fact]
    public void TakenRowsAreThoseNamed()
    {
        Random random = new(5);
        using BlockScratch lasting = new(), scratch = new();
        for (int round = 0; round < 200; round++)
        {
            KeyType type = Types[random.Next(Types.Length)];
            int length = random.Next(1, 200), count = random.Next(0, 300);
            bool nullRows = random.Next(2) == 0;
            List<object?[]> values = [.. Enumerable.Range(0, length).Select(_ => (object?[])[random.Next(4) == 0 ? null : type.Draw(random)])];
            using RecordBatch batch = Batch([type], values);
            using ArrowBlocks blocks = new();
            blocks.Open([batch.Column(0)], views: true);
            lasting.Reset();
            scratch.Reset();
            ColumnBlock block = blocks.Block(0, 0, length, lasting);
            int* rows = lasting.RentPointer<int>(count);
            for (int i = 0; i < count; i++) rows[i] = random.Next(nullRows ? -1 : 0, length);
            if (random.Next(5) == 0)
            {
                // A constant, null or not.
                block = BlockKernels.Take(block, rows, 0, false, scratch) with { Length = length };
                block = blocks.Block(0, 0, 1, lasting) with { Encoding = BlockEncoding.Constant, Length = length };
                for (int i = 0; i < length; i++) values[i] = values[0];
            }
            using BlockAppender appender = new(new Schema([new Field("v", type.Type, true)], null));
            appender.Append([BlockKernels.Take(block, rows, count, nullRows, scratch)], count, scratch);
            using RecordBatch taken = appender.Take();
            using RecordBatch expected = Batch([type], [.. Enumerable.Range(0, count).Select(i => rows[i] < 0 ? [null] : values[rows[i]])]);
            Assert.Equal(count, taken.Length);
            for (int i = 0; i < count; i++) Assert.Equal(expected.Column(0).IsNull(i), taken.Column(0).IsNull(i));
            using ArrowBlocks a = new(), b = new();
            a.Open([taken.Column(0)], views: true);
            b.Open([expected.Column(0)], views: true);
            ColumnBlock x = a.Block(0, 0, count, scratch), y = b.Block(0, 0, count, scratch);
            BatchKey left = default, right = default;
            KeyKind kind = KeyKinds.Of(type.Type, out _);
            BatchKey.Prepare(ref left, x, kind);
            BatchKey.Prepare(ref right, y, kind);
            for (int i = 0; i < count; i++)
            {
                byte same;
                JoinKeys.Compare(new ReadOnlySpan<BatchKey>(ref left), &i, new ReadOnlySpan<BatchKey>(ref right), &i, 1, &same);
                Assert.Equal(1, same);
            }
        }
    }
}
