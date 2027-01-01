using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using static Sazanami.Tests.FilterTestData;

namespace Sazanami.Tests;

/// <summary><see cref="ArrowBlocks"/> and <see cref="ColumnBlock"/>: any run of rows of any layout reads as the array does.</summary>
public unsafe class ColumnBlockTests
{
    private static object? Value(ColumnKind kind, in ColumnBlock block, int row)
    {
        int i = block.IndexOf(row);
        ref readonly ColumnBlock values = ref block.Encoding == BlockEncoding.Dictionary ? ref *block.Entries : ref block;
        return values.Storage switch
        {
            StorageType.Bit => (Int128)(values.Bits[i >> 6] >> (i & 63) & 1),
            StorageType.Int8 => (Int128)values.As<sbyte>()[i],
            StorageType.UInt8 => (Int128)values.As<byte>()[i],
            StorageType.Int16 => (Int128)values.As<short>()[i],
            StorageType.UInt16 => (Int128)values.As<ushort>()[i],
            StorageType.Int32 => (Int128)values.As<int>()[i],
            StorageType.UInt32 => (Int128)values.As<uint>()[i],
            StorageType.Int64 => (Int128)values.As<long>()[i],
            StorageType.UInt64 => (Int128)values.As<ulong>()[i],
            StorageType.Int128 => values.As<Int128>()[i],
            StorageType.Float16 => (double)values.As<Half>()[i],
            StorageType.Float32 => (double)values.As<float>()[i],
            StorageType.Float64 => values.As<double>()[i],
            _ when kind.IsBytes => values.Bytes(i).ToArray(),
            var other => throw new InvalidOperationException($"{other}"),
        };
    }

    /// <summary>A sum of 128-bit values, of all or of the valid ones, is what adding them one by one gives: negative ones, carries between the halves, sums that wrap.</summary>
    [Fact]
    public void WideValues_AreSummed()
    {
        Random random = new(5);
        for (int length = 0; length < 140; length++)
        {
            Int128[] values = [.. Enumerable.Range(0, length).Select(_ => random.Next(4) switch
            {
                0 => random.Next(-50, 50),
                1 => random.NextInt64(long.MinValue, long.MaxValue),
                2 => -((Int128)1 << random.Next(127)),
                _ => new Int128((ulong)random.NextInt64(), ulong.MaxValue - (ulong)random.Next(3)),
            })];
            ulong[] valid = [.. Enumerable.Range(0, 3).Select(_ => (ulong)random.NextInt64(long.MinValue, long.MaxValue))];
            Int128 all = 0, some = 0;
            for (int i = 0; i < length; i++)
            {
                all = unchecked(all + values[i]);
                if ((valid[i >> 6] >> i & 1) != 0) some = unchecked(some + values[i]);
            }
            fixed (Int128* first = values)
            fixed (ulong* bits = valid)
            {
                Assert.Equal(all, AggregateKernels.Sum(first, null, length));
                Assert.Equal(some, AggregateKernels.Sum(first, bits, length));
            }
        }
    }

    /// <summary>Flattened, chosen between two, compacted and appended to a batch, blocks of any encoding give the model's values.</summary>
    [Fact]
    public void MovedValues_AreTheModels()
    {
        var random = new Random(20261223);
        using var scratch = new BlockScratch();
        foreach (ColumnKind kind in Kinds)
        {
            for (int round = 0; round < 40; round++)
            {
                scratch.Reset();
                int length = random.Next(1, 300);
                using ArrowBlocks x = new(), y = new();
                List<IArrowArray> read = []; // blocks borrow their arrays' memory
                var (a, left) = Read(x);
                var (b, right) = Read(y);
                StorageType storage = a.Storage;
                bool[] take = [.. Enumerable.Range(0, length).Select(_ => random.Next(2) == 0)];
                Span<ulong> mask = scratch.RentMask(length);
                mask.Clear();
                for (int i = 0; i < length; i++) mask[i >> 6] |= (take[i] ? 1UL : 0) << (i & 63);
                object?[] chosen = [.. take.Select((t, i) => t ? left[i] : right[i])], kept = [.. left.Where((_, i) => take[i])];

                AssertIs(left, BlockKernels.Flatten(a, storage, scratch));
                AssertIs(chosen, BlockKernels.Choose(mask, a, b, storage, scratch));
                AssertIs([.. take.Select((t, i) => t ? left[i] : null)], BlockKernels.Choose(mask, a, ColumnBlock.Nulls(length), storage, scratch));
                AssertIs([.. take.Select((t, i) => t ? null : left[i])], BlockKernels.Choose(mask, ColumnBlock.Nulls(length), a, storage, scratch));
                ColumnBlock compact = BlockKernels.Compact(a, mask, kept.Length, scratch);
                AssertIs(kept, compact);

                using BlockAppender appender = new(new Schema([new Field("c", kind.Type, true)], null));
                appender.Append([a], length, scratch);
                appender.Append([compact], kept.Length, scratch);
                Assert.Equal(length + kept.Length, appender.Rows);
                using RecordBatch batch = appender.Take();
                using ArrowBlocks back = new();
                back.Open([batch.Column(0)], views: true);
                AssertIs([.. left, .. kept], back.Block(0, 0, batch.Length, scratch));
                // The rows kept straight from the block, between others: with their strings' memory or a copy of them.
                if (kept.Length > 0)
                {
                    bool share = random.Next(2) == 0;
                    appender.Append([b], length, scratch, share);
                    appender.Append([a], length, mask, kept.Length, scratch, share);
                    appender.Append([a], length, mask, kept.Length, scratch, !share);
                    Assert.Equal(length + 2 * kept.Length, appender.Rows);
                    using RecordBatch selected = appender.Take();
                    using ArrowBlocks again = new();
                    again.Open([selected.Column(0)], views: true);
                    AssertIs([.. right, .. kept, .. kept], again.Block(0, 0, selected.Length, scratch));
                }
                // A batch appended as it is, after a block.
                appender.Append([compact], kept.Length, scratch);
                appender.Append(batch);
                appender.Append(batch);
                using RecordBatch twice = appender.Take();
                back.Open([twice.Column(0)], views: true);
                AssertIs([.. kept, .. left, .. kept, .. left, .. kept], back.Block(0, 0, twice.Length, scratch));
                GC.KeepAlive(read);

                (ColumnBlock, object?[]) Read(ArrowBlocks blocks)
                {
                    object?[] model = Values(random, kind, length, random.Next(3) * 0.4);
                    read.Add(kind.Dictionaries && random.Next(3) == 0 ? BuildDictionary(random, kind, model) : Build(random, kind, model));
                    blocks.Open([read[^1]], views: true);
                    ColumnBlock block = blocks.Block(0, 0, length, scratch);
                    if (block.Encoding != BlockEncoding.Flat || block.AllValid is false || random.Next(3) != 0) return (block, model);
                    block.Encoding = BlockEncoding.Constant; // its first value, on every row
                    return (block, [.. Enumerable.Repeat(model[0], length)]);
                }
            }

            void AssertIs(object?[] expected, in ColumnBlock block)
            {
                Assert.Equal(expected.Length, block.Length);
                Span<ulong> valid = scratch.RentMask(block.Length);
                bool all = block.LoadValid(valid);
                for (int i = 0; i < expected.Length; i++)
                {
                    bool isValid = all || (valid[i >> 6] >> (i & 63) & 1) != 0;
                    Assert.Equal(expected[i] is not null, isValid);
                    if (isValid) Assert.Equal(expected[i], Value(kind, block, i));
                }
            }
        }
    }

    [Fact]
    public void AnyRunOfRows_ReadsAsTheArray()
    {
        var random = new Random(20261222);
        using var arrow = new ArrowBlocks();
        using var scratch = new BlockScratch();
        foreach (ColumnKind kind in Kinds)
        {
            for (int round = 0; round < 40; round++)
            {
                int offset = random.Next(3) == 0 ? random.Next(1, 70) : 0, length = random.Next(0, 400);
                object?[] model = Values(random, kind, length + offset, random.Next(3) * 0.4);
                IArrowArray whole = kind.Dictionaries && random.Next(3) == 0 ? BuildDictionary(random, kind, model) : Build(random, kind, model);
                bool views = random.Next(2) == 0;
                arrow.Open([ArrowArrayFactory.Slice(whole, offset, length)], views);
                for (int cut = 0; cut < 5; cut++)
                {
                    scratch.Reset();
                    int start = random.Next(length + 1), rows = random.Next(length - start + 1);
                    ColumnBlock block = arrow.Block(0, start, rows, scratch);
                    Assert.Equal(rows, block.Length);
                    if (views && kind.IsBytes) Assert.Equal(StorageType.Views, block.Storage);
                    Span<ulong> valid = scratch.RentMask(rows);
                    bool all = block.LoadValid(valid);
                    if (!all && rows % 64 != 0) Assert.Equal(0UL, valid[^1] & ~Masks.LastWord(rows));
                    for (int i = 0; i < rows; i++)
                    {
                        object? expected = model[offset + start + i];
                        bool isValid = all || (valid[i >> 6] >> (i & 63) & 1) != 0;
                        Assert.Equal(expected is not null, isValid);
                        if (isValid) Assert.Equal(0, Compare(expected!, Value(kind, block, i)!));
                    }
                }
            }
        }
    }

    [Theory]
    [InlineData(1), InlineData(2), InlineData(4), InlineData(8)]
    public void Indices_OfEveryWidth_NameTheirEntries_OrNone(int width)
    {
        (IArrowType Type, long Bad)[] types = width switch
        {
            1 => [(Int8Type.Default, -1), (UInt8Type.Default, 200)],
            2 => [(Int16Type.Default, -1), (UInt16Type.Default, 60000)],
            4 => [(Int32Type.Default, -1), (UInt32Type.Default, uint.MaxValue)],
            _ => [(Int64Type.Default, 1L << 32), (UInt64Type.Default, -1)], // 2^32 truncates to entry 0: it must not
        };
        using var arrow = new ArrowBlocks();
        using var scratch = new BlockScratch();
        foreach (var (type, bad) in types)
        {
            ColumnBlock block = Open([2, 0, 1, 2], type);
            Assert.Equal([30, 10, 20, 30], Enumerable.Range(0, 4).Select(i => Entry(block, i)));
            ColumnBlock broken = Open([2, bad, 1, 2], type);
            Assert.Throws<InvalidDataException>(() => broken.IndexOf(1));
            Assert.Throws<InvalidDataException>(() => broken.LoadValid(new ulong[1]));
        }

        static int Entry(ColumnBlock block, int row) => block.Entries->As<int>()[block.IndexOf(row)];

        ColumnBlock Open(long[] indices, IArrowType type)
        {
            var raw = new byte[indices.Length * width];
            Span<byte> eight = stackalloc byte[8];
            for (int i = 0; i < indices.Length; i++)
            {
                BinaryPrimitives.WriteInt64LittleEndian(eight, indices[i]);
                eight[..width].CopyTo(raw.AsSpan(i * width));
            }
            IArrowArray entries = new Int32Array.Builder().AppendRange([10, 20, 30]).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
            var data = new ArrayData(new DictionaryType(type, Int32Type.Default, false), indices.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(raw)], [], entries.Data);
            arrow.Open([ArrowArrayFactory.BuildArray(data)]);
            return arrow.Block(0, 0, indices.Length, scratch);
        }
    }

    [Fact]
    public void ArraysOfOtherTypes_OrWithTooFewValues_AreRefused()
    {
        using var arrow = new ArrowBlocks();
        var large = new LargeStringArray.Builder().Append("a").Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        Assert.Contains("large_utf8", Assert.Throws<ArgumentException>(() => arrow.Open([large])).Message);
        arrow.Open([large], reads: []); // a column no one reads may be of any type
        var shortValues = new ArrayData(Int64Type.Default, 3, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(new byte[16])]);
        Assert.Throws<ArgumentException>(() => arrow.Open([ArrowArrayFactory.BuildArray(shortValues)]));
        arrow.Open([new NullArray(5)]);
        using var scratch = new BlockScratch();
        Assert.False(arrow.Block(0, 1, 4, scratch).LoadValid(scratch.RentMask(4)));
        Assert.Throws<ArgumentOutOfRangeException>(() => arrow.Block(0, 3, 3, scratch));
        Assert.Throws<ArgumentOutOfRangeException>(() => arrow.Block(1, 0, 1, scratch));
    }

    [Fact]
    public void Scratch_ReusesItsBlocks_AndGivesThemAway()
    {
        using var scratch = new BlockScratch();
        long* first = scratch.RentPointer<long>(100);
        byte* second = scratch.RentPointer<byte>(10);
        scratch.Reset();
        Assert.True(first == scratch.RentPointer<long>(100));
        Assert.True(second == scratch.RentPointer<byte>(5));
        Assert.True(scratch.Detach(first));
        Assert.False(scratch.Detach(first));
        scratch.Reset();
        Assert.False(scratch.Detach(second)); // handed out before the reset, not since
        long* again = scratch.RentPointer<long>(100);
        *again = 1;
        *first = 2;
        Assert.Equal(1, *again); // a block of its own
        Kaminari.Sazanami.Buffers.NativeMemoryPool.Free(first);
    }

    [Fact]
    public void ValueSteps_GiveBlocks()
    {
        ColumnKind kind = Kinds.Single(k => k.Name == "i32");
        object?[] values = [(Int128)1, null, (Int128)(-3), (Int128)int.MaxValue];
        using var arrow = new ArrowBlocks();
        using var scratch = new BlockScratch();
        var program = ValueProgram.Create([kind.Type], new ValueNode.Cast(new ValueNode.Column(0), Int64Type.Default));
        ReadOnlySpan<ColumnBlock> columns = arrow.OpenAll([Build(new Random(1), kind, values)], values.Length, scratch);
        ColumnBlock block = program.Root.EvaluateBlock(new ValueContext(columns, values.Length, scratch));
        Assert.Equal(StorageType.Int64, block.Storage);
        Assert.Equal(0b1101UL, block.ValidWords[0]);
        Assert.Equal([1, -3, int.MaxValue], [block.As<long>()[0], block.As<long>()[2], block.As<long>()[3]]);
    }
}
