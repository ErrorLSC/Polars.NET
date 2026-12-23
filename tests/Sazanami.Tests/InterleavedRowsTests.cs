using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Sazanami.Tests;

/// <summary>Rows laid out side by side, and taken in any order.</summary>
public sealed unsafe class InterleavedRowsTests
{
    private static readonly StorageType[] s_kinds = [StorageType.Bit, StorageType.Int8, StorageType.Int16, StorageType.Float32, StorageType.Int64, StorageType.Int128, StorageType.Views, StorageType.Null];

    private static object? Value(Random random, StorageType storage) => storage switch
    {
        StorageType.Null => null,
        StorageType.Bit => random.Next(2) == 1,
        StorageType.Int8 => (sbyte)random.Next(-128, 128),
        StorageType.Int16 => (short)random.Next(-30000, 30000),
        StorageType.Float32 => random.NextSingle(),
        StorageType.Int64 => random.NextInt64(),
        StorageType.Int128 => new Int128((ulong)random.NextInt64(), (ulong)random.NextInt64()),
        _ => random.Next(3) switch { 0 => "", 1 => "twelve bytes", _ => $"a text that is too long for a view {random.Next()}" },
    };

    /// <summary>The values as a block; long strings lie in <paramref name="shared"/>, from the byte <paramref name="used"/> on, which is one of several buffers.</summary>
    private static ColumnBlock Block(object?[] values, StorageType storage, bool asNulls, List<(SharedBlock Block, nint Owner)> shared, int[] buffers, int[] used, BlockScratch scratch)
    {
        int rows = values.Length;
        if (asNulls || storage == StorageType.Null) return ColumnBlock.Nulls(rows);
        ulong* valid = null;
        if (values.Contains(null))
        {
            valid = scratch.RentPointer<ulong>(rows / 64 + 1);
            new Span<ulong>(valid, rows / 64 + 1).Clear();
            for (int i = 0; i < rows; i++) if (values[i] is not null) valid[i >> 6] |= 1UL << (i & 63);
        }
        byte* data = scratch.RentPointer<byte>((rows + 64) * 16);
        new Span<byte>(data, (rows + 64) * 16).Fill(storage == StorageType.Bit ? (byte)0 : (byte)0xCC); // null rows hold anything
        for (int i = 0; i < rows; i++)
        {
            switch (values[i])
            {
                case true: ((ulong*)data)[i >> 6] |= 1UL << (i & 63); break;
                case sbyte v: ((sbyte*)data)[i] = v; break;
                case short v: ((short*)data)[i] = v; break;
                case float v: ((float*)data)[i] = v; break;
                case long v: ((long*)data)[i] = v; break;
                case Int128 v: ((Int128*)data)[i] = v; break;
                case string v:
                {
                    byte[] text = System.Text.Encoding.UTF8.GetBytes(v);
                    int number = i % buffers.Length, at = used[buffers[number]];
                    if (text.Length > 12)
                    {
                        Assert.True(at + text.Length <= shared[buffers[number]].Block.Capacity);
                        text.CopyTo(new Span<byte>(shared[buffers[number]].Block.Pointer + at, text.Length));
                        used[buffers[number]] += text.Length;
                    }
                    ((Int128*)data)[i] = Kaminari.Sazanami.Arrow.Builders.NativeBinaryViewBuilder.View(text, number, at);
                    break;
                }
            }
        }
        ColumnBlock block = ColumnBlock.Flat(storage, data, valid, rows);
        if (storage != StorageType.Views) return block;
        block.BufferCount = buffers.Length;
        block.Buffers = scratch.RentPointer<BytesBuffer>(buffers.Length);
        for (int b = 0; b < buffers.Length; b++) block.Buffers[b] = new(shared[buffers[b]].Block.Pointer, shared[buffers[b]].Block.Capacity, shared[buffers[b]].Owner);
        return block;
    }

    private static object? Read(in ColumnBlock block, int row)
    {
        if (block.Storage == StorageType.Null || block.Valid != null && (block.Valid[row >> 6] >> (row & 63) & 1) == 0) return null;
        return block.Storage switch
        {
            StorageType.Bit => (((ulong*)block.Values)[row >> 6] >> (row & 63) & 1) != 0,
            StorageType.Int8 => ((sbyte*)block.Values)[row],
            StorageType.Int16 => ((short*)block.Values)[row],
            StorageType.Float32 => ((float*)block.Values)[row],
            StorageType.Int64 => ((long*)block.Values)[row],
            StorageType.Int128 => ((Int128*)block.Values)[row],
            _ => System.Text.Encoding.UTF8.GetString(block.Bytes(row)),
        };
    }

    [Fact]
    public void RowsTaken_AreThoseOfTheColumns()
    {
        Random random = new(11);
        for (int round = 0; round < 150; round++)
        {
            int count = random.Next(1, 8);
            StorageType[] storages = [.. Enumerable.Range(0, count).Select(_ => s_kinds[random.Next(s_kinds.Length)])];
            int[] lengths = [.. Enumerable.Range(0, random.Next(1, 5)).Select(_ => random.Next(5) switch { 0 => 0, 1 => 256, 2 => 20_000, _ => random.Next(1, 700) })];
            List<object?[][]> values = []; // by piece and column
            List<(SharedBlock Block, nint Owner)> shared = [];
            List<System.Runtime.InteropServices.GCHandle> handles = [];
            for (int b = 0; b < 4; b++)
            {
                SharedBlock block = new(1 << 24);
                handles.Add(System.Runtime.InteropServices.GCHandle.Alloc(block));
                shared.Add((block, System.Runtime.InteropServices.GCHandle.ToIntPtr(handles[^1])));
            }
            int[] used = new int[4];
            InterleavedRows rows;
            using (BlockScratch scratch = new())
            {
                List<InterleavedRows.Piece> pieces = [];
                foreach (int length in lengths)
                {
                    bool[] nulls = [.. storages.Select(_ => random.Next(2) == 0)], asNulls = [.. storages.Select(_ => random.Next(6) == 0)];
                    object?[][] columns = [.. storages.Select((s, c) => (object?[])[.. Enumerable.Range(0, length).Select(_ => asNulls[c] || nulls[c] && random.Next(4) == 0 ? null : Value(random, s))])];
                    values.Add(columns);
                    // Each piece names some of the buffers, in an order of its own.
                    int[] buffers = [.. Enumerable.Range(0, 4).OrderBy(_ => random.Next()).Take(random.Next(1, 5))];
                    pieces.Add(new([.. columns.Select((v, c) => Block(v, storages[c], asNulls[c], shared, buffers, used, scratch))], length));
                }
                rows = new(pieces, threads: random.Next(1, 5));
            }
            // What the pieces lay in is gone, but for the strings, which are held.
            foreach (var handle in handles) handle.Free();
            foreach (var (block, _) in shared) block.Release();
            bool held = storages.Contains(StorageType.Views) && values.Any(v => v.Where((_, c) => storages[c] == StorageType.Views).Any(static c => c.Any(static x => x is string { Length: > 12 })));
            if (held) Assert.Contains(shared, static s => !s.Block.IsFreed);

            int total = lengths.Sum();
            object?[][] all = [.. Enumerable.Range(0, count).Select(c => (object?[])[.. values.SelectMany(v => v[c])])];
            using (BlockScratch scratch = new())
            {
                for (int take = 0; total > 0 && take < 4; take++)
                {
                    scratch.Reset();
                    int length = random.Next(1, 1500);
                    int[] order = [.. Enumerable.Range(0, length).Select(_ => random.Next(total))], columns = [.. Enumerable.Range(0, random.Next(1, 5)).Select(_ => random.Next(count))];
                    ColumnBlock[] blocks = new ColumnBlock[columns.Length];
                    fixed (int* numbers = order) rows.Take(columns, numbers, length, scratch, blocks);
                    for (int c = 0; c < columns.Length; c++)
                    {
                        Assert.Equal(length, blocks[c].Length);
                        for (int i = 0; i < length; i++)
                            if (!Equals(all[columns[c]][order[i]], Read(blocks[c], i))) Assert.Fail($"round {round}: {storages[columns[c]]} of row {order[i]} is {Read(blocks[c], i)}, not {all[columns[c]][order[i]]}");
                    }
                }
            }
            rows.Dispose();
            Assert.All(shared, static s => Assert.True(s.Block.IsFreed));
        }
    }

    [Fact]
    public void StringsHeldByNoOne_AreRefused()
    {
        using BlockScratch scratch = new();
        byte* text = scratch.RentPointer<byte>(20);
        BytesBuffer* buffer = scratch.RentPointer<BytesBuffer>(1);
        *buffer = new(text, 20);
        Int128* views = scratch.RentPointer<Int128>(1);
        *views = Kaminari.Sazanami.Arrow.Builders.NativeBinaryViewBuilder.View(new(text, 20), 0, 0);
        ColumnBlock block = ColumnBlock.Flat(StorageType.Views, views, null, 1);
        block.Buffers = buffer;
        block.BufferCount = 1;
        Assert.Throws<ArgumentException>(() => new InterleavedRows([new([block], 1)], 1));
    }

    [Fact]
    public void RowsMostlyTakenAsTheyLie_AreNotScattered()
    {
        Random random = new(1);
        int[] order = [.. Enumerable.Range(0, 100_000)], shuffled = [.. order], runs = [.. order.OrderBy(static i => i % 100)];
        random.Shuffle(shuffled);
        Assert.False(InterleavedRows.AreScattered(order));
        Assert.False(InterleavedRows.AreScattered([.. order.Reverse()]));
        Assert.False(InterleavedRows.AreScattered([.. order.OrderBy(static i => i % 5)]));
        Assert.True(InterleavedRows.AreScattered(shuffled));
        Assert.True(InterleavedRows.AreScattered(runs));
        Assert.False(InterleavedRows.AreScattered([]));
        Assert.False(InterleavedRows.AreScattered([7]));
        Assert.False(InterleavedRows.MayPay([StorageType.Int64, StorageType.Int64, StorageType.FixedBytes, StorageType.Views], 1 << 30, 1 << 30));
        Assert.False(InterleavedRows.MayPay([StorageType.Int64, StorageType.Null, StorageType.Int64], 1 << 30, 1 << 30));
        Assert.True(InterleavedRows.MayPay([StorageType.Int64, StorageType.Bit, StorageType.Int64], 1 << 30, 1 << 30));
        Assert.False(InterleavedRows.MayPay([StorageType.Int64, StorageType.Bit, StorageType.Int64], 1 << 30, 1 << 28));
    }
}
