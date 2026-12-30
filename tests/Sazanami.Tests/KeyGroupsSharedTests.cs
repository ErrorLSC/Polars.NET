using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Grouping;

namespace Sazanami.Tests;

/// <summary>Rows numbered by their keys, block after block, against a dictionary: by one thread's table, and by one that several share.</summary>
public sealed unsafe class KeyGroupsSharedTests
{
    private static readonly IArrowType[][] s_types = [[Int64Type.Default], [Int32Type.Default], [StringType.Default], [Int64Type.Default, StringType.Default]];

    /// <summary>
    /// Whole numbers close together and far apart, below zero and at the ends of the type, texts and pairs, with nulls and without: equal keys have one number, others have others, numbered on
    /// as they first come, also after all were forgotten.
    /// </summary>
    [Fact]
    public void RowsAreNumberedAsADictionaryDoes()
    {
        for (int round = 0; round < 60; round++)
        {
            Random random = new(round);
            IArrowType[] types = s_types[round % s_types.Length];
            Func<long> draw = Draws(random);
            int nulls = random.Next(2) * 20;
            using KeyGroups keys = new(types.Length);
            for (int part = 0; part < 2; part++)
            {
                Dictionary<(long?, long?), int> known = [];
                for (int block = 0; block < 40; block++)
                {
                    (long?, long?)[] rows = Rows(random, types, draw, nulls, random.Next(1, 300));
                    int[] groups = Assign(keys, types, rows), expected = [.. rows.Select(r => known.TryGetValue(r, out int group) ? group : known[r] = known.Count)];
                    Assert.True(expected.SequenceEqual(groups), $"round {round}, block {block}");
                    Assert.Equal(known.Count, keys.Count);
                }
                keys.Clear();
            }
        }
    }

    /// <summary>Threads that share a table number equal keys alike, whoever met them first, and every number up to the count is one key's.</summary>
    [Fact]
    public void ThreadsThatShareATable_NumberKeysAlike()
    {
        for (int round = 0; round < 24; round++)
        {
            IArrowType[] types = s_types[round % s_types.Length];
            using KeyGroups table = KeyGroups.Shared(types);
            const int Threads = 6;
            Dictionary<(long?, long?), int>[] met = [.. Enumerable.Range(0, Threads).Select(static _ => new Dictionary<(long?, long?), int>())];
            int range = round % 3 == 0 ? 50_000 : 3_000;
            Thread[] threads = [.. Enumerable.Range(0, Threads).Select(t => new Thread(() =>
            {
                Random random = new(round * 100 + t);
                using KeyGroups own = KeyGroups.Over(table);
                for (int block = 0; block < 40; block++)
                {
                    (long?, long?)[] rows = Rows(random, types, () => random.Next(range) - 100, block % 2 * 20, 300);
                    foreach (var (row, group) in rows.Zip(Assign(own, types, rows)))
                    {
                        // (A number that is not the key's fails below.)
                        if (!met[t].TryAdd(row, group) && met[t][row] != group) met[t][row] = -1;
                        if (group >= own.Count) met[t][row] = -2;
                    }
                }
            }))];
            foreach (Thread thread in threads) thread.Start();
            foreach (Thread thread in threads) thread.Join();
            var all = met.SelectMany(static m => m).Distinct().ToList();
            Assert.Equal(Enumerable.Range(0, table.Count), all.Select(static k => k.Value).Order());
            Assert.Equal(table.Count, all.Select(static k => k.Key).Distinct().Count());
        }
    }

    // Ways to draw a number: from a range that has a place for each, one that grows, one too wide, one around zero, and the ends of the type.
    private static Func<long> Draws(Random random)
    {
        int next = 0;
        return random.Next(5) switch
        {
            0 => () => random.Next(5_000) + 1_000_000,
            1 => () => next++ / 2,
            2 => () => random.Next() * 7L,
            3 => () => random.Next(6_000) - 3_000,
            _ => () => random.Next(3) switch { 0 => long.MaxValue - random.Next(3_000), 1 => long.MinValue + random.Next(3_000), _ => random.Next(3_000) },
        };
    }

    private static (long?, long?)[] Rows(Random random, IArrowType[] types, Func<long> draw, int nulls, int count)
    {
        return [.. Enumerable.Range(0, count).Select(_ => (Value(types[0]), types.Length > 1 ? Value(types[1]) : null))];

        long? Value(IArrowType type) => random.Next(100) < nulls ? null : type is Int32Type ? (int)draw() : draw();
    }

    private static int[] Assign(KeyGroups keys, IArrowType[] types, (long?, long?)[] rows)
    {
        using BlockScratch scratch = new();
        int[] groups = new int[rows.Length];
        keys.Assign([.. types.Select((type, c) => Block(type, [.. rows.Select(r => c == 0 ? r.Item1 : r.Item2)], scratch))], types, groups, scratch);
        return groups;
    }

    private static ColumnBlock Block(IArrowType type, long?[] values, BlockScratch scratch)
    {
        int length = values.Length;
        ulong* valid = null;
        if (values.Contains(null))
        {
            valid = scratch.RentPointer<ulong>(length / 64 + 1);
            new Span<ulong>(valid, length / 64 + 1).Clear();
            for (int i = 0; i < length; i++) valid[i >> 6] |= (values[i] is null ? 0UL : 1UL) << (i & 63);
        }
        switch (type)
        {
            case Int64Type:
            {
                long* to = scratch.RentPointer<long>(length);
                for (int i = 0; i < length; i++) to[i] = values[i] ?? 77;
                return ColumnBlock.Flat(StorageType.Int64, to, valid, length);
            }
            case Int32Type:
            {
                int* to = scratch.RentPointer<int>(length);
                for (int i = 0; i < length; i++) to[i] = (int)(values[i] ?? 77);
                return ColumnBlock.Flat(StorageType.Int32, to, valid, length);
            }
            default:
            {
                // Views: short ones as they are, long ones in a buffer.
                byte[][] texts = [.. values.Select(static v => Encoding.UTF8.GetBytes(v is { } x ? x % 3 == 0 ? $"a key of many letters {x}" : $"k{x}" : ""))];
                byte* bytes = scratch.RentPointer<byte>(texts.Sum(static t => t.Length) + 1), views = (byte*)scratch.RentPointer<UInt128>(length);
                new Span<byte>(views, 16 * length).Clear();
                int at = 0;
                for (int i = 0; i < length; i++)
                {
                    ReadOnlySpan<byte> text = texts[i];
                    Span<byte> view = new(views + 16 * i, 16);
                    MemoryMarshal.Write(view, text.Length);
                    if (text.Length <= 12) text.CopyTo(view[4..]);
                    else
                    {
                        text[..4].CopyTo(view[4..]);
                        MemoryMarshal.Write(view[12..], at);
                        text.CopyTo(new(bytes + at, text.Length));
                        at += text.Length;
                    }
                }
                ColumnBlock block = ColumnBlock.Flat(StorageType.Views, views, valid, length);
                block.Buffers = scratch.RentPointer<BytesBuffer>(1);
                *block.Buffers = new(bytes, at);
                block.BufferCount = 1;
                return block;
            }
        }
    }
}
