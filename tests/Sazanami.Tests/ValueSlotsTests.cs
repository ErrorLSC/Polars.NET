using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Polars.TestSupport;
using Array = System.Array;

namespace Sazanami.Tests;

/// <summary>Values kept by number, and the rows they are taken from, against plain dictionaries.</summary>
public sealed unsafe class ValueSlotsTests
{
    private static readonly string?[] s_texts = [null, "", "a", "a\0", "ab", "abc", "abcd", "abcd\0", "abcdefghijkl", "abcdefghijklm", "abcdefghijkln", "ünïcode", "\uFF5E", "\U0001F600", "a value too long for a view", "a value too long for a vieW and longer"];

    /// <summary>A block of strings: flat, a dictionary, or one for all rows; the padding of short ones is not zero.</summary>
    private static ColumnBlock Texts(Random random, string?[] rows, BlockScratch scratch)
    {
        if (random.Next(3) == 0)
        {
            string?[] entries = [.. rows.Distinct(), "unused"];
            ColumnBlock* held = scratch.RentPointer<ColumnBlock>(1);
            *held = Flat(entries);
            int* indices = scratch.RentPointer<int>(rows.Length);
            for (int i = 0; i < rows.Length; i++) indices[i] = Array.IndexOf(entries, rows[i]);
            return new() { Storage = StorageType.Views, Encoding = BlockEncoding.Dictionary, Values = indices, Entries = held, EntriesId = 1, Length = rows.Length };
        }
        return Flat(rows);

        ColumnBlock Flat(string?[] values)
        {
            byte[][] bytes = [.. values.Select(static v => Encoding.UTF8.GetBytes(v ?? ""))];
            byte* data = scratch.RentPointer<byte>(bytes.Sum(static b => b.Length) + 1);
            Int128* views = scratch.RentPointer<Int128>(values.Length);
            ulong* valid = scratch.RentPointer<ulong>((values.Length + 63) / 64);
            new Span<ulong>(valid, (values.Length + 63) / 64).Clear();
            int at = 0;
            for (int i = 0; i < values.Length; i++)
            {
                bytes[i].CopyTo(new Span<byte>(data + at, bytes[i].Length));
                views[i] = NativeBinaryViewBuilder.View(bytes[i], 0, at);
                if (bytes[i].Length <= 12) new Span<byte>((byte*)(views + i) + 4 + bytes[i].Length, 12 - bytes[i].Length).Fill(0xEE);
                at += bytes[i].Length;
                if (values[i] is not null) valid[i >> 6] |= 1UL << (i & 63);
                else views[i] = -1; // must not be followed
            }
            ColumnBlock block = ColumnBlock.Flat(StorageType.Views, views, values.Contains(null) ? valid : null, values.Length);
            block.Buffers = scratch.RentPointer<BytesBuffer>(1);
            *block.Buffers = new(data, at);
            block.BufferCount = 1;
            return block;
        }
    }

    private static string?[] Read(ValueSlots slots, int count, BlockScratch scratch)
    {
        string?[] values = new string?[count];
        for (int start = 0; start < count; start += 70)
        {
            int length = Math.Min(70, count - start);
            ColumnBlock block = slots.Read(start, length, scratch);
            for (int i = 0; i < length; i++) values[start + i] = block.Valid == null || (block.Valid[i >> 6] >> (i & 63) & 1) != 0 ? Encoding.UTF8.GetString(block.Bytes(i)) : null;
        }
        return values;
    }

    [Fact]
    public void Strings_SetReplacedMergedAndPutTogether()
    {
        for (int round = 0; round < 400; round++)
        {
            Random random = new(round);
            using BlockScratch scratch = new();
            List<TextSlots> parts = [];
            List<int> counts = [];
            List<string?> expected = [];
            for (int part = random.Next(1, 4); part > 0; part--)
            {
                TextSlots slots = new();
                parts.Add(slots);
                string?[] model = [];
                for (int step = random.Next(1, 12); step > 0; step--)
                {
                    int grown = model.Length + random.Next(80);
                    slots.Grow(model.Length, grown);
                    Array.Resize(ref model, grown);
                    if (grown == 0) continue;
                    using TextSlots other = new();
                    string?[] rows = [.. Enumerable.Range(0, random.Next(1, 200)).Select(_ => s_texts[random.Next(s_texts.Length)])];
                    int[] taken = [.. Enumerable.Range(0, rows.Length).Where(_ => random.Next(3) == 0).Take(grown)], to = [.. Enumerable.Range(0, grown)];
                    random.Shuffle(to);
                    fixed (int* from = taken, target = to)
                    {
                        if (random.Next(2) == 0) slots.Set(Texts(random, rows, scratch), from, target, taken.Length, scratch);
                        else
                        {
                            // By way of slots of another.
                            other.Grow(0, rows.Length);
                            int[] every = [.. Enumerable.Range(0, rows.Length)];
                            fixed (int* all = every) other.Set(Texts(random, rows, scratch), all, all, rows.Length, scratch);
                            slots.Set(other, from, target, taken.Length);
                        }
                    }
                    for (int i = 0; i < taken.Length; i++) model[to[i]] = rows[taken[i]];
                    Assert.Equal(model, Read(slots, model.Length, scratch));
                }
                if (random.Next(2) == 0 && model.Length > 0)
                {
                    int[] order = [.. Enumerable.Range(0, model.Length)];
                    random.Shuffle(order);
                    slots.Reorder(order);
                    model = [.. order.Select(o => model[o])];
                }
                expected.AddRange(model);
                Assert.Equal(model, Read(slots, model.Length, scratch));
                counts.Add(model.Length);
            }
            using TextSlots whole = new();
            whole.Reserve(expected.Count + 1, parts.Count);
            for (int p = 0, at = 0; p < parts.Count; at += counts[p++]) whole.Put(parts[p], p, counts[p], at);
            foreach (TextSlots slots in parts) slots.Dispose();
            Assert.Equal(expected, Read(whole, expected.Count, scratch));
        }
    }

    /// <summary>Lists, maps and structs of every kind, set, replaced, copied, put in order and together of parts, against the rows' texts.</summary>
    [Fact]
    public void NestedValues_SetReplacedMergedAndPutTogether()
    {
        foreach (var (t, type) in NestedArrays.Types.Index())
        {
            for (int round = 0; round < 12; round++)
            {
                Random random = new(1000 * t + round);
                using BlockScratch scratch = new();
                List<ValueSlots> parts = [];
                List<int> counts = [];
                List<string> expected = [];
                for (int part = random.Next(1, 4); part > 0; part--)
                {
                    ValueSlots slots = ValueSlots.Create(type);
                    parts.Add(slots);
                    string[] model = [];
                    for (int step = random.Next(1, 10); step > 0; step--)
                    {
                        int before = model.Length, grown = before + random.Next(30);
                        slots.Grow(before, grown);
                        Array.Resize(ref model, grown);
                        model.AsSpan(before).Fill("null");
                        if (grown == 0) continue;
                        IArrowArray rows = NestedArrays.Make(random, type, random.Next(1, 90));
                        using ArrowBlocks blocks = new();
                        blocks.Open([rows], views: true);
                        ColumnBlock block = blocks.Block(0, 0, rows.Length, scratch);
                        // (A slot may be named twice: the last one counts.)
                        int[] taken = [.. Enumerable.Range(0, rows.Length).Where(_ => random.Next(3) == 0)], to = [.. taken.Select(_ => random.Next(grown))];
                        fixed (int* from = taken, target = to)
                        {
                            if (random.Next(2) == 0) slots.Set(block, from, target, taken.Length, scratch);
                            else
                            {
                                using ValueSlots other = ValueSlots.Create(type);
                                other.Grow(0, rows.Length);
                                int[] every = [.. Enumerable.Range(0, rows.Length)];
                                fixed (int* all = every) other.Set(block, all, all, rows.Length, scratch);
                                slots.Set(other, from, target, taken.Length);
                            }
                        }
                        for (int i = 0; i < taken.Length; i++) model[to[i]] = NestedArrays.Render(rows, taken[i]);
                        Assert.Equal(model, Rendered(slots, type, model.Length, scratch));
                    }
                    if (random.Next(2) == 0 && model.Length > 0)
                    {
                        int[] order = [.. Enumerable.Range(0, model.Length)];
                        random.Shuffle(order);
                        slots.Reorder(order);
                        model = [.. order.Select(o => model[o])];
                        Assert.Equal(model, Rendered(slots, type, model.Length, scratch));
                    }
                    expected.AddRange(model);
                    counts.Add(model.Length);
                }
                using ValueSlots whole = ValueSlots.Create(type);
                whole.Reserve(expected.Count + 1, parts.Count);
                for (int p = 0, at = 0; p < parts.Count; at += counts[p++]) whole.Put(parts[p], p, counts[p], at);
                foreach (ValueSlots slots in parts) slots.Dispose();
                Assert.Equal(expected, Rendered(whole, type, expected.Count, scratch));
                int[] mixed = [.. Enumerable.Range(0, expected.Count)];
                random.Shuffle(mixed);
                whole.Reorder(mixed);
                Assert.Equal(mixed.Select(m => expected[m]), Rendered(whole, type, expected.Count, scratch));
            }
        }
    }

    private static string[] Rendered(ValueSlots slots, IArrowType type, int count, BlockScratch scratch)
    {
        using BlockAppender appender = new(new Schema([new Field("v", type, true)], null));
        for (int start = 0; start < count; start += 20) appender.Append([slots.Read(start, Math.Min(20, count - start), scratch)], Math.Min(20, count - start), scratch, share: false);
        using RecordBatch batch = appender.Take();
        return [.. Enumerable.Range(0, count).Select(i => NestedArrays.Render(batch.Column(0), i))];
    }

    /// <summary>Lists replaced over and over take room for those that are there, not for all that were; and more items than there may be are refused.</summary>
    [Fact]
    public void TheItemsOfReplacedLists_AreWonBack()
    {
        ListType type = new(Int32Type.Default);
        using ListSlots slots = new(Int32Type.Default, most: 1000);
        slots.Grow(0, 20);
        string[] model = [.. Enumerable.Repeat("null", 20)];
        Random random = new(7);
        for (int i = 0; i < 500; i++)
        {
            int[] to = [random.Next(20)];
            string row = Set(to);
            model[to[0]] = row;
        }
        using (BlockScratch scratch = new()) Assert.Equal(model, Rendered(slots, type, 20, scratch));
        Assert.InRange(slots.Room, 1, 500);
        slots.Clear();
        slots.Grow(0, 2000);
        Assert.Contains("more than 1000 items", Assert.Throws<NotSupportedException>(() =>
        {
            for (int slot = 0; slot < 2000; slot++) Set([slot]);
        }).Message);

        string Set(int[] to)
        {
            using BlockScratch scratch = new();
            using ArrowBlocks blocks = new();
            IArrowArray rows = NestedArrays.Make(random, type, 1);
            blocks.Open([rows], views: true);
            int row = 0;
            fixed (int* target = to) slots.Set(blocks.Block(0, 0, 1, scratch), &row, target, 1, scratch);
            return NestedArrays.Render(rows, 0);
        }
    }

    [Fact]
    public void TheLeastAndTheGreatest_AreThoseOfTheBytes()
    {
        for (int round = 0; round < 400; round++)
        {
            Random random = new(round);
            bool greatest = random.Next(2) == 0;
            int groups = random.Next(1, 20);
            using BlockScratch scratch = new();
            using TextSlots slots = new(), other = new();
            slots.Grow(0, groups);
            other.Grow(0, groups);
            string?[] model = new string?[groups];
            for (int block = random.Next(1, 6); block > 0; block--)
            {
                TextSlots target = random.Next(2) == 0 ? slots : other;
                string?[] rows = [.. Enumerable.Range(0, random.Next(1, 150)).Select(_ => s_texts[random.Next(s_texts.Length)])];
                int[] of = [.. rows.Select(_ => random.Next(groups))];
                bool one = random.Next(3) == 0;
                if (one) Array.Fill(of, of[0]);
                fixed (int* group = of) target.Pick(Texts(random, rows, scratch), one ? null : group, of[0], greatest, scratch);
                for (int i = 0; i < rows.Length; i++)
                {
                    if (rows[i] is { } value && (model[of[i]] is not { } best || Encoding.UTF8.GetBytes(value).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(best)) is var order && (greatest ? order > 0 : order < 0))) model[of[i]] = value;
                }
            }
            int[] same = [.. Enumerable.Range(0, groups)];
            slots.Pick(other, same, 0, greatest);
            Assert.Equal(model, Read(slots, groups, scratch));
        }
    }

    /// <summary>Strings replaced over and over take memory for those that are there, not for all that were; and more than there may be is refused.</summary>
    [Fact]
    public void WhatWasReplaced_IsWonBack()
    {
        using BlockScratch scratch = new();
        using TextSlots slots = new(most: 200_000);
        slots.Grow(0, 100);
        Random random = new(5);
        string?[] model = new string?[100];
        for (int i = 0; i < 20_000; i++)
        {
            scratch.Reset();
            int slot = random.Next(100), row = 0;
            model[slot] = new string((char)('a' + random.Next(26)), random.Next(1000));
            slots.Set(Texts(random, [model[slot]], scratch), &row, &slot, 1, scratch);
        }
        Assert.Equal(model, Read(slots, 100, scratch));
        Assert.InRange(slots.BytesUsed, 1, 200_000);
        slots.Clear();
        slots.Grow(0, 300);
        Assert.Contains("more than 200000 bytes", Assert.Throws<NotSupportedException>(() =>
        {
            for (int slot = 0; slot < 300; slot++)
            {
                int row = 0, to = slot;
                slots.Set(Texts(random, [new string('x', 1000)], scratch), &row, &to, 1, scratch);
            }
        }).Message);
    }

    /// <summary>The first and the last rows of groups, blocks coming in any order, in tables that are merged.</summary>
    [Fact]
    public void RowPlaces_FindTheFirstAndTheLast()
    {
        for (int round = 0; round < 600; round++)
        {
            Random random = new(round);
            bool last = random.Next(2) == 0, skips = random.Next(2) == 0;
            using BlockScratch scratch = new();
            RowPlaces[] tables = [new(last, skips), new(last, skips)];
            int[] counts = [0, 0];
            long[] newest = [-1, -1];
            Dictionary<int, Int128>[] shown = [[], []]; // the place of the row whose value each group holds, as told
            Dictionary<int, Int128> model = [];
            int most = random.Next(1, 100);
            // Morsels in any order; the rows of one in order, some blocks of them.
            int[] morsels = [.. Enumerable.Range(0, random.Next(1, 8))];
            if (random.Next(2) == 0) random.Shuffle(morsels);
            foreach (int morsel in morsels)
            {
                int t = random.Next(2);
                Int128 at = (Int128)morsel << 64;
                bool late = morsel < newest[t];
                newest[t] = Math.Max(newest[t], morsel);
                for (int block = random.Next(1, 4); block > 0; block--)
                {
                    int length = random.Next(1, 150), known = counts[t];
                    int[] groups = [.. Enumerable.Range(0, length).Select(_ => random.Next(most))];
                    // Numbered as they appear.
                    for (int i = 0; i < length; i++) if (groups[i] >= counts[t]) groups[i] = random.Next(4) == 0 || counts[t] == 0 ? counts[t]++ : random.Next(counts[t]);
                    bool one = random.Next(4) == 0;
                    if (one) Array.Fill(groups, groups[0] >= known ? known : groups[0]);
                    if (one) counts[t] = Math.Max(known, groups[0] + 1);
                    tables[t].Grow(known, counts[t]);
                    ulong* valid = null;
                    if (skips && random.Next(3) > 0)
                    {
                        valid = scratch.RentPointer<ulong>(3);
                        for (int w = 0; w < 3; w++) valid[w] = (ulong)random.NextInt64() & (ulong)random.NextInt64();
                        for (int i = length; i < 192; i++) valid[i >> 6] &= ~(1UL << (i & 63));
                    }
                    int* rows = scratch.RentPointer<int>(length), slots = scratch.RentPointer<int>(length);
                    int taken;
                    // The rows after one another, or in any order, their places told: a slot may then be written again.
                    Int128[] places = [.. Enumerable.Range(0, length).Select(i => at + i)];
                    bool listed = random.Next(3) == 0;
                    if (listed)
                    {
                        if (random.Next(2) == 0) random.Shuffle(places);
                        newest[t] = long.MaxValue; // others may come before these
                    }
                    fixed (int* of = groups)
                    fixed (Int128* told = places)
                        taken = listed ? tables[t].Take(of, length, valid, told, rows, slots) : tables[t].Take(one ? null : of, groups[0], length, valid, at, known, late, rows, slots);
                    HashSet<int> once = [];
                    for (int k = 0; k < taken; k++)
                    {
                        Assert.True(k == 0 || rows[k] > rows[k - 1]);
                        Assert.Equal(groups[rows[k]], slots[k]);
                        Assert.True(once.Add(slots[k]) || listed);
                        shown[t][slots[k]] = places[rows[k]];
                    }
                    for (int i = 0; i < length; i++)
                    {
                        if (valid != null && (valid[i >> 6] >> (i & 63) & 1) == 0) continue;
                        // Group g of the second table is g + 1000 of all.
                        int group = groups[i] + 1000 * t;
                        model[group] = !model.TryGetValue(group, out Int128 before) ? places[i] : last ? Int128.Max(before, places[i]) : Int128.Min(before, places[i]);
                    }
                    at += length;
                    late |= listed;
                }
            }
            for (int t = 0; t < 2; t++) Assert.Equal(model.Where(m => m.Key / 1000 == t).ToDictionary(static m => m.Key % 1000, static m => m.Value), shown[t]);
            // Group g there is g here.
            int from = Math.Max(counts[0], counts[1]);
            tables[0].Grow(counts[0], from);
            int first = random.Next(counts[1] + 1);
            int[] map = [.. Enumerable.Range(first, counts[1] - first)], froms = new int[map.Length + 1], tos = new int[map.Length + 1];
            int merged;
            fixed (int* a = froms, b = tos) merged = tables[0].Merge(tables[1], map, first, a, b);
            for (int k = 0; k < merged; k++) shown[0][tos[k]] = shown[1][froms[k]];
            foreach (int g in Enumerable.Range(0, from))
            {
                Int128[] places = [.. model.Where(m => m.Key == g || m.Key == g + 1000 && g >= first).Select(static m => m.Value)];
                Assert.Equal(places.Length > 0, shown[0].TryGetValue(g, out Int128 place));
                if (places.Length > 0) Assert.Equal(last ? places.Max() : places.Min(), place);
            }
            // In the order of their rows: those without one behind all, or before them.
            Int128[] all = [.. Enumerable.Range(0, from).Select(g => tables[0][g])];
            if (random.Next(3) == 0 && from > 0) Assert.Equal(all.Zip(all.Skip(1)).All(static p => p.First < p.Second), tables[0].InOrder(from));
            int[] order = new int[from];
            tables[0].Sort(order, threads: random.Next(1, 4));
            Assert.Equal(Enumerable.Range(0, from), order.Order());
            Assert.Equal(all.Order(), order.Select(g => all[g]));
            foreach (RowPlaces table in tables) table.Dispose();
        }
    }
}
