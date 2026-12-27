using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using static Polars.TestSupport.NestedArrays;

namespace Sazanami.Tests;

/// <summary>
/// The kernels that look into lists, maps and structs (<see cref="NestedBlocks"/>) against the arrays read row by row:
/// lengths, items, a map's keys, values and the value of a key, maps made of keys and values, and equality where the
/// values lie; with all rows wanted and with some.
/// </summary>
public unsafe class NestedKernelTests
{
    private static readonly MapType Texts = new(StringType.Default, Int32Type.Default), Numbers = new(Int64Type.Default, new ListType(StringViewType.Default));

    private static ulong[] Mask(Random random, int n)
    {
        var mask = new ulong[(n + 63) / 64];
        int shape = random.Next(4);
        for (int i = 0; i < n; i++)
        {
            if (shape switch { 0 => true, 1 => random.Next(2) == 0, 2 => i / 5 % 2 == 0, _ => random.Next(8) == 0 }) mask[i >> 6] |= 1UL << (i & 63);
        }
        return mask;
    }

    private static bool Has(ReadOnlySpan<ulong> mask, int i) => mask.IsEmpty || (mask[i >> 6] >> (i & 63) & 1) != 0;

    private static bool? Bit(in ColumnBlock block, int i) =>
        block.Storage == StorageType.Null || block.Valid != null && (block.Valid[i >> 6] >> (i & 63) & 1) == 0 ? null : (((ulong*)block.Values)[i >> 6] >> (i & 63) & 1) != 0;

    private static List<string> Rendered(IArrowType type, in ColumnBlock block, BlockScratch scratch)
    {
        using var appender = new BlockAppender(new Schema([new Field("v", type, true)], null));
        appender.Append([block], block.Length, scratch);
        using RecordBatch batch = appender.Take();
        return [.. Enumerable.Range(0, batch.Length).Select(i => Render(batch.Column(0), i))];
    }

    /// <summary>The items of lists of lists as one list, with items under null lists too, and the place of an item in each list, against the rows' items.</summary>
    [Fact]
    public void ListsFlattened_AndThePlaceOfAnItem()
    {
        IArrowType[] listed = [.. Types.Where(static t => t is ListType or LargeListType)];
        int copied = 0, found = 0, none = 0, longer = 0;
        for (int round = 0; round < 150; round++)
        {
            Random random = new(round);
            int rows = random.Next(1, 250);
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            IArrowType inner = listed[random.Next(listed.Length)], item = ((NestedType)inner).Fields[0].DataType;
            IArrowArray outer = Make(random, new ListType(inner), rows), lists = Make(random, inner, rows);
            blocks.Open([outer, lists], views: true);
            int start = random.Next(rows), length = rows - start;
            ulong[] wanted = random.Next(2) == 0 ? [] : Mask(random, length);

            ColumnBlock block = blocks.Block(0, start, length, scratch);
            // Some of the lists inside made null where they lie, their items under them.
            ColumnBlock within = block.Items;
            HashSet<int> hidden = [];
            if (random.Next(2) == 0 && within.Length > 0)
            {
                Span<ulong> valid = scratch.RentMask(within.Length);
                valid.Clear();
                for (int k = 0; k < within.Length; k++)
                {
                    if (random.Next(4) == 0) hidden.Add(k);
                    else if (NestedBlocks.IsValid(within, k)) valid[k >> 6] |= 1UL << (k & 63);
                }
                ColumnBlock* changed = scratch.RentPointer<ColumnBlock>(1);
                fixed (ulong* bits = valid) *changed = within with { Valid = bits }; // scratch: native memory, whose address holds
                block = block with { Entries = changed };
                if (hidden.Any(k => ((int*)within.Values)[k + 1] > ((int*)within.Values)[k])) copied++;
            }
            List<string> flat = Rendered(new ListType(item), ListBlocks.Flattened(block, wanted, scratch), scratch);
            var (lying, begin, _) = Span(outer, start);
            for (int i = 0; i < length; i++)
            {
                if (!Has(wanted, i)) continue;
                var (_, from, count) = Span(outer, start + i);
                List<string> parts = [];
                for (int l = from; l < from + count; l++)
                {
                    if (lying.IsNull(l) || hidden.Contains(l - begin)) continue;
                    var (values, first, many) = Span(lying, l);
                    parts.AddRange(Enumerable.Range(first, many).Select(k => Render(values, k)));
                }
                Assert.Equal(outer.IsNull(start + i) ? "null" : $"[{string.Join(',', parts)}]", flat[i]);
            }

            // The most frequent item of each, by counting; of several the least or the greatest. Then of the same items as fewer, longer lists: those are looked up.
            bool greatest = random.Next(2) == 0;
            ColumnBlock listing = blocks.Block(1, start, length, scratch);
            var (itemsOf, origin, _) = Span(lists, start);
            CheckModes(listing);
            int[] cuts = [0, .. Enumerable.Range(0, length - 1).Select(_ => random.Next(length) < 5 ? random.Next(listing.Items.Length + 1) : 0).Order(), listing.Items.Length];
            int* offsets = scratch.RentPointer<int>(length + 1);
            for (int i = 0; i <= length; i++) offsets[i] = cuts[i];
            longer += Enumerable.Range(0, length).Count(i => cuts[i + 1] - cuts[i] > 32);
            CheckModes(listing with { Values = offsets, Valid = null });

            void CheckModes(ColumnBlock block)
            {
                List<string> modes = Rendered(item, ListBlocks.Mode(block, Kaminari.Sazanami.Expressions.ValueTypes.ValueType(item), greatest, wanted, scratch), scratch);
                int* at = (int*)block.Values;
                for (int i = 0; i < length; i++)
                {
                    if (!Has(wanted, i)) continue;
                    List<(object? Value, int Count, string Text)> counted = [];
                    for (int k = at[i] - at[0]; NestedBlocks.IsValid(block, i) && k < at[i + 1] - at[0]; k++)
                    {
                        object? value = Model(itemsOf, origin + k);
                        if (value is null) continue;
                        int known = counted.FindIndex(c => Compare(c.Value, value) == 0);
                        if (known < 0) counted.Add((value, 1, Render(itemsOf, origin + k)));
                        else counted[known] = counted[known] with { Count = counted[known].Count + 1 };
                    }
                    int most = counted.Count == 0 ? 0 : counted.Max(static c => c.Count);
                    var best = counted.Where(c => c.Count == most).OrderBy(static c => c.Value, Comparer<object?>.Create((a, b) => greatest ? Compare(b, a) : Compare(a, b)));
                    Assert.Equal(counted.Count == 0 ? "null" : best.First().Text, modes[i]);
                }
            }

            // The items of a row's list, one of them for each row, or a null.
            ColumnBlock searched = blocks.Block(1, start, length, scratch);
            int* rowsItems = scratch.RentPointer<int>(length);
            for (int i = 0; i < length; i++)
            {
                int from = ((int*)searched.Values)[i] - ((int*)searched.Values)[0], count = ((int*)searched.Values)[i + 1] - ((int*)searched.Values)[i];
                rowsItems[i] = count > 0 && random.Next(4) > 0 ? from + random.Next(count) : searched.Items.Length > 0 && random.Next(2) == 0 ? random.Next(searched.Items.Length) : -1;
            }
            ColumnBlock looked = BlockKernels.Take(searched.Items, rowsItems, length, nullRows: true, scratch), places = ListBlocks.Position(searched, looked, wanted, scratch);
            for (int i = 0; i < length; i++)
            {
                if (!Has(wanted, i)) continue;
                object? value = rowsItems[i] < 0 ? null : Model(itemsOf, origin + rowsItems[i]);
                int at = Model(lists, start + i) is object?[] items ? System.Array.FindIndex(items, v => Compare(v, value) == 0) : -1;
                bool valid = places.Storage != StorageType.Null && NestedBlocks.IsValid(places, i);
                Assert.Equal(at >= 0, valid);
                if (at >= 0) Assert.Equal(at + 1, ((long*)places.Values)[i]);
                if (at >= 0) found++; else none++;
            }
        }
        Assert.True(copied > 20 && found > 500 && none > 200 && longer > 100, $"{copied} {found} {none} {longer}");

        // The array a row's list lies in, where it starts and how many items it has.
        static (IArrowArray Values, int From, int Count) Span(IArrowArray lists, int row) => lists switch
        {
            ListArray l => (l.Values, l.ValueOffsets[row], l.ValueOffsets[row + 1] - l.ValueOffsets[row]),
            LargeListArray l => (l.Values, (int)l.ValueOffsets[row], (int)(l.ValueOffsets[row + 1] - l.ValueOffsets[row])),
            _ => throw new ArgumentException($"{lists.GetType().Name} is no array of lists."),
        };
    }

    /// <summary>Lists side by side, padded or cut, their items' numbers, and maps of lists of entries, against the rows' texts.</summary>
    [Fact]
    public void ListsSideBySide_NumbersAndMapsOfEntries()
    {
        IArrowType[] listed = [.. Types.Where(static t => t is ListType or LargeListType)];
        StructType entry = new([new Field("k", Int16Type.Default, true), new Field("v", StringViewType.Default, true)]);
        for (int round = 0; round < 150; round++)
        {
            Random random = new(round);
            int rows = random.Next(1, 80);
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            IArrowType[] types = [.. Enumerable.Range(0, random.Next(1, 4)).Select(_ => listed[random.Next(listed.Length)])];
            IArrowArray[] arrays = [.. types.Select(t => Make(random, t, rows))];
            IArrowArray entries = Make(random, new ListType(entry), rows, nulls: random.Next(2) == 0);
            blocks.Open([.. arrays, entries], views: true);
            int start = random.Next(rows), length = rows - start;
            ColumnBlock[] lists = [.. types.Select((_, c) => blocks.Block(c, start, length, scratch))];
            ulong[] wanted = random.Next(2) == 0 ? [] : Mask(random, length);
            bool shortest = random.Next(2) == 0;

            ColumnBlock numbers = ListBlocks.Numbers(lists[0], scratch);
            List<string> counted = Rendered(new ListType(Int64Type.Default), numbers, scratch);
            StructType side = new([.. types.Select((t, c) => new Field($"f{c}", ((NestedType)t).Fields[0].DataType, true)), new Field("n", Int64Type.Default, true)]);
            List<string> zipped = Rendered(new ListType(side), ListBlocks.Zip([.. lists, numbers], shortest, wanted, scratch), scratch);
            ColumnBlock given = blocks.Block(types.Length, start, length, scratch);
            ColumnBlock maps = ListBlocks.MapOfEntries(given, wanted, scratch, out ulong* nullKeys);
            List<string> mapped = Rendered(new MapType(Int16Type.Default, StringViewType.Default), maps, scratch);
            for (int i = 0; i < length; i++)
            {
                string[]?[] own = [.. arrays.Select(a => ItemsOf(a, start + i))];
                string[]? ordinals = own[0] is { } first ? [.. first.Select(static (_, k) => $"{k + 1}")] : null;
                Assert.Equal(Listed(ordinals), counted[i]);
                if (!Has(wanted, i)) continue;
                string[]?[] all = [.. own, ordinals];
                int[] lengths = [.. all.Select(static l => l?.Length ?? 0)];
                IEnumerable<string> structs = Enumerable.Range(0, shortest ? lengths.Min() : lengths.Max()).Select(k => "{" + string.Join(",", all.Select(l => l is not null && k < l.Length ? l[k] : "null")) + "}");
                Assert.Equal(all.All(static l => l is null) ? "null" : Listed([.. structs]), zipped[i]);

                object?[]? pairs = (object?[]?)Model(entries, start + i);
                bool fails = pairs?.Any(static p => p is not object?[] { } e || e[0] is null) == true;
                Assert.Equal(fails, nullKeys != null && (nullKeys[i >> 6] >> (i & 63) & 1) != 0);
                if (fails) continue;
                List<(object Key, object? Value)> kept = [];
                foreach (object?[] pair in pairs?.Cast<object?[]>() ?? [])
                {
                    int known = kept.FindIndex(e => e.Key.Equals(pair[0]));
                    if (known < 0) kept.Add((pair[0]!, pair[1]));
                    else kept[known] = (pair[0]!, pair[1]);
                }
                Assert.Equal(pairs is null ? "null" : "{" + string.Join(",", kept.Select(static e => $"{e.Key}:{(e.Value is byte[] text ? System.Text.Encoding.UTF8.GetString(text) : "null")}")) + "}", mapped[i]);
            }
        }

        static string[]? ItemsOf(IArrowArray lists, int row)
        {
            if (lists.IsNull(row)) return null;
            var (from, count) = Range(lists, row);
            return [.. Enumerable.Range(from, count).Select(k => Render(Items(lists), k))];
        }

        static string Listed(string[]? items) => items is null ? "null" : $"[{string.Join(",", items)}]";
    }

    /// <summary>Two values where they lie compare as the rule of lists, maps and structs as values says.</summary>
    [Fact]
    public void Values_CompareByTheRule()
    {
        foreach (var (t, type) in Types.Index())
        {
            Random random = new(t);
            IArrowArray a = Make(random, type, 60), b = Make(random, type, 60);
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            blocks.Open([a, b], views: true);
            ColumnBlock x = blocks.Block(0, 5, 50, scratch), y = blocks.Block(1, 5, 50, scratch);
            for (int i = 0; i < 50; i++)
            {
                for (int j = 0; j < 50; j++)
                {
                    Assert.Equal(Compare(Model(a, 5 + i), Model(b, 5 + j)), Math.Sign(ListBlocks.Compare(x, i, y, j)));
                    Assert.Equal(Compare(Model(a, 5 + i), Model(a, 5 + j)), Math.Sign(ListBlocks.Compare(x, i, x, j)));
                }
            }
        }
    }

    private static (int Start, int Count) Range(IArrowArray lists, int i) => lists switch
    {
        LargeListArray l => ((int)l.ValueOffsets[i], (int)l.GetValueLength(i)),
        ListArray l => (l.ValueOffsets[i], l.GetValueLength(i)),
        _ => throw new NotSupportedException(),
    };

    private static IArrowArray Items(IArrowArray lists) => lists switch
    {
        LargeListArray l => l.Values,
        MapArray m => m.KeyValues,
        ListArray l => l.Values,
        _ => throw new NotSupportedException(),
    };

    /// <summary>Two vectors by .NET's own kernels, whatever lies around them; named where the lengths differ or an item is null, on the rows wanted alone.</summary>
    [Fact]
    public void Measure_IsDotNets_AndNamesTheRowsWithoutOne()
    {
        var random = new Random(20261227);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        for (int round = 0; round < 200; round++)
        {
            int before = random.Next(0, 9), length = random.Next(1, 80), size = random.Next(0, 40), odd = round % 3 == 0 ? 0 : 20;
            using IArrowArray one = Vectors(), other = Vectors();
            blocks.Open([one, other], views: true);
            ColumnBlock x = blocks.Block(0, before, length, scratch), y = blocks.Block(1, before, length, scratch);
            float[] vector = [.. Enumerable.Range(0, size).Select(_ => random.NextSingle() - 0.5f)];
            ulong[] wanted = Mask(random, length);
            foreach (VectorMeasure measure in Enum.GetValues<VectorMeasure>())
            {
                ColumnBlock of = ListBlocks.Measure<float>(x, y, measure, wanted, scratch, out ulong* failed), to = ListBlocks.Measure<float>(x, vector, measure, wanted, scratch, out ulong* failedTo);
                for (int i = 0; i < length; i++)
                {
                    if (!Has(wanted, i)) continue;
                    float?[]? a = Items(one, before + i), b = Items(other, before + i);
                    Check(of, failed, i, a, b);
                    Check(to, failedTo, i, a, [.. vector]);
                }
                // Lists named by their rows, in any order, some of no row: those of the rows, taken.
                int* rows = scratch.RentPointer<int>(length);
                for (int i = 0; i < length; i++) rows[i] = random.Next(round % 2 == 0 ? 0 : -1, length);
                ColumnBlock named = BlockKernels.Refer(y, rows, length, round % 2 != 0, scratch);
                Assert.Equal(BlockEncoding.Dictionary, named.Encoding);
                ColumnBlock by = ListBlocks.Measure<float>(x, named, measure, wanted, scratch, out ulong* failedBy);
                int kept = Kaminari.Sazanami.Filters.Masks.Count(wanted);
                ColumnBlock some = ListBlocks.Measure<float>(BlockKernels.Compact(named, wanted, kept, scratch), vector, measure, default, scratch, out ulong* failedSome);
                for (int i = 0, k = 0; i < length; i++)
                {
                    if (!Has(wanted, i)) continue;
                    float?[]? b = rows[i] < 0 ? null : Items(other, before + rows[i]);
                    Check(by, failedBy, i, Items(one, before + i), b);
                    Check(some, failedSome, k++, b, [.. vector]);
                }

                void Check(in ColumnBlock given, ulong* named, int i, float?[]? a, float?[]? b)
                {
                    bool fails = a is not null && b is not null && (a.Length != b.Length || a.Contains(null) || b.Contains(null));
                    Assert.Equal(fails, named != null && Has(new(named, 2), i));
                    float? expected = a is null || b is null || fails ? null : measure switch
                    {
                        VectorMeasure.InnerProduct => System.Numerics.Tensors.TensorPrimitives.Dot<float>(Plain(a), Plain(b)),
                        VectorMeasure.Distance => a.Length == 0 ? 0 : System.Numerics.Tensors.TensorPrimitives.Distance<float>(Plain(a), Plain(b)),
                        _ => a.Length == 0 ? null : Math.Clamp(System.Numerics.Tensors.TensorPrimitives.CosineSimilarity<float>(Plain(a), Plain(b)), -1, 1),
                    };
                    Assert.Equal(expected, given.Valid != null && !Has(given.ValidWords, i) ? null : ((float*)given.Values)[i]);
                }
            }

            static float[] Plain(float?[] items) => [.. items.Select(static v => v!.Value)];

            static float?[]? Items(IArrowArray lists, int row) => lists.IsNull(row) ? null : [.. (FloatArray)((ListArray)lists).GetSlicedValues(row)];

            IArrowArray Vectors()
            {
                var lists = new ListArray.Builder(FloatType.Default);
                var items = (FloatArray.Builder)lists.ValueBuilder;
                for (int i = 0; i < before + length; i++)
                {
                    int kind = odd == 0 ? 9 : random.Next(odd);
                    if (kind == 0) { lists.AppendNull(); continue; }
                    lists.Append();
                    int count = kind == 1 ? random.Next(0, 40) : size;
                    for (int k = 0; k < count; k++)
                    {
                        if (kind == 2 && random.Next(4) == 0) items.AppendNull();
                        else items.Append(random.NextSingle() - 0.5f);
                    }
                }
                return lists.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
            }
        }
    }

    /// <summary>The whole part of a floating value is .NET's, at the ends of every integer type and beside them; what the type does not hold is named, but for a null row.</summary>
    [Fact]
    public void WholeParts_AreTheIntegersOfTheType()
    {
        using var scratch = new BlockScratch();
        Of<sbyte>(); Of<byte>(); Of<short>(); Of<ushort>(); Of<int>(); Of<uint>(); Of<long>(); Of<ulong>();

        void Of<T>() where T : unmanaged, System.Numerics.IBinaryInteger<T>, System.Numerics.IMinMaxValue<T>
        {
            From<double, T>(Math.BitIncrement, Math.BitDecrement);
            From<float, T>(MathF.BitIncrement, MathF.BitDecrement);
        }

        void From<TFrom, T>(Func<TFrom, TFrom> up, Func<TFrom, TFrom> down)
            where TFrom : unmanaged, System.Numerics.IBinaryFloatingPointIeee754<TFrom>
            where T : unmanaged, System.Numerics.IBinaryInteger<T>, System.Numerics.IMinMaxValue<T>
        {
            TFrom least = TFrom.CreateChecked(T.MinValue), most = TFrom.CreateChecked(T.MaxValue), one = TFrom.One, half = one / (one + one);
            TFrom[] ends = [least, up(least), down(least), least - half, least - one, most, up(most), down(most), most + half, most + one];
            TFrom[] fits = [TFrom.Zero, half, -half, one, one + half];
            foreach (TFrom[] values in (TFrom[][])[fits, [.. fits, .. ends, TFrom.NaN, TFrom.PositiveInfinity, TFrom.NegativeInfinity]])
            {
                int length = values.Length;
                fixed (TFrom* from = values)
                {
                    ulong valid = (1UL << length) - 1 & ~2UL; // the second is null
                    ColumnBlock given = DecimalBlocks.WholeParts<TFrom, T>(ColumnBlock.Flat(StorageTypes.Of<TFrom>(), from, &valid, length), scratch, out ulong* failed);
                    for (int i = 0; i < length; i++)
                    {
                        bool holds = TFrom.IsFinite(values[i]) && System.Numerics.BigInteger.CreateTruncating(values[i]) is var whole && whole >= System.Numerics.BigInteger.CreateChecked(T.MinValue) && whole <= System.Numerics.BigInteger.CreateChecked(T.MaxValue);
                        Assert.Equal(!holds && i != 1, failed != null && Has(new(failed, 1), i));
                        if (holds && i != 1) Assert.Equal(System.Numerics.BigInteger.CreateTruncating(values[i]), System.Numerics.BigInteger.CreateChecked(((T*)given.Values)[i]));
                    }
                }
            }
        }
    }

    /// <summary>The items of a list's rows are counted at every depth: those of the lists among them too.</summary>
    [Fact]
    public void Items_AreCountedAtEveryDepth()
    {
        var lists = new ListArray.Builder(new ListType(FloatType.Default));
        var inner = (ListArray.Builder)lists.ValueBuilder;
        // Row r: r lists, of 10 items each.
        for (int r = 0; r < 5; r++)
        {
            lists.Append();
            for (int k = 0; k < r; k++)
            {
                inner.Append();
                for (int v = 0; v < 10; v++) ((FloatArray.Builder)inner.ValueBuilder).Append(v);
            }
        }
        using ListArray whole = lists.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        using var blocks = new ArrowBlocks();
        blocks.Open([whole]);
        Assert.Equal([10 + 100, 7 + 70, 0], (long[])[blocks.Items(0, 0, 5), blocks.Items(0, 3, 2), blocks.Items(0, 0, 1)]);
        blocks.Open([new ListArray(whole.Data.Slice(2, 3))]);
        Assert.Equal([9 + 90, 4 + 40], (long[])[blocks.Items(0, 0, 3), blocks.Items(0, 2, 1)]);
    }

    /// <summary>Floats measured as doubles are widened, whatever the lengths of the lists beside each other.</summary>
    [Fact]
    public void Measure_OfFloatsAsDoubles_IsThatOfTheWidened()
    {
        var random = new Random(5);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        var floats = new ListArray.Builder(FloatType.Default);
        var doubles = new ListArray.Builder(DoubleType.Default);
        List<double[]> x = [], y = [];
        for (int i = 0; i < 60; i++)
        {
            floats.Append();
            doubles.Append();
            float[] a = [.. Enumerable.Range(0, random.Next(0, 50)).Select(_ => random.NextSingle())];
            double[] b = [.. a.Select(_ => random.NextDouble())];
            ((FloatArray.Builder)floats.ValueBuilder).AppendRange(a);
            ((DoubleArray.Builder)doubles.ValueBuilder).AppendRange(b);
            x.Add([.. a.Select(static v => (double)v)]);
            y.Add(b);
        }
        var pool = Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance;
        using IArrowArray one = floats.Build(pool), other = doubles.Build(pool);
        blocks.Open([one, other], views: true);
        ColumnBlock narrow = blocks.Block(0, 3, 50, scratch), wide = blocks.Block(1, 3, 50, scratch);
        double[] products = ListBlocks.Measure<double>(narrow, wide, VectorMeasure.InnerProduct, default, scratch, out _).As<double>().ToArray();
        double[] own = ListBlocks.Measure<double>(narrow, narrow, VectorMeasure.InnerProduct, default, scratch, out _).As<double>().ToArray();
        for (int i = 0; i < 50; i++)
        {
            Assert.Equal(System.Numerics.Tensors.TensorPrimitives.Dot<double>(x[i + 3], y[i + 3]), products[i]);
            Assert.Equal(System.Numerics.Tensors.TensorPrimitives.Dot<double>(x[i + 3], x[i + 3]), own[i]);
        }
    }

    /// <summary>A vector is no farther than 1 from itself in direction: .NET's own quotient passes 1 for one in four.</summary>
    [Fact]
    public void ACosineSimilarity_IsNeverPastOne()
    {
        var random = new Random(3);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        var lists = new ListArray.Builder(FloatType.Default);
        for (int i = 0; i < 200; i++)
        {
            lists.Append();
            for (int k = 0; k < 24; k++) ((FloatArray.Builder)lists.ValueBuilder).Append(random.NextSingle());
        }
        using IArrowArray made = lists.Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);
        blocks.Open([made], views: true);
        ColumnBlock x = blocks.Block(0, 0, 200, scratch);
        Assert.All(ListBlocks.Measure<float>(x, x, VectorMeasure.CosineSimilarity, default, scratch, out _).As<float>().ToArray(), static s => Assert.InRange(s, 0.99999f, 1f));
    }

    [Fact]
    public void Equal_IsTheRowsEquality_NullWhereEitherIsNull()
    {
        var random = new Random(20261227);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        foreach (IArrowType type in (IArrowType[])[.. Types, Texts, Numbers])
        {
            for (int round = 0; round < 40; round++)
            {
                int before = random.Next(0, 40), length = random.Next(0, 150);
                using IArrowArray made = Make(random, type, before + length + random.Next(0, 40));
                blocks.Open([made], views: true);
                using IArrowArray array = ArrowArrayFactory.Slice(made, before, length); // the rows of the block, to read them by
                scratch.Reset();
                ColumnBlock all = blocks.Block(0, before, length, scratch);
                int[] other = [.. Enumerable.Range(0, length).Select(i => random.Next(8) switch { 0 => -1, < 5 => i, _ => random.Next(length) })];
                ulong[] wanted = round % 3 == 0 ? [] : Mask(random, length);
                bool differ = round % 2 == 1;
                fixed (int* rows = other)
                {
                    ColumnBlock taken = BlockKernels.Take(all, rows, length, nullRows: true, scratch);
                    ColumnBlock equal = NestedBlocks.Equal(all, taken, differ, wanted, scratch), isNull = NestedBlocks.IsNull(taken, not: false, scratch), isNot = NestedBlocks.IsNull(taken, not: true, scratch);
                    for (int i = 0; i < length; i++)
                    {
                        bool none = other[i] < 0 || array.IsNull(other[i]);
                        Assert.Equal(none, Bit(isNull, i));
                        Assert.Equal(!none, Bit(isNot, i));
                        if (!Has(wanted, i)) continue;
                        bool? expected = none || array.IsNull(i) ? null : (Render(array, i) == Render(array, other[i])) != differ;
                        Assert.True(expected == Bit(equal, i), $"{type.Name}, round {round}, row {i} against {other[i]}: {Bit(equal, i)}, not {expected}");
                    }
                }
                blocks.Close();
            }
        }
    }

    /// <summary>A null item is passed over whatever lies in its slot: the sum, the mean and the least of [5, null, 7], [null] and [] with 99 under the nulls.</summary>
    [Fact]
    public void ReducesOfLists_PassOverWhatLiesUnderANullItem()
    {
        long[] values = [5, 99, 7, 99];
        byte[] valid = [0b0101];
        using var items = new Int64Array(new ArrowBuffer(MemoryMarshal.AsBytes(values.AsSpan()).ToArray()), new ArrowBuffer(valid), 4, 2, 0);
        int[] offsets = [0, 3, 4, 4];
        using var lists = new ListArray(new ListType(Int64Type.Default), 3, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray()), items, ArrowBuffer.Empty, 0, 0);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([lists], views: true);
        ColumnBlock all = blocks.Block(0, 0, 3, scratch);
        Assert.Equal([12L, 0L, 0L], ListBlocks.Sum(all, StorageType.Int64, default, scratch).As<long>().ToArray());
        ColumnBlock mean = ListBlocks.Mean(all, default, scratch);
        Assert.Equal(6.0, mean.As<double>()[0]);
        Assert.Equal(0b001UL, mean.Valid[0]);
        Assert.Equal(["5", "null", "null"], Rendered(Int64Type.Default, ListBlocks.Extreme(all, greatest: false, default, scratch), scratch));
        Assert.Equal(["7", "null", "null"], Rendered(Int64Type.Default, ListBlocks.Extreme(all, greatest: true, default, scratch), scratch));
        blocks.Close();
    }

    /// <summary>
    /// A sum of decimals fails by its total alone: sums on the way may pass what 128 bits hold and come back; a total of 39
    /// digits, or one that never came back, has no value.
    /// </summary>
    [Fact]
    public void ASumOfDecimals_FailsByItsTotalAlone()
    {
        Int128 most = Int128.Parse("99999999999999999999999999999999999999");
        // [most, most, -most, -most, 5] = 5; [most, 1] has 39 digits; [most x 4] is past 128 bits and inside the limit when wrapped; [] = 0.
        Int128[] values = [most, most, -most, -most, 5, most, 1, most, most, most, most];
        using var items = new Decimal128Array(new ArrayData(new Decimal128Type(38, 2), values.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes(values.AsSpan()).ToArray())]));
        int[] offsets = [0, 5, 7, 11, 11];
        using var lists = new ListArray(new ListType(items.Data.DataType), 4, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray()), items, ArrowBuffer.Empty, 0, 0);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([lists], views: true);
        ColumnBlock sums = ListBlocks.SumDecimals(blocks.Block(0, 0, 4, scratch), default, scratch, out ulong* failed);
        Assert.True(failed != null);
        Assert.Equal(0b0110UL, failed[0]);
        Assert.Equal((Int128)5, sums.As<Int128>()[0]);
        Assert.Equal((Int128)0, sums.As<Int128>()[3]);
        ListBlocks.SumDecimals(blocks.Block(0, 0, 1, scratch), default, scratch, out failed);
        Assert.True(failed == null);
        blocks.Close();
    }

    /// <summary>Floating items: the least and the greatest pass a NaN over unless every item is one; a NaN is found among NaNs and -0.0 is 0.0; Float32 items are added as doubles.</summary>
    [Fact]
    public void FloatingItems_AreReducedAndFoundByTheRuleOfValues()
    {
        double[] values = [double.NaN, 2, -1, double.NaN, double.NaN, -0.0];
        using var items = new DoubleArray(new ArrowBuffer(MemoryMarshal.AsBytes(values.AsSpan()).ToArray()), ArrowBuffer.Empty, values.Length, 0, 0);
        int[] offsets = [0, 3, 5, 6];
        using var lists = new ListArray(new ListType(DoubleType.Default), 3, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray()), items, ArrowBuffer.Empty, 0, 0);
        float[] singles = [16777216f, 1f, 1f];
        using var floats = new FloatArray(new ArrowBuffer(MemoryMarshal.AsBytes(singles.AsSpan()).ToArray()), ArrowBuffer.Empty, 3, 0, 0);
        int[] one = [0, 3];
        using var single = new ListArray(new ListType(FloatType.Default), 1, new ArrowBuffer(MemoryMarshal.AsBytes(one.AsSpan()).ToArray()), floats, ArrowBuffer.Empty, 0, 0);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([lists, single], views: true);
        ColumnBlock all = blocks.Block(0, 0, 3, scratch);
        Assert.Equal([-1, double.NaN, -0.0], ListBlocks.Extreme(all, greatest: false, default, scratch).As<double>().ToArray());
        Assert.Equal([2, double.NaN, -0.0], ListBlocks.Extreme(all, greatest: true, default, scratch).As<double>().ToArray());
        double nan = double.NaN, zero = 0.0;
        ColumnBlock looked = ColumnBlock.Flat(StorageType.Float64, &nan, null, 3);
        looked.Encoding = BlockEncoding.Constant;
        Assert.Equal(0b011UL, ListBlocks.Contains(all, looked, nullsEqual: true, default, scratch).Bits[0]);
        looked.Values = &zero;
        Assert.Equal(0b100UL, ListBlocks.Contains(all, looked, nullsEqual: true, default, scratch).Bits[0]);
        // As floats one after another the two ones are lost; as doubles they are not.
        Assert.Equal(singles.Sum(), ListBlocks.Sum(blocks.Block(1, 0, 1, scratch), StorageType.Float32, default, scratch).As<float>()[0]);
        Assert.Equal(16777218f, singles.Sum());
        blocks.Close();
    }

    /// <summary>Floating items in order and each once: a null first, NaN the largest and one value, -0.0 and 0.0 one value, equal items as they were.</summary>
    [Fact]
    public void FloatingItems_AreOrderedAndToldApartByTheRuleOfValues()
    {
        double[] values = [double.NaN, 1, 99, -0.0, double.NaN, 0.0, -2];
        byte[] valid = [0b1111011];
        using var items = new DoubleArray(new ArrowBuffer(MemoryMarshal.AsBytes(values.AsSpan()).ToArray()), new ArrowBuffer(valid), values.Length, 1, 0);
        int[] offsets = [0, 7];
        using var lists = new ListArray(new ListType(DoubleType.Default), 1, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray()), items, ArrowBuffer.Empty, 0, 0);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([lists], views: true);
        ColumnBlock all = blocks.Block(0, 0, 1, scratch);
        var type = new ListType(DoubleType.Default);
        Assert.Equal(["[null,-2,-0,0,1,NaN,NaN]"], Rendered(type, ListBlocks.Sort(all, descending: false, distinct: false, default, scratch), scratch));
        Assert.Equal(["[NaN,NaN,1,-0,0,-2,null]"], Rendered(type, ListBlocks.Sort(all, descending: true, distinct: false, default, scratch), scratch));
        Assert.Equal(["[NaN,1,null,-0,-2]"], Rendered(type, ListBlocks.Sort(all, descending: false, distinct: true, default, scratch), scratch));
        blocks.Close();
    }

    /// <summary>
    /// Two lists one behind another: every item of the first, then every one of the second, null ones and repeated ones too; null
    /// where either list is null. From blocks that start inside their columns (the offsets do not start at 0).
    /// </summary>
    [Fact]
    public void Concat_PutsTheSecondListsItemsBehindTheFirsts()
    {
        static IArrowArray Lists(long?[]?[] rows)
        {
            var values = new Int64Array.Builder();
            int[] offsets = new int[rows.Length + 1];
            byte[] valid = new byte[(rows.Length + 7) / 8];
            for (int i = 0; i < rows.Length; i++)
            {
                offsets[i + 1] = offsets[i] + (rows[i]?.Length ?? 0);
                if (rows[i] is not { } row) continue;
                valid[i >> 3] |= (byte)(1 << (i & 7));
                foreach (long? v in row) _ = v is { } some ? values.Append(some) : values.AppendNull();
            }
            ArrowBuffer[] buffers = [new ArrowBuffer(valid), new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())];
            return ArrowArrayFactory.BuildArray(new ArrayData(new ListType(Int64Type.Default), rows.Length, rows.Count(static r => r is null), 0, buffers, [values.Build().Data]));
        }
        using IArrowArray left = Lists([[9], [1, null], null, [], [3, 3], [5]]), right = Lists([[9, 9], [null, 2], [1], [], null, [6, 7, 6]]);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([left, right], views: true);
        var type = new ListType(Int64Type.Default);
        ColumnBlock a = blocks.Block(0, 1, 5, scratch), b = blocks.Block(1, 1, 5, scratch);
        Assert.Equal(["[1,null,null,2]", "null", "[]", "null", "[5,6,7,6]"], Rendered(type, ListBlocks.Concat(a, b, default, scratch), scratch));
        Assert.Equal(["[null,2,1,null]", "null", "[]", "null", "[6,7,6,5]"], Rendered(type, ListBlocks.Concat(b, a, default, scratch), scratch));
        blocks.Close();
    }

    /// <summary>Inside a value every NaN is one value and -0.0 is 0.0; a null is a null's equal and no other's.</summary>
    [Fact]
    public void Equal_TakesNaNsAsOneValue_AndZerosAsOne()
    {
        static IArrowArray Lists(double?[][] rows)
        {
            var values = new DoubleArray.Builder();
            int[] offsets = new int[rows.Length + 1];
            for (int i = 0; i < rows.Length; i++)
            {
                foreach (double? v in rows[i]) _ = v is { } some ? values.Append(some) : values.AppendNull();
                offsets[i + 1] = offsets[i] + rows[i].Length;
            }
            return ArrowArrayFactory.BuildArray(new ArrayData(new ListType(DoubleType.Default), rows.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())], [values.Build().Data]));
        }
        double otherNaN = BitConverter.Int64BitsToDouble(0x7FF8000000000001);
        using IArrowArray left = Lists([[double.NaN, 0.0], [1, null], [1, null], [1, 2], []]), right = Lists([[otherNaN, -0.0], [1, null], [1, 0], [1], []]);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([left, right], views: true);
        ColumnBlock equal = NestedBlocks.Equal(blocks.Block(0, 0, 5, scratch), blocks.Block(1, 0, 5, scratch), differ: false, default, scratch);
        Assert.Equal([true, true, false, false, true], Enumerable.Range(0, 5).Select(i => Bit(equal, i)));
    }

    [Fact]
    public void LengthsAndItems_AreTheLists()
    {
        var random = new Random(4);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        foreach (IArrowType type in Types.Where(static t => t is ListType or LargeListType).Append(Texts))
        {
            IArrowType item = type switch { MapType m => m.KeyValueType, LargeListType l => l.ValueDataType, _ => ((ListType)type).ValueDataType };
            for (int round = 0; round < 40; round++)
            {
                int before = random.Next(0, 40), length = random.Next(0, 150);
                using IArrowArray made = Make(random, type, before + length + random.Next(0, 40));
                using IArrowArray array = ArrowArrayFactory.Slice(made, before, length); // the rows of the block, to read them by
                var at = new Int64Array.Builder();
                for (int i = 0; i < length; i++) _ = random.Next(7) == 0 ? at.AppendNull() : at.Append(random.Next(-1, 5));
                using Int64Array index = at.Build();
                blocks.Open([made, index], views: true);
                scratch.Reset();
                ColumnBlock all = blocks.Block(0, before, length, scratch), lengths = NestedBlocks.Lengths(all, scratch);
                ulong[] wanted = round % 3 == 0 ? [] : Mask(random, length);
                bool constant = round % 4 == 1 && length > 0;
                ColumnBlock indices = blocks.Block(1, 0, constant ? 1 : length, scratch);
                if (constant) (indices.Encoding, indices.Length) = (BlockEncoding.Constant, length);
                List<string> items = type is MapType ? [] : Rendered(item, NestedBlocks.Item(all, indices, wanted, scratch), scratch);
                for (int i = 0; i < length; i++)
                {
                    var (start, count) = Range(array, i);
                    if (array.IsNull(i)) Assert.True(lengths.Valid != null && (lengths.Valid[i >> 6] >> (i & 63) & 1) == 0);
                    else Assert.Equal((uint)count, ((uint*)lengths.Values)[i]);
                    if (type is MapType || !Has(wanted, i)) continue;
                    long? k = index.GetValue(constant ? 0 : i);
                    string expected = array.IsNull(i) || k is null or < 0 || k >= count ? "null" : Render(Items(array), start + (int)k.Value);
                    Assert.True(expected == items[i], $"{type.Name}, round {round}, row {i}, item {k}: {items[i]}, not {expected}");
                }
                blocks.Close();
            }
        }
    }

    /// <summary>
    /// The rows lists explode into, a few at a time: for every item its row and its number among the block's items, a row without an item
    /// for a list without items or a null one where that is asked for, none for a row not wanted. And the lists with one without items
    /// in place of each null one.
    /// </summary>
    [Fact]
    public void RowsOfItems_AreEveryItemInOrder_AndNullListsAreReadAsEmpty()
    {
        var random = new Random(6);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        int without = 0, split = 0;
        foreach (IArrowType type in Types.Where(static t => t is ListType or LargeListType))
        {
            IArrowType item = type is LargeListType l ? l.ValueDataType : ((ListType)type).ValueDataType;
            for (int round = 0; round < 40; round++)
            {
                int before = random.Next(0, 40), length = random.Next(0, 120);
                using IArrowArray made = Make(random, type, before + length + random.Next(0, 40));
                using IArrowArray array = ArrowArrayFactory.Slice(made, before, length);
                blocks.Open([made], views: true);
                scratch.Reset();
                ColumnBlock all = round % 9 == 8 ? ColumnBlock.Nulls(length) : blocks.Block(0, before, length, scratch);
                bool none = all.Storage == StorageType.Null;
                ulong[] wanted = round % 3 == 0 ? [] : Mask(random, length);
                bool emptyAsNull = random.Next(2) == 0, keepNulls = random.Next(2) == 0;
                int most = random.Next(1, 30), firstItem = length == 0 ? 0 : Range(array, 0).Start;
                List<(int Row, int Item)> expected = [], got = [];
                for (int i = 0; i < length; i++)
                {
                    if (!Has(wanted, i)) continue;
                    var (start, count) = Range(array, i);
                    bool isNull = none || array.IsNull(i);
                    if (isNull || count == 0)
                    {
                        if (isNull ? keepNulls : emptyAsNull) expected.Add((i, -1));
                        continue;
                    }
                    for (int k = 0; k < count; k++) expected.Add((i, start - firstItem + k));
                    split += count > most ? 1 : 0;
                }
                int* rows = scratch.RentPointer<int>(most), items = scratch.RentPointer<int>(most);
                for (int row = 0, taken = 0; row < length;)
                {
                    int count = ListBlocks.Exploded(all, wanted, emptyAsNull, keepNulls, ref row, ref taken, rows, items, most, out bool nulls);
                    Assert.InRange(count, 0, most);
                    Assert.True(count > 0 || row == length, "No row, and more to come");
                    Assert.Equal(new ReadOnlySpan<int>(items, count).Contains(-1), nulls);
                    for (int i = 0; i < count; i++) got.Add((rows[i], items[i]));
                }
                Assert.True(expected.SequenceEqual(got), $"{type.Name}, round {round}: other rows");
                without += expected.Count(static r => r.Item < 0);
                if (!none)
                {
                    // Each item where its number says: the one of its list.
                    int[] numbers = [.. got.Select(static r => r.Item)];
                    fixed (int* taken = numbers)
                    {
                        List<string> values = Rendered(item, BlockKernels.Take(all.Items, taken, numbers.Length, nullRows: true, scratch), scratch);
                        Assert.Equal(got.Select(r => r.Item < 0 ? "null" : Render(Items(array), firstItem + r.Item)), values);
                    }
                }
                ColumnBlock filled = ListBlocks.OrEmpty(all, scratch), lengths = NestedBlocks.Lengths(filled, scratch);
                Assert.True(filled.Valid == null && lengths.Valid == null);
                List<string> lists = none ? [] : Rendered(type, filled, scratch);
                for (int i = 0; i < length; i++)
                {
                    bool isNull = none || array.IsNull(i);
                    Assert.Equal(isNull ? 0u : (uint)Range(array, i).Count, ((uint*)lengths.Values)[i]);
                    if (!isNull) Assert.Equal(Render(array, i), lists[i]);
                }
                blocks.Close();
            }
        }
        Assert.True(without > 50 && split > 50, $"{without} rows without an item, {split} lists over several calls");
    }

    [Fact]
    public void AMapsKeysValuesAndTheValueOfAKey_AreItsEntries()
    {
        var random = new Random(5);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        foreach (MapType type in (MapType[])[Texts, Numbers])
        {
            for (int round = 0; round < 60; round++)
            {
                int before = random.Next(0, 40), length = random.Next(0, 150);
                using IArrowArray made = Make(random, type, before + length + random.Next(0, 40));
                using var array = (MapArray)ArrowArrayFactory.Slice(made, before, length); // the rows of the block, to read them by
                // Keys to look for: of the row's own map (any of its entries: a key may come twice), of another, of none; some null.
                int Entry(int i) => array.GetValueLength(i) > 0 && random.Next(3) > 0 ? array.ValueOffsets[i] + random.Next(array.GetValueLength(i)) : array.Keys.Length > 0 && random.Next(2) == 0 ? random.Next(array.Keys.Length) : -1;
                using IArrowArray looked = type == Texts
                    ? new StringArray.Builder().AppendRange(Enumerable.Range(0, length).Select(i => random.Next(6) == 0 ? null : Entry(i) is >= 0 and var e ? ((StringArray)array.Keys).GetString(e) : "no key")).Build()
                    : new Int64Array.Builder().AppendRange(Enumerable.Range(0, length).Select(i => Entry(i) is >= 0 and var e ? ((Int64Array)array.Keys).GetValue(e)!.Value : 7L)).Build();
                blocks.Open([made, looked], views: true);
                scratch.Reset();
                ColumnBlock all = blocks.Block(0, before, length, scratch);
                ulong[] wanted = round % 3 == 0 ? [] : Mask(random, length);
                bool constant = round % 4 == 1 && length > 0;
                ColumnBlock key = blocks.Block(1, 0, constant ? 1 : length, scratch);
                if (constant) (key.Encoding, key.Length) = (BlockEncoding.Constant, length);
                List<string> keys = Rendered(new ListType(type.KeyField.DataType), NestedBlocks.MapPart(all, 0, scratch), scratch), values = Rendered(new ListType(type.ValueField.DataType), NestedBlocks.MapPart(all, 1, scratch), scratch);
                List<string> found = Rendered(type.ValueField.DataType, NestedBlocks.MapValue(all, key, wanted, scratch), scratch);
                ColumnBlock has = NestedBlocks.MapHas(all, key, wanted, scratch);
                for (int i = 0; i < length; i++)
                {
                    IEnumerable<int> entries = Enumerable.Range(array.ValueOffsets[i], array.GetValueLength(i));
                    Assert.Equal(array.IsNull(i) ? "null" : "[" + string.Join(",", entries.Select(j => Render(array.Keys, j))) + "]", keys[i]);
                    Assert.Equal(array.IsNull(i) ? "null" : "[" + string.Join(",", entries.Select(j => Render(array.Values, j))) + "]", values[i]);
                    if (!Has(wanted, i)) continue;
                    int at = constant ? 0 : i;
                    int entry = array.IsNull(i) || looked.IsNull(at) ? -1 : entries.Where(j => Render(array.Keys, j) == Render(looked, at)).DefaultIfEmpty(-1).First();
                    Assert.True((entry < 0 ? "null" : Render(array.Values, entry)) == found[i], $"{type.Name}, round {round}, row {i}: {found[i]}");
                    Assert.Equal(array.IsNull(i) ? null : entry >= 0, Bit(has, i));
                }
                blocks.Close();
            }
        }
    }

    /// <summary>A key a map holds twice is found at its first entry; a null key is not found, whatever lies under it (0, an empty string).</summary>
    [Fact]
    public void AKeyHeldTwice_IsFoundFirst_AndANullKeyNever()
    {
        static IArrowArray Maps(IArrowArray keys, int[] values, int[] offsets)
        {
            var type = new MapType(keys.Data.DataType, Int32Type.Default);
            Int32Array held = new Int32Array.Builder().AppendRange(values).Build(); // (held by the map from here on)
            var entries = new ArrayData(type.KeyValueType, values.Length, 0, 0, [ArrowBuffer.Empty], [keys.Data, held.Data]);
            return ArrowArrayFactory.BuildArray(new ArrayData(type, offsets.Length - 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())], [entries]));
        }
        const string Long = "a key longer than what a view holds";
        using IArrowArray numbers = Maps(new Int64Array.Builder().AppendRange([1, 2, 1, 0]).Build(), [10, 20, 30, 5], [0, 3, 4]);
        using IArrowArray texts = Maps(new StringViewArray.Builder().AppendRange(["k", "k", "", Long, Long]).Build(), [1, 2, 7, 3, 4], [0, 2, 3, 5]);
        using IArrowArray number = new Int64Array.Builder().Append(1).AppendNull().Build(), text = new StringViewArray.Builder().Append("k").AppendNull().Append(Long).Build();
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        blocks.Open([numbers, number, texts, text], views: true);
        Assert.Equal(["10", "null"], Rendered(Int32Type.Default, NestedBlocks.MapValue(blocks.Block(0, 0, 2, scratch), blocks.Block(1, 0, 2, scratch), default, scratch), scratch));
        Assert.Equal(["1", "null", "3"], Rendered(Int32Type.Default, NestedBlocks.MapValue(blocks.Block(2, 0, 3, scratch), blocks.Block(3, 0, 3, scratch), default, scratch), scratch));
        ColumnBlock has = NestedBlocks.MapHas(blocks.Block(0, 0, 2, scratch), blocks.Block(1, 0, 2, scratch), default, scratch);
        Assert.Equal([true, false], Enumerable.Range(0, 2).Select(i => Bit(has, i)));
        has = NestedBlocks.MapHas(blocks.Block(2, 0, 3, scratch), blocks.Block(3, 0, 3, scratch), default, scratch);
        Assert.Equal([true, false, true], Enumerable.Range(0, 3).Select(i => Bit(has, i)));
    }

    [Fact]
    public void AMapOfKeysAndValues_KeepsAKeysFirstPlaceAndLastValue_AndTellsNullKeys()
    {
        var random = new Random(6);
        using var scratch = new BlockScratch();
        using var blocks = new ArrowBlocks();
        var type = new MapType(StringViewType.Default, Int32Type.Default);
        for (int round = 0; round < 80; round++)
        {
            int length = random.Next(0, 120), entries = random.Next(1, 5);
            bool nullKeys = round % 3 == 0;
            // Few keys, so that they come again; long and short ones, of buffers of their own.
            IArrowArray[] parts = [.. Enumerable.Range(0, 2 * entries).Select(p => p % 2 == 1 ? Make(random, Int32Type.Default, length)
                : new StringViewArray.Builder().AppendRange(Enumerable.Range(0, length).Select(_ => nullKeys && random.Next(9) == 0 ? null : random.Next(2) == 0 ? "k" + random.Next(3) : "a key longer than a view holds " + random.Next(2))).Build())];
            blocks.Open(parts, views: true);
            scratch.Reset();
            ulong[] wanted = round % 4 == 0 ? [] : Mask(random, length);
            Span<ColumnBlock> given = scratch.Rent<ColumnBlock>(parts.Length);
            for (int p = 0; p < parts.Length; p++) given[p] = blocks.Block(p, 0, length, scratch);
            // Now and then a value that is the same in every row, and a column of nulls.
            if (length > 0 && round % 5 == 1) (given[1].Encoding, given[1].Length) = (BlockEncoding.Constant, length);
            bool noValue = round % 5 == 2;
            if (noValue) given[^1] = ColumnBlock.Nulls(length);
            ColumnBlock maps = NestedBlocks.MapOf(given, length, distinct: false, wanted, scratch, out ulong* failed);
            List<string> got = Rendered(type, maps, scratch);
            for (int i = 0; i < length; i++)
            {
                bool fails = Enumerable.Range(0, entries).Any(e => parts[2 * e].IsNull(i));
                if (Has(wanted, i)) Assert.Equal(fails, failed != null && (failed[i >> 6] >> (i & 63) & 1) != 0);
                List<(string Key, string Value)> expected = [];
                for (int e = 0; e < entries && Has(wanted, i) && !fails; e++)
                {
                    string key = Render(parts[2 * e], i), value = noValue && e == entries - 1 ? "null" : Render(parts[2 * e + 1], length > 0 && round % 5 == 1 && e == 0 ? 0 : i);
                    int known = expected.FindIndex(x => x.Key == key);
                    if (known >= 0) expected[known] = (key, value);
                    else expected.Add((key, value));
                }
                Assert.True("{" + string.Join(",", expected.Select(static x => $"{x.Key}:{x.Value}")) + "}" == got[i], $"round {round}, row {i}: {got[i]}");
            }
            blocks.Close();
            foreach (IArrowArray part in parts) part.Dispose();
        }
    }
}
