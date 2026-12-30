using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;

namespace Sazanami.Tests;

/// <summary>What <see cref="MapKernel"/> does around a function: the function's own rules, value by value, are the oracle.</summary>
public sealed unsafe class MapKernelTests
{
    private const long UnderANull = -999; // what stands in the place of a null: never to be asked for

    /// <summary>A function that makes null of some values (multiples of 5) and refuses others (of 7), and tells what it was asked.</summary>
    private readonly struct Tripled(List<long> asked) : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            Assert.Equal(BlockEncoding.Flat, flat.Encoding);
            long* target = scratch.RentPointer<long>(flat.Length);
            ulong* valid = scratch.RentPointer<ulong>(Masks.Words(flat.Length));
            new Span<ulong>(valid, Masks.Words(flat.Length)).Clear();
            for (int row = 0; row < flat.Length; row++)
            {
                target[row] = UnderANull;
                if (!MapKernel.IsSet(rows, row)) continue;
                long value = ((long*)flat.Values)[row];
                asked.Add(value);
                if (value % 7 == 0) MapKernel.Fail(ref failed, row, flat.Length, scratch);
                if (value % 5 != 0) valid[row >> 6] |= 1UL << (row & 63);
                target[row] = value * 3;
            }
            return ColumnBlock.Flat(StorageType.Int64, target, valid, flat.Length);
        }
    }

    [Fact]
    public void EveryEncoding_GivesWhatTheFunctionSaysOfEachRow()
    {
        Random random = new(5);
        using BlockScratch scratch = new();
        int byEntries = 0;
        for (int round = 0; round < 600; round++)
        {
            int length = random.Next(4) switch { 0 => 1, 1 => 64, _ => random.Next(1, 200) };
            BlockEncoding encoding = (BlockEncoding)random.Next(3);
            int held = encoding switch { BlockEncoding.Flat => length, BlockEncoding.Constant => 1, _ => random.Next(1, 100) };
            long?[] values = [.. Enumerable.Range(0, held).Select(_ => random.Next(6) == 0 && round % 3 != 0 ? (long?)null : random.Next(1, 500))];
            ColumnBlock block = Made(values, scratch);
            long?[] rows;
            if (encoding == BlockEncoding.Dictionary)
            {
                int[] at = [.. Enumerable.Range(0, length).Select(_ => random.Next(held))];
                bool[] isNull = [.. at.Select(_ => round % 4 == 1 && random.Next(5) == 0)];
                rows = [.. at.Zip(isNull, (a, n) => n ? null : values[a])];
                ColumnBlock* entries = scratch.RentPointer<ColumnBlock>(1);
                *entries = block;
                int* indices = scratch.RentPointer<int>(length);
                for (int i = 0; i < length; i++) indices[i] = isNull[i] ? int.MaxValue : at[i]; // (what stands under a null row names no entry)
                block = ColumnBlock.Flat(StorageType.Int64, indices, isNull.Contains(true) ? Mask(isNull.Select(static n => !n), scratch) : null, length);
                (block.Encoding, block.EntriesId) = (encoding, 1);
                block.Entries = entries;
            }
            else
            {
                rows = encoding == BlockEncoding.Flat ? values : [.. Enumerable.Repeat(values[0], length)];
                (block.Encoding, block.Length) = (encoding, length);
            }
            bool[]? wanted = random.Next(2) == 0 ? null : [.. rows.Select(_ => random.Next(3) == 0)];
            List<long> asked = [];
            ColumnBlock result = MapKernel.Run(block, StorageType.Int64, new Tripled(asked), scratch, out ulong* failed, null, wanted is null ? default : new(Mask(wanted, scratch), Masks.Words(length)));
            Assert.Equal(length, result.Length);
            for (int row = 0; row < length; row++)
            {
                if (wanted is { } some && !some[row]) continue;
                int at = result.IndexOf(row);
                Assert.Equal(rows[row] is { } v && v % 7 == 0, failed != null && MapKernel.IsSet(failed, row));
                Assert.Equal(rows[row] is { } w && w % 5 != 0 ? w * 3 : null, MapKernel.IsSet(result.Valid, at) ? ((long*)result.Values)[at] : (long?)null);
            }
            Assert.DoesNotContain(UnderANull, asked);
            bool once = encoding == BlockEncoding.Dictionary && held <= (wanted?.Count(static w => w) ?? length);
            if (once) byEntries++;
            long?[] expected = encoding == BlockEncoding.Constant || once ? values : [.. rows.Where((_, r) => wanted?[r] ?? true)];
            Assert.Equal(expected.Where(static v => v is not null).Select(static v => v!.Value), asked);
            scratch.Reset();
        }
        Assert.InRange(byEntries, 20, 180);
    }

    /// <summary>Nulls of no type (a literal's) are nulls of whatever the function gives.</summary>
    [Fact]
    public void NullsAlone_AreNeverAskedFor()
    {
        using BlockScratch scratch = new();
        List<long> asked = [];
        ColumnBlock result = MapKernel.Run(ColumnBlock.Nulls(70), StorageType.Int64, new Tripled(asked), scratch, out ulong* failed);
        Assert.True(failed == null);
        Assert.Empty(asked);
        Assert.Equal(0, Masks.Count(result.ValidWords));
        Assert.Equal(70, result.Length);
    }

    private static ColumnBlock Made(long?[] values, BlockScratch scratch)
    {
        long* stored = scratch.RentPointer<long>(values.Length);
        for (int i = 0; i < values.Length; i++) stored[i] = values[i] ?? UnderANull;
        return ColumnBlock.Flat(StorageType.Int64, stored, values.Contains(null) ? Mask(values.Select(static v => v is not null), scratch) : null, values.Length);
    }

    private static ulong* Mask(IEnumerable<bool> rows, BlockScratch scratch)
    {
        bool[] all = [.. rows];
        ulong* mask = scratch.RentPointer<ulong>(Masks.Words(all.Length));
        new Span<ulong>(mask, Masks.Words(all.Length)).Clear();
        for (int i = 0; i < all.Length; i++) mask[i >> 6] |= (all[i] ? 1UL : 0) << (i & 63);
        return mask;
    }
}
