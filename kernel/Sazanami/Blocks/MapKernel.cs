using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What a function makes of the values of one column, a block of them at a time: a struct, so that its loops are compiled for it.</summary>
internal unsafe interface IBlockMap
{
    /// <summary>The value of each row of <paramref name="flat"/>, a flat block; null where the row's is, and where the function makes it so.</summary>
    /// <param name="flat">The values.</param>
    /// <param name="rows">The rows there is something to compute for (null: every row): what stands in the others is never read, nor followed.</param>
    /// <param name="scratch">Memory for the result.</param>
    /// <param name="room">Where long strings go; null: the scratch.</param>
    /// <param name="failed">The rows whose value the function refuses (<see cref="MapKernel.Fail"/>); null: none.</param>
    ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed);
}

/// <summary>
/// Runs a function of one column over a block of any encoding: a constant's value once, the entries of a dictionary once each where that pays
/// (<see cref="MapMemo.TakesEntries"/>; without a memo where there are no more of them than rows asked for), else row by row. A function itself knows flat blocks alone.
/// </summary>
internal static unsafe class MapKernel
{
    /// <param name="block">The values, stored as <paramref name="storage"/> (or nulls alone).</param>
    /// <param name="storage">How the function takes them.</param>
    /// <param name="map">The function. It may be asked for an entry of a dictionary that no row has.</param>
    /// <param name="scratch">Memory for the result.</param>
    /// <param name="failed">The rows whose value the function refused, of a constant all or none; null: none.</param>
    /// <param name="memo">What the function keeps between blocks; null: nothing, and long strings are made in the scratch.</param>
    /// <param name="wanted">The rows anyone reads; empty: all.</param>
    public static ColumnBlock Run<TMap>(in ColumnBlock block, StorageType storage, TMap map, BlockScratch scratch, out ulong* failed, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default)
        where TMap : struct, IBlockMap
    {
        ulong* refused = null;
        failed = null;
        if (block.Encoding == BlockEncoding.Constant)
        {
            ColumnBlock one = block;
            one.Length = 1;
            one = BlockKernels.Flatten(one, storage, scratch);
            // (Its string is in the scratch: a constant's is not held.)
            one = map.Of(one, one.Valid, scratch, null, ref refused);
            if (refused != null && block.Length > 0)
            {
                failed = scratch.RentPointer<ulong>(Masks.Words(block.Length));
                Masks.Fill(new Span<ulong>(failed, Masks.Words(block.Length)), block.Length, true);
            }
            one.Encoding = BlockEncoding.Constant;
            one.Length = block.Length;
            return one;
        }
        if (block.Encoding == BlockEncoding.Dictionary && (wanted.IsEmpty ? block.Length : Masks.Count(wanted)) is var asked && (memo?.TakesEntries(block, asked) ?? block.Entries->Length <= asked))
        {
            ColumnBlock made = block;
            if (memo is not null) made.Entries = memo.Entries(block, storage, map, out refused, out made.EntriesId);
            else
            {
                ColumnBlock entries = BlockKernels.Flatten(*block.Entries, storage, scratch);
                made.Entries = scratch.RentPointer<ColumnBlock>(1);
                *made.Entries = map.Of(entries, entries.Valid, scratch, null, ref refused);
            }
            made.Storage = made.Entries->Storage;
            if (refused != null)
            {
                for (int row = 0; row < block.Length; row++)
                {
                    if (IsSet(block.Valid, row) && IsSet(refused, block.IndexOf(row))) Fail(ref failed, row, block.Length, scratch);
                }
            }
            // Strings stay a dictionary, for what is computed of them next to be so once an entry too; a number is as short as its place.
            return memo is not null && made.Storage == StorageType.Views ? made : BlockKernels.Flatten(made, made.Storage, scratch);
        }
        ColumnBlock flat = BlockKernels.Flatten(block, storage, scratch);
        return map.Of(flat, Wanted(flat.Valid, wanted, scratch), scratch, memo?.Room, ref failed);
    }

    /// <summary>The rows there is something to compute for: those of <paramref name="wanted"/> (empty: all) that are <paramref name="valid"/>; null: every row.</summary>
    public static ulong* Wanted(ulong* valid, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        if (wanted.IsEmpty) return valid;
        ulong* rows = scratch.RentPointer<ulong>(wanted.Length); // every word is written
        for (int w = 0; w < wanted.Length; w++) rows[w] = valid == null ? wanted[w] : wanted[w] & valid[w];
        return rows;
    }

    /// <summary>The same with null where the function refuses.</summary>
    public static ColumnBlock OrNull<TMap>(in ColumnBlock block, StorageType storage, TMap map, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) where TMap : struct, IBlockMap
    {
        ColumnBlock made = Run(block, storage, map, scratch, out ulong* failed, memo, wanted);
        return failed == null ? made : DecimalBlocks.Without(made, failed, scratch);
    }

    /// <summary>Whether <paramref name="row"/> is among <paramref name="rows"/> (null: every row is).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsSet(ulong* rows, int row) => rows == null || (rows[row >> 6] >> (row & 63) & 1) != 0;

    /// <summary>Names <paramref name="row"/>, of <paramref name="length"/>, as one whose value is refused.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public static void Fail(ref ulong* failed, int row, int length, BlockScratch scratch)
    {
        if (failed == null)
        {
            failed = scratch.RentPointer<ulong>(Masks.Words(length));
            new Span<ulong>(failed, Masks.Words(length)).Clear(); // built by OR
        }
        failed[row >> 6] |= 1UL << (row & 63);
    }
}
