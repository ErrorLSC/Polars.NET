using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Grouping;

namespace Sazanami.Tests;

/// <summary>Keys of several whole numbers held as one: the groups and their keys are those of a table that holds them by columns.</summary>
public sealed class KeyPackingTests
{
    private sealed record Keyed(long? L, int? I, short? H, sbyte? T, uint? U, bool? F);

    private static KeyGroups Packing(KeyPacking? packing) => new(6) { Packing = packing };

    /// <summary>Keys near the type's ends and around 0, nulls among them.</summary>
    private static Keyed Row(int n) => new(n % 7 == 0 ? null : 2_450_000L + n % 1009, n % 11 == 0 ? null : n % 30 - 15, (short)(short.MaxValue - n % 5), n % 5 == 0 ? null : (sbyte)(sbyte.MinValue + n % 3), uint.MaxValue - (uint)(n % 4), n % 13 == 0 ? null : n % 2 == 0);

    /// <summary>The groups of rows that come in blocks of 500, and where a table stands after them.</summary>
    private static int[] Assign(KeyGroups table, params ReadOnlySpan<Keyed> rows)
    {
        int[] ids = new int[rows.Length];
        using BlockScratch scratch = new();
        for (int start = 0; start < rows.Length; start += 500)
        {
            int length = Math.Min(500, rows.Length - start);
            With(rows.Slice(start, length), (keys, types) => table.Assign(keys, types, ids.AsSpan(start, length), scratch));
        }
        return ids;
    }

    private static void With(ReadOnlySpan<Keyed> rows, Action<ColumnBlock[], IArrowType[]> use)
    {
        using ArrowRowBuilder<Keyed> builder = new();
        builder.AppendRange(rows);
        using RecordBatch batch = builder.ExportBatch();
        using ArrowBlocks blocks = new();
        using BlockScratch scratch = new();
        blocks.Open(batch, views: true);
        use([.. Enumerable.Range(0, batch.ColumnCount).Select(c => blocks.Block(c, 0, batch.Length, scratch))], [.. batch.Schema.FieldsList.Select(static f => f.DataType)]);
    }

    private static unsafe Keyed[] Read(KeyGroups table)
    {
        if (table.Count == 0) return [];
        using BlockScratch scratch = new();
        ColumnBlock l = Of(0, StorageType.Int64), i = Of(1, StorageType.Int32), h = Of(2, StorageType.Int16), t = Of(3, StorageType.Int8), u = Of(4, StorageType.UInt32), f = Of(5, StorageType.Bit);
        var keys = new Keyed[table.Count];
        for (int g = 0; g < keys.Length; g++)
        {
            keys[g] = new(Is(l, g) ? ((long*)l.Values)[g] : null, Is(i, g) ? ((int*)i.Values)[g] : null, Is(h, g) ? ((short*)h.Values)[g] : null, Is(t, g) ? ((sbyte*)t.Values)[g] : null,
                Is(u, g) ? ((uint*)u.Values)[g] : null, Is(f, g) ? (((ulong*)f.Values)[g >> 6] >> (g & 63) & 1) != 0 : null);
        }
        return keys;

        ColumnBlock Of(int column, StorageType storage) => table.Keys(column, 0, table.Count, storage, scratch);

        static bool Is(in ColumnBlock block, int row) => block.Valid == null || (block.Valid[row >> 6] >> (row & 63) & 1) != 0;
    }

    private static Keyed[] Rows(int count, int from = 0) => [.. Enumerable.Range(from, count).Select(Row)];

    // A key the layout of such rows has no room for.
    private static readonly Keyed Far = Row(1) with { L = long.MinValue };

    /// <summary>The layout comes in the middle of the rows; then a key without a code, and the table is used again.</summary>
    [Fact]
    public void GroupsAndKeys_AreThoseHeldByColumns()
    {
        KeyPacking packing = new();
        using KeyGroups table = Packing(packing), columns = Packing(null);
        Keyed[] rows = Rows(4000);
        Assert.Equal(Assign(columns, rows), Assign(table, rows));
        Assert.True(table.IsPacked);
        Assert.Equal(Read(columns), Read(table));

        Keyed[] more = [Row(3), Far, .. Rows(1500, 3500), Far];
        Assert.Equal(Assign(columns, more), Assign(table, more));
        Assert.False(table.IsPacked);
        Assert.Equal(1, packing.Unpacked);
        Assert.Equal(Read(columns), Read(table));

        table.Clear();
        columns.Clear();
        Assert.Equal(Assign(columns, rows), Assign(table, rows));
        Assert.True(table.IsPacked);
        Assert.Equal(Read(columns), Read(table));
    }

    /// <summary>Each of both tables packed, by columns since a key without a code came, or made before there was a layout.</summary>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, true)]
    public void TablesAreMerged_HoweverEachHoldsItsKeys(bool far, bool othersFar, bool early)
    {
        KeyPacking packing = new();
        using KeyGroups table = Packing(packing), other = Packing(packing), expected = Packing(null), first = Packing(packing);
        Keyed[] rows = [.. Rows(3000), .. far ? (Keyed[])[Far] : []], others = [.. Rows(early ? 300 : 3000, 1000), .. othersFar ? (Keyed[])[Far, Far with { I = 9 }] : []];
        if (early) Assign(other, others);
        Assign(first, Rows(3000));
        Assert.True(packing.IsDecided);
        if (!early) Assign(other, others);
        Assign(table, rows);
        Assign(expected, rows);
        int[] apart = Assign(expected, others), groups = new int[other.Count];
        int[] inOther = Assign(other, others);
        table.Merge(other, groups);
        Assert.Equal(apart, inOther.Select(g => groups[g]));
        Assert.Equal(Read(expected), Read(table));
    }

    /// <summary>A key is in one partition in a table of numbers, in one by columns, and among rows that are not grouped.</summary>
    [Fact]
    public void AKeyIsInOnePartition_HoweverItIsHeld()
    {
        KeyPacking packing = new();
        using KeyGroups packed = Packing(packing), columns = Packing(packing), hashing = Packing(packing);
        Keyed[] rows = [.. Rows(3000).Distinct()];
        Assign(packed, rows);
        Assign(columns, [.. rows, Far]);
        Assert.True(packed.IsPacked && !columns.IsPacked);
        int[] starts = new int[KeyGroups.Partitions + 1], order = new int[columns.Count];
        columns.Partition(order, starts);
        int[] expected = PartitionOf(order, starts);
        int[] own = new int[packed.Count];
        packed.Partition(own, starts);
        Assert.Equal(expected[..^1], PartitionOf(own, starts));
        foreach (Keyed[] some in (Keyed[][])[rows, [.. rows, Far]])
        {
            int[] ofRows = new int[some.Length];
            using BlockScratch scratch = new();
            With(some, (keys, types) => hashing.Partition(keys, types, ofRows, starts, scratch));
            Assert.Equal(expected[..some.Length], PartitionOf(ofRows, starts));
        }
        // Put in that order, and laid side by side with one held otherwise.
        Keyed[] before = Read(packed), others = Read(columns);
        packed.Seal(own);
        Assert.Equal([.. own.Select(g => before[g])], Read(packed));
        using KeyGroups both = KeyGroups.Concatenate([packed, columns], threads: 2), alone = KeyGroups.Concatenate([packed], threads: 1);
        Assert.Equal([.. own.Select(g => before[g]), .. others], Read(both));

        static int[] PartitionOf(int[] order, int[] starts)
        {
            int[] of = new int[order.Length];
            for (int p = 0; p < KeyGroups.Partitions; p++) foreach (int g in order.AsSpan(starts[p]..starts[p + 1])) of[g] = p;
            return of;
        }
    }

    /// <summary>Partitions are asked for before any table has keys enough, or the keys take more than 64 bits: no layout is made, then or later.</summary>
    [Fact]
    public void WithoutALayout_KeysStayInColumns()
    {
        KeyPacking early = new(), wide = new();
        using KeyGroups table = Packing(early), columns = Packing(null), large = Packing(wide);
        Assign(table, Rows(100));
        table.Partition(new int[table.Count], new int[KeyGroups.Partitions + 1]);
        Assign(columns, Rows(100));
        Assert.Equal(Assign(columns, Rows(3000)), Assign(table, Rows(3000)));
        Assign(large, [.. Rows(3000), Far, .. Rows(600, 3000)]);
        Assert.False(table.IsPacked || large.IsPacked && wide.Unpacked == 0);
    }
}
