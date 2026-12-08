using Apache.Arrow;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Writing;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// The shredder's bulk walk (step by step over every row at once) against its per-row walk, the oracle: the same
/// definition and repetition levels and the same value positions, for lists, large and fixed-size lists, structs and
/// maps nested in each other, with nulls and empty lists at every level, whole columns, windows of them and slices.
/// </summary>
public class ParquetShredderTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public void TheBulkWalk_ShredsAsTheRowWalk(int seed)
    {
        using RecordBatch batch = ParquetWriterInteropTests.NestedCommon(seed, 700);
        var (_, plans) = WriteSchema.Plan(batch.Schema, new ParquetWriteOptions());
        int shredded = 0;
        foreach (ColumnPlan plan in plans)
        {
            if (plan.Steps is null) continue;
            IArrowArray column = batch.Column(plan.Field);
            string where = string.Join('.', plan.Path);
            Same(plan.Steps, column, 0, 700, $"{where} whole");
            Same(plan.Steps, column, 13, 500, $"{where} window");
            Same(plan.Steps, column, 699, 1, $"{where} last row");
            // A slice shares the column's buffers, from an offset (not disposed: disposing it would free them).
            IArrowArray slice = ArrowArrayFactory.Slice(column, 37, 600);
            Same(plan.Steps, slice, 0, 600, $"{where} slice");
            Same(plan.Steps, slice, 5, 77, $"{where} slice window");
            shredded++;
        }
        Assert.True(shredded >= 10, $"{shredded} nested leaves");
    }

    /// <summary>
    /// A leveled write's step (whole rows, as many as the page has room for, a few thousand levels at most) against
    /// the level-by-level loop it replaced, on random repetition levels: short and long rows, rooms of one row to
    /// more than a step.
    /// </summary>
    [Fact]
    public void ALeveledStep_TakesTheRowsTheLevelLoopTook()
    {
        var random = new Random(4711);
        for (int trial = 0; trial < 3000; trial++)
        {
            int length = random.Next(1, trial % 3 == 0 ? 20_000 : 600);
            int itemsPerRow = random.Next(1, trial % 5 == 0 ? 3000 : 12);
            var rep = new byte[length];
            for (int i = 1; i < length; i++) rep[i] = random.Next(itemsPerRow) == 0 ? (byte)0 : (byte)random.Next(1, 3);
            int room = random.Next(1, trial % 4 == 0 ? 8000 : 40);
            Assert.Equal(Loop(rep, room), ColumnWriter.Step(rep, room));
        }

        static (int, int) Loop(byte[] rep, int room)
        {
            int levels = 0, rows = 0;
            while (levels < rep.Length && (rep[levels] != 0 || (rows < room && levels < ColumnWriter.LevelStep)))
            {
                if (rep[levels] == 0) rows++;
                levels++;
            }
            return (levels, rows);
        }
    }

    [Fact]
    public void ListsOfValues_ShredInOnePass_AsTheRowWalk()
    {
        // A list right above its leaf (shredded in one pass, without the steps' slots): lists, large and fixed-size
        // lists; null lists (some over items of their own), empty lists, null items; required lists of required items;
        // whole columns, windows and slices.
        var random = new Random(77);
        const int rows = 900;
        var valid = new bool[rows];
        int[] offsets = new int[rows + 1];
        for (int i = 0; i < rows; i++)
        {
            valid[i] = random.Next(6) != 0;
            offsets[i + 1] = offsets[i] + (random.Next(4) == 0 ? 0 : random.Next(1, 5)); // a null list may span items
        }
        int items = offsets[rows];
        IArrowArray ints = TestBatches.Fixed(Apache.Arrow.Types.Int32Type.Default, [.. Enumerable.Range(0, items).Select(k => random.Next(5) == 0 ? null : (int?)k)]);
        IArrowArray strings = TestBatches.Strings([.. Enumerable.Range(0, items).Select(k => random.Next(5) == 0 ? null : $"s{k}")]);
        IArrowArray doubles = TestBatches.Fixed(Apache.Arrow.Types.DoubleType.Default, [.. Enumerable.Range(0, 3 * rows).Select(k => random.Next(5) == 0 ? null : (double?)k)]);
        IArrowArray dense = TestBatches.Fixed(Apache.Arrow.Types.Int64Type.Default, [.. Enumerable.Range(0, items).Select(k => (long?)k)]);
        long[] longOffsets = [.. offsets.Select(o => (long)o)];
        var largeType = new Apache.Arrow.Types.LargeListType(Item(Apache.Arrow.Types.StringType.Default, true));
        var fixedType = new Apache.Arrow.Types.FixedSizeListType(Item(Apache.Arrow.Types.DoubleType.Default, true), 3);
        int nulls = valid.Count(v => !v);
        ArrowBuffer validity = TestBatches.Validity(valid);
        RecordBatch batch = TestBatches.Batch(
            ("list", TestBatches.List(new Apache.Arrow.Types.ListType(Item(Apache.Arrow.Types.Int32Type.Default, true)), offsets, ints, valid), true),
            ("large", ArrowArrayFactory.BuildArray(new ArrayData(largeType, rows, nulls, 0,
                [validity, new ArrowBuffer(System.Runtime.InteropServices.MemoryMarshal.AsBytes(longOffsets.AsSpan()).ToArray())], [strings.Data])), true),
            ("fixed", ArrowArrayFactory.BuildArray(new ArrayData(fixedType, rows, nulls, 0, [validity], [doubles.Data])), true),
            ("required", TestBatches.List(new Apache.Arrow.Types.ListType(Item(Apache.Arrow.Types.Int64Type.Default, false)), offsets, dense, [.. valid.Select(_ => true)]), false));
        var (_, plans) = WriteSchema.Plan(batch.Schema, new ParquetWriteOptions());
        Assert.Equal(4, plans.Length);
        foreach (ColumnPlan plan in plans)
        {
            Assert.True(plan.Steps is [ListStep, LeafStep], string.Join('.', plan.Path));
            IArrowArray column = batch.Column(plan.Field);
            string where = string.Join('.', plan.Path);
            Same(plan.Steps!, column, 0, rows, $"{where} whole");
            Same(plan.Steps!, column, 101, 333, $"{where} window");
            Same(plan.Steps!, column, rows - 1, 1, $"{where} last row");
            IArrowArray slice = ArrowArrayFactory.Slice(column, 29, 700);
            Same(plan.Steps!, slice, 0, 700, $"{where} slice");
            Same(plan.Steps!, slice, 3, 97, $"{where} slice window");
        }

        static Field Item(Apache.Arrow.Types.IArrowType type, bool nullable) => new("item", type, nullable);
    }

    private static void Same(ShredStep[] steps, IArrowArray column, int offset, int count, string what)
    {
        using var bulk = new Shredder(steps);
        using var perRow = new Shredder(steps) { PerRow = true };
        bulk.Shred(column, offset, count);
        perRow.Shred(column, offset, count);
        Assert.True(perRow.Def.SequenceEqual(bulk.Def), $"{what}: definition levels");
        Assert.True(perRow.Rep.SequenceEqual(bulk.Rep), $"{what}: repetition levels");
        Assert.True(perRow.Indices.SequenceEqual(bulk.Indices), $"{what}: value positions");
        Assert.Equal(perRow.Leaf is null, bulk.Leaf is null);
        if (perRow.Leaf is { } leaf)
        {
            Assert.Equal(leaf.Data.Offset, bulk.Leaf!.Data.Offset);
            Assert.Equal(leaf.Length, bulk.Leaf.Length);
        }
    }
}
