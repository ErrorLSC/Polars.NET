using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Writing;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// The shredder's bulk walk (step by step over every row at once) against its per-row walk, the oracle: the same
/// definition and repetition levels and the same value positions, for lists, large and fixed-size lists, structs and
/// maps nested in each other, with nulls and empty lists at every level, whole columns, windows of them and slices.
/// Values that lie together come as one range (<see cref="Shredder.First"/>): compared as the positions it spans.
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

    [Fact]
    public void StructsOverLeaves_ShredFromValidity_AsTheRowWalk()
    {
        // Structs right down to their leaves (no list): nulls at every level (null structs over children holding values
        // and nulls of their own, a required field's null hidden under a null parent), none at all (the values one
        // range), children with offsets of their own; whole columns, windows off word boundaries and slices.
        const int rows = 700;
        var random = new Random(31);
        var innerType = new StructType([new Field("s", StringType.Default, true), new Field("b", BooleanType.Default, true), new Field("r", Int32Type.Default, false)]);
        var outerType = new StructType([new Field("a", Int64Type.Default, true), new Field("inner", innerType, true)]);
        RecordBatch batch = TestBatches.Batch(
            ("nulls", Outer(structNulls: true, leafNulls: true), true),
            ("dense", Outer(structNulls: false, leafNulls: false), true),
            ("leafNulls", Outer(structNulls: false, leafNulls: true), true),
            ("required", Outer(structNulls: false, leafNulls: false), false));
        var (_, plans) = WriteSchema.Plan(batch.Schema, new ParquetWriteOptions());
        Assert.Equal(16, plans.Length);
        foreach (ColumnPlan plan in plans)
        {
            Assert.True(plan.Steps is [StructStep, .., LeafStep], string.Join('.', plan.Path));
            IArrowArray column = batch.Column(plan.Field);
            string where = string.Join('.', plan.Path);
            // Dense unless a node on the way holds nulls (the required field of "leafNulls" holds none: no struct over it is null).
            bool dense = plan.Path[0] is "dense" or "required" || plan.Path is ["leafNulls", "inner", "r"];
            Assert.Equal(dense, Same(plan.Steps!, column, 0, rows, $"{where} whole") >= 0);
            // A shredder that took dense rows before (the same steps: "dense" is typed as "nulls" is).
            if (plan.Path[0] == "nulls") Same(plan.Steps!, column, 13, 500, $"{where} after dense rows", (batch.Column("dense"), 0, rows));
            Same(plan.Steps!, column, 13, 500, $"{where} window");
            Same(plan.Steps!, column, 64, 64, $"{where} one word");
            Same(plan.Steps!, column, rows - 1, 1, $"{where} last row");
            IArrowArray slice = ArrowArrayFactory.Slice(column, 37, 600);
            Assert.Equal(dense, Same(plan.Steps!, slice, 0, 600, $"{where} slice") >= 0);
            Same(plan.Steps!, slice, 5, 77, $"{where} slice window");
        }

        // A child (with an offset of its own: a slice of a longer array) and its validity.
        IArrowArray Child<T>(IArrowType type, bool nulls, Func<int, T> value) where T : unmanaged =>
            ArrowArrayFactory.Slice(TestBatches.Fixed(type, [.. Enumerable.Range(0, rows + 9).Select(k => nulls && random.Next(5) == 0 ? null : (T?)value(k))]), 9, rows);
        bool[] Valid(bool nulls) => [.. Enumerable.Range(0, rows).Select(_ => !nulls || random.Next(6) != 0)];
        IArrowArray Outer(bool structNulls, bool leafNulls)
        {
            // The inner struct, a row longer (the row in front, valid): sliced from 1, an offset of its own.
            int n = rows + 1;
            bool[] innerValid = [true, .. Valid(structNulls)];
            IArrowArray strings = ArrowArrayFactory.Slice(TestBatches.Strings([.. Enumerable.Range(0, n + 3).Select(k => leafNulls && random.Next(5) == 0 ? null : $"s{k}")]), 3, n);
            bool[] bitsValid = [.. Enumerable.Range(0, n).Select(_ => !leafNulls || random.Next(5) != 0)];
            int bitNulls = bitsValid.Count(v => !v);
            IArrowArray bits = ArrowArrayFactory.BuildArray(new ArrayData(BooleanType.Default, n, bitNulls, 0,
                [bitNulls == 0 ? ArrowBuffer.Empty : TestBatches.Validity(bitsValid), TestBatches.Validity([.. Enumerable.Range(0, n).Select(k => k % 3 == 0)])]));
            // The required field holds nulls only where its struct is null (hidden there: no refusal).
            IArrowArray required = TestBatches.Fixed(Int32Type.Default, [.. Enumerable.Range(0, n).Select(k => innerValid[k] ? (int?)k : null)]);
            IArrowArray inner = ArrowArrayFactory.Slice(TestBatches.Struct(innerType, [strings, bits, required], innerValid), 1, rows);
            return TestBatches.Struct(outerType, [Child(Int64Type.Default, leafNulls, static k => (long)k), inner], Valid(structNulls));
        }
    }

    [Fact]
    public void ARequiredFieldsNull_IsRefused_AsTheRowWalkRefusesIt()
    {
        // A null in a required field under a valid struct: the same refusal (the writer's validation meets it first,
        // so the struct walk's own check is reached only here).
        var type = new StructType([new Field("a", Int64Type.Default, true), new Field("r", Int32Type.Default, false)]);
        IArrowArray column = TestBatches.Struct(type,
            [TestBatches.Fixed<long>(Int64Type.Default, [1L, 2L, 3L]), TestBatches.Fixed(Int32Type.Default, [(int?)1, null, 3])], [true, true, true]);
        RecordBatch batch = TestBatches.Batch(("st", column, true));
        var (_, plans) = WriteSchema.Plan(batch.Schema, new ParquetWriteOptions());
        ShredStep[] steps = plans[1].Steps!;
        using var bulk = new Shredder(steps);
        using var perRow = new Shredder(steps) { PerRow = true };
        string expected = Assert.Throws<ArgumentException>(() => perRow.Shred(column, 0, 3)).Message;
        Assert.Equal(expected, Assert.Throws<ArgumentException>(() => bulk.Shred(column, 0, 3)).Message);
        Assert.Contains("'st.r' is not nullable", expected);
        // Not where the struct is null.
        IArrowArray hidden = TestBatches.Struct(type,
            [TestBatches.Fixed<long>(Int64Type.Default, [1L, 2L, 3L]), TestBatches.Fixed(Int32Type.Default, [(int?)1, null, 3])], [true, false, true]);
        Same(steps, hidden, 0, 3, "hidden");
    }

    [Fact]
    public void ListsWithoutNulls_GiveTheirItemsAsOneRange_AsTheRowWalk()
    {
        // Lists, large and fixed-size lists with no null list or item and no empty list: the items one range; a window
        // with an empty list in it shreds item by item (no range), the same levels either way. Long lists too (more
        // levels than a step of the column writer).
        const int rows = 600;
        var random = new Random(5);
        int[] offsets = new int[rows + 1];
        for (int i = 0; i < rows; i++) offsets[i + 1] = offsets[i] + (i == 400 ? 0 : i % 97 == 0 ? 3000 : random.Next(1, 6));
        int items = offsets[rows];
        IArrowArray longs = TestBatches.Fixed(Int64Type.Default, [.. Enumerable.Range(0, items).Select(k => (long?)k)]);
        IArrowArray someNull = TestBatches.Fixed(Int64Type.Default, [.. Enumerable.Range(0, items).Select(k => k % 9 == 4 ? null : (long?)k)]);
        IArrowArray strings = TestBatches.Strings([.. Enumerable.Range(0, items).Select(k => $"v{k % 13}")]);
        IArrowArray doubles = TestBatches.Fixed(DoubleType.Default, [.. Enumerable.Range(0, 4 * rows).Select(k => (double?)k)]);
        long[] longOffsets = [.. offsets.Select(o => (long)o)];
        var largeType = new LargeListType(new Field("item", StringType.Default, true));
        var fixedType = new FixedSizeListType(new Field("item", DoubleType.Default, false), 4);
        bool[] valid = [.. Enumerable.Range(0, rows).Select(_ => true)];
        RecordBatch batch = TestBatches.Batch(
            ("list", TestBatches.List(new ListType(new Field("item", Int64Type.Default, true)), offsets, longs, valid), true),
            ("large", ArrowArrayFactory.BuildArray(new ArrayData(largeType, rows, 0, 0,
                [ArrowBuffer.Empty, new ArrowBuffer(System.Runtime.InteropServices.MemoryMarshal.AsBytes(longOffsets.AsSpan()).ToArray())], [strings.Data])), false),
            ("fixed", ArrowArrayFactory.BuildArray(new ArrayData(fixedType, rows, 0, 0, [ArrowBuffer.Empty], [doubles.Data])), true),
            ("nullItems", TestBatches.List(new ListType(new Field("item", Int64Type.Default, true)), offsets, someNull, valid), true));
        var (_, plans) = WriteSchema.Plan(batch.Schema, new ParquetWriteOptions());
        foreach (ColumnPlan plan in plans)
        {
            if (plan.Path[0] == "nullItems")
            {
                // Items with nulls: never one range.
                Assert.Equal(-1, Same(plan.Steps!, batch.Column(plan.Field), 0, 400, "null items"));
                Assert.Equal(-1, Same(plan.Steps!, batch.Column(plan.Field), 401, 199, "null items after the empty list"));
                continue;
            }
            IArrowArray column = batch.Column(plan.Field);
            string where = string.Join('.', plan.Path);
            bool fixedSize = plan.Path[0] == "fixed";
            Assert.True(Same(plan.Steps!, column, 0, 400, $"{where} before the empty list") >= 0, where);
            Assert.Equal(fixedSize, Same(plan.Steps!, column, 390, 20, $"{where} over the empty list", (column, 0, 400)) >= 0);
            Assert.Equal(fixedSize, Same(plan.Steps!, column, 0, rows, $"{where} whole") >= 0);
            Assert.True(Same(plan.Steps!, column, 401, 199, $"{where} after it") >= 0, where);
            Same(plan.Steps!, column, 400, 1, $"{where} the empty list alone");
            IArrowArray slice = ArrowArrayFactory.Slice(column, 33, 300);
            Assert.True(Same(plan.Steps!, slice, 0, 300, $"{where} slice") >= 0, where);
            Assert.True(Same(plan.Steps!, slice, 7, 64, $"{where} slice window") >= 0, where);
        }
    }

    /// <summary>
    /// The bulk walk against the row walk on rows of a column (the bulk shredder having shredded <paramref name="before"/>
    /// first, when given: nothing of it may stay); the first value's position when the values came as one range, else -1.
    /// </summary>
    private static int Same(ShredStep[] steps, IArrowArray column, int offset, int count, string what, (IArrowArray Column, int Offset, int Count)? before = null)
    {
        using var bulk = new Shredder(steps);
        using var perRow = new Shredder(steps) { PerRow = true };
        if (before is var (earlier, at, rows)) bulk.Shred(earlier, at, rows);
        bulk.Shred(column, offset, count);
        perRow.Shred(column, offset, count);
        Assert.True(perRow.Def.SequenceEqual(bulk.Def), $"{what}: definition levels");
        Assert.True(perRow.Rep.SequenceEqual(bulk.Rep), $"{what}: repetition levels");
        Assert.Equal(-1, perRow.First);
        Assert.Equal(perRow.Values, bulk.Values);
        int[] positions = bulk.First >= 0 ? [.. Enumerable.Range(bulk.First, bulk.Values)] : bulk.Indices.ToArray();
        Assert.True(bulk.First < 0 || bulk.Indices.IsEmpty, $"{what}: a range and positions");
        Assert.True(perRow.Indices.SequenceEqual(positions), $"{what}: value positions");
        Assert.Equal(perRow.Leaf is null, bulk.Leaf is null);
        if (perRow.Leaf is { } leaf)
        {
            Assert.Equal(leaf.Data.Offset, bulk.Leaf!.Data.Offset);
            Assert.Equal(leaf.Length, bulk.Leaf.Length);
        }
        return bulk.First;
    }
}
