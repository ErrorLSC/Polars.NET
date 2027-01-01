using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Inazuma.Execution;

// Lists, maps and structs looked into (NestedBlocks): each step works on the rows kept alone (Worker.Wanted), whatever
// lies in the registers beside them.

/// <summary>The items of lists, or the entries of maps, counted.</summary>
internal sealed class ListLengthStep(int target, int input) : MappingStep(target, input)
{
    public override bool ReadsItems => false;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => NestedBlocks.Lengths(block, scratch);
}

/// <summary>The keys of maps (<paramref name="field"/> 0) or their values (1), as lists.</summary>
internal sealed class MapPartStep(int target, int input, int field) : MappingStep(target, input)
{
    public override bool Computes => false;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => NestedBlocks.MapPart(block, field, scratch);
}

/// <summary>Whether lists, maps or structs are null as a whole, or with <paramref name="not"/> whether they are not.</summary>
internal sealed class NestedNullStep(int target, int input, bool not) : MappingStep(target, input)
{
    public override bool ReadsItems => false;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => NestedBlocks.IsNull(block, not, scratch);
}

/// <summary>What a step makes of one register, for the rows kept.</summary>
internal abstract class NestedStep1(int target, int input) : Step
{
    public sealed override IEnumerable<int> Reads => [input];

    public sealed override int Writes => target;

    public sealed override bool TakesSelection => true;

    public sealed override void Run(Worker worker) => worker.Registers[target] = Make(worker.Registers[input], worker.Wanted, worker.Scratch);

    protected abstract ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch);
}

/// <summary>The sum of each list's items, as values of <paramref name="storage"/>.</summary>
internal sealed class ListSumStep(int target, int lists, StorageType storage) : NestedStep1(target, lists)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Sum(block, storage, wanted, scratch);
}

/// <summary>The sum of each list's decimals: a total of more than 38 digits on one of the rows of <paramref name="active"/> fails the query.</summary>
internal sealed unsafe class ListDecimalSumStep(int target, int lists, ActiveRows active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [lists];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => ListBlocks.SumDecimals(worker.Registers[lists], default, worker.Scratch, out failed);

    protected override string Failure(Worker worker, int row) => $"The sum of a list has more than the {DecimalMath.MaxDigits} digits a decimal holds";
}

/// <summary>The mean of each list's items.</summary>
internal sealed class ListMeanStep(int target, int lists) : NestedStep1(target, lists)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Mean(block, wanted, scratch);
}

/// <summary>A variance, its root, a median, a quantile, a statistic of doubles or what is made of the counts of each list's items, of of <paramref name="item"/>, as a group's is of its values.</summary>
internal sealed class ListAggregateStep(int target, int lists, AggKind kind, IArrowType item) : NestedStep1(target, lists)
{
    private readonly Kernel _kernel = kind.IsCounts ? new Counted(item, Aggregate.RuleOf(kind)) : ValueTypes.Visit<Of, Kernel>(item, new(kind));

    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => _kernel.Run(block, wanted, scratch);

    private abstract class Kernel
    {
        public abstract ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch);
    }

    private sealed class Spread<T>(int ddof, bool root) : Kernel where T : unmanaged, INumber<T>
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Spread<T>(lists, ddof, root, wanted, scratch);
    }

    private sealed class Quantile<T>(QuantileRule rule, bool floating) : Kernel where T : unmanaged, INumber<T>
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Quantile<T>(lists, rule, floating, wanted, scratch);
    }

    private sealed class Measured<TState>(NumberStatistic statistic) : Kernel where TState : unmanaged, INumberState<TState>
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Measure<TState>(lists, statistic, wanted, scratch);
    }

    private sealed class Counted(IArrowType item, CountRule rule) : Kernel
    {
        public override ColumnBlock Run(in ColumnBlock lists, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Counted(lists, item, rule, wanted, scratch);
    }

    private readonly struct Of(AggKind kind) : INumericVisitor<Kernel>
    {
        public Kernel Visit<T>(bool floating) where T : unmanaged, INumber<T>
        {
            if (kind.IsNumbers) return Aggregate.StatisticOf(kind) is var statistic && Aggregate.IsOfShape(statistic) ? new Measured<Shape>(statistic) : new Measured<Tally>(statistic);
            if (kind.IsMedian || kind.IsQuantile || kind.IsMedianDeviation) return new Quantile<T>(Aggregate.QuantileOf(kind), floating);
            var (ddof, root) = Aggregate.SpreadOf(kind);
            return new Spread<T>(ddof, root);
        }
    }
}

/// <summary>The least item of each list, or with <paramref name="greatest"/> the greatest.</summary>
internal sealed class ListExtremeStep(int target, int lists, bool greatest) : NestedStep1(target, lists)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Extreme(block, greatest, wanted, scratch);
}

/// <summary>The item of each list that comes most often, of several the least, or with <paramref name="greatest"/> the greatest.</summary>
internal sealed class ListModeStep(int target, int lists, IArrowType item, bool greatest) : NestedStep1(target, lists)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Mode(block, item, greatest, wanted, scratch);
}

/// <summary>
/// The strings of each list joined, that of the register <paramref name="separators"/> between them; a null item an empty string, or
/// with <paramref name="skipNulls"/> left out.
/// </summary>
internal sealed class ListJoinStep(int target, int lists, int separators, bool skipNulls) : NestedStep2(target, lists, separators)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Join(first, second, skipNulls, wanted, scratch);
}

/// <summary>Whether each list holds the value of a register; <paramref name="nullsEqual"/>: a null is held by a list with a null item.</summary>
internal sealed class ListContainsStep(int target, int lists, int value, bool nullsEqual) : NestedStep2(target, lists, value)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Contains(first, second, nullsEqual, wanted, scratch);
}

/// <summary>The number of the first item of each list equal to the value of a register, from 1; null where it has none.</summary>
internal sealed class ListPositionStep(int target, int lists, int value) : NestedStep2(target, lists, value)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Position(first, second, wanted, scratch);
}

/// <summary>The items of each list's lists, one behind another.</summary>
internal sealed class ListFlattenStep(int target, int lists) : NestedStep1(target, lists)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Flattened(block, wanted, scratch);
}

/// <summary>
/// Of each list the items from an offset on (register <paramref name="offset"/>; -1: from the first), so many at most
/// (register <paramref name="count"/>; -1: all), or with <paramref name="last"/> the last so many.
/// </summary>
internal sealed unsafe class ListSliceStep(int target, int lists, int offset, int count, bool last) : Step
{
    public override IEnumerable<int> Reads => [lists, .. offset < 0 ? (int[])[] : [offset], .. count < 0 ? (int[])[] : [count]];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker)
    {
        ColumnBlock from = offset < 0 ? default : worker.Registers[offset], most = count < 0 ? default : worker.Registers[count];
        worker.Registers[target] = ListBlocks.Slice(worker.Registers[lists], offset < 0 ? null : &from, count < 0 ? null : &most, last, worker.Wanted, worker.Scratch);
    }
}

/// <summary>The lists of a register with one without items in place of each null one (-1: no register, a list without items on every row).</summary>
internal sealed class ListOrEmptyStep(int target, int lists) : Step
{
    public override IEnumerable<int> Reads => lists < 0 ? [] : [lists];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = ListBlocks.OrEmpty(lists < 0 ? ColumnBlock.Nulls(worker.Length) : worker.Registers[lists], worker.Scratch);
}

/// <summary>The items of each list the other way around.</summary>
internal sealed class ListReverseStep(int target, int lists) : NestedStep1(target, lists)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Reverse(block, wanted, scratch);
}

/// <summary>The items of each list in order (<paramref name="descending"/>: the greatest first), or with <paramref name="distinct"/> each once in the order of its first place.</summary>
internal sealed class ListSortStep(int target, int lists, bool descending, bool distinct) : NestedStep1(target, lists)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Sort(block, descending, distinct, wanted, scratch);
}

/// <summary>The items of each list whose key, in the list of keys of the same row, no item before has.</summary>
internal sealed class ListUniqueByStep(int target, int lists, int keys) : NestedStep2(target, lists, keys)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.UniqueBy(first, second, wanted, scratch);
}

/// <summary>The items of each list by their keys, in the list of keys of the same row: a list for each.</summary>
internal sealed class ListGroupByStep(int target, int lists, int keys) : NestedStep2(target, lists, keys)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.GroupBy(first, second, wanted, scratch);
}

/// <summary>The items of each list that the numbers in the list of the same row name, from 1.</summary>
internal sealed class ListSelectStep(int target, int lists, int numbers) : NestedStep2(target, lists, numbers)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Select(first, second, wanted, scratch);
}

/// <summary>The items two lists share, have together, or the first has alone, each once.</summary>
internal sealed class ListSetStep(int target, int first, int second, ListBlocks.SetKind kind) : NestedStep2(target, first, second)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Together(first, second, kind, wanted, scratch);
}

/// <summary>The items of a first list and behind them those of a second, every one.</summary>
internal sealed class ListConcatStep(int target, int first, int second) : NestedStep2(target, first, second)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => ListBlocks.Concat(first, second, wanted, scratch);
}

/// <summary>The numbers of each list's items, from 1.</summary>
internal sealed class ListNumbersStep(int target, int lists) : MappingStep(target, lists)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => ListBlocks.Numbers(block, scratch);
}

/// <summary>How many numbers a step apart lie between two others: a step of 0 on one of the rows of <paramref name="active"/>, or more numbers than an Int64 counts, fails the query.</summary>
internal sealed unsafe class SeriesCountStep(int target, int first, int stop, int step, bool includesStop, ActiveRows? active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [first, stop, step];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) =>
        ListBlocks.SeriesCounts(worker.Registers[first], worker.Registers[stop], worker.Registers[step], includesStop, worker.Scratch, out failed);

    private bool StandsStill(Worker worker, int row) => Text(worker, step, 0, row) == "0";

    // (What it is computed from says nothing to who wrote range or generate_series: the numbers do.)
    protected override string Message(Worker worker, int row, ScalarExpr computed)
    {
        string name = includesStop ? "generate_series" : "range", call = $"{name}({Text(worker, first, 0, row)}, {Text(worker, stop, 0, row)}, {Text(worker, step, 0, row)})";
        return StandsStill(worker, row)
            ? $"The step of {call} is 0: its numbers never come to the stop. Leave such rows out before it is computed, or give them no step (NULLIF(step, 0): no numbers)."
            : $"{Failure(worker, row)}: {call}";
    }

    protected override string Failure(Worker worker, int row) => "More numbers than a BIGINT counts";

    protected override Exception Error(string message) => message.StartsWith("The step", StringComparison.Ordinal) ? new InvalidOperationException(message) : new OverflowException(message);
}

/// <summary>
/// The numbers from 0 up to each row's count as a list, for the rows of <paramref name="active"/> alone: more of them than a block has room for (<see cref="Most"/>) fail the query.
/// </summary>
internal sealed class ListIndicesStep(int target, int counts, ActiveRows active) : Step
{
    /// <summary>The numbers the lists of a block hold at most: 1 GB of them.</summary>
    public const int Most = 1 << 27;

    public override IEnumerable<int> Reads => [counts, .. active.Registers];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override bool MayFail => true;

    public override void Run(Worker worker)
    {
        worker.Registers[target] = ListBlocks.Indices(worker.Registers[counts], active.Load(worker), Most, worker.Scratch, out int past);
        if (past < 0) return;
        Span<ulong> failed = worker.Scratch.RentMask(worker.Length);
        failed.Clear();
        failed[past >> 6] |= 1UL << (past & 63);
        worker.Fail(failed, static _ => new NotSupportedException($"The lists of range, generate_series or list_resize have more than {Most} items in one block of rows. In FROM no list is made of them: FROM t, range(t.n) r(i)."));
    }
}

/// <summary>Lists side by side: a struct of their first items, of their second ones, ..., as many as the longest has (<paramref name="shortest"/>: the shortest).</summary>
internal sealed class ListZipStep(int target, int[] lists, bool shortest) : Step
{
    public override IEnumerable<int> Reads => lists;

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker) => worker.Registers[target] = ListBlocks.Zip(worker.Gather(lists), shortest, worker.Wanted, worker.Scratch);
}

/// <summary>A list of each row from registers, one an item; never null.</summary>
internal sealed class ListOfStep(int target, int[] parts) : Step
{
    public override IEnumerable<int> Reads => parts;

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = ListBlocks.Of(worker.Gather(parts), worker.Length, worker.Scratch);
}

/// <summary>What a step makes of two registers, for the rows kept.</summary>
internal abstract class NestedStep2(int target, int first, int second) : Step
{
    public sealed override IEnumerable<int> Reads => [first, second];

    public sealed override int Writes => target;

    public sealed override bool TakesSelection => true;

    public sealed override void Run(Worker worker) => worker.Registers[target] = Make(worker.Registers[first], worker.Registers[second], worker.Wanted, worker.Scratch);

    protected abstract ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch);
}

/// <summary>The item of each list at an index from 0, null outside the list.</summary>
internal sealed class ListItemStep(int target, int lists, int index) : NestedStep2(target, lists, index)
{
    /// <summary>The register of the lists.</summary>
    public int Lists => Reads.First();

    public override bool ReadsItems => false;

    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => NestedBlocks.Item(first, second, wanted, scratch);
}

/// <summary>The value each map has for a key, null where it has none; or with <paramref name="has"/> whether it has the key.</summary>
internal sealed class MapKeyStep(int target, int maps, int key, bool has) : NestedStep2(target, maps, key)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) =>
        has ? NestedBlocks.MapHas(first, second, wanted, scratch) : NestedBlocks.MapValue(first, second, wanted, scratch);
}

/// <summary>Whether two lists, maps or structs are the same value, or with <paramref name="differ"/> whether they are not; null where either is null.</summary>
internal sealed class NestedEqualStep(int target, int left, int right, bool differ) : NestedStep2(target, left, right)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => NestedBlocks.Equal(first, second, differ, wanted, scratch);
}

/// <summary>A struct of each row from registers, one a field, stored as <paramref name="storages"/> say; never null.</summary>
internal sealed class StructOfStep(int target, int[] fields, StorageType[] storages) : Step
{
    public override IEnumerable<int> Reads => fields;

    public override int Writes => target;

    public override bool Computes => false;

    public override void Run(Worker worker) => worker.Registers[target] = NestedBlocks.StructOf(worker.Gather(fields), storages, worker.Length, worker.Scratch);
}

/// <summary>A field of structs; null where the struct is null.</summary>
internal sealed class StructFieldStep(int target, int input, int place) : MappingStep(target, input)
{
    public int Input => Reads.Single();

    /// <summary>The field's place in the struct.</summary>
    public int Field => place;

    public override bool Computes => false;

    /// <summary>The step over structs that have the field at another place.</summary>
    public StructFieldStep At(int other) => other == place ? this : new(Writes, Input, other);

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => NestedBlocks.FieldOf(block, place, scratch);
}

/// <summary>
/// Lists, maps or structs where a test is true (<paramref name="whenTrue"/>) or where it is not (false or null), null on
/// the other rows: their validity alone is made, the values stay where they lie.
/// </summary>
internal sealed class NestedGuardStep(int target, PredicateProgram test, int value, bool whenTrue) : Step
{
    public override IEnumerable<int> Reads => [.. test.Inputs, value];

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        test.Outcomes(worker, out Span<ulong> isTrue, out _);
        if (!whenTrue) Masks.Not(isTrue, worker.Length);
        worker.Registers[target] = NestedBlocks.Only(worker.Registers[value], isTrue, worker.Scratch);
    }
}

/// <summary>
/// A map of each row from registers: a key, its value, the next key, ... Where <paramref name="guard"/> (a register of
/// booleans; -1: none) is not true the map is null and no key is looked at. Elsewhere a null key on one of the rows of
/// <paramref name="active"/> fails the query (SEMANTICS.md, Maps); on another row the map is not read.
/// <paramref name="distinct"/>: no row can have a key twice. <paramref name="shown"/>: what it computes, in the plan's own
/// columns (for the message).
/// </summary>
internal sealed unsafe class MapOfStep(int target, int[] parts, int guard, bool distinct, ActiveRows active, ScalarExpr shown) : MapMakingStep(target, parts, guard, active, shown)
{
    protected override ColumnBlock Make(ReadOnlySpan<ColumnBlock> parts, int length, ReadOnlySpan<ulong> rows, BlockScratch scratch, out ulong* nullKeys) => NestedBlocks.MapOf(parts, length, distinct, rows, scratch, out nullKeys);
}

/// <summary>A map of each list of entries, structs of a key and its value: null for a null list, else as of <see cref="MapOfStep"/>.</summary>
internal sealed unsafe class MapOfEntriesStep(int target, int entries, int guard, ActiveRows active, ScalarExpr shown) : MapMakingStep(target, [entries], guard, active, shown)
{
    protected override ColumnBlock Make(ReadOnlySpan<ColumnBlock> parts, int length, ReadOnlySpan<ulong> rows, BlockScratch scratch, out ulong* nullKeys) => ListBlocks.MapOfEntries(parts[0], rows, scratch, out nullKeys);
}

/// <summary>A map made of the registers <paramref name="parts"/>, null where a guard is not true; a null key of a row that is reached fails the query.</summary>
internal abstract unsafe class MapMakingStep(int target, int[] parts, int guard, ActiveRows active, ScalarExpr shown) : Step
{
    /// <summary>The maps of the rows wanted; those with a null key in <paramref name="nullKeys"/> (null: none).</summary>
    protected abstract ColumnBlock Make(ReadOnlySpan<ColumnBlock> parts, int length, ReadOnlySpan<ulong> rows, BlockScratch scratch, out ulong* nullKeys);

    public override IEnumerable<int> Reads => guard < 0 ? [.. parts, .. active.Registers] : [.. parts, guard, .. active.Registers];

    public override int Writes => target;

    public override bool MayFail => true;

    public override void Run(Worker worker)
    {
        ReadOnlySpan<ulong> rows = worker.Wanted;
        ulong* reached = null;
        if (guard >= 0)
        {
            // The rows kept where the guard is true: the others get no entry, and a null map.
            Span<ulong> isTrue = worker.Scratch.RentMask(worker.Length);
            BlockKernels.LoadTrue(worker.Registers[guard], isTrue, worker.Scratch);
            fixed (ulong* bits = isTrue) reached = bits; // scratch: native memory, whose address holds
            Span<ulong> both = worker.Scratch.RentMask(worker.Length);
            isTrue.CopyTo(both);
            if (!rows.IsEmpty) Masks.And(both, rows);
            rows = both;
        }
        ColumnBlock maps = Make(worker.Gather(parts), worker.Length, rows, worker.Scratch, out ulong* nullKeys);
        // (Of nulls every map is null.)
        if (reached != null && maps.Storage != StorageType.Null)
        {
            if (maps.Valid != null) Masks.And(new(reached, Masks.Words(worker.Length)), maps.ValidWords);
            maps.Valid = reached;
        }
        if (nullKeys != null) active.Check(worker, new(nullKeys, Masks.Words(worker.Length)), _ =>
            new InvalidOperationException($"A map key is NULL: {ExactExpressions.Text(shown)}. A map holds no NULL key: leave such rows out before the map is made (WHERE key IS NOT NULL), or give the key a value (COALESCE)."));
        worker.Registers[target] = maps;
    }
}
