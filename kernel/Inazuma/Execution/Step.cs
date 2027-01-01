using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;
using Kaminari.Sazanami.Windowing;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One step of a <see cref="Pipeline"/>, run on each block of rows in turn: it reads and writes registers (a
/// <see cref="ColumnBlock"/> each) of a <see cref="Worker"/>. Immutable: what changes while a query runs is the worker's.
/// </summary>
internal abstract class Step
{
    /// <summary>The registers it reads.</summary>
    public abstract IEnumerable<int> Reads { get; }

    /// <summary>The register it writes, or -1.</summary>
    public virtual int Writes => -1;

    /// <summary>Whether it computes a value for each row (a filter before it then leaves rows out sooner).</summary>
    public virtual bool Computes => true;

    /// <summary>Whether it works on the rows kept alone (<see cref="Worker.Wanted"/>), whatever lies in the registers beside them.</summary>
    public virtual bool TakesSelection => false;

    /// <summary>Whether what it does with a register of lists or maps grows with their items: not where it looks at how many there are, or at one.</summary>
    public virtual bool ReadsItems => true;

    /// <summary>Whether it takes the lists of <paramref name="register"/>, one it reads, also where they are named by their rows in another block alone (<see cref="BlockKernels.Refer"/>), their items not copied.</summary>
    public virtual bool TakesReferred(int register) => false;

    /// <summary>Whether it computes each entry of a dictionary once (<see cref="MapKernel"/>, <see cref="FilterProgram"/>): its strings are then best read as one.</summary>
    public virtual bool TakesEntries => false;

    /// <summary>Whether that is worth reading the strings as a dictionary for: not where a row costs a few nanoseconds, less than to look it up among many entries.</summary>
    public virtual bool AsksEntries => TakesEntries;

    /// <summary>Whether it may fail the query on a row (<see cref="Worker.Fail"/>).</summary>
    public virtual bool MayFail => false;

    public abstract void Run(Worker worker);
}

/// <summary>A program over registers: which register each of its columns is.</summary>
internal sealed class PredicateProgram(FilterProgram program, int[] inputs, int number)
{
    public int[] Inputs => inputs;

    private readonly double _cost = program.Cost;

    /// <summary>
    /// What a row costs (<see cref="FilterProgram.Cost"/>) with its columns as they come in <paramref name="registers"/>:
    /// the entries of a dictionary are tested once, not for each block, and its rows only looked up.
    /// </summary>
    public double Cost(ColumnBlock[] registers)
    {
        foreach (int input in inputs)
        {
            if (registers[input].Encoding == BlockEncoding.Dictionary) return Math.Min(_cost, 0.3 * inputs.Length);
        }
        return _cost;
    }

    /// <summary>The rows of the block where the predicate is true, and those where it is false.</summary>
    public void Outcomes(Worker worker, out Span<ulong> isTrue, out Span<ulong> isFalse)
    {
        isTrue = worker.Scratch.RentMask(worker.Length);
        isFalse = worker.Scratch.RentMask(worker.Length);
        program.Outcomes(worker.Gather(inputs), worker.Length, worker.Scratch, isTrue, isFalse, worker.PredicateState(number));
    }
}

/// <summary>A literal: one value for every row.</summary>
internal sealed class LiteralStep(int target, int literal) : Step
{
    public override IEnumerable<int> Reads => [];

    public override int Writes => target;

    public override bool Computes => false;

    public override void Run(Worker worker) => worker.Registers[target] = worker.Literal(literal);
}

/// <summary>A computed number.</summary>
internal sealed class ValueStepOf(int target, ValueProgram program, int[] inputs) : Step
{
    public override IEnumerable<int> Reads => inputs;

    public override int Writes => target;

    public override void Run(Worker worker) =>
        worker.Registers[target] = program.Root.EvaluateBlock(new ValueContext(worker.Gather(inputs), worker.Length, worker.Scratch));
}

/// <summary>A predicate as a boolean column: null where it is neither true nor false.</summary>
internal sealed unsafe class PredicateStep(int target, PredicateProgram predicate) : Step
{
    public override IEnumerable<int> Reads => predicate.Inputs;

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        predicate.Outcomes(worker, out Span<ulong> isTrue, out Span<ulong> valid);
        Masks.Or(valid, isTrue);
        fixed (ulong* bits = isTrue, validBits = valid) // scratch: native memory, whose addresses hold
            worker.Registers[target] = ColumnBlock.Flat(StorageType.Bit, bits, Masks.IsFull(valid, worker.Length) ? null : validBits, worker.Length);
    }
}

/// <summary>For each row the value of one register where a test is true, of another where it is false or null.</summary>
internal sealed class ConditionalStep(int target, PredicateProgram test, int ifTrue, int ifFalse, StorageType storage) : Step
{
    public override IEnumerable<int> Reads => [.. test.Inputs, ifTrue, ifFalse];

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        test.Outcomes(worker, out Span<ulong> isTrue, out _);
        worker.Registers[target] = BlockKernels.Choose(isTrue, worker.Registers[ifTrue], worker.Registers[ifFalse], storage, worker.Scratch);
    }
}

/// <summary>For each row the first value that is not null among registers.</summary>
internal sealed class CoalesceStep(int target, int[] values, StorageType storage) : Step
{
    public override IEnumerable<int> Reads => values;

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        ColumnBlock result = worker.Registers[values[0]];
        Span<ulong> valid = worker.Scratch.RentMask(worker.Length);
        foreach (int next in values.AsSpan(1))
        {
            if (result.LoadValid(valid)) break;
            result = BlockKernels.Choose(valid, result, worker.Registers[next], storage, worker.Scratch);
        }
        worker.Registers[target] = result;
    }
}

/// <summary>What is done next with the rows a step kept: whether it pays to leave the others out of the registers.</summary>
internal enum NextUse
{
    /// <summary>They go to the result, which takes them as it copies them.</summary>
    Result,

    /// <summary>Another filter looks at them, and leaves some out in turn.</summary>
    Filter,

    /// <summary>Values are computed from them.</summary>
    Values,
}

/// <summary>A step that keeps some of the rows. What comes after it is set once the pipeline is whole.</summary>
internal abstract class SelectingStep : Step
{
    /// <summary>The registers read after this step.</summary>
    public int[] Live { get; set; } = [];

    /// <summary>What the rows kept are for (a limit in between does not count: it looks at no value).</summary>
    public NextUse Next { get; set; }

    /// <summary>When values are computed next: whether the rows kept are compacted whatever their share.</summary>
    public bool CompactsAnyway { get; set; }

    /// <summary>
    /// Whether a step that takes the selection (<see cref="Step.TakesSelection"/>) reads lists, maps or structs of
    /// <see cref="Live"/>: the rows kept are then compacted at a lesser share (<see cref="EngineOptions.CompactNestedBelow"/>).
    /// </summary>
    public bool Nested { get; set; }

    /// <summary>The filters that come before anything else is computed.</summary>
    public PredicateProgram[] Filters { get; set; } = [];

    /// <summary>What copying a row of <see cref="Live"/> costs, in copies of an 8-byte value.</summary>
    public double Copies { get; set; }

    /// <summary>
    /// When filters come next: the share of the rows at or below which it is less work to leave the others out first. Of
    /// n rows k are kept: compacting copies the k in every column read later, looking for them among the n (a tenth of a
    /// copy each); the filters are then spared n - k rows. The last filter's rows are copied either way.
    /// </summary>
    public double CompactBeforeFilter(ColumnBlock[] registers)
    {
        double filters = 0;
        foreach (PredicateProgram filter in Filters) filters += filter.Cost(registers);
        return (filters - 0.1 * Copies) / (filters + Copies);
    }
}

/// <summary>Keeps the rows where a predicate is true.</summary>
internal sealed class FilterStep(PredicateProgram predicate) : SelectingStep
{
    public override IEnumerable<int> Reads => predicate.Inputs;

    public PredicateProgram Predicate => predicate;

    public override void Run(Worker worker)
    {
        predicate.Outcomes(worker, out Span<ulong> isTrue, out _);
        worker.Keep(isTrue, this);
    }
}

/// <summary><paramref name="count"/> rows after the first <paramref name="offset"/>; nothing is read once they are there.</summary>
internal sealed class LimitStep(long offset, long count, int number) : SelectingStep
{
    public override IEnumerable<int> Reads => [];

    /// <summary>What is left to skip and to keep when a query starts.</summary>
    public (long Skip, long Take) Start => (offset, count);

    /// <summary>Its number among the pipeline's limits.</summary>
    public int Number => number;

    public override void Run(Worker worker)
    {
        ref var left = ref worker.Limits[number];
        int rows = worker.Kept, skip = (int)Math.Min(left.Skip, rows), take = (int)Math.Min(left.Take, rows - skip);
        left = (left.Skip - skip, left.Take - take);
        if (take < rows)
        {
            // The kept rows past the first `skip`, the first `take` of them.
            Span<ulong> keep = worker.Scratch.RentMask(worker.Length);
            worker.LoadKept(keep);
            if (skip > 0)
            {
                Span<ulong> skipped = worker.Scratch.RentMask(worker.Length);
                keep.CopyTo(skipped);
                Masks.KeepFirst(skipped, skip);
                Masks.AndNot(keep, skipped);
            }
            Masks.KeepFirst(keep, take);
            worker.Keep(keep, this);
        }
        if (left.Take == 0) worker.Finished = true;
    }
}

/// <summary>
/// Leaves out rows that are not among the first <paramref name="most"/> of their partition: the way to a <see cref="WindowSink"/> whose ranks nobody
/// looks at beyond that number (<see cref="LeadingRows"/>). Some that are not may stay.
/// </summary>
/// <param name="partitionBy">The partitions' keys.</param>
/// <param name="key">The first key of the order they are ranked by; null: as they come.</param>
/// <param name="most">How many.</param>
internal sealed class LeadingStep(KeptColumn[] partitionBy, (int Register, SortKey Order)? key, int most) : SelectingStep
{
    private readonly int[] _keys = [.. partitionBy.Select(static k => k.Register)];
    private readonly IArrowType[] _types = [.. partitionBy.Select(static k => k.Type)];

    public override IEnumerable<int> Reads => key is var (register, _) ? [.. _keys, register] : _keys;

    /// <summary>Whether rows are told apart by a first key of a type: lists, maps and structs are no values of a block that are compared as they lie.</summary>
    public static bool Takes(IArrowType type) => !NestedKeys.Are(type);

    private LeadingRows Start(Worker worker) => new(_types, most, worker.Shared(this, () => new LeadingBounds(most)));

    public override void Run(Worker worker)
    {
        LeadingRows rows = worker.State(this, static (step, worker) => ((LeadingStep)step).Start(worker));
        if (!rows.Pays) return;
        Span<ulong> keep = worker.Scratch.RentMask(worker.Length);
        worker.LoadKept(keep);
        rows.Keep(worker.Gather(_keys), key is var (register, _) ? worker.Registers[register] : null, key?.Order ?? default, worker.Morsel, worker.Length, keep, worker.Scratch);
        worker.Keep(keep, this);
    }
}
