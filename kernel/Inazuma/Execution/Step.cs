using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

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

    public abstract void Run(Worker worker);
}

/// <summary>A program over registers: which register each of its columns is.</summary>
internal sealed class PredicateProgram(FilterProgram program, int[] inputs, int number)
{
    public int[] Inputs => inputs;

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

/// <summary>A step that keeps some of the rows. What comes after it is set once the pipeline is whole.</summary>
internal abstract class SelectingStep : Step
{
    /// <summary>The registers read after this step.</summary>
    public int[] Live { get; set; } = [];

    /// <summary>Whether values are computed before rows are selected again: on the rows kept alone when they are few.</summary>
    public bool ComputesNext { get; set; }
}

/// <summary>Keeps the rows where a predicate is true.</summary>
internal sealed class FilterStep(PredicateProgram predicate) : SelectingStep
{
    public override IEnumerable<int> Reads => predicate.Inputs;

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
