using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;

namespace Kaminari.Inazuma.Execution;

/// <summary>A value of each row made from that of one register; null where that is.</summary>
internal abstract class MappingStep(int target, int input) : Step
{
    public sealed override IEnumerable<int> Reads => [input];

    public sealed override int Writes => target;

    public sealed override void Run(Worker worker) => worker.Registers[target] = Map(worker.Registers[input], worker.Scratch);

    protected abstract ColumnBlock Map(in ColumnBlock block, BlockScratch scratch);
}

/// <summary>The year of dates or times of <paramref name="type"/>.</summary>
internal sealed class YearStep(int target, int input, IArrowType type) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TemporalBlocks.Years(block, type, scratch);
}

/// <summary><paramref name="count"/> characters of strings after the first <paramref name="start"/>.</summary>
internal sealed class SubstringStep(int target, int input, long start, long count) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TextBlocks.Substring(block, start, count, scratch);
}

/// <summary>Strings in upper case, or in <paramref name="lower"/> case.</summary>
internal sealed class CaseStep(int target, int input, bool lower) : Step
{
    public override IEnumerable<int> Reads => [input];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TextBlocks.Cased(worker.Registers[input], lower, worker.Scratch, worker.State(this, static () => new TextRoom()));
}

/// <summary>The strings of registers one behind another, null as an empty one.</summary>
internal sealed class ConcatStep(int target, int[] inputs) : Step
{
    public override IEnumerable<int> Reads => inputs;

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        Span<ColumnBlock> pieces = worker.Scratch.Rent<ColumnBlock>(inputs.Length);
        for (int i = 0; i < inputs.Length; i++) pieces[i] = worker.Registers[inputs[i]];
        worker.Registers[target] = TextBlocks.Concat(pieces, worker.Length, worker.Scratch, worker.State(this, static () => new TextRoom()));
    }
}

/// <summary>Floating values of <paramref name="type"/> rounded to <paramref name="digits"/> places, as .NET does.</summary>
internal sealed class RoundStep(int target, int input, IArrowType type, int digits, MidpointRounding mode) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) =>
        type is FloatType ? BlockKernels.Round<float>(block, digits, mode, scratch) : BlockKernels.Round<double>(block, digits, mode, scratch);
}

/// <summary>Booleans as the numbers 0 and 1 of <paramref name="type"/>.</summary>
internal sealed class BooleanCastStep(int target, int input, IArrowType type) : MappingStep(target, input)
{
    private readonly Kernel _kernel = ValueTypes.Visit<To, Kernel>(type, default);

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => _kernel.Run(block, scratch);

    private abstract class Kernel
    {
        public abstract ColumnBlock Run(in ColumnBlock block, BlockScratch scratch);
    }

    private sealed class Of<T> : Kernel where T : unmanaged, System.Numerics.INumber<T>
    {
        public override ColumnBlock Run(in ColumnBlock block, BlockScratch scratch) => BlockKernels.FromBits<T>(block, scratch);
    }

    private readonly struct To : INumericVisitor<Kernel>
    {
        public Kernel Visit<T>(bool floating) where T : unmanaged, System.Numerics.INumber<T> => new Of<T>();
    }
}
