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
