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

/// <summary>A part of dates or times of <paramref name="type"/>, as integers of <paramref name="storage"/>.</summary>
internal sealed class DatePartStep(int target, int input, IArrowType type, DatePart part, StorageType storage) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TemporalBlocks.Parts(block, type, part, storage, scratch);
}

/// <summary>Dates so many months later.</summary>
internal sealed class OffsetMonthsStep(int target, int dates, int months) : Step
{
    public override IEnumerable<int> Reads => [dates, months];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TemporalBlocks.OffsetMonths(worker.Registers[dates], worker.Registers[months], worker.Scratch);
}

/// <summary>The values of a register as those of another type that stores them the same way (a date as its days, a time as its count).</summary>
internal sealed class SameStorageStep(int target, int input) : Step
{
    public override IEnumerable<int> Reads => [input];

    public override int Writes => target;

    public override bool Computes => false;

    public override void Run(Worker worker) => worker.Registers[target] = worker.Registers[input];
}

/// <summary><paramref name="count"/> characters of strings after the first <paramref name="start"/>.</summary>
internal sealed class SubstringStep(int target, int input, long start, long count) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TextBlocks.Substring(block, start, count, scratch);
}

/// <summary>Strings in upper case, or in <paramref name="lower"/> case.</summary>
internal sealed class CaseStep(int target, int input, bool lower) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, TextRoom room) => TextBlocks.Cased(block, lower, scratch, room);
}

/// <summary>Strings without the characters of <paramref name="characters"/> (null: white space) at their start, their end or both.</summary>
internal sealed class StripStep(int target, int input, string? characters, bool atStart, bool atEnd) : MappingStep(target, input)
{
    private readonly TextBlocks.StripSet _characters = new(characters);

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TextBlocks.Stripped(block, _characters, atStart, atEnd, scratch);
}

/// <summary>The characters of strings, or their <paramref name="bytes"/>, counted.</summary>
internal sealed class TextLengthStep(int target, int input, bool bytes) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TextBlocks.Lengths(block, bytes, scratch);
}

/// <summary>Where the first <paramref name="search"/> (UTF-8) of strings starts, in characters from 1.</summary>
internal sealed class PositionStep(int target, int input, byte[] search) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TextBlocks.Positions(block, search, scratch);
}

/// <summary>The <paramref name="number"/>-th part of strings between <paramref name="separator"/>s (UTF-8).</summary>
internal sealed class SplitPartStep(int target, int input, byte[] separator, long number) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TextBlocks.SplitParts(block, separator, number, scratch);
}

/// <summary>A string made of each string of a register, the long ones in a room of the step's own.</summary>
internal abstract class RewriteStep(int target, int input) : Step
{
    public sealed override IEnumerable<int> Reads => [input];

    public sealed override int Writes => target;

    public sealed override void Run(Worker worker) => worker.Registers[target] = Rewrite(worker.Registers[input], worker.Scratch, worker.State(this, static () => new TextRoom()));

    protected abstract ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, TextRoom room);
}

/// <summary>Strings with every <paramref name="search"/> replaced by <paramref name="replacement"/> (UTF-8, no pattern).</summary>
internal sealed class ReplaceStep(int target, int input, byte[] search, byte[] replacement) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, TextRoom room) => TextBlocks.Replaced(block, search, replacement, scratch, room);
}

/// <summary>Strings with their characters in the opposite order.</summary>
internal sealed class ReverseStep(int target, int input) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, TextRoom room) => TextBlocks.Reversed(block, scratch, room);
}

/// <summary>Strings filled up to <paramref name="length"/> characters with <paramref name="pad"/>.</summary>
internal sealed class PadStep(int target, int input, int length, System.Text.Rune pad, bool atStart) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, TextRoom room) => TextBlocks.Padded(block, length, pad, atStart, scratch, room);
}

/// <summary>Values of <paramref name="type"/> as text.</summary>
internal sealed class TextOfStep(int target, int input, IArrowType type) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, TextRoom room) => TextBlocks.Shown(block, type, scratch, room);
}

/// <summary>The strings of registers one behind another, null as an empty one.</summary>
internal sealed class ConcatStep(int target, int[] inputs) : Step
{
    public override IEnumerable<int> Reads => inputs;

    public override int Writes => target;

    public override void Run(Worker worker) =>
        worker.Registers[target] = TextBlocks.Concat(worker.Gather(inputs), worker.Length, worker.Scratch, worker.State(this, static () => new TextRoom()));
}

/// <summary>Floating values of <paramref name="type"/> rounded to <paramref name="digits"/> places, as .NET does.</summary>
internal sealed class RoundStep(int target, int input, IArrowType type, int digits, MidpointRounding mode) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) =>
        type is FloatType ? BlockKernels.Round<float>(block, digits, mode, scratch) : BlockKernels.Round<double>(block, digits, mode, scratch);
}

/// <summary>A function of floating numbers of <paramref name="type"/>.</summary>
internal sealed class MathStep(int target, int input, IArrowType type, MathFunction function) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) =>
        type is FloatType ? MathBlocks.Map<float>(block, function, scratch) : MathBlocks.Map<double>(block, function, scratch);
}

/// <summary>The keys by which floating numbers of <paramref name="type"/> are in .NET's order (<see cref="MathBlocks.OrderKeys"/>).</summary>
internal sealed class FloatOrderKeyStep(int target, int input, IArrowType type) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) =>
        type is FloatType ? MathBlocks.OrderKeys<float>(block, scratch) : MathBlocks.OrderKeys<double>(block, scratch);
}

/// <summary>A function of two floating numbers of <paramref name="type"/>.</summary>
internal sealed class MathStep2(int target, int first, int second, IArrowType type, MathFunction2 function) : Step
{
    public override IEnumerable<int> Reads => [first, second];

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        ref ColumnBlock a = ref worker.Registers[first], b = ref worker.Registers[second];
        worker.Registers[target] = type is FloatType ? MathBlocks.Map<float>(a, b, function, worker.Scratch) : MathBlocks.Map<double>(a, b, function, worker.Scratch);
    }
}

/// <summary>Integers of <paramref name="storage"/> with their bits moved by the counts of another register.</summary>
internal sealed class ShiftStep(int target, int input, int counts, StorageType storage, bool left) : Step
{
    public override IEnumerable<int> Reads => [input, counts];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = BitBlocks.Shifted(worker.Registers[input], worker.Registers[counts], storage, left, worker.Scratch);
}

/// <summary>How many bits of integers of <paramref name="storage"/> are the <paramref name="counted"/> ones.</summary>
internal sealed class BitCountStep(int target, int input, StorageType storage, BitCount counted) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => BitBlocks.Counted(block, storage, counted, scratch);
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
