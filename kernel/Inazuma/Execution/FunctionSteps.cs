using System.Text;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Text;
using TextMeasure = Kaminari.Sazanami.Text.TextMeasure;

namespace Kaminari.Inazuma.Execution;

/// <summary>A value of each row made from that of one register; null where that is.</summary>
internal abstract class MappingStep(int target, int input) : Step
{
    public sealed override IEnumerable<int> Reads => [input];

    public sealed override int Writes => target;

    public sealed override void Run(Worker worker) => worker.Registers[target] = Map(worker.Registers[input], worker.Scratch);

    protected abstract ColumnBlock Map(in ColumnBlock block, BlockScratch scratch);
}

/// <summary>Dates so many months later.</summary>
internal sealed class OffsetMonthsStep(int target, int dates, int months) : Step
{
    public override IEnumerable<int> Reads => [dates, months];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TemporalBlocks.OffsetMonths(worker.Registers[dates], worker.Registers[months], worker.Scratch);
}

/// <summary>Counts of time of one register and those of another added up, or the second taken from the first; null beyond <paramref name="range"/>.</summary>
internal sealed class MovedTimeStep(int target, int times, int lengths, bool isLess, (long Least, long Most) range) : Step
{
    public override IEnumerable<int> Reads => [times, lengths];

    public override int Writes => target;

    public override void Run(Worker worker) =>
        worker.Registers[target] = TemporalBlocks.Moved(worker.Registers[times], worker.Registers[lengths], isLess, range.Least, range.Most, worker.Scratch);
}

/// <summary>The values of a register as those of another type that stores them the same way (a date as its days, a time as its count).</summary>
internal sealed class SameStorageStep(int target, int input) : Step
{
    public override IEnumerable<int> Reads => [input];

    public override int Writes => target;

    public override bool Computes => false;

    public override void Run(Worker worker) => worker.Registers[target] = worker.Registers[input];
}

/// <summary>Strings without the characters of <paramref name="characters"/> (null: white space) at their start, their end or both.</summary>
internal sealed class StripStep(int target, int input, string? characters, bool atStart, bool atEnd) : MemoStep(target, input)
{
    private readonly TextBlocks.StripSet _characters = new(characters);

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => TextBlocks.Stripped(block, _characters, atStart, atEnd, scratch, memo);
}

/// <summary>A string made of each string of a register, the long ones in a room of the step's own.</summary>
internal abstract class RewriteStep(int target, int input) : Step
{
    public override bool TakesEntries => true;

    public sealed override IEnumerable<int> Reads => [input];

    public sealed override int Writes => target;

    public sealed override bool TakesSelection => true;

    public sealed override void Run(Worker worker) => worker.Registers[target] = Rewrite(worker.Registers[input], worker.Scratch, worker.Memo(this), worker.Wanted);

    protected abstract ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted);
}

/// <summary>A value computed from one register by a function that <see cref="MapKernel"/> runs: a dictionary's entries once.</summary>
internal abstract class MemoStep(int target, int input) : Step
{
    public override bool TakesEntries => true;

    public sealed override IEnumerable<int> Reads => [input];

    public sealed override int Writes => target;

    public sealed override void Run(Worker worker)
    {
        ref readonly ColumnBlock block = ref worker.Registers[input];
        // (Only what is made of a dictionary's entries is kept.)
        worker.Registers[target] = Map(block, worker.Scratch, block.Encoding == BlockEncoding.Dictionary ? worker.Memo(this) : null);
    }

    protected abstract ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo);
}

/// <summary>What a function makes of the values of one register; null where they are.</summary>
internal delegate ColumnBlock Mapping(in ColumnBlock block, BlockScratch scratch);

/// <summary>The same by a function that <see cref="MapKernel"/> runs: a dictionary's entries once, kept in the memo where there is one.</summary>
internal delegate ColumnBlock MemoMapping(in ColumnBlock block, BlockScratch scratch, MapMemo? memo);

/// <summary>The same where it is dear: for the rows wanted alone.</summary>
internal delegate ColumnBlock WantedMapping(in ColumnBlock block, BlockScratch scratch, MapMemo? memo, ReadOnlySpan<ulong> wanted);

/// <summary>What <paramref name="function"/> makes of the values of a register.</summary>
internal sealed class MappedStep(int target, int input, Mapping function) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => function(block, scratch);
}

/// <summary>The same; <paramref name="asksEntries"/>: whether it is dear enough for the reader to keep dictionaries for its sake (<see cref="Step.AsksEntries"/>).</summary>
internal sealed class MemoMappedStep(int target, int input, MemoMapping function, bool asksEntries) : MemoStep(target, input)
{
    public override bool AsksEntries => asksEntries;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => function(block, scratch, memo);
}

/// <summary>The same for the rows wanted.</summary>
internal sealed class WantedMappedStep(int target, int input, WantedMapping function) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => function(block, scratch, memo, wanted);
}

/// <summary>The strings of one register looked for in those of another.</summary>
internal sealed class SearchStep(int target, int texts, int search, TextSearch what) : Step
{
    public override IEnumerable<int> Reads => [texts, search];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TextBlocks.Searched(worker.Registers[texts], worker.Registers[search], what, worker.Scratch);
}

/// <summary>Of strings the characters from a place of the row's own on, as many as another register says (-1: to the end); <paramref name="elements"/>: characters as a reader sees them.</summary>
internal sealed unsafe class RangeStep(int target, int texts, int starts, int counts, bool elements = false) : Step
{
    public override IEnumerable<int> Reads => counts < 0 ? [texts, starts] : [texts, starts, counts];

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        ColumnBlock many = counts < 0 ? default : worker.Registers[counts];
        worker.Registers[target] = TextBlocks.Substring(worker.Registers[texts], worker.Registers[starts], counts < 0 ? null : &many, worker.Scratch, elements);
    }
}

/// <summary>Strings made of those of a register and of what others hold on the row, the long ones in a room of the step's own.</summary>
internal sealed class RowRewriteStep(int target, int[] inputs, RowRewriteStep.Kernel kernel) : Step
{
    /// <summary>What makes the strings.</summary>
    public delegate ColumnBlock Kernel(ReadOnlySpan<ColumnBlock> inputs, BlockScratch scratch, TextRoom room);

    public override IEnumerable<int> Reads => inputs;

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = kernel(worker.Gather(inputs), worker.Scratch, worker.State(this, static () => new TextRoom()));
}

/// <summary>Values made of what some registers hold on the row; a kernel that makes long strings takes a <see cref="RowRewriteStep"/>.</summary>
internal sealed class RowKernelStep(int target, int[] inputs, RowKernelStep.Kernel kernel) : Step
{
    /// <summary>What makes the values.</summary>
    public delegate ColumnBlock Kernel(ReadOnlySpan<ColumnBlock> inputs, BlockScratch scratch);

    public override IEnumerable<int> Reads => inputs;

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = kernel(worker.Gather(inputs), worker.Scratch);
}

/// <summary>Strings with some of their characters changed to others, or left out.</summary>
internal sealed class TranslateStep(int target, int input, string from, string to) : RewriteStep(target, input)
{
    private readonly TextBlocks.Translation _characters = new(from, to);

    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Translated(block, _characters, scratch, memo, wanted);
}

/// <summary>A measure of the strings of two registers, a long or a double; 0 where it is less than what a third says (-1: none).</summary>
internal sealed unsafe class MeasureStep(int target, int first, int second, int least, TextMeasure measure, bool isCount) : Step
{
    public override IEnumerable<int> Reads => least < 0 ? [first, second] : [first, second, least];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker)
    {
        ref ColumnBlock x = ref worker.Registers[first], y = ref worker.Registers[second];
        ColumnBlock floor = least < 0 ? default : worker.Registers[least];
        ColumnBlock* given = least < 0 ? null : &floor;
        worker.Registers[target] = isCount ? TextBlocks.Measured<long>(x, y, given, measure, worker.Wanted, worker.Scratch) : TextBlocks.Measured<double>(x, y, given, measure, worker.Wanted, worker.Scratch);
    }
}

/// <summary>The names of the paths of a register.</summary>
internal sealed class PathNamesStep(int target, int input, byte separator, byte other) : NestedStep1(target, input)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => TextBlocks.PathNames(block, separator, other, wanted, scratch);
}

/// <summary>The hash of the values of some registers together.</summary>
internal sealed class HashStep(int target, int[] inputs, StorageType[] storages) : Step
{
    public override bool TakesEntries => true;

    public override IEnumerable<int> Reads => inputs;

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        MapMemo[] memos = worker.State(this, static (step, _) => new Memos(((HashStep)step).Width)).Each;
        foreach (MapMemo memo in memos) worker.Told(memo);
        worker.Registers[target] = HashBlocks.Of(worker.Gather(inputs), storages, worker.Length, memos, worker.Scratch);
    }

    private int Width => inputs.Length;

    /// <summary>What is kept of each register.</summary>
    private sealed class Memos(int count) : IDisposable
    {
        public MapMemo[] Each { get; } = [.. Enumerable.Range(0, count).Select(static _ => new MapMemo())];

        public void Dispose()
        {
            foreach (MapMemo memo in Each) memo.Dispose();
        }
    }
}

/// <summary>The strings of two registers compared as .NET compares them by their units.</summary>
internal sealed class CompareTextStep(int target, int first, int second, bool ignoresCase) : Step
{
    public override IEnumerable<int> Reads => [first, second];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TextBlocks.Compared(worker.Registers[first], worker.Registers[second], ignoresCase, worker.Scratch);
}

/// <summary>Strings in a normalization form.</summary>
internal sealed class NormalizeStep(int target, int input, NormalizationForm form) : Step
{
    public override bool TakesEntries => true;

    private NormalizationForm Form => form;

    public override IEnumerable<int> Reads => [input];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker) =>
        worker.Registers[target] = TextBlocks.Normalized(worker.Registers[input], worker.State(this, static (step, _) => new TextBlocks.NormalizeWork(new TextNormalizer(((NormalizeStep)step).Form))), worker.Wanted, worker.Scratch);
}

/// <summary>Whether strings are in a normalization form.</summary>
internal sealed class IsNormalizedStep(int target, int input, NormalizationForm form) : Step
{
    public override bool TakesEntries => true;

    private NormalizationForm Form => form;

    public override IEnumerable<int> Reads => [input];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker) =>
        worker.Registers[target] = TextBlocks.AreNormalized(worker.Registers[input], worker.State(this, static (step, _) => new TextBlocks.NormalizeWork(new TextNormalizer(((IsNormalizedStep)step).Form))), worker.Wanted, worker.Scratch);
}

/// <summary>A random UUID for each row, or one of version 7 greater than those before.</summary>
internal sealed class RandomUuidStep(int target, bool ascends) : Step
{
    public override IEnumerable<int> Reads => [];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TextBlocks.RandomUuids(worker.Length, worker.Scratch, worker.State(this, static () => new TextRoom()), ascends);
}

/// <summary>A random number from 0 to 1, without 1, for each row.</summary>
internal sealed class RandomStep(int target) : Step
{
    public override IEnumerable<int> Reads => [];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = MathBlocks.Random(worker.Length, worker.Scratch);
}

/// <summary>The dates of years, months and days.</summary>
internal sealed class DateOfPartsStep(int target, int year, int month, int day) : Step
{
    public override IEnumerable<int> Reads => [year, month, day];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TemporalBlocks.OfParts(worker.Registers[year], worker.Registers[month], worker.Registers[day], worker.Scratch);
}

/// <summary>The strings of registers one behind another, null as an empty one.</summary>
internal sealed class ConcatStep(int target, int[] inputs) : Step
{
    public override IEnumerable<int> Reads => inputs;

    public override int Writes => target;

    public override void Run(Worker worker) =>
        worker.Registers[target] = TextBlocks.Concat(worker.Gather(inputs), worker.Length, worker.Scratch, worker.State(this, static () => new TextRoom()));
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

/// <summary>The greater of two values of <paramref name="type"/>, or the lesser, by <paramref name="rule"/>.</summary>
internal sealed class ExtremumStep(int target, int first, int second, IArrowType type, bool greatest, ExtremumRule rule) : Step
{
    private readonly Kernel _kernel = ValueTypes.Visit<Of, Kernel>(type, new(rule));

    public override IEnumerable<int> Reads => [first, second];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = _kernel(worker.Registers[first], worker.Registers[second], greatest, worker.Scratch);

    private delegate ColumnBlock Kernel(in ColumnBlock first, in ColumnBlock second, bool greatest, BlockScratch scratch);

    private readonly struct Of(ExtremumRule rule) : INumericVisitor<Kernel>
    {
        public Kernel Visit<T>(bool floating) where T : unmanaged, System.Numerics.INumber<T> =>
            rule.IsSql ? ExtremumBlocks.OfThose<T> : rule.IsDotNetMagnitude ? ExtremumBlocks.OfMagnitudes<T> : ExtremumBlocks.OfBoth<T>;
    }
}

/// <summary>Values of <paramref name="type"/> kept between two others of the row, as .NET's <see cref="Math"/> does; null where those are the wrong way around.</summary>
internal sealed class ClampStep(int target, int input, int least, int greatest, IArrowType type) : Step
{
    private readonly Kernel _kernel = ValueTypes.Visit<Of, Kernel>(type, default);

    public override IEnumerable<int> Reads => [input, least, greatest];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = _kernel(worker.Registers[input], worker.Registers[least], worker.Registers[greatest], worker.Scratch);

    private delegate ColumnBlock Kernel(in ColumnBlock block, in ColumnBlock least, in ColumnBlock greatest, BlockScratch scratch);

    private readonly struct Of : INumericVisitor<Kernel>
    {
        public Kernel Visit<T>(bool floating) where T : unmanaged, System.Numerics.INumber<T> => ExtremumBlocks.Clamped<T>;
    }
}

/// <summary>The signs of numbers of <paramref name="type"/>, -1, 0 and 1 as Int32; null for a NaN.</summary>
internal sealed class SignStep(int target, int input, IArrowType type) : MappingStep(target, input)
{
    private readonly Kernel _kernel = ValueTypes.Visit<Of, Kernel>(type, default);

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => _kernel(block, scratch);

    private delegate ColumnBlock Kernel(in ColumnBlock block, BlockScratch scratch);

    private readonly struct Of : INumericVisitor<Kernel>
    {
        public Kernel Visit<T>(bool floating) where T : unmanaged, System.Numerics.INumber<T> => MathBlocks.Signs<T>;
    }
}

/// <summary>Floating numbers times 2 to the powers another register holds.</summary>
internal sealed class ScaleStep(int target, int numbers, int powers, IArrowType type) : Step
{
    public override IEnumerable<int> Reads => [numbers, powers];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = type is FloatType
        ? MathBlocks.Scaled<float>(worker.Registers[numbers], worker.Registers[powers], worker.Scratch)
        : MathBlocks.Scaled<double>(worker.Registers[numbers], worker.Registers[powers], worker.Scratch);
}

/// <summary>The products of floating numbers of two registers with those of a third added, rounded once.</summary>
internal sealed class MultiplyAddStep(int target, int first, int second, int added, IArrowType type) : Step
{
    public override IEnumerable<int> Reads => [first, second, added];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = type is FloatType
        ? MathBlocks.MultipliedAndAdded<float>(worker.Registers[first], worker.Registers[second], worker.Registers[added], worker.Scratch)
        : MathBlocks.MultipliedAndAdded<double>(worker.Registers[first], worker.Registers[second], worker.Registers[added], worker.Scratch);
}

/// <summary>Integers of <paramref name="storage"/> with their bits moved by the counts of another register.</summary>
internal sealed class ShiftStep(int target, int input, int counts, StorageType storage, bool left) : Step
{
    public override IEnumerable<int> Reads => [input, counts];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = BitBlocks.Shifted(worker.Registers[input], worker.Registers[counts], storage, left, worker.Scratch);
}

/// <summary>The whole part of floating numbers of <paramref name="from"/> as integers of <paramref name="type"/>, the nearest it has for one beyond its range and 0 for a NaN, as .NET converts them.</summary>
internal sealed class SaturatingCastStep(int target, int input, IArrowType from, IArrowType type) : MappingStep(target, input)
{
    private readonly Kernel _kernel = ValueTypes.Visit<To, Kernel>(type, new(from is FloatType));

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => _kernel(block, scratch);

    private delegate ColumnBlock Kernel(in ColumnBlock block, BlockScratch scratch);

    private readonly struct To(bool isSingle) : INumericVisitor<Kernel>
    {
        public Kernel Visit<T>(bool floating) where T : unmanaged, System.Numerics.INumber<T> => isSingle ? MathBlocks.Saturated<float, T> : MathBlocks.Saturated<double, T>;
    }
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
