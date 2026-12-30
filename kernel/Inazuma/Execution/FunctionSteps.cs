using System.Text;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Text;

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

/// <summary>The whole numbers at or below the quotients of integers, of 64 bits or 32, by a constant above 1.</summary>
internal sealed class FloorDivideStep(int target, int input, long divisor, bool isLong) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) =>
        isLong ? BlockKernels.FloorDivide<long>(block, divisor, scratch) : BlockKernels.FloorDivide<int>(block, divisor, scratch);
}

/// <summary>A part of dates or times of <paramref name="type"/>, as integers of <paramref name="storage"/>.</summary>
internal sealed class DatePartStep(int target, int input, IArrowType type, DatePart part, StorageType storage) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TemporalBlocks.Parts(block, type, part, storage, scratch);
}

/// <summary>The times of day, in nanoseconds, of times of <paramref name="type"/>.</summary>
internal sealed class TimeOfDayStep(int target, int input, TimestampType type) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TemporalBlocks.TimesOfDay(block, type, scratch);
}

/// <summary>Instants as the wall clock of a zone, or its times as instants, both in microseconds.</summary>
internal sealed class ZoneStep(int target, int input, TimeZoneOffsets zone, bool toWall) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) => TemporalBlocks.InZone(block, zone, toWall, scratch);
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
internal sealed class SubstringStep(int target, int input, long start, long count) : MemoStep(target, input)
{
    public override bool AsksEntries => false;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => TextBlocks.Substring(block, start, count, scratch, memo);
}

/// <summary>Strings in the case <paramref name="to"/>.</summary>
internal sealed class CaseStep(int target, int input, TextCase to) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Cased(block, to, scratch, memo, wanted);
}

/// <summary>Strings without the characters of <paramref name="characters"/> (null: white space) at their start, their end or both.</summary>
internal sealed class StripStep(int target, int input, string? characters, bool atStart, bool atEnd) : MemoStep(target, input)
{
    private readonly TextBlocks.StripSet _characters = new(characters);

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => TextBlocks.Stripped(block, _characters, atStart, atEnd, scratch, memo);
}

/// <summary>The characters of strings, or their <paramref name="bytes"/>, counted.</summary>
internal sealed class TextLengthStep(int target, int input, bool bytes) : MemoStep(target, input)
{
    public override bool AsksEntries => false;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => TextBlocks.Lengths(block, bytes, scratch, memo);
}

/// <summary>Where the first <paramref name="search"/> (UTF-8) of strings starts, in characters from 1.</summary>
internal sealed class PositionStep(int target, int input, byte[] search) : MemoStep(target, input)
{
    public override bool AsksEntries => false;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => TextBlocks.Positions(block, search, scratch, memo);
}

/// <summary>The <paramref name="number"/>-th part of strings between <paramref name="separator"/>s (UTF-8).</summary>
internal sealed class SplitPartStep(int target, int input, byte[] separator, long number) : MemoStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => TextBlocks.SplitParts(block, separator, number, scratch, memo);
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

/// <summary>Strings with every <paramref name="search"/> replaced by <paramref name="replacement"/> (UTF-8, no pattern).</summary>
internal sealed class ReplaceStep(int target, int input, byte[] search, byte[] replacement) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Replaced(block, search, replacement, scratch, memo, wanted);
}

/// <summary>The strings of one register looked for in those of another.</summary>
internal sealed class SearchStep(int target, int texts, int search, TextSearch what) : Step
{
    public override IEnumerable<int> Reads => [texts, search];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TextBlocks.Searched(worker.Registers[texts], worker.Registers[search], what, worker.Scratch);
}

/// <summary>Of strings the characters from a place of the row's own on, as many as another register says (-1: to the end).</summary>
internal sealed unsafe class RangeStep(int target, int texts, int starts, int counts) : Step
{
    public override IEnumerable<int> Reads => counts < 0 ? [texts, starts] : [texts, starts, counts];

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        ColumnBlock many = counts < 0 ? default : worker.Registers[counts];
        worker.Registers[target] = TextBlocks.Substring(worker.Registers[texts], worker.Registers[starts], counts < 0 ? null : &many, worker.Scratch);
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

/// <summary>Strings with some of their characters changed to others, or left out.</summary>
internal sealed class TranslateStep(int target, int input, string from, string to) : RewriteStep(target, input)
{
    private readonly TextBlocks.Translation _characters = new(from, to);

    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Translated(block, _characters, scratch, memo, wanted);
}

/// <summary>The numbers of the first characters of strings, or the characters of numbers (<paramref name="toText"/>).</summary>
internal sealed class CodePointStep(int target, int input, bool toText) : MemoStep(target, input)
{
    public override bool AsksEntries => false;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => toText ? TextBlocks.OfCodePoints(block, scratch, memo) : TextBlocks.CodePoints(block, scratch, memo);
}

/// <summary>The digests of binaries.</summary>
internal sealed class DigestStep(int target, int input, DigestKind kind) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Digested(block, kind, scratch, memo, wanted);
}

/// <summary>The bytes of binaries as text.</summary>
internal sealed class BytesTextStep(int target, int input, BytesText form) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.BytesShown(block, form, scratch, memo, wanted);
}

/// <summary>The bytes strings say in hexadecimal digits or in Base64, null where one says none.</summary>
internal sealed class BytesReadStep(int target, int input, bool isBase64) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.BytesRead(block, isBase64, scratch, memo, wanted);
}

/// <summary>The texts binaries are in UTF-8, null where one is none.</summary>
internal sealed class TextOfBytesStep(int target, int input) : MemoStep(target, input)
{
    public override bool AsksEntries => false;

    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) => TextBlocks.TextsOfBytes(block, scratch, memo);
}

/// <summary>Integers of <paramref name="storage"/> in hexadecimal digits.</summary>
internal sealed class IntegerHexStep(int target, int input, StorageType storage, bool upper) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => storage switch
    {
        StorageType.Int8 => TextBlocks.HexOf<sbyte>(block, upper, scratch, memo, wanted),
        StorageType.UInt8 => TextBlocks.HexOf<byte>(block, upper, scratch, memo, wanted),
        StorageType.Int16 => TextBlocks.HexOf<short>(block, upper, scratch, memo, wanted),
        StorageType.UInt16 => TextBlocks.HexOf<ushort>(block, upper, scratch, memo, wanted),
        StorageType.Int32 => TextBlocks.HexOf<int>(block, upper, scratch, memo, wanted),
        StorageType.UInt32 => TextBlocks.HexOf<uint>(block, upper, scratch, memo, wanted),
        StorageType.Int64 => TextBlocks.HexOf<long>(block, upper, scratch, memo, wanted),
        _ => TextBlocks.HexOf<ulong>(block, upper, scratch, memo, wanted),
    };
}

/// <summary>Strings in title case.</summary>
internal sealed class TitleStep(int target, int input) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Titled(block, scratch, memo, wanted);
}

/// <summary>The edit distances of strings from <paramref name="other"/> (UTF-8).</summary>
internal sealed class DistanceStep(int target, int input, byte[] other) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Distances(block, other, scratch, memo, wanted);
}

/// <summary>The edit distances of the strings of two registers.</summary>
internal sealed class DistanceByRowStep(int target, int first, int second) : Step
{
    public override IEnumerable<int> Reads => [first, second];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker) => worker.Registers[target] = TextBlocks.Distances(worker.Registers[first], worker.Registers[second], worker.Wanted, worker.Scratch);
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

/// <summary>Strings with their characters in the opposite order.</summary>
internal sealed class ReverseStep(int target, int input) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Reversed(block, scratch, memo, wanted);
}

/// <summary>The first <paramref name="most"/> characters of strings (all of them below 0), filled up to <paramref name="width"/> characters with <paramref name="fill"/> (one character in UTF-8).</summary>
internal sealed class FillStep(int target, int input, int most, int width, TextAlign align, byte[] fill) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Filled(block, most, width, align, fill, scratch, memo, wanted);
}

/// <summary>Numbers of <paramref name="type"/> as text by a format.</summary>
internal sealed class FormatStep(int target, int input, IArrowType type, NumberFormat format) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.NumbersFormed(block, type, format, scratch, memo, wanted);
}

/// <summary>Values of <paramref name="type"/> as text.</summary>
internal sealed class TextOfStep(int target, int input, IArrowType type) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.Shown(block, type, scratch, memo, wanted);
}

/// <summary>Guids as UUIDs, and UUIDs as Guids (<see cref="TextBlocks.GuidsTurned"/>).</summary>
internal sealed class GuidTurnStep(int target, int input) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.GuidsTurned(block, scratch, memo, wanted);
}

/// <summary>UUIDs as text, in one of .NET's formats of a Guid.</summary>
internal sealed class UuidTextStep(int target, int input, char format) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.UuidsShown(block, format, scratch, memo, wanted);
}

/// <summary>A random UUID for each row.</summary>
internal sealed class RandomUuidStep(int target) : Step
{
    public override IEnumerable<int> Reads => [];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TextBlocks.RandomUuids(worker.Length, worker.Scratch, worker.State(this, static () => new TextRoom()));
}

/// <summary>A random number from 0 to 1, without 1, for each row.</summary>
internal sealed class RandomStep(int target) : Step
{
    public override IEnumerable<int> Reads => [];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = MathBlocks.Random(worker.Length, worker.Scratch);
}

/// <summary>Times of <paramref name="unit"/> as text, by a format.</summary>
internal sealed class TimeTextStep(int target, int input, TimeUnit unit, TemporalFormat format) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.TimesShown(block, unit, format, scratch, memo, wanted);
}

/// <summary>The times strings say by a format, null where one says none.</summary>
internal sealed class TimeReadStep(int target, int input, TimeReader reader) : RewriteStep(target, input)
{
    protected override ColumnBlock Rewrite(in ColumnBlock block, BlockScratch scratch, MapMemo memo, ReadOnlySpan<ulong> wanted) => TextBlocks.TimesOf(block, reader, scratch, memo, wanted);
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

/// <summary>Floating values of <paramref name="type"/> rounded to <paramref name="digits"/> places, as .NET does.</summary>
internal sealed class RoundStep(int target, int input, IArrowType type, int digits, MidpointRounding mode) : MappingStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch) =>
        type is FloatType ? BlockKernels.Round<float>(block, digits, mode, scratch) : BlockKernels.Round<double>(block, digits, mode, scratch);
}

/// <summary>A function of floating numbers of <paramref name="type"/>.</summary>
internal sealed class MathStep(int target, int input, IArrowType type, MathFunction function) : MemoStep(target, input)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo) =>
        type is FloatType ? MathBlocks.Map<float>(block, function, scratch, memo) : MathBlocks.Map<double>(block, function, scratch, memo);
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
