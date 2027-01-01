using System.Diagnostics;
using System.Globalization;
using System.Numerics;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Sazanami.Text;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The rows an expression is computed for, of those kept: where each test (a boolean register) is true, or is not
/// (false or null): the branches of the conditionals around it.
/// </summary>
internal sealed unsafe record ActiveRows((int Test, bool When)[] Tests)
{
    public static ActiveRows All { get; } = new([]);

    /// <summary>The registers of the tests: asked of every step for every column, and as many as the branches before this one.</summary>
    public int[] Registers { get; } = [.. Tests.Select(static t => t.Test)];

    /// <summary>These rows as a mask.</summary>
    public Span<ulong> Load(Worker worker)
    {
        Span<ulong> active = worker.Scratch.RentMask(worker.Length);
        worker.LoadKept(active);
        foreach (var (test, when) in Tests)
        {
            Span<ulong> isTrue = worker.Scratch.RentMask(worker.Length);
            BlockKernels.LoadTrue(worker.Registers[test], isTrue, worker.Scratch);
            if (when) Masks.And(active, isTrue);
            else Masks.AndNot(active, isTrue);
        }
        return active;
    }

    /// <summary>Fails the query where one of <paramref name="failed"/> is among these rows, with the <paramref name="error"/> of the first.</summary>
    public void Check(Worker worker, ReadOnlySpan<ulong> failed, Func<int, Exception> error)
    {
        Span<ulong> rows = Load(worker);
        Masks.And(rows, failed);
        if (!Masks.IsZero(rows)) worker.Fail(rows, error);
    }
}

/// <summary>
/// A computed column some of whose rows may have no value of its type. With <paramref name="active"/> such a row among
/// those fails the query (SEMANTICS.md, Decimals and Casts), and on any other row what it holds is not read; without, it
/// is null. <paramref name="shown"/> is what it computes, in the plan's own columns (for the message); null: a check of .NET's own, which
/// fails with its message.
/// </summary>
internal abstract unsafe class CheckedStep(int target, ActiveRows? active, ScalarExpr? shown) : Step
{
    public sealed override IEnumerable<int> Reads => active is null ? Inputs : [.. Inputs, .. active.Registers];

    public sealed override int Writes => target;

    public sealed override bool MayFail => active is not null;

    protected abstract int[] Inputs { get; }

    /// <summary>The values, and the rows without one (null: every row has one).</summary>
    protected abstract ColumnBlock Compute(Worker worker, out ulong* failed);

    /// <summary>What is wrong with a row that has no value.</summary>
    protected abstract string Failure(Worker worker, int row);

    /// <summary>The failure of the query: a value beyond its type, unless the step says otherwise.</summary>
    protected virtual Exception Error(string message) => new OverflowException(message);

    /// <summary>The whole message: that, and what was computed.</summary>
    protected virtual string Message(Worker worker, int row, ScalarExpr computed) => $"{Failure(worker, row)}: {ExactExpressions.Text(computed)}";

    public sealed override void Run(Worker worker)
    {
        ColumnBlock result = Compute(worker, out ulong* failed);
        if (failed != null)
        {
            if (active is null) result = DecimalBlocks.Without(result, failed, worker.Scratch);
            else Check(worker, new(failed, Masks.Words(worker.Length)), active);
        }
        worker.Registers[target] = result;
    }

    /// <summary>Whether it fails on every row <paramref name="other"/> does, of what neither has a value for: that is computed for no rows but some of its own.</summary>
    protected bool FailsBefore(CheckedStep other) => active is not null && other.Active is { } tests && active.Tests.All(tests.Tests.Contains);

    private ActiveRows? Active => active;

    /// <summary>Fails the query where one of the rows <paramref name="failed"/> is among those it is computed for.</summary>
    public void Check(Worker worker, ulong* failed)
    {
        if (active is not null) Check(worker, new(failed, Masks.Words(worker.Length)), active);
    }

    // (Apart: what makes the message is made where a row has no value alone.)
    private void Check(Worker worker, ReadOnlySpan<ulong> failed, ActiveRows active) =>
        active.Check(worker, failed, row => shown is null ? new OverflowException() : Error(Message(worker, row, shown)));

    /// <summary>A value of a register as text.</summary>
    internal static string Text(Worker worker, int register, int scale, int row)
    {
        ref readonly ColumnBlock block = ref worker.Registers[register];
        if (block.Storage == StorageType.Views) return Utf8Text.Shown(BlockKernels.Flatten(block, StorageType.Views, worker.Scratch).Bytes(row));
        int at = block.IndexOf(row);
        ref readonly ColumnBlock values = ref block.Encoding == BlockEncoding.Dictionary ? ref *block.Entries : ref block;
        return values.Storage switch
        {
            StorageType.Int128 => DecimalText.Format(((Int128*)values.Values)[at], scale, false),
            StorageType.Int8 => Number<sbyte>(values, at),
            StorageType.UInt8 => Number<byte>(values, at),
            StorageType.Int16 => Number<short>(values, at),
            StorageType.UInt16 => Number<ushort>(values, at),
            StorageType.Int32 => Number<int>(values, at),
            StorageType.UInt32 => Number<uint>(values, at),
            StorageType.Int64 => Number<long>(values, at),
            StorageType.UInt64 => Number<ulong>(values, at),
            StorageType.Float32 => Number<float>(values, at),
            StorageType.Float64 => Number<double>(values, at),
            var other => throw new InvalidOperationException($"{other} values are not checked."),
        };

        static string Number<T>(in ColumnBlock values, int at) where T : unmanaged, INumber<T> => ((T*)values.Values)[at].ToString(null, CultureInfo.InvariantCulture);
    }
}

/// <summary>
/// The strings of a register read as values of <paramref name="type"/> (<see cref="TextBlocks.Read"/>): one that is no such value fails
/// the query as a cast that does not convert (SEMANTICS.md, Casts), naming the text, what converts and what to write instead.
/// </summary>
internal sealed unsafe class TextCastStep(int target, int source, IArrowType type, ActiveRows? active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    public override bool TakesEntries => true;

    protected override int[] Inputs => [source];

    public override bool TakesSelection => true;

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) =>
        TextBlocks.Read(worker.Registers[source], type, worker.Scratch, out failed, worker.Memo(this), worker.Wanted);

    protected override Exception Error(string message) => new InvalidCastException(message);

    protected override string Failure(Worker worker, int row)
    {
        ReadOnlySpan<byte> bytes = BlockKernels.Flatten(worker.Registers[source], StorageType.Views, worker.Scratch).Bytes(row);
        string text = $"The text '{Utf8Text.Shown(bytes)}'", name = LogicalType.NewArrow(type).Display;
        const string OrNull = "TRY_CAST gives null instead";
        return type switch
        {
            IntegerType when TextBlocks.IsWhole(bytes) => $"{text} is a number outside the range of {name} ({OrNull})",
            IntegerType => $"{text} is no {name}: a whole number converts, as 12, 1e3 or 1.0 (to round a number with places, cast it to DOUBLE first; {OrNull})",
            Decimal128Type decimals => $"{text} is no {name}: a number of up to {decimals.Precision - decimals.Scale} digits before the point and {decimals.Scale} after it converts (to round one with more places, cast it to DOUBLE first; {OrNull})",
            BooleanType => $"{text} is no {name}: true / false, t / f, yes / no, y / n and 1 / 0 convert ({OrNull})",
            TimeType => $"{text} is no time of day: HH:mm, and :ss with a fraction of up to seven digits behind it, converts, as 13:45 or 13:45:56.789 ({OrNull})",
            TimestampType { Timezone: not (null or "") } => $"{text} is no {name}: ISO 8601 text converts, as 2024-02-29 13:45:56.789+01:00, without an offset in the zone of the query ({OrNull})",
            Date32Type or TimestampType => $"{text} is no {name}: ISO 8601 text converts, as 2024-02-29 or 2024-02-29 13:45:56.789 ({OrNull})",
            _ when ArrowTypes.IsUuid(type) => $"{text} is no UUID: 32 hexadecimal digits convert, as 47183823-2574-4bfd-b411-99ed177d3e43 ({OrNull})",
            _ => $"{text} is no number ({OrNull})",
        };
    }
}

/// <summary>The strings of a register read as whole numbers written in digits (<see cref="TextBlocks.ReadDigits"/>), null where one is none.</summary>
internal sealed unsafe class DigitsStep(int target, int source, IntegerType type) : MemoStep(target, source)
{
    protected override ColumnBlock Map(in ColumnBlock block, BlockScratch scratch, MapMemo? memo)
    {
        ColumnBlock numbers = TextBlocks.ReadDigits(block, type, scratch, out ulong* failed, memo);
        return failed == null ? numbers : DecimalBlocks.Without(numbers, failed, scratch);
    }
}

/// <summary>The strings of a register read as decimals by .NET's <c>decimal.Parse</c>, null where it throws: one that is a number <paramref name="type"/> does not hold fails the query.</summary>
internal sealed unsafe class ParsedDecimalStep(int target, int source, Decimal128Type type, NumberStyles styles, NumberFormatInfo symbols, ActiveRows active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [source];

    public override bool TakesSelection => true;

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => TextBlocks.DecimalsParsed(worker.Registers[source], type, styles, symbols, worker.Scratch, out failed, worker.Memo(this), worker.Wanted);

    protected override string Failure(Worker worker, int row) =>
        $"The text '{Text(worker, source, 0, row)}' is a number {LogicalType.NewArrow(type).Display} does not hold exactly: at most {type.Precision - type.Scale} digits before the point and {type.Scale} behind it (double.Parse takes one of any size, rounded)";
}

/// <summary>The strings of a register read as integers in the digits of another's base (<see cref="TextBlocks.OfBase"/>), null where one is none.</summary>
internal sealed class OfBaseStep(int target, int texts, int bases, IntegerType type) : Step
{
    public override IEnumerable<int> Reads => [texts, bases];

    public override int Writes => target;

    public override void Run(Worker worker) => worker.Registers[target] = TextBlocks.OfBase(worker.Registers[texts], worker.Registers[bases], type, worker.Scratch);
}

/// <summary>
/// The values of a register, given on: one that is null on a row of <paramref name="active"/> where none of <paramref name="shown"/> is fails the query with
/// <paramref name="message"/>, each "{}" in it the next one of those.
/// </summary>
internal sealed class PresentStep(int target, int value, int[] shown, string message, ActiveRows active) : Step
{
    public override IEnumerable<int> Reads => [value, .. shown, .. active.Registers];

    public override int Writes => target;

    public override bool Computes => false;

    public override bool MayFail => true;

    public override void Run(Worker worker)
    {
        worker.Registers[target] = worker.Registers[value];
        Span<ulong> failed = worker.Scratch.RentMask(worker.Length);
        if (IsValid(value, failed)) return;
        Masks.Not(failed, worker.Length);
        Span<ulong> isThere = worker.Scratch.RentMask(worker.Length);
        foreach (int one in shown)
        {
            if (!IsValid(one, isThere)) Masks.And(failed, isThere);
        }
        if (!Masks.IsZero(failed)) active.Check(worker, failed, row => new InvalidOperationException(Message(worker, row)));

        // Whether every row has a value, else which do.
        bool IsValid(int register, Span<ulong> valid) => worker.Registers[register].LoadValid(valid);
    }

    private string Message(Worker worker, int row)
    {
        string[] pieces = message.Split("{}");
        return pieces[0] + string.Concat(shown.Select((register, i) => CheckedStep.Text(worker, register, 0, row) + pieces[i + 1]));
    }
}

/// <summary>
/// The values of a register, given on: a count beside them (another register, of integers; null is 0) outside of the range of
/// <paramref name="check"/> on one of the rows of <paramref name="active"/> fails the query with the check's own error.
/// </summary>
internal sealed unsafe class CountCheckStep(int target, int count, int value, CountCheck check, ActiveRows active) : Step
{
    public override IEnumerable<int> Reads => [count, value, .. active.Registers];

    public override int Writes => target;

    public override bool Computes => false;

    public override bool MayFail => true;

    /// <summary>Whether every row is checked, whatever is done with it later.</summary>
    public bool Always => active.Tests.Length == 0;

    public override void Run(Worker worker)
    {
        int rows = worker.Length;
        ColumnBlock counts = BlockKernels.Flatten(worker.Registers[count], StorageType.Int64, worker.Scratch);
        Span<ulong> failed = worker.Scratch.RentMask(rows);
        failed.Clear();
        long most = check.Max?.Value ?? long.MaxValue;
        for (int i = 0; i < rows; i++) failed[i >> 6] |= (Of(counts, i) is var n && (n < check.Min || n > most) ? 1UL : 0) << (i & 63);
        if (!Masks.IsZero(failed)) Check(worker, failed, counts);
        worker.Registers[target] = worker.Registers[value];

    }

    private void Check(Worker worker, ReadOnlySpan<ulong> failed, ColumnBlock counts) =>
        active.Check(worker, failed, row => (Of(counts, row) < check.Min ? check.TooFew : check.TooMany).ToException());

    private static long Of(in ColumnBlock counts, int row) => counts.Valid == null || (counts.Valid[row >> 6] >> (row & 63) & 1) != 0 ? ((long*)counts.Values)[row] : 0;
}

/// <summary>The arithmetic of decimals.</summary>
internal enum DecimalOp
{
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

/// <summary>An operand of decimal arithmetic: a register of decimals of <paramref name="Scale"/> places.</summary>
internal readonly record struct DecimalOperand(int Register, int Scale);

/// <summary>
/// Decimal arithmetic with a result of <paramref name="scale"/> places and 38 digits; one of fewer places than the <paramref name="written"/> ones (the digits
/// left out are zeros) fails where it had more than 38 with those.
/// </summary>
internal sealed unsafe class DecimalStep(int target, DecimalOp op, DecimalOperand left, DecimalOperand right, int scale, int written, ActiveRows active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [left.Register, right.Register];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed)
    {
        ref ColumnBlock a = ref worker.Registers[left.Register], b = ref worker.Registers[right.Register];
        ColumnBlock made = op switch
        {
            DecimalOp.Multiply => DecimalBlocks.Multiply(ref a, ref b, scale - left.Scale - right.Scale, worker.Scratch, out failed),
            DecimalOp.Divide => DecimalBlocks.Divide(ref a, ref b, scale + right.Scale - left.Scale, worker.Scratch, out failed),
            DecimalOp.Remainder => Remainder(ref a, ref b, worker.Scratch, out failed),
            _ => DecimalBlocks.Add(ref a, scale - left.Scale, ref b, scale - right.Scale, op == DecimalOp.Subtract, worker.Scratch, out failed),
        };
        if (written == scale) return made;
        ColumnBlock result = DecimalBlocks.Rescale(ref made, 0, DecimalMath.MaxDigits - (written - scale), worker.Scratch, out ulong* beyond);
        if (failed == null) failed = beyond;
        else if (beyond != null) Masks.Or(new(failed, Masks.Words(worker.Length)), new(beyond, Masks.Words(worker.Length)));
        return result;
    }

    // No row fails: what is left has no more digits than the operands. Computed at the places of the operand with more of them, then brought to the result's.
    private ColumnBlock Remainder(ref ColumnBlock a, ref ColumnBlock b, BlockScratch scratch, out ulong* failed)
    {
        failed = null;
        int places = Math.Max(left.Scale, right.Scale);
        return DecimalBlocks.Remainder(ref a, places - left.Scale, ref b, places - right.Scale, scale - places, scratch);
    }

    protected override string Failure(Worker worker, int row)
    {
        string sign = op switch { DecimalOp.Add => "+", DecimalOp.Subtract => "-", DecimalOp.Multiply => "*", DecimalOp.Remainder => "%", _ => "/" };
        return $"{Text(worker, left.Register, left.Scale, row)} {sign} {Text(worker, right.Register, right.Scale, row)} has more than the 38 digits a decimal holds at {written} decimal places";
    }
}

/// <summary>Decimals of a type as decimals of another, rounded half to even, or <paramref name="awayFromZero"/>.</summary>
internal sealed unsafe class DecimalCastStep(int target, DecimalOperand source, Decimal128Type type, bool awayFromZero, ActiveRows? active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [source.Register];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) =>
        DecimalBlocks.Rescale(ref worker.Registers[source.Register], type.Scale - source.Scale, type.Precision, worker.Scratch, out failed, awayFromZero);

    protected override string Failure(Worker worker, int row) => $"{Text(worker, source.Register, source.Scale, row)} does not fit Decimal({type.Precision}, {type.Scale})";

    // A checked rescale fails with a message of the query's language, the same on every engine (the native library's expr.rs has it too).
    protected override string Message(Worker worker, int row, ScalarExpr computed) => !awayFromZero ? base.Message(worker, row, computed)
        : $"The decimal {Failure(worker, row)}, the type the query gives it ({type.Precision - type.Scale} integer digits and {type.Scale} places), where System.Decimal holds up to 7.9e28: the engine's decimals are fixed-point. Compute it as a double, or scale the values down first.";
}

/// <summary>
/// Floating values as decimals: as .NET has them, or as SQL's cast, rounded <paramref name="once"/>
/// (<see cref="DecimalBlocks.FromFloating{T}"/>). A NaN, and a value of too many digits, has none.
/// </summary>
internal sealed unsafe class FloatingToDecimalStep(int target, int source, bool isSingle, Decimal128Type type, bool once, ActiveRows? active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [source];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed)
    {
        ColumnBlock made = isSingle
            ? DecimalBlocks.FromFloating<float>(worker.Registers[source], type.Precision, type.Scale, once, worker.Scratch, out failed)
            : DecimalBlocks.FromFloating<double>(worker.Registers[source], type.Precision, type.Scale, once, worker.Scratch, out failed);
        return failed == null || once || !MayFail ? made : isSingle ? NullBeyondDotNets<float>(made, worker, ref failed) : NullBeyondDotNets<double>(made, worker, ref failed);
    }

    // What .NET has no decimal for (a NaN, 2^96 and above) is null; what is left of the failed ones is a number the type does not hold.
    private ColumnBlock NullBeyondDotNets<T>(in ColumnBlock made, Worker worker, ref ulong* failed) where T : unmanaged, IFloatingPointIeee754<T>
    {
        ColumnBlock flat = BlockKernels.Flatten(worker.Registers[source], StorageTypes.Of<T>(), worker.Scratch);
        int words = Masks.Words(flat.Length);
        ulong* beyond = worker.Scratch.RentPointer<ulong>(words); // every word is written
        bool any = false;
        for (int w = 0; w < words; w++)
        {
            beyond[w] = 0;
            for (ulong rows = failed[w]; rows != 0; rows &= rows - 1)
            {
                int bit = BitOperations.TrailingZeroCount(rows);
                if (!(double.CreateChecked(T.Abs(((T*)flat.Values)[(w << 6) + bit])) < 79228162514264337593543950336d)) beyond[w] |= 1UL << bit;
            }
            failed[w] &= ~beyond[w];
            any |= failed[w] != 0;
        }
        if (!any) failed = null;
        return DecimalBlocks.Without(made, beyond, worker.Scratch);
    }

    protected override Exception Error(string message) => once ? new InvalidCastException(message) : new OverflowException(message);

    protected override string Failure(Worker worker, int row) =>
        $"{Text(worker, source, 0, row)} does not fit Decimal({type.Precision}, {type.Scale}) ({(once ? "TRY_CAST gives null instead" : $"at most {type.Precision - type.Scale} digits before the point: leave it a double, or scale it down first")})";
}

/// <summary>
/// The values of a register, given on: one whose <paramref name="isListed"/> (a boolean register) is not true fails the query on a row of
/// <paramref name="active"/>, with <paramref name="message"/>, the first "{}" in it the value.
/// </summary>
internal sealed class ListedStep(int target, int value, int isListed, string message, ActiveRows active) : Step
{
    public override IEnumerable<int> Reads => [value, isListed, .. active.Registers];

    public override int Writes => target;

    public override bool Computes => false;

    public override bool MayFail => true;

    public override void Run(Worker worker)
    {
        ref readonly ColumnBlock values = ref worker.Registers[value];
        worker.Registers[target] = values;
        Span<ulong> failed = worker.Scratch.RentMask(worker.Length), listed = worker.Scratch.RentMask(worker.Length);
        if (values.LoadValid(failed)) Masks.Fill(failed, worker.Length, true);
        BlockKernels.LoadTrue(worker.Registers[isListed], listed, worker.Scratch);
        Masks.AndNot(failed, listed);
        if (Masks.IsZero(failed)) return;
        int at = message.IndexOf("{}", StringComparison.Ordinal);
        active.Check(worker, failed, row => new InvalidOperationException(at < 0 ? message : $"{message[..at]}{CheckedStep.Text(worker, value, 0, row)}{message[(at + 2)..]}"));
    }
}

/// <summary>What values are looked up in, and what stands there for each: as blocks store them (<see cref="ValueMap"/>).</summary>
internal sealed record Lookup(StorageType From, byte[][] Keys, StorageType To, byte[][] Values)
{
    public ValueMap Open() => new(From, Keys, To, Values);
}

/// <summary>What stands for each value of a register in <paramref name="lookup"/>: one that is not there fails the query on the rows of <paramref name="active"/>.</summary>
internal sealed unsafe class LookupStep(int target, int source, Lookup lookup, ActiveRows active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [source];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed)
    {
        failed = null;
        int words = Masks.Words(worker.Length);
        ulong* missing = worker.Scratch.RentPointer<ulong>(words);
        Span<ulong> rows = new(missing, words), listed = worker.Scratch.RentMask(worker.Length);
        ref readonly ColumnBlock values = ref worker.Registers[source];
        ColumnBlock result = worker.State(this, lookup.Open).Map(values, listed, worker.Scratch);
        if (values.LoadValid(rows)) Masks.Fill(rows, worker.Length, true);
        Masks.AndNot(rows, listed);
        if (!Masks.IsZero(rows)) failed = missing;
        return result;
    }

    protected override Exception Error(string message) => new InvalidCastException(message);

    protected override string Failure(Worker worker, int row) => $"'{Text(worker, source, 0, row)}' is none of the values listed";
}

/// <summary>What stands for each value of a register in <paramref name="lookup"/>, and for one that is not there (a null too) the row's value of another register.</summary>
internal sealed class LookupOrStep(int target, int source, int otherwise, Lookup lookup) : Step
{
    public override IEnumerable<int> Reads => [source, otherwise];

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        Span<ulong> listed = worker.Scratch.RentMask(worker.Length);
        ColumnBlock found = worker.State(this, lookup.Open).Map(worker.Registers[source], listed, worker.Scratch);
        worker.Registers[target] = BlockKernels.Choose(listed, found, worker.Registers[otherwise], lookup.To, worker.Scratch);
    }
}

/// <summary>
/// The number of each row's values among those listed: of one register the place of its value in <paramref name="listed"/>, of several what
/// <paramref name="numbers"/> has for their places together (the first one's counting for the most). The values of no number, nulls among them, have <paramref name="others"/>.
/// </summary>
internal sealed unsafe class PlaceStep(int target, int[] values, ValuePlaces[] listed, int[]? numbers, int others) : Step
{
    public override IEnumerable<int> Reads => values;

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        int length = worker.Length;
        int* places = listed[0].Find(worker.Registers[values[0]], worker.Scratch);
        for (int v = 1; v < values.Length; v++)
        {
            int* next = listed[v].Find(worker.Registers[values[v]], worker.Scratch);
            int width = listed[v].Count + 1;
            for (int row = 0; row < length; row++) places[row] = places[row] * width + next[row];
        }
        if (numbers is not null)
        {
            fixed (int* number = numbers)
            {
                for (int row = 0; row < length; row++) places[row] = number[places[row]];
            }
        }
        Debug.Assert(new ReadOnlySpan<int>(places, length).IndexOfAnyExceptInRange(0, others) < 0);
        worker.Registers[target] = ColumnBlock.Flat(StorageType.Int32, places, null, length);
    }
}

/// <summary>The midnights of dates as times in <paramref name="unit"/>.</summary>
internal sealed unsafe class MidnightStep(int target, int dates, TimeUnit unit, ActiveRows? active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [dates];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => TemporalBlocks.Midnights(worker.Registers[dates], unit, worker.Scratch, out failed);

    protected override string Failure(Worker worker, int row) => $"The date {Text(worker, dates, 0, row)} days from 1970-01-01 has no time in {unit}s that 64 bits hold";
}

/// <summary>Lists as ones of <paramref name="size"/> items each, which they lie as already: only how many each has is looked at.</summary>
internal sealed unsafe class ListOfSizeStep(int target, int lists, int size, ActiveRows? active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [lists];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed)
    {
        ColumnBlock block = worker.Registers[lists];
        failed = ListBlocks.OfOtherSize(block, size, worker.Scratch);
        return block;
    }

    protected override string Failure(Worker worker, int row)
    {
        return $"A list of {ListBlocks.CountOf(worker.Registers[lists], row).Count} items is none of the {size} a list of the type has";
    }
}

/// <summary>
/// What <paramref name="measure"/> says of the vectors of two registers, or of one register (<paramref name="others"/> -1) and a vector that is the same for every
/// row (<paramref name="vector"/>). Two of different lengths, or one with a null item, fail the query on the rows of <paramref name="active"/>.
/// </summary>
internal sealed unsafe class VectorStep<T>(int target, int lists, int others, T[]? vector, VectorMeasure measure, ActiveRows active, ScalarExpr shown) : CheckedStep(target, active, shown)
    where T : unmanaged, IBinaryFloatingPointIeee754<T>
{
    protected override int[] Inputs => vector is null ? [lists, others] : [lists];

    public override bool TakesSelection => true;

    public override bool TakesReferred(int register) => true;

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => vector is null
        ? ListBlocks.Measure<T>(worker.Registers[lists], worker.Registers[others], measure, worker.Wanted, worker.Scratch, out failed)
        : ListBlocks.Measure<T>(worker.Registers[lists], vector, measure, worker.Wanted, worker.Scratch, out failed);

    protected override Exception Error(string message) => new InvalidOperationException(message);

    protected override string Failure(Worker worker, int row) => Wrong(worker, row).What;

    protected override string Message(Worker worker, int row, ScalarExpr computed)
    {
        var (what, advice) = Wrong(worker, row);
        return $"{what}: {ExactExpressions.Text(computed)}. {advice}";
    }

    private (string What, string Advice) Wrong(Worker worker, int row)
    {
        var (count, firstNull) = ListBlocks.CountOf(worker.Registers[lists], row);
        var (otherCount, otherNull) = vector is null ? ListBlocks.CountOf(worker.Registers[others], row) : (vector.Length, -1);
        string what = measure switch { VectorMeasure.Distance => "distance", VectorMeasure.InnerProduct => "inner product", _ => "cosine similarity" };
        return count != otherCount
            ? ($"A vector of {count} items and one of {otherCount} have no {what}", "Leave the rows of another length out before it is computed (WHERE len(v) = ...).")
            : ($"Item {(firstNull >= 0 ? firstNull : otherNull) + 1} of a vector of {count} is NULL, and without it there is no {what}",
                "Leave such rows out before it is computed (WHERE len(list_filter(v, x -> x IS NULL)) = 0), or give the item a value (list_transform(v, x -> coalesce(x, 0))).");
    }
}

/// <summary>The dates of times of <paramref name="type"/>.</summary>
internal sealed unsafe class DateStep(int target, int times, TimestampType type, ActiveRows? active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [times];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => TemporalBlocks.Dates(worker.Registers[times], type, worker.Scratch, out failed);

    protected override string Failure(Worker worker, int row) => $"The time {Text(worker, times, 0, row)} {type.Unit}s from 1970-01-01 is on a day no date counts in 32 bits";
}

/// <summary>Times counted in one unit as counted in another.</summary>
internal sealed unsafe class TimeUnitStep(int target, int times, TimeUnit from, TimeUnit to, ActiveRows? active, ScalarExpr shown, bool isLength = false) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [times];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => TemporalBlocks.InUnit(worker.Registers[times], from, to, worker.Scratch, out failed);

    protected override string Failure(Worker worker, int row) => $"The {(isLength ? "length of time" : "time")} {Text(worker, times, 0, row)} {from}s{(isLength ? "" : " from 1970-01-01")} has no count in {to}s that 64 bits hold";
}

/// <summary>Decimals without their last <paramref name="places"/> digits, rounded away.</summary>
internal sealed unsafe class DecimalRoundStep(int target, DecimalOperand source, int places, MidpointRounding mode, ActiveRows active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => [source.Register];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => DecimalBlocks.Round(ref worker.Registers[source.Register], places, mode, worker.Scratch, out failed);

    protected override string Failure(Worker worker, int row) =>
        $"{Text(worker, source.Register, source.Scale, row)} rounded to {source.Scale - places} decimal places has more than the 38 digits a decimal holds";
}

/// <summary>Decimals at a larger scale to be compared alone: those of more than 38 digits there as a number beyond every decimal's.</summary>
internal sealed class DecimalCompareStep(int target, DecimalOperand source, int scale) : Step
{
    public override IEnumerable<int> Reads => [source.Register];

    public override int Writes => target;

    public override void Run(Worker worker) =>
        worker.Registers[target] = DecimalBlocks.Saturated(ref worker.Registers[source.Register], scale - source.Scale, worker.Scratch);
}

/// <summary>The whole part of floating values as integers of <paramref name="type"/>; NaN has none.</summary>
internal sealed class FloatingToIntegerStep(int target, int source, IArrowType from, IArrowType type, ActiveRows? active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    private readonly Kernel _kernel = ValueTypes.Visit<To, Kernel>(type, new(from is FloatType));

    protected override int[] Inputs => [source];

    protected override unsafe ColumnBlock Compute(Worker worker, out ulong* failed) => _kernel(worker.Registers[source], worker.Scratch, out failed);

    protected override string Failure(Worker worker, int row) => $"{Text(worker, source, 0, row)} is outside the range of {LogicalType.NewArrow(type).Display} (TRY_CAST gives null instead)";

    private unsafe delegate ColumnBlock Kernel(in ColumnBlock block, BlockScratch scratch, out ulong* failed);

    private readonly struct To(bool isSingle) : INumericVisitor<Kernel>
    {
        public unsafe Kernel Visit<T>(bool floating) where T : unmanaged, INumber<T> =>
            typeof(T) == typeof(sbyte) ? Of<sbyte>()
            : typeof(T) == typeof(byte) ? Of<byte>()
            : typeof(T) == typeof(short) ? Of<short>()
            : typeof(T) == typeof(ushort) ? Of<ushort>()
            : typeof(T) == typeof(int) ? Of<int>()
            : typeof(T) == typeof(uint) ? Of<uint>()
            : typeof(T) == typeof(long) ? Of<long>()
            : typeof(T) == typeof(ulong) ? Of<ulong>()
            : throw new ArgumentException($"{ClrTypeHelper.NameOf(typeof(T))} is no integer type.");

        private unsafe Kernel Of<T>() where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T> => isSingle ? DecimalBlocks.WholeParts<float, T> : DecimalBlocks.WholeParts<double, T>;
    }
}

/// <summary>The whole part of decimals, or integers of another type, as integers.</summary>
internal sealed unsafe class IntegerCastStep(int target, DecimalOperand source, IArrowType from, IArrowType type, ActiveRows? active, ScalarExpr? shown) : CheckedStep(target, active, shown)
{
    private readonly Kernel _kernel = ValueTypes.Visit<From, Kernel>(from, new(type));

    protected override int[] Inputs => [source.Register];

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => _kernel.Run(ref worker.Registers[source.Register], source.Scale, worker.Scratch, out failed);

    protected override string Failure(Worker worker, int row) => $"{Text(worker, source.Register, source.Scale, row)} is outside the range of {LogicalType.NewArrow(type).Display}";

    private abstract class Kernel
    {
        public abstract ColumnBlock Run(ref ColumnBlock block, int scale, BlockScratch scratch, out ulong* failed);
    }

    private sealed class OfDecimals<T> : Kernel where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
    {
        public override ColumnBlock Run(ref ColumnBlock block, int scale, BlockScratch scratch, out ulong* failed) => DecimalBlocks.ToIntegers<T>(ref block, scale, scratch, out failed);
    }

    private sealed class OfIntegers<TFrom, T> : Kernel
        where TFrom : unmanaged, IBinaryInteger<TFrom>
        where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
    {
        public override ColumnBlock Run(ref ColumnBlock block, int scale, BlockScratch scratch, out ulong* failed) => DecimalBlocks.Integers<TFrom, T>(block, scratch, out failed);
    }

    private readonly struct From(IArrowType type) : INumericVisitor<Kernel>
    {
        public Kernel Visit<T>(bool floating) where T : unmanaged, INumber<T> =>
            typeof(T) == typeof(Int128) ? Decimals(type)
            : typeof(T) == typeof(sbyte) ? Integers<sbyte>(type)
            : typeof(T) == typeof(byte) ? Integers<byte>(type)
            : typeof(T) == typeof(short) ? Integers<short>(type)
            : typeof(T) == typeof(ushort) ? Integers<ushort>(type)
            : typeof(T) == typeof(int) ? Integers<int>(type)
            : typeof(T) == typeof(uint) ? Integers<uint>(type)
            : typeof(T) == typeof(long) ? Integers<long>(type)
            : typeof(T) == typeof(ulong) ? Integers<ulong>(type)
            : throw new ArgumentException($"{ClrTypeHelper.NameOf(typeof(T))} values are not cast to integers.");
    }

    private static Kernel Decimals(IArrowType type) => type switch
    {
        Int8Type => new OfDecimals<sbyte>(),
        UInt8Type => new OfDecimals<byte>(),
        Int16Type => new OfDecimals<short>(),
        UInt16Type => new OfDecimals<ushort>(),
        Int32Type => new OfDecimals<int>(),
        UInt32Type => new OfDecimals<uint>(),
        Int64Type => new OfDecimals<long>(),
        UInt64Type => new OfDecimals<ulong>(),
        _ => throw new ArgumentException($"{type.Name} is not an integer type."),
    };

    private static Kernel Integers<TFrom>(IArrowType type) where TFrom : unmanaged, IBinaryInteger<TFrom> => type switch
    {
        Int8Type => new OfIntegers<TFrom, sbyte>(),
        UInt8Type => new OfIntegers<TFrom, byte>(),
        Int16Type => new OfIntegers<TFrom, short>(),
        UInt16Type => new OfIntegers<TFrom, ushort>(),
        Int32Type => new OfIntegers<TFrom, int>(),
        UInt32Type => new OfIntegers<TFrom, uint>(),
        Int64Type => new OfIntegers<TFrom, long>(),
        UInt64Type => new OfIntegers<TFrom, ulong>(),
        _ => throw new ArgumentException($"{type.Name} is not an integer type."),
    };
}

/// <summary>Decimals of 64 bits as the same of 128.</summary>
internal sealed class WidenStep(int target, int source) : Step
{
    /// <summary>The register of those of 64 bits.</summary>
    public int Source => source;

    public override IEnumerable<int> Reads => [source];

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        ColumnBlock wide = DecimalBlocks.FromIntegers(worker.Registers[source], worker.Scratch);
        wide.Bound = 0; // (that of 64 bits would say less than a look at them)
        worker.Registers[target] = wide;
    }
}

/// <summary>Conversions between decimals and other numbers that every value has.</summary>
internal enum PlainConversion
{
    /// <summary>Integers as decimals without places.</summary>
    OfIntegers,

    Negate,

    Abs,

    /// <summary>The nearest float.</summary>
    ToSingle,

    /// <summary>The nearest double.</summary>
    ToDouble,
}

/// <summary>A conversion that cannot fail.</summary>
internal sealed class PlainConversionStep(int target, DecimalOperand source, PlainConversion conversion) : Step
{
    public override IEnumerable<int> Reads => [source.Register];

    public override int Writes => target;

    public override void Run(Worker worker)
    {
        ref ColumnBlock block = ref worker.Registers[source.Register];
        worker.Registers[target] = conversion switch
        {
            PlainConversion.OfIntegers => DecimalBlocks.FromIntegers(block, worker.Scratch),
            PlainConversion.Negate => DecimalBlocks.Negate(ref block, worker.Scratch),
            PlainConversion.Abs => DecimalBlocks.Abs(ref block, worker.Scratch),
            PlainConversion.ToSingle => DecimalBlocks.ToFloating<float>(ref block, source.Scale, worker.Scratch),
            _ => DecimalBlocks.ToFloating<double>(ref block, source.Scale, worker.Scratch),
        };
    }
}
