using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// What a stage hands to the next: aggregates of its registers, and registers carried over.
internal sealed partial class ExpressionBinder
{
    /// <summary>The digits by which a sum of as many rows as there can be has more than its values.</summary>
    private const int SumDigits = 19;

    /// <summary>
    /// A step over the rows of a group as the plan writes it (<see cref="RowStep"/>): its condition, the values taken once or its
    /// keys as expressions of a row (<paramref name="Of"/>).
    /// </summary>
    internal sealed record WrittenStep(RowStepKind Kind, SortOrder[] Of, long Offset = 0, long Length = 0);

    /// <summary>
    /// An aggregate over the columns of <paramref name="scope"/>; null when it is not supported (noted, as <paramref name="whole"/> where that is given).
    /// Where it <paramref name="mayBeNarrow"/> it is taken of decimals in 64 bits as they are held, where such are to be had; what it gives is the same.
    /// A list, a first or a last value and a count of distinct values may be of the rows <paramref name="where"/> is true for alone, a list of what <paramref name="steps"/> leave of those, in the order they put them.
    /// </summary>
    public Aggregate? Aggregate(ScalarExpr.Aggregation e, Scope scope, string node, ScalarExpr? whole = null, ScalarExpr? where = null, ReadOnlySpan<WrittenStep> steps = default, bool mayBeNarrow = false)
    {
        List<RowStep> program = [];
        // (A first or a last value is chosen by one order alone, with no value kept: other steps are a list's.)
        bool picks = PlanBinder.IsPick(e.kind);
        foreach (WrittenStep step in steps)
        {
            if (!e.kind.IsList && !(picks && steps.Length == 1 && step.Kind == RowStepKind.Sort)) return Refused();
            List<ListKey> columns = [];
            foreach (SortOrder order in step.Of)
            {
                int column = Bind(order.Expr, scope, node);
                if (column == None) return null;
                IArrowType read = TypeOf(column);
                switch (step.Kind)
                {
                    case RowStepKind.Keep when read is not BooleanType:
                    case RowStepKind.Once when StorageTypes.Carried(read) is null:
                        return Refused();
                    case RowStepKind.Sort when picks && !PicksBy(read):
                        return Refused();
                    // The keys a list's values are put in order by: what rows are sorted by.
                    case RowStepKind.Sort when !CanBeKey(column, node):
                        return null;
                    // (Values that are all null are in no order.)
                    case RowStepKind.Sort when read is NullType:
                        continue;
                }
                columns.Add(new(column, ValueTypes.AsViews(ValueTypes.ValueType(read)), new(order.Descending, !order.NullsLast)));
            }
            if (step.Kind != RowStepKind.Sort || columns.Count > 0) program.Add(new(step.Kind, [.. columns], step.Offset, step.Length));
        }
        // The condition whose rows alone a list is of.
        int keep = None;
        if (where is not null)
        {
            keep = Bind(where, scope, node);
            if (keep == None) return null;
            // (A list, a first or a last value and a count of distinct values take the rows by the condition itself: a null among the
            // values of those rows is one of them. Another aggregate reads the value made null where the condition does not hold.)
            bool takes = e.kind.IsList || picks || e.kind.IsCount && e.isDistinct;
            if (!takes || TypeOf(keep) is not (BooleanType or NullType)) return Refused();
        }
        int input = None;
        ScalarExpr? narrow = null; // what it is of, over registers, where the input has its values in 64 bits
        bool isOfValues = PlanBinder.IsExtreme(e.kind) || picks; // it is one of the values, and has their type
        if (mayBeNarrow && (e.kind.IsSum || e.kind.IsSumOrNull || e.kind.IsCount || isOfValues) && InRegisters(e.expr.Value, scope, node) is { } over64)
        {
            int before = unsupported.Count;
            input = isOfValues ? NarrowTyped(over64, node) : Narrow(over64, node);
            if (unsupported.Count > before) return null;
            if (input != None) narrow = over64;
        }
        if (input == None && !e.kind.IsLen)
        {
            input = Bind(e.expr.Value, scope, node);
            if (input == None) return null;
        }
        // The least and the greatest value are those of the distinct ones.
        bool distinct = e.isDistinct && !PlanBinder.IsExtreme(e.kind);
        ScalarExpr over = ScalarExpr.NewAggregation(e.kind, input == None ? FSharpOption<ScalarExpr>.None : FSharpOption<ScalarExpr>.Some(narrow ?? Name(input)), distinct);
        IArrowType from = input == None ? NullType.Default : narrow is null ? TypeOf(input) : TypeOf(narrow)!;
        // A group's list is of the values as the blocks hold them (strings as views), whatever the plan says its items are.
        IArrowType? type = e.kind.IsCounts && input != None ? CountedType(e.kind, from) : !e.kind.IsList ? TypeOf(over) : StorageTypes.Carried(from) is null ? null : new ListType(ValueTypes.AsViews(ValueTypes.ValueType(from)));
        if (distinct && !(e.kind.IsCount && StorageTypes.Carried(from) is not null) || !Aggregates(e.kind, from) || type is null)
        {
            if (whole is null) Refuse(over, node);
            else Note($"{node}: {ExactExpressions.Text(whole)}");
            return null;
        }
        if (narrow is not null && isOfValues) type = TypeOf(input);
        return new(e.kind, input, narrow is null ? from : TypeOf(input), input == None ? 0 : _registers[input].Digits, type, whole ?? Shown(over)) { Distinct = distinct, Keep = keep, Steps = [.. program] };

        Aggregate? Refused()
        {
            Note($"{node}: {ExactExpressions.Text(whole ?? e)}");
            return null;
        }
    }

    /// <summary>Whether values of a type are looked up among listed ones (<see cref="Placed"/>): those equal are stored alike. (Of booleans there are two: tested as they are.)</summary>
    private static bool IsPlaced(IArrowType type) => type is IntegerType or StringType or StringViewType or Date32Type or Date64Type or TimestampType or Time32Type or Time64Type or Decimal128Type
        || ArrowTypes.IsUuid(type);

    /// <summary>
    /// A register with the number of the values the expressions <paramref name="of"/> have on a row, among the <paramref name="tuples"/> (a value for each expression,
    /// compared as <c>=</c> does); the count of those on a row that has none of them. <see cref="None"/>, nothing noted, where they are not looked up.
    /// </summary>
    public int Placed(ScalarExpr[] of, IReadOnlyList<LiteralValue[]> tuples, Scope scope, string node)
    {
        // (Every row's are looked up, not those of a branch alone.)
        if (of.Any(e => TypeOf(e, scope, node) is not { } type || !IsPlaced(type) || MayFail(e, scope, node))) return None;
        int[] registers = [.. of.Select(e => KeyOf(Bind(e, scope, node), e, scope, node, typed: false))];
        if (registers.Contains(None)) return None;
        var listed = new ValuePlaces[of.Length];
        var places = new int[tuples.Count];
        long all = 1;
        for (int e = 0; e < of.Length; e++)
        {
            IArrowType type = TypeOf(registers[e]);
            LiteralValue[] values = [.. tuples.Select(t => t[e]).Distinct()];
            byte[]?[] stored = [.. values.Select(v => Stored(v, type))];
            if (stored.Contains(null)) return None; // (a value the column cannot have, or no exact one)
            listed[e] = new(StorageTypes.InBlocks(type), stored!);
            all *= values.Length + 1;
            if (all > MostPlaces) return None;
            for (int t = 0; t < places.Length; t++) places[t] = places[t] * (values.Length + 1) + values.IndexOf(tuples[t][e]);
        }
        int[]? numbers = null;
        if (of.Length > 1)
        {
            numbers = new int[all];
            numbers.AsSpan().Fill(tuples.Count);
            for (int t = places.Length - 1; t >= 0; t--) numbers[places[t]] = t;
        }
        int target = Add(Int32Type.Default, ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Int32)), Under(registers));
        Steps.Add(new PlaceStep(target, registers, listed, numbers, tuples.Count));
        return target;
    }

    /// <summary>The places the values of several expressions may have together: an array of numbers has one for each.</summary>
    private const int MostPlaces = 1 << 20;

    /// <summary>
    /// Whether computing an expression over the columns of <paramref name="scope"/> may fail the query on a row: what raises, and
    /// a checked conversion to a type that does not hold every value of its source's (text holds any; a wider integer those of a
    /// narrower one).
    /// </summary>
    public bool MayFail(ScalarExpr expression, Scope scope, string node)
    {
        if (ScalarExprOps.raises(expression)) return true;
        if (!Checks(expression)) return false;
        return InRegisters(expression, scope, node) is not { } over || MayFail(over);
    }

    /// <summary>The same of an expression over registers.</summary>
    private bool MayFail(ScalarExpr over)
    {
        return ScalarExprOps.raises(over) || Checks(over) && Fails(over);

        // (What is worked out for each item of a list reads the item, whose type is not looked for here.)
        bool Fails(ScalarExpr e) => e is ScalarExpr.Function { args: [var lists, var body] } f && IsOfItems(f.func) ? Fails(lists) || Checks(body) :
            e is ScalarExpr.Cast { isStrict: true } c && !(c.targetType is LogicalType.Arrow { arrowType: var to } && TypeOf(c.expr) is { } from && Holds(to, from)) || ScalarExprOps.children(e).Any(Fails);

        // (Text of the values the engine writes as text: not of bytes, which may be none.)
        static bool Holds(IArrowType to, IArrowType from) => to is StringType or StringViewType or LargeStringType && (TextBlocks.Shows(from) || from is StringType or StringViewType or LargeStringType)
            || from is IntegerType narrow && to is IntegerType wide && (narrow.IsSigned == wide.IsSigned ? wide.BitWidth >= narrow.BitWidth : !narrow.IsSigned && wide.BitWidth > narrow.BitWidth)
            || from is BooleanType && to is BooleanType or IntegerType
            || from is FloatType or HalfFloatType or DoubleType && to is DoubleType;
    }

    private static bool Checks(ScalarExpr e) => e is ScalarExpr.Cast { isStrict: true } || ScalarExprOps.children(e).Any(Checks);

    /// <summary>The type of an expression over the columns of <paramref name="scope"/>, which is not bound for it; null: it has none, or reads what the scope lacks.</summary>
    public IArrowType? TypeOf(ScalarExpr expression, Scope scope, string node) => InRegisters(expression, scope, node) is { } over ? TypeOf(over) : null;

    /// <summary>
    /// Whether the row a group goes by is chosen by keys of a type as the rows come, the keys of that row alone kept: values that
    /// are compared one against another as a sort orders them (numbers, dates and times, decimals of 128 bits, texts, booleans).
    /// </summary>
    public static bool PicksBy(IArrowType type) => type is BooleanType or IntegerType or HalfFloatType or FloatType or DoubleType or Date32Type or Date64Type or TimestampType or Time32Type or Time64Type
        or DurationType or Decimal128Type or StringType or StringViewType;

    /// <summary>Whether an aggregate of values of <paramref name="type"/> is made of a list of them by a step of its own (<see cref="ListAggregateStep"/>).</summary>
    public static bool ByItems(AggKind kind, IArrowType type) => (kind.IsStd || kind.IsVar || kind.IsMedian || kind.IsQuantile || kind.IsNumbers || kind.IsMedianDeviation || kind.IsCounts) && Aggregates(kind, type);

    /// <summary>Whether an aggregate of each value of a frame once is the engine's: how many there are, their sum or mean, or what <see cref="ByItems"/> has.</summary>
    public static bool ByValuesOnce(AggKind kind, IArrowType type) => ByItems(kind, type) || kind.IsCount && OrderedPrefix.CanImage(ValueTypes.ValueType(type)) || (kind.IsSum || kind.IsSumOrNull || kind.IsMean) && Aggregates(kind, type);

    /// <summary>The type of what is made of the counts of values of <paramref name="of"/>, as the blocks hold it.</summary>
    private static IArrowType CountedType(AggKind kind, IArrowType of) => Execution.Aggregate.RuleOf(kind).Statistic switch
    {
        CountStatistic.Entropy => DoubleType.Default,
        CountStatistic.Histogram => new MapType(new Field("key", ValueTypes.AsViews(ValueTypes.ValueType(of)), false), new Field("value", UInt64Type.Default, true)),
        _ => new ListType(ValueTypes.AsViews(ValueTypes.ValueType(of))),
    };

    private static bool Aggregates(AggKind kind, IArrowType type)
    {
        // How many values there are, the values of a group as a list, or one of them: whatever a block holds, lists, maps and structs too.
        if (kind.IsLen || kind.IsCount || kind.IsList || PlanBinder.IsPick(kind)) return kind.IsLen || StorageTypes.Carried(type) is not null;
        if (kind.IsMode || kind.IsCounts) return StorageTypes.Carried(type) is not null && type is not NullType && (type is not NestedType || Kaminari.Sazanami.Grouping.NestedKeys.Are(type));
        bool isNumber = type is IntegerType or HalfFloatType or FloatType or DoubleType;
        if (kind.IsMean || kind.IsStd || kind.IsVar || kind.IsMedian) return isNumber;
        if (kind.IsNumbers || kind.IsMedianDeviation) return type is DoubleType;
        if (kind.IsRegression) return type is StructType { Fields: [{ DataType: DoubleType }, { DataType: DoubleType }] };
        // The value a fraction of the way through the others: between two of them, of doubles, or one of them (the other ways to pick are not the engine's).
        if (kind is AggKind.Quantile { prob: var fraction, interpolation: var method })
            return fraction is >= 0 and <= 1 && (method.IsLinear ? type is DoubleType : method.IsEquiprobable && (isNumber || type is Decimal128Type));
        if (kind.IsSum || kind.IsSumOrNull) return isNumber || type is BooleanType or Decimal128Type or DurationType;
        if (PlanBinder.IsOfBits(kind)) return type is IntegerType;
        return PlanBinder.IsExtreme(kind) && StorageTypes.TryOf(type) is not (null or StorageType.Null);
    }

    /// <summary>The value of a register on the first row of each group.</summary>
    public Aggregate FirstOf(int register) => new(AggKind.First, register, TypeOf(register), _registers[register].Digits, TypeOf(register), Shown(Name(register)));

    /// <summary>A register for what an aggregate of the stage before gives.</summary>
    public int Column(Aggregate aggregate) => AddColumn(aggregate.Type, Meaning.Of(aggregate.Shown),
        aggregate.Kind.IsSum || aggregate.Kind.IsSumOrNull ? Math.Min(DecimalMath.MaxDigits, aggregate.Digits + SumDigits) : aggregate.Digits);

    /// <summary>A register for the values of a register of the stage before, as that one has them: of a column held in 64 bits, where they go on so (<see cref="Held"/>), the one that names it.</summary>
    public int Column(ExpressionBinder before, int register)
    {
        Register r = before._registers[register];
        return AddColumn(r.Type, r.Meaning, r.Digits);
    }

    /// <summary>The same for a column that comes from several pipelines, as <paramref name="type"/>, which holds the values of all.</summary>
    public int Column(ReadOnlySpan<(ExpressionBinder Of, int Register)> parts, IArrowType type)
    {
        int digits = 0;
        foreach (var (of, register) in parts) digits = Math.Max(digits, of._registers[register].Digits);
        return AddColumn(type, parts[0].Of._registers[parts[0].Register].Meaning, digits);
    }
}
