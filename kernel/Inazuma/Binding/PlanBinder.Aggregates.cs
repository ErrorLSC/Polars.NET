using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// Groupings and their aggregates: the keys, the aggregates among expressions, and those over steps over a group's rows (a list, the value of one row).
internal sealed partial class PlanBinder
{
    /// <summary>The groups of the rows by <paramref name="keys"/> (none: one group), <paramref name="inOrder"/> of first appearance or in any, as the keys, then <paramref name="results"/>: expressions over aggregates; with <paramref name="sets"/> of each level, and behind them the columns that are the levels' own.</summary>
    private Bound? Aggregation((string Name, ScalarExpr Value)[] keys, (string Name, ScalarExpr Value)[] results, ScalarExpr? having, bool inOrder, Bound input, string node,
        (GroupingLevel[] Levels, (string Name, IArrowType Type)[] Own)? sets = null, LogicalPlan.GroupBy? asRowsCome = null)
    {
        if (sets is null)
        {
            if (WithinAggregates(input, [.. keys.Select(static k => k.Value)], [.. results.Select(static r => r.Value), .. having is null ? (ScalarExpr[])[] : [having]], node) is not var (beside, read)) return null;
            if (beside.Draft != input.Draft) asRowsCome = null;
            input = beside;
            results = [.. results.Select((r, i) => (r.Name, read[i]))];
            having = having is null ? null : read[^1];
        }
        if (WindowedArguments(input, [.. keys.Select(static k => k.Value)], [.. results.Select(static r => r.Value)], node) is not var (with, keyValues, values)) return null;
        // (Rows that go through a stage of windows first are held there. No plan gets here so today: with keys only a key is windowed,
        // and one that is, is no column of an order.)
        if (with.Draft != input.Draft) asRowsCome = null;
        input = with;
        keys = [.. keys.Zip(keyValues, static (k, value) => (k.Name, value))];
        results = [.. results.Zip(values, static (r, value) => (r.Name, value))];
        ExpressionBinder before = input.Expressions;
        int[] keyRegisters = [.. keys.Select(k => before.KeyOf(before.BindKey(k.Value, input.Scope, node), k.Value, input.Scope, node, typed: true))];
        List<Aggregate> aggregates = [];
        CellTests cells = new(input, node, _unsupported, [.. results.Select(static r => r.Value), .. having is null ? (ReadOnlySpan<ScalarExpr>)[] : [having]]);
        ScalarExpr?[] over = [.. results.Select(r => OverAggregates(r.Value, input, aggregates, node, cells))];
        ScalarExpr? kept = having is null ? null : OverAggregates(having, input, aggregates, node, cells);
        _numbered += cells.Numbered;
        if (sets is not null && keyRegisters.Contains(ExpressionBinder.None)) return null; // noted
        GroupKey[] groups = [.. keyRegisters.Where(static r => r != ExpressionBinder.None).Select(r => new GroupKey(r, before.TypeOf(r), before.StorageOf(r)))];
        Draft after = sets is not null ? Follow(input.Draft, new GroupingSetsSink(groups, [.. aggregates], inOrder, sets.Value.Levels))
            : asRowsCome is not null && AsRowsCome(asRowsCome) is { } grouped ? new Draft(_unsupported) { Grouped = grouped }
            : Follow(input.Draft, new AggregateSink(groups, [.. aggregates], inOrder));

        List<(string, int, string?)> columns = [.. keys.Zip(keyRegisters, (key, register) =>
            (key.Name, register == ExpressionBinder.None ? register : after.Read(after.Expressions.Column(before, register)), (string?)null))];
        Scope computed = new([.. aggregates.Select((a, i) => (AggregateName(i), after.Read(after.Expressions.Column(a)), (string?)null))]);
        (string, int, string?)[] own = [.. (sets?.Own ?? []).Select(c => (c.Name, after.Read(after.Expressions.Column(c.Name, c.Type)), (string?)null))];
        if (kept is not null && after.Expressions.BindPredicate(kept, computed, node) is { } predicate) after.Expressions.Steps.Add(new FilterStep(predicate));
        columns.AddRange(results.Zip(over, (result, e) => (result.Name, e is null ? ExpressionBinder.None : after.Expressions.Bind(e, computed, node), (string?)null)));
        return new(after, new([.. columns, .. own]));

        // The grouping done as its rows come, where they are known to come group after group and that is not refused (it is the engine's way wherever it can be); null: all the groups
        // are made first. The input then is stages of its own: a subplan others read too cannot be among them.
        GroupDraft? AsRowsCome(LogicalPlan.GroupBy group)
        {
            if (keyRegisters.Length == 0 || keyRegisters.Contains(ExpressionBinder.None) || HoldsShared(group.input) || Within(input.Draft) >= MostWithin) return null;
            ColumnOrder[] order = _orders.Grouping(group, out int slot);
            if (order.Length == 0) return null;
            List<int> ordered = [];
            foreach (ColumnOrder column in order)
            {
                // The columns the order speaks of, as they are, each a key. (A name two columns have says nothing of which one is in order.)
                int register = before.Held(input.Scope.FindOnly(column.Column));
                if (register == ExpressionBinder.None || !keyRegisters.Contains(register)) return null;
                if (before.TypeOf(register) is NullType || !ArrowOrder.CanOrder(before.TypeOf(register))) return null;
                ordered.Add(register);
            }
            if (!keyRegisters.All(ordered.Contains)) return null;
            if (slot >= 0) _inOrder.Add(slot);
            _grouped++;
            // Its groups come in the order of the rows, whether the plan asks for it or not: what a join above may merge by, a sort be left out for.
            _orders.Keeps(group);
            // (In the order they are met, which is the one asked for where one is.)
            return new(input.Draft, new AggregateSink(groups, [.. aggregates], inOrder: false), [.. ordered], [.. order.Select(static o => o.Column)],
                [.. order.Select(static o => KeyOf(o.Descending, o.NullsLast))], Checks(slot));
        }
    }

    /// <summary>The groups of the rows by each level's keys, one level behind another, as the columns of <paramref name="schema"/>.</summary>
    private Bound? GroupingSets(LogicalGroupingSetsSpec spec, Bound input, LogicalSchema schema)
    {
        const string node = "GroupingSets";
        int before = _unsupported.Count;
        if (spec.KeyAliases.Length > GroupingSetsSink.MostKeys) _unsupported.Add($"{node}: more than {GroupingSetsSink.MostKeys} keys");
        HashSet<string> computed = [.. spec.KeyAliases.Select(static k => k.Item1), .. spec.Aggs.Select(static a => a.Item1)];
        // The other columns are the levels' own.
        (string Name, IArrowType Type)[] own = [.. schema.Fields.Where(f => !computed.Contains(f.Name)).Select(static f => (f.Name, f.DataType is LogicalType.Arrow { arrowType: var type } ? type : NullType.Default))];
        List<GroupingLevel> levels = [];
        foreach (var (keys, values) in spec.Levels)
        {
            if (values.FirstOrDefault(v => computed.Contains(v.Key)).Key is { } twice) _unsupported.Add($"{node}: a level's own value for the column '{twice}'");
            levels.Add(new([.. keys.Distinct()], [.. own.Select(c => Own(c.Name, c.Type, values)).OfType<Literal>()]));
        }
        if (_unsupported.Count > before) return null;
        if (Aggregation([.. spec.KeyAliases.Select(static k => (k.Item1, k.Item2))], [.. spec.Aggs.Select(static a => (a.Item1, a.Item2))], null, spec.MaintainOrder, input, node, ([.. levels], own)) is not { } groups) return null;
        return groups with { Scope = new([.. spec.OutputColumns.Select(name => groups.Scope.Columns.First(c => c.Name == name))]) };

        // The value of a level for a column of its own; null when it has none that the column holds (noted).
        Literal? Own(string name, IArrowType type, FSharpMap<string, ScalarExpr> values)
        {
            if (values.TryGetValue(name, out ScalarExpr? value) && value is ScalarExpr.Literal literal)
            {
                if (literal.value is LiteralValue.Null) return new(type, StorageType.Null, null);
                ExpressionBinder alone = new([]);
                if (alone.Bind(literal, new([]), node) is var register and not ExpressionBinder.None && ValueTypes.Same(alone.TypeOf(register), type) && alone.Literals is [var only]) return only; // (a list without items is no stored literal)
            }
            Note($"{node}: the column '{name}', which is not a literal of one type in each level");
            return null;
        }
    }

    /// <summary>
    /// The rows with a column for each aggregate of the group that stands within another one in <paramref name="expressions"/> (<c>g.Count(x => x.V > g.Average(y => y.V))</c>), and the
    /// expressions reading those: every row of the group has its value, as over the partition of <paramref name="keys"/>. Null when one is not supported (noted).
    /// </summary>
    private (Bound Rows, ScalarExpr[] Expressions)? WithinAggregates(Bound rows, ScalarExpr[] keys, ScalarExpr[] expressions, string node)
    {
        List<ScalarExpr> within = [];
        foreach (ScalarExpr e in expressions) Find(e, false);
        if (within.Count == 0) return (rows, expressions);
        var (with, columns) = Windowed(rows, [.. within.Select(e => ScalarExpr.NewWindow(e, ListModule.OfArray(keys), ListModule.Empty<SortOrder>(), WindowFrame.Partition))], node);
        if (columns.Contains(null)) return null;
        return (with, [.. expressions.Select(e => Read(e, false))]);

        // (A list over an aggregate is known as one of the group's once that is a column.)
        static bool IsAround(ScalarExpr e) => IsAggregate(e) || e is ScalarExpr.Function { func.IsImplode: true };

        void Find(ScalarExpr e, bool inside)
        {
            if (inside && IsAggregate(e))
            {
                if (!within.Contains(e)) within.Add(e);
            }
            else if (e is not (ScalarExpr.Window or ScalarExpr.Subquery))
            {
                foreach (ScalarExpr part in OfRow(e)) Find(part, inside || IsAround(e));
            }
        }

        ScalarExpr Read(ScalarExpr e, bool inside) => inside && IsAggregate(e) ? columns[within.IndexOf(e)]! : e is ScalarExpr.Window or ScalarExpr.Subquery ? e
            : MapOfRow(part => Read(part, inside || IsAround(e)), e);
    }

    // The columns an expression over aggregates reads them as.
    private static string AggregateName(int number) => $"aggregate {number}";

    /// <summary>
    /// An expression with its aggregates bound (equal ones once, into <paramref name="aggregates"/>) and read as columns;
    /// null when one of them, or what is beside them, is not supported (noted). Those of the rows of one value each are <paramref name="cells"/>' to bind.
    /// </summary>
    private ScalarExpr? OverAggregates(ScalarExpr expression, Bound input, List<Aggregate> aggregates, string node, CellTests? cells = null)
    {
        bool supported = true;
        ScalarExpr over = Map(expression);
        return supported ? over : null;

        ScalarExpr Map(ScalarExpr e)
        {
            switch (e)
            {
                case var _ when cells?.Aggregate(e) is { } ofCell:
                    return Known(ofCell);
                case var _ when cells?.Distinct(e, Map) is { } distinct:
                    return distinct;
                case var _ when cells?.WithOthers(e, Map) is { } withOthers:
                    return withOthers;
                // The least and the greatest of a group's distinct values are those of all its values.
                case var _ when ExtremeOfDistinct(e) is { } ofAll:
                    return Map(ofAll);
                // The value of the row whose key is the least or the greatest, of the first such row (`g.MinBy(k)`): rows without a
                // key are passed over, and the first of the others in the key's order is taken.
                case ScalarExpr.Function { func: { IsMinBy: true } or { IsMaxBy: true }, args: [var value, var by] } extremum:
                {
                    // (A NaN among floating keys would be the greatest: no front end writes one bare, they order by FloatOrderKey.)
                    // (The key is not computed for that: it is the rows' with a key, and of those the conditions before it leave.)
                    if (ListOf(by) is not { Value: var key } || input.Expressions.TypeOf(key, input.Scope, node) is null or HalfFloatType or FloatType or DoubleType) return Refused(e);
                    ScalarExpr has = ScalarExpr.NewUnary(UnaryOp.IsNotNull, by);
                    ScalarExpr ordered = ScalarExpr.NewSortBy(ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([value, has]), LogicalType.Unknown),
                        ListModule.OfArray([new SortOrder(ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([by, has]), LogicalType.Unknown), extremum.func.IsMaxBy, false)]));
                    return Map(ScalarExpr.NewAggregation(AggKind.First, FSharpOption<ScalarExpr>.Some(ordered), false));
                }
                // The first or the last value of the rows a condition holds for, or of what steps leave of a group's rows
                // (`g.Where(p).First()`, `g.OrderBy(k).First()`).
                case ScalarExpr.Aggregation { isDistinct: false, expr.Value: var written } pick
                    when IsPick(pick.kind) && BySteps(written) is { } rows:
                {
                    // By a condition alone, or in one order of keys that are compared as the rows come, the rows are taken as they come: no
                    // value but that of the row a group goes by is kept, and of an order the keys of that row.
                    if (rows.Steps is [] or [{ Kind: RowStepKind.Sort }] && input.Expressions.TypeOf(rows.Value, input.Scope, node) is { } held && StorageTypes.Carried(held) is not null
                        && rows.Steps.SelectMany(static s => s.Of).All(k => k.Expr is ScalarExpr.Literal || input.Expressions.TypeOf(k.Expr, input.Scope, node) is { } type && ExpressionBinder.PicksBy(type)))
                    {
                        SortOrder[] by = KeysWhere(rows.Condition, rows.Steps.SelectMany(static s => s.Of), ordering: true);
                        var read = (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(pick.kind, FSharpOption<ScalarExpr>.Some(WhereHolds(rows.Condition, rows.Value)), false);
                        if (input.Expressions.Aggregate(read, input.Scope, node, e, rows.Condition, by.Length == 0 ? [] : [new(RowStepKind.Sort, by)], mayBeNarrow: true) is { } picked) return Known(picked);
                        return Failed(e);
                    }
                    // Behind other steps: the one item of the list they leave, of the rows with a value where those alone
                    // count, turned around for the last, cut to its first.
                    List<ExpressionBinder.WrittenStep> steps = [.. rows.Steps];
                    if (pick.kind.IsFirstNonNull || pick.kind.IsLastNonNull) steps.Add(new(RowStepKind.Keep, [new(ScalarExpr.NewUnary(UnaryOp.IsNotNull, rows.Value), false, false)]));
                    if (pick.kind.IsLast || pick.kind.IsLastNonNull) steps.Add(new(RowStepKind.Reverse, []));
                    steps.Add(new(RowStepKind.Slice, [], 0, 1));
                    ScalarExpr list = Listed(rows with { Steps = [.. steps] }, e, rows.Steps.Length);
                    return ScalarExpr.NewFunction(ScalarFunction.ListGet, ListModule.OfArray([list, ScalarExpr.NewLiteral(LiteralValue.NewInt64(0))]), LogicalType.Unknown);
                }
                // How many values the rows a condition holds for have, each counted once, a null one of them (`g.Where(p).Select(v).Distinct().Count()`).
                case ScalarExpr.Aggregation { kind.IsCount: true, isDistinct: true, expr.Value: var filtered } when Where(filtered) is var (value, condition):
                {
                    var read = (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(WhereHolds(condition, value)), true);
                    if (input.Expressions.Aggregate(read, input.Scope, node, e, condition, mayBeNarrow: true) is { } counted) return Known(counted);
                    return Failed(e);
                }
                // An aggregate of each value once: of the list of them, whatever rows they are of.
                case ScalarExpr.Aggregation { isDistinct: true, expr.Value: var written } once when !once.kind.IsCount && !once.kind.IsList && !IsExtreme(once.kind) && !IsPick(once.kind):
                {
                    ListRows? rows = Stepped(written) ?? (Where(written) is var (value, condition) ? new(value, condition, [], written) : IsOfARow(written) ? new(written, null, [], written) : null);
                    return rows is not null && Folded(once, rows) is { } folded ? folded : Refused(e);
                }
                // An aggregate of the rows a condition holds for (`g.Where(p).Sum(v)`): one that passes nulls over reads the value
                // where the condition is true and a null elsewhere; the rows counted are the true ones.
                case ScalarExpr.Aggregation { expr.Value: var filtered } some when !some.kind.IsList && Where(filtered) is var (value, condition):
                {
                    AggKind kind = some.kind;
                    bool passesNulls = kind.IsSum || kind.IsSumOrNull || kind.IsMean || IsExtreme(kind) || IsOfBits(kind) || kind.IsCount || kind.IsLen || kind.IsStd || kind.IsVar || kind.IsMedian || kind.IsQuantile || kind.IsMode || kind.IsNumbers || kind.IsMedianDeviation || kind.IsCounts;
                    // (Not the first or the last value, which may be a null of its own; not distinct values, a null being one of them: but
                    // for the least and the greatest, which are those of the distinct values.)
                    if (!passesNulls || some.isDistinct && !IsExtreme(kind)) return Refused(e);
                    ScalarExpr read = WhereHolds(condition, kind.IsLen ? ScalarExpr.NewLiteral(LiteralValue.NewInt32(1)) : value);
                    return Map(ScalarExpr.NewAggregation(kind.IsLen ? AggKind.Count : kind, FSharpOption<ScalarExpr>.Some(read), false));
                }
                // An aggregate of what steps leave of a group's rows (`g.OrderBy(k).Take(3).Sum(v)`): of the list of their values.
                case ScalarExpr.Aggregation { expr.Value: var written } folded when !folded.kind.IsList && !IsPick(folded.kind) && Stepped(written) is { } rows:
                    return Folded(folded, rows) ?? Refused(e);
                // A list of some of the group's rows, in an order of its own, of each value once (`Implode` over the steps, or `List` over them).
                case var _ when Imploded(e) is { } rows:
                    return Listed(rows, e);
                case ScalarExpr.Aggregation { kind.IsList: true, isDistinct: false, expr.Value: var written } when BySteps(written) is { } rows:
                    return Listed(rows, e);
                // A sum of numbers with fewer places than the plan gives them, given those behind it.
                case ScalarExpr.Aggregation { kind: { IsSum: true } or { IsSumOrNull: true }, isDistinct: false, expr.Value: var added } sum
                    when input.Expressions.WithFewerPlaces(added, input.Scope, node) is { } fewer && input.Expressions.TypeOf(sum, input.Scope, node) is { } wanted:
                {
                    var read = (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(sum.kind, FSharpOption<ScalarExpr>.Some(fewer), false);
                    return input.Expressions.Aggregate(read, input.Scope, node, sum, mayBeNarrow: true) is { } narrow ? ScalarExpr.NewCast(Known(narrow), LogicalType.NewArrow(wanted), true) : Failed(e);
                }
                case ScalarExpr.Aggregation a:
                    return input.Expressions.Aggregate(a, input.Scope, node, mayBeNarrow: true) is { } aggregate ? Known(aggregate) : Failed(e);
                // (A list over steps that are not built, or in an order that is not: by keys after rows were left out by their number.)
                case ScalarExpr.Function { func.IsImplode: true }:
                    return Refused(e);
                case ScalarExpr.Function { func.IsNUnique: true, args: [var values], returnType: var type }:
                    return DistinctCount(values, type, Map);
                // (The item what is worked out for each reads.)
                case ScalarExpr.Column item when ScalarExprOps.ElementOf(item.name) >= 0:
                    return e;
                case ScalarExpr.Column c:
                    Note($"{node}: column '{c.name}' beside aggregates: {ExactExpressions.Text(expression)}");
                    return Failed(e);
                case ScalarExpr.Literal:
                    return e;
                case var _ when ReadsRowsItsOwnWay(e):
                    return Refused(e);
                default:
                    return MapOfRow(Map, e);
            }
        }

        // An aggregate of the values of what steps leave of a group's rows, made of their list as the aggregate of a group is made of its
        // rows (SEMANTICS.md, "An aggregate over steps"); null: it is none that a list gives.
        ScalarExpr? Folded(ScalarExpr.Aggregation e, ListRows rows)
        {
            AggKind kind = e.kind;
            if (input.Expressions.TypeOf(rows.Value, input.Scope, node) is not { } type
                || input.Expressions.TypeOf(ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(rows.Value), false), input.Scope, node) is not { } given) return null;
            bool isNumber = type is IntegerType or FloatType or DoubleType;
            if (kind.IsLen) return Of(ScalarFunction.ListLen, Values());
            if (kind.IsCount) return Of(ScalarFunction.ListLen, e.isDistinct ? Values() : Values(Valued())); // (a null is one of the distinct values)
            if (kind.IsMean && isNumber) return Of(ScalarFunction.ListMean, Values());
            bool sums = isNumber || type is BooleanType or Decimal128Type or DurationType;
            if (kind.IsSum && sums) return Sum();
            if (kind.IsSumOrNull && sums)
            {
                // Null where no row left has a value.
                ScalarExpr some = ScalarExpr.NewBinary(BinaryOp.Gt, Of(ScalarFunction.ListLen, Values(Valued())), ScalarExpr.NewLiteral(LiteralValue.NewUInt32(0)));
                return ScalarExpr.NewConditional(some, Sum(), s_none);
            }
            if (ExpressionBinder.ByItems(kind, type))
                return OfItems(kind, Values(), given);
            if (!IsExtreme(kind) || StorageTypes.TryOf(type) is null or StorageType.Null) return null;
            bool greatest = Extrema.IsGreatest(kind);
            // Among numbers a list's extreme takes a NaN only where it has nothing else.
            if (!ValueTypes.IsFloating(type) || kind.IsMax || kind.IsMinNanLargest) return Of(greatest ? ScalarFunction.ListMax : ScalarFunction.ListMin, Values());
            // The others take it before any number: the first value in the order that puts it there.
            ScalarExpr key = kind.IsMin ? ScalarExpr.NewFunction(ScalarFunction.FloatOrderKey, ListModule.OfArray([rows.Value]), LogicalTypes.Int64) : rows.Value;
            return Of(ScalarFunction.ListGet, Values(Valued(), new(RowStepKind.Sort, [new(key, greatest, false)]), new(RowStepKind.Slice, [], 0, 1)), ScalarExpr.NewLiteral(LiteralValue.NewInt64(0)));

            // The list of them, each once where the aggregate says so, behind steps of the engine's own.
            ScalarExpr Values(params ExpressionBinder.WrittenStep[] own) => Listed(rows with { Steps = [.. rows.Steps, .. Distinct(), .. own] }, e, rows.Steps.Length);

            ExpressionBinder.WrittenStep[] Distinct() => e.isDistinct && !IsExtreme(kind) ? [new(RowStepKind.Once, [new(rows.Value, false, false)])] : [];

            ExpressionBinder.WrittenStep Valued() => new(RowStepKind.Keep, [new(ScalarExpr.NewUnary(UnaryOp.IsNotNull, rows.Value), false, false)]);

            // Integers widened for their sum (the frontends' checked sums) are widened as they are added, not kept so.
            ScalarExpr Sum()
            {
                // (Of booleans: how many are true.)
                if (type is BooleanType) return Of(ScalarFunction.ListSum, Listed(rows with { Value = ScalarExpr.NewCast(rows.Value, LogicalTypes.UInt32, false), Steps = [.. rows.Steps, .. Distinct()] }, e, rows.Steps.Length));
                if (rows.Value is not ScalarExpr.Cast { expr: var narrow, targetType: var wide } || (input.Expressions.TypeOf(narrow, input.Scope, node), type) is not ((Int32Type, Int64Type) or (Int64Type, Decimal128Type { Scale: 0, Precision: DecimalMath.MaxDigits })))
                    return Of(ScalarFunction.ListSum, Values());
                ScalarExpr items = Listed(rows with { Value = narrow, Steps = [.. rows.Steps, .. Distinct()] }, e, rows.Steps.Length);
                return Of(ScalarFunction.ListSum, ScalarExpr.NewCast(items, LogicalType.NewListOf(wide), false));
            }

            // (With the type: what narrows a checked sum looks at it.)
            ScalarExpr Of(ScalarFunction function, params ScalarExpr[] of) => ScalarExpr.NewFunction(function, ListModule.OfArray(of), LogicalType.NewArrow(function.IsListLen ? UInt32Type.Default : given));
        }

        // What is not supported, and is noted where it was found.
        ScalarExpr Failed(ScalarExpr e)
        {
            supported = false;
            return e;
        }

        // What is not supported, noted by its text.
        ScalarExpr Refused(ScalarExpr e)
        {
            Note($"{node}: {ExactExpressions.Text(e)}");
            return Failed(e);
        }

        // The column of an aggregate, bound once.
        ScalarExpr Known(Aggregate aggregate)
        {
            int known = aggregates.FindIndex(aggregate.IsSameAs);
            if (known < 0)
            {
                known = aggregates.Count;
                aggregates.Add(aggregate);
            }
            return ScalarExpr.NewColumn(AggregateName(known));
        }

        // A list of the values of what steps leave of a group's rows, in the order they put them.
        // (`written`: how many of the steps the plan wrote; those behind them are the engine's own, which leave rows out of what it keeps alone.)
        ScalarExpr Listed(ListRows rows, ScalarExpr whole, int written = int.MaxValue)
        {
            // A value, a key and a condition are those of the rows kept alone: what fails on a row left out (a checked conversion) does
            // not fail the query. A row a condition is not true for reaches no later step; which rows a slice or the first of each
            // value leave is known of no row alone, and what could fail behind one is not computed.
            ScalarExpr? holds = rows.Condition;
            List<ExpressionBinder.WrittenStep> steps = [];
            bool leftByNumber = false;
            // (What a step before read is computed on those rows already: it fails on none that a later step leaves out.)
            List<ScalarExpr> known = [];
            bool Fails(ScalarExpr of) => leftByNumber && !known.Contains(of) && input.Expressions.MayFail(of, input.Scope, node);
            foreach (var (step, number) in rows.Steps.Select(static (s, i) => (s, i)))
            {
                if (step.Of.Any(o => Fails(o.Expr))) return Refused(whole);
                known.AddRange(step.Of.Select(static o => o.Expr));
                SortOrder[] of = KeysWhere(holds, step.Of, ordering: step.Kind == RowStepKind.Sort);
                if (step.Kind != RowStepKind.Sort || of.Length > 0) steps.Add(step with { Of = of });
                if (step.Kind == RowStepKind.Keep) holds = AndThen(holds, step.Of[0].Expr);
                leftByNumber |= number < written && step.Kind is RowStepKind.Slice or RowStepKind.Once;
            }
            // The value is that of the rows all the steps leave. One that may fail is computed once those are known: the list is of what it reads
            // of them, and it is worked out for each item.
            if (Fails(rows.Value))
            {
                string[] read = [.. ScalarExprOps.collectColumns(rows.Value).Where(static c => c.Length > 0)];
                // (Nor where it works something out for each item of a list of its own, beside values of the row: that one's item would be taken for this.)
                if (read.Length == 0 || !ScalarExprOps.elementsReadOfRow(rows.Value).IsEmpty) return Refused(whole);
                ScalarExpr[] items = [.. read.Select((c, i) => read.Length == 1 ? ScalarExpr.NewColumn("")
                    : ScalarExpr.NewFunction(ScalarFunction.StructFieldByIndex, ListModule.OfArray([ScalarExpr.NewColumn(""), ScalarExpr.NewLiteral(LiteralValue.NewInt32(i))]),
                        input.Expressions.TypeOf(ScalarExpr.NewColumn(c), input.Scope, node) is { } type ? LogicalType.NewArrow(type) : LogicalType.Unknown))];
                ScalarExpr row = read.Length == 1 ? ScalarExpr.NewColumn(read[0]) : ScalarExpr.NewFunction(ScalarFunction.AsStruct, ListModule.OfSeq(read.Select(static (c, i) => ScalarExpr.NewAlias(ScalarExpr.NewColumn(c), $"{i}"))), LogicalType.Unknown);
                ScalarExpr body = ScalarExprOps.substitute(FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name => read.IndexOf(name) is >= 0 and var at ? items[at] : FSharpOption<ScalarExpr>.None), rows.Value);
                return ScalarExpr.NewFunction(ScalarFunction.ListEval, ListModule.OfArray([Listed(rows with { Value = row }, whole, written), body]), LogicalTypes.ListOfUnknown);
            }
            var list = (ScalarExpr.Aggregation)ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(WhereHolds(holds, rows.Value)), false);
            if (rows.Condition is null && steps.Count == 0) return Map(list);
            if (input.Expressions.Aggregate(list, input.Scope, node, ScalarExpr.NewAggregation(AggKind.List, FSharpOption<ScalarExpr>.Some(rows.Written), false), rows.Condition, [.. steps]) is { } aggregate) return Known(aggregate);
            return Failed(list);
        }
    }

    /// <summary>An aggregate of a list's items (<see cref="ExpressionBinder.ByItems"/>): the list is asked for it as for the one value made of all of them.</summary>
    private static ScalarExpr OfItems(AggKind kind, ScalarExpr list, IArrowType given)
    {
        ScalarExpr ofItems = ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(ScalarExpr.NewColumn("")), false);
        return ScalarExpr.NewFunction(ScalarFunction.ListGet, ListModule.OfArray([ScalarExpr.NewFunction(ScalarFunction.ListEval, ListModule.OfArray([list, ofItems]), LogicalTypes.ListOfUnknown), ScalarExpr.NewLiteral(LiteralValue.NewInt64(0))]),
            LogicalType.NewArrow(given));
    }

    /// <summary>Whether an aggregate in an expression is one of other rows than its node's (a window's, a subquery's), or orders them. (A method called on the rows reads each alone.)</summary>
    private static bool ReadsRowsItsOwnWay(ScalarExpr e) => e is ScalarExpr.Window or ScalarExpr.Subquery or ScalarExpr.SortBy or ScalarExpr.Slice or ScalarExpr.Udf { invoker.IsCall: false } or ScalarExpr.OuterColumn;

    /// <summary>Whether an expression is an aggregate of the rows of its node.</summary>
    private static bool IsAggregate(ScalarExpr e) => e is ScalarExpr.Aggregation or ScalarExpr.Function { func.IsNUnique: true } or ScalarExpr.Function { func: { IsMinBy: true } or { IsMaxBy: true }, args: [_, _] }
        || Imploded(e) is not null;

    /// <summary>Whether an expression aggregates the rows of its node.</summary>
    private static bool HasAggregate(ScalarExpr e) => IsAggregate(e) || !ReadsRowsItsOwnWay(e) && OfRow(e).Any(HasAggregate);

    /// <summary>The parts of an expression that are of its rows: not the aggregate of a list's items as <see cref="OverAggregates"/> writes it.</summary>
    private static IEnumerable<ScalarExpr> OfRow(ScalarExpr e) => IsOverItems(e) ? [((ScalarExpr.Function)e).args.Head] : ScalarExprOps.children(e);

    /// <summary>An expression with <paramref name="map"/> of each of those parts in its place.</summary>
    private static ScalarExpr MapOfRow(Func<ScalarExpr, ScalarExpr> map, ScalarExpr e) => IsOverItems(e) && e is ScalarExpr.Function { args: [var lists, var body] } f
        ? ScalarExpr.NewFunction(f.func, ListModule.OfArray([map(lists), body]), f.returnType) : ScalarExprOps.mapChildren(FuncConvert.FromFunc(map), e);

    // Whether an expression is an aggregate of the items of each row's list.
    private static bool IsOverItems(ScalarExpr e) => e is ScalarExpr.Function { args: [_, ScalarExpr.Aggregation { expr.Value: ScalarExpr.Column { name: "" } }] } f && ExpressionBinder.IsOfItems(f.func);

    /// <summary>Whether an aggregate puts the bits of integers together.</summary>
    internal static bool IsOfBits(AggKind kind) => kind.IsBitAnd || kind.IsBitOr || kind.IsBitXor;

    internal static bool IsExtreme(AggKind kind) => kind.IsMin || kind.IsMax || kind.IsMinNanLargest || kind.IsMaxNanLargest;

    /// <summary>Whether an aggregate gives the value of one row of a group: the first or the last, or of those with a value.</summary>
    internal static bool IsPick(AggKind kind) => kind.IsFirst || kind.IsLast || kind.IsFirstNonNull || kind.IsLastNonNull;

    /// <summary>A null of no type: the value of a row a condition does not hold for.</summary>
    private static readonly ScalarExpr s_none = ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Null));

    /// <summary>A value as the rows a condition holds for have it, a null in the others (no condition: as all have it).</summary>
    private static ScalarExpr WhereHolds(ScalarExpr? condition, ScalarExpr of) => condition is null ? of : ScalarExpr.NewConditional(condition, of, s_none);

    /// <summary>A condition that holds where <paramref name="first"/> does and then <paramref name="then"/>, which is computed on those rows alone.</summary>
    private static ScalarExpr AndThen(ScalarExpr? first, ScalarExpr then) => first is null ? then : ScalarExpr.NewConditional(first, then, ScalarExpr.NewLiteral(LiteralValue.NewBool(false)));

    /// <summary>The keys of a step as the rows a condition holds for have them; of those a step is <paramref name="ordering"/> by, not the ones that are one value: they order nothing.</summary>
    private static SortOrder[] KeysWhere(ScalarExpr? condition, IEnumerable<SortOrder> keys, bool ordering) =>
        [.. keys.Where(k => !ordering || k.Expr is not ScalarExpr.Literal).Select(k => new SortOrder(WhereHolds(condition, k.Expr), k.Descending, k.NullsLast))];

    /// <summary>The least or the greatest of a group's distinct values as that of all its values, which it is; null: the expression is no such aggregate.</summary>
    private static ScalarExpr? ExtremeOfDistinct(ScalarExpr e) => e is ScalarExpr.Aggregation { expr.Value: ScalarExpr.Function { func.IsUnique: true, args: [var values] } } extreme && IsExtreme(extreme.kind)
        ? ScalarExpr.NewAggregation(extreme.kind, FSharpOption<ScalarExpr>.Some(values), false) : null;

    /// <summary>How many distinct values there are (<c>NUnique</c>) as the count of each value once, which <paramref name="bound"/> binds, in the type the plan says.</summary>
    private static ScalarExpr DistinctCount(ScalarExpr values, LogicalType type, Func<ScalarExpr, ScalarExpr> bound)
    {
        ScalarExpr count = bound(ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(values), true));
        return type is LogicalType.Arrow ? ScalarExpr.NewCast(count, type, false) : count;
    }

    /// <summary>The rows an aggregate's argument is of, where it is written over steps or over the rows a condition holds for; null: it is not, or the steps are none a list is built by.</summary>
    private static ListRows? BySteps(ScalarExpr written) => Step(written) is not null || Where(written) is not null ? ListOf(written) : null;

    /// <summary>The rows the list of an <c>Implode</c> is of; null: the expression is none, or its argument no such rows.</summary>
    private static ListRows? Imploded(ScalarExpr e) =>
        e is ScalarExpr.Function { func.IsImplode: true, args: { Length: 1 } or [_, ScalarExpr.Literal { value: LiteralValue.Bool }] } listed ? ListOf(listed.args.Head) : null;

    /// <summary>
    /// The rows of a group a list is of (SEMANTICS.md, "A group's list over steps"): the value of each, the condition whose rows
    /// alone are taken (null: all; the conditions the steps begin with), and the steps behind it as they are written, the first to
    /// run first, their conditions, keys and values as each row has them. <paramref name="Written"/> is the value under all the steps, as the plan has it.
    /// </summary>
    private sealed record ListRows(ScalarExpr Value, ScalarExpr? Condition, ExpressionBinder.WrittenStep[] Steps, ScalarExpr Written);

    /// <summary>What a step over the rows of a sequence is over (the rows left by `Filter`, put in order by `SortBy`, counted off by `Slice`, turned by `ReverseRows`); null: the expression is no such step.</summary>
    private static ScalarExpr? Step(ScalarExpr e) => e switch
    {
        ScalarExpr.Function { func: { IsFilter: true }, args: [var inner, _] } => inner,
        ScalarExpr.Function { func: { IsReverseRows: true }, args: [var inner] } => inner,
        ScalarExpr.SortBy sorted => sorted.expr,
        ScalarExpr.Slice sliced => sliced.target,
        _ => null,
    };

    /// <summary>
    /// The list that <c>Implode</c> (or <c>List</c>) over a value of each row is, the value under steps or not, each over the rows the
    /// steps before it left, in the order they put them: the rows a condition holds for (`Filter`), the first row of each value
    /// (`Filter` by `IsFirstDistinct`), the rows in the order of keys (`SortBy`; one right over another: by its own keys first), some
    /// by their number (`Slice`; an offset below 0 counts from the end) and backwards (`ReverseRows`). A condition, a key and the
    /// values taken once are written as the value is, under the steps before theirs, step for step (a column under none of them only
    /// where those steps are conditions), and are read as each row's. Null for what is no such list.
    /// </summary>
    private static ListRows? ListOf(ScalarExpr e)
    {
        // A value computed from those of the rows a condition holds for (`g.Where(p).Select(x => (long)x.A)`): the computed values of those rows.
        if (Step(e) is null) return Where(e) is var (computed, holds) ? new(computed, holds, [], e) : IsOfARow(e) ? new(e, null, [], e) : null;
        // The steps, the first to run first.
        List<ScalarExpr> steps = [];
        ScalarExpr value = e;
        for (; Step(value) is { } inner; value = inner) steps.Add(value);
        steps.Reverse();
        if (!IsOfARow(value)) return null;
        ScalarExpr? condition = null;
        List<ExpressionBinder.WrittenStep> then = [];
        for (int depth = 0; depth < steps.Count; depth++)
        {
            switch (steps[depth])
            {
                case ScalarExpr.Function { func.IsFilter: true, args: [_, ScalarExpr.Function { func.IsIsFirstDistinct: true, args: [var first] }] }:
                    if (Under(first, depth) is not { } distinct) return null;
                    then.Add(new(RowStepKind.Once, [new(distinct, false, false)]));
                    break;
                case ScalarExpr.Function { func.IsFilter: true, args: [_, var kept] }:
                    if (Under(kept, depth) is not { } also) return null;
                    // The conditions before any other step leave their rows out as the values come: no value of those is kept.
                    // (The second is computed on the rows the first left alone: what it would fail on elsewhere does not fail the query.)
                    if (then.Count == 0) condition = AndThen(condition, also);
                    else then.Add(new(RowStepKind.Keep, [new(also, false, false)]));
                    break;
                case ScalarExpr.SortBy { by: var orders }:
                {
                    List<SortOrder> keys = [];
                    foreach (SortOrder order in orders)
                    {
                        if (Under(order.Expr, depth) is not { } key) return null;
                        keys.Add(new(key, order.Descending, order.NullsLast));
                    }
                    // A later order is the first: rows it ties stay as the earlier one put them.
                    if (then is [.., { Kind: RowStepKind.Sort } before]) then[^1] = before with { Of = [.. keys, .. before.Of] };
                    else then.Add(new(RowStepKind.Sort, [.. keys]));
                    break;
                }
                case ScalarExpr.Slice { offset: var offset, length: var length }:
                    then.Add(new(RowStepKind.Slice, [], offset, length));
                    break;
                case ScalarExpr.Function { func.IsReverseRows: true }:
                    then.Add(new(RowStepKind.Reverse, []));
                    break;
                default:
                    return null;
            }
        }
        return new(value, condition, [.. then], e);

        // A value written under the first `depth` steps (as the list's is, step for step, or a computation over such values), as each row has it.
        ScalarExpr? Under(ScalarExpr part, int depth)
        {
            if (Step(part) is { } inner) return depth > 0 && IsSameStep(part, steps[depth - 1]) ? Under(inner, depth - 1) : null;
            // A column that is under no step is each row's where the steps so far only left rows out; after rows were put in
            // another order it would be read in the old one.
            if (part is ScalarExpr.Column && !steps.Take(depth).All(static s => s is ScalarExpr.Function { func.IsFilter: true })) return null;
            if (part is ScalarExpr.Window or ScalarExpr.Aggregation || part is ScalarExpr.Function { func: var f } && ScalarExprOps.isFrameFunction(f) || ReadsRowsItsOwnWay(part)) return null;
            bool all = true;
            ScalarExpr whole = MapOfRow(child =>
            {
                ScalarExpr? under = Under(child, depth);
                all &= under is not null;
                return under ?? child;
            }, part);
            return all ? whole : null;
        }

    }

    private static bool IsSameStep(ScalarExpr one, ScalarExpr other) => (one, other) switch
    {
        (ScalarExpr.Function { func.IsFilter: true, args: [_, var p] }, ScalarExpr.Function { func.IsFilter: true, args: [_, var q] }) => p.Equals(q),
        (ScalarExpr.Function { func.IsReverseRows: true }, ScalarExpr.Function { func.IsReverseRows: true }) => true,
        (ScalarExpr.SortBy a, ScalarExpr.SortBy b) => a.by.Equals(b.by),
        (ScalarExpr.Slice a, ScalarExpr.Slice b) => a.offset == b.offset && a.length == b.length,
        _ => false,
    };

    /// <summary>
    /// What steps that are more than conditions leave of a group's rows, for an aggregate of them: a value under the steps, or one computed
    /// from values that are, all under the same (`g.Take(3).Sum(x => (long)x.A)` casts what the steps leave); the distinct values are such rows. Null for another expression.
    /// </summary>
    private static ListRows? Stepped(ScalarExpr written)
    {
        ListRows? rows = null;
        bool one = true;
        ScalarExpr value = Whole(written);
        return one && rows is { Steps.Length: > 0 } && IsOfARow(value) ? rows with { Value = value, Written = written } : null;

        ScalarExpr Whole(ScalarExpr part)
        {
            // Each distinct value is the value of the first row that has it.
            if (part is ScalarExpr.Function { func.IsUnique: true, args: [var values] })
                part = ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([values, ScalarExpr.NewFunction(ScalarFunction.IsFirstDistinct, ListModule.OfArray([values]), LogicalTypes.Boolean)]), LogicalType.Unknown);
            if (Step(part) is null)
            {
                one &= part is not ScalarExpr.Column; // under no step: of other rows
                return ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(Whole), part);
            }
            if (ListOf(part) is not { } of || rows is not null && !AreSameSteps(rows.Written, part))
            {
                one = false;
                return part;
            }
            rows ??= of;
            return of.Value;
        }

        static bool AreSameSteps(ScalarExpr a, ScalarExpr b)
        {
            while (Step(a) is { } x && Step(b) is { } y)
            {
                if (!IsSameStep(a, b)) return false;
                (a, b) = (x, y);
            }
            return Step(a) is null && Step(b) is null;
        }
    }

    /// <summary>
    /// A value of the rows a condition holds for (<c>Filter</c> of a value of each row, or a value computed from such ones, all by one
    /// condition: `g.Where(p).Sum(x => (long)x.A)` casts what the filter leaves; a filter inside another: the rows both conditions
    /// hold for): the value as each row has it, and the condition. Null for another expression.
    /// </summary>
    private static (ScalarExpr Value, ScalarExpr Condition)? Where(ScalarExpr? e)
    {
        if (e is null) return null;
        ScalarExpr? condition = null;
        bool one = true;
        ScalarExpr value = Whole(e);
        return one && condition is not null && IsOfARow(value) ? (value, condition) : null;

        ScalarExpr Whole(ScalarExpr part)
        {
            if (part is not ScalarExpr.Function { func.IsFilter: true }) return ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(Whole), part);
            if (ListOf(part) is not { Condition: { } kept, Steps: [] } rows)
            {
                one = false;
                return part;
            }
            one &= condition is null || condition.Equals(kept);
            condition ??= kept;
            return rows.Value;
        }
    }

    // Whether an expression has one value for each row, read from that row alone.
    private static bool IsOfARow(ScalarExpr e) => !ReadsOtherRows(e) && !ReadsRowsItsOwnWay(e) && OfRow(e).All(IsOfARow);
}
