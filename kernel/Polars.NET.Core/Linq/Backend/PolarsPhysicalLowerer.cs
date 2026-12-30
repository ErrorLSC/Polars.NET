// The LINQ provider builds generic code at run time (in-memory rows of element types known only then): its public
// entry points carry RequiresDynamicCode / RequiresUnreferencedCode, so the analyzer's warnings inside it are silenced
// here.
#pragma warning disable IL2026, IL2060, IL2067, IL2070, IL2072, IL2075, IL2080, IL2087, IL2090, IL2091, IL3050, IL3051

using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.Config;
using Polars.NET.Core.Config;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.IR.Passes;
using Kaminari.Sazanami.Data.Udf;
using Microsoft.FSharp.Collections;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Linq.Backend;

/// <summary>Physical lowerer that translates LogicalPlan trees into native Polars operations.</summary>
internal static class PolarsPhysicalLowerer
{
    private static LazyFrameHandle CreateEmptyLazyFrame() => PolarsWrapper.DataFrameToLazy(PolarsWrapper.DataFrameNew([]));

    /// <summary>The schema, with column types, of a physical LazyFrameHandle.</summary>
    public static LogicalSchema SchemaOfLazyFrame(LazyFrameHandle lf) => PolarsTableSources.SchemaOf(lf);

    /// <summary>Wraps a physical LazyFrameHandle as an opaque ILogicalTableSource (schema, with column types, read from the frame).</summary>
    public static ILogicalTableSource TableSourceOfLazyFrame(LazyFrameHandle lf) => PolarsTableSources.OfLazyFrame(lf);

    /// <summary>
    /// Materializes an in-memory row snapshot into a LazyFrame, verifying that the transposed columns match the schema
    /// the frontend declared for the Scan node.
    /// </summary>
    private static LazyFrameHandle MaterializeInMemory(System.Array rows, Type elemType, LogicalSchema declared)
    {
        var df = (DataFrameHandle)MaterializerInvokers.FromRowsMethod.MakeGenericMethod(elemType).Invoke(null, [rows])!;
        var lf = PolarsWrapper.DataFrameToLazy(df);
        string[] actual = PolarsSchemaExtractor.GetColumnNames(lf);
        if (!actual.SequenceEqual(declared.ColumnNames))
            throw new InvalidOperationException(
                $"[Polars.NET.Linq Bug] InMemory({elemType.Name}) declared columns [{string.Join(", ", declared.ColumnNames)}] but FromRows produced [{string.Join(", ", actual)}].");
        return lf;
    }

    // Native schemas resolved while lowering (a union aligns its sides, a grouping-sets node types its null keys), by
    // plan node. Resolving a schema makes Polars convert and type the node's whole input, which dominates lowering a
    // large plan. A cached plan is lowered again on every hit, with the same nodes over tables whose schemas the cache
    // key fixes, so the schemas resolved the first time hold; they are reused only when every source is a table whose
    // schema the key pins exactly (no Unknown column type).
    private static readonly ConditionalWeakTable<LogicalPlan, object> ResolvedSchemas = new();
    private static readonly ConditionalWeakTable<SourceBinding[], object> SchemasPinned = new();

    private static bool IsPinnedType(LogicalType t) => t switch
    {
        LogicalType.ListOf list => IsPinnedType(list.element),
        LogicalType.StructOf st => st.fields.All(f => IsPinnedType(f.Item2)),
        LogicalType.Arrow or LogicalType.Enum => true,
        _ => false,
    };

    private static bool SourcesPinned(SourceBinding[] sources) =>
        (bool)SchemasPinned.GetValue(sources, static sources =>
            sources.All(s => s is SourceBinding.Table table && table.source.Schema.Fields.All(f => IsPinnedType(f.DataType))));

    /// <summary>The schemas <paramref name="resolve"/> reads for <paramref name="node"/>, resolved once per node when the sources pin them.</summary>
    private static T NodeSchemas<T>(SourceBinding[] sources, LogicalPlan node, Func<T> resolve) =>
        SourcesPinned(sources) ? (T)ResolvedSchemas.GetValue(node, _ => resolve()!) : resolve();

    /// <summary>
    /// Whether a slice over this plan would reach an order-keeping GroupBy through nodes Polars pushes a slice through
    /// (projections, renames), i.e. whether the slice selects groups by their order.
    /// </summary>
    private static bool SlicesOrderedGroups(LogicalPlan plan) => plan switch
    {
        LogicalPlan.GroupBy g => g.maintainOrder,
        LogicalPlan.Project p => SlicesOrderedGroups(p.input),
        LogicalPlan.WithColumns w => SlicesOrderedGroups(w.input),
        LogicalPlan.Rename r => SlicesOrderedGroups(r.input),
        _ => false,
    };

    /// <summary>
    /// The branch a conditional takes whatever the row, when its test reads literals alone (SQL's guard against a
    /// literal divisor of zero). A cast of a decimal literal only types it: the comparison of the values decides.
    /// </summary>
    private static ScalarExpr? DecidedBranch(ScalarExpr test, ScalarExpr ifTrue, ScalarExpr ifFalse)
    {
        static ScalarExpr UncastLiterals(ScalarExpr e) => e switch
        {
            ScalarExpr.Cast { expr: ScalarExpr.Literal { value: LiteralValue.Decimal } literal, targetType: LogicalType.Arrow { arrowType: Decimal128Type } } => literal,
            ScalarExpr.Binary b => ScalarExpr.NewBinary(b.op, UncastLiterals(b.left), UncastLiterals(b.right)),
            _ => e,
        };
        return FilterShapes.foldConstants(UncastLiterals(test)) switch
        {
            ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } } => ifTrue,
            ScalarExpr.Literal { value: LiteralValue.Bool { Item: false } or LiteralValue.Null } => ifFalse,
            _ => null,
        };
    }

    /// <summary>Whether an expression is no column or literal (or a cast of one): computing it costs.</summary>
    private static bool IsComputed(ScalarExpr expr) => expr switch
    {
        ScalarExpr.Column or ScalarExpr.Literal => false,
        ScalarExpr.Cast c => IsComputed(c.expr),
        _ => true,
    };

    /// <summary>
    /// The columns an expression is null exactly when one of them is (arithmetic that passes nulls on: strict casts and
    /// casts that keep every value, addition, subtraction, multiplication, negation, division by a literal that is not
    /// zero), if it is such an expression; null otherwise.
    /// </summary>
    private static List<string>? NullsFrom(Lazy<LogicalSchema> schema, ScalarExpr expr)
    {
        bool Passes(ScalarExpr e)
        {
            switch (e)
            {
                case ScalarExpr.Column: return true;
                case ScalarExpr.Literal { value: LiteralValue.Null }: return false;
                case ScalarExpr.Literal: return true;
                // A strict cast raises where it cannot convert: it never makes a value null.
                case ScalarExpr.Cast { isStrict: true } c: return Passes(c.expr);
                case ScalarExpr.Cast c:
                {
                    var source = IrOps.InferType(schema.Value, c.expr);
                    // A decimal to one with as many digits before the point and as many after: every value fits.
                    bool decimalFits = (source, c.targetType) is (LogicalType.Arrow { arrowType: Decimal128Type f }, LogicalType.Arrow { arrowType: Decimal128Type t })
                        && t.Scale >= f.Scale && t.Precision - t.Scale >= f.Precision - f.Scale;
                    return (decimalFits || FilterShapes.castKeepsValuesOf(source, c.targetType)) && Passes(c.expr);
                }
                case ScalarExpr.Binary { op.IsAdd: true } or ScalarExpr.Binary { op.IsSubtract: true } or ScalarExpr.Binary { op.IsMultiply: true }:
                {
                    var b = (ScalarExpr.Binary)e;
                    return Passes(b.left) && Passes(b.right);
                }
                case ScalarExpr.Binary { op.IsDivide: true } d:
                {
                    var divisor = d.right is ScalarExpr.Conditional c ? DecidedBranch(c.test, c.ifTrue, c.ifFalse) ?? d.right : d.right;
                    bool nonZeroLiteral =
                        FilterShapes.foldConstants(ScalarExpr.NewBinary(BinaryOp.NotEq, divisor, ScalarExpr.NewLiteral(LiteralValue.NewInt32(0))))
                            is ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } }
                        || divisor switch
                        {
                            ScalarExpr.Literal { value: LiteralValue.Decimal dec } => dec.Item != 0m,
                            ScalarExpr.Cast { expr: ScalarExpr.Literal { value: LiteralValue.Decimal dec } } => dec.Item != 0m,
                            _ => false,
                        };
                    return nonZeroLiteral && Passes(d.left);
                }
                case ScalarExpr.Unary { op.IsNegate: true } u: return Passes(u.expr);
                case ScalarExpr.Conditional c:
                    return DecidedBranch(c.test, c.ifTrue, c.ifFalse) is { } branch && Passes(branch);
                default: return false;
            }
        }
        var columns = ScalarExprOps.collectColumns(expr);
        return !columns.IsEmpty && Passes(expr) ? [.. columns] : null;
    }

    /// <summary>
    /// The count of an expression's non-null values from its columns, when its nulls are theirs: the expression is
    /// then computed once, by its sum, and the engine's grouping keeps its fast path (see <see cref="SplitSumOrNull"/>).
    /// </summary>
    private static ScalarExpr CountOf(Lazy<LogicalSchema> schema, ScalarExpr argument)
    {
        if (IsComputed(argument) && NullsFrom(schema, argument) is { Count: > 0 } columns)
        {
            if (columns.Count == 1) return ScalarExpr.NewAggregation(AggKind.Count, ScalarExpr.NewColumn(columns[0]), false);
            static ScalarExpr Present(string column) => ScalarExpr.NewUnary(UnaryOp.IsNotNull, ScalarExpr.NewColumn(column));
            var rows = columns.Skip(1).Aggregate(Present(columns[0]), (acc, column) => ScalarExpr.NewBinary(BinaryOp.And, acc, Present(column)));
            return ScalarExpr.NewAggregation(AggKind.Sum, rows, false);
        }
        return ScalarExpr.NewAggregation(AggKind.Count, argument, false);
    }

    /// <summary>
    /// A SumOrNull is lowered as a count and a sum of its argument (PolarsScalarLowerer), and the engine computes an
    /// argument twice when it is an expression. One that does arithmetic or calls a function is computed once instead,
    /// as a column of the aggregation's input (a grouping, grouping sets, or a projection of aggregates): TPC-DS Q4's
    /// decimal arithmetic per row was about half the grouping's time.
    /// </summary>
    private static (LogicalPlan Input, FSharpList<Tuple<string, ScalarExpr>> Aggs) HoistSumOrNullArguments(
        Func<ScalarExpr, bool> hoists, LogicalPlan input, FSharpList<Tuple<string, ScalarExpr>> aggs)
    {
        List<Tuple<string, ScalarExpr>> hoisted = [];
        void Collect(ScalarExpr expr)
        {
            switch (expr)
            {
                case ScalarExpr.Aggregation { kind.IsSumOrNull: true, isDistinct: false, expr.Value: var argument } when hoists(argument):
                    if (!hoisted.Any(h => h.Item2.Equals(argument))) hoisted.Add(Tuple.Create($"__sum_or_null_argument_{hoisted.Count}", argument));
                    break;
                case ScalarExpr.Aggregation:
                    break;
                default:
                    foreach (var child in ScalarExprOps.children(expr)) Collect(child);
                    break;
            }
        }
        foreach (var agg in aggs) Collect(agg.Item2);
        if (hoisted.Count == 0) return (input, aggs);

        // Every aggregate of a hoisted argument reads the column (AVG is a SumOrNull over a Count of the same value). A
        // count also reads it when its argument is the hoisted one before casts that keep every value: their nulls are
        // the same rows (SQL's AVG sums the value in a wider decimal than it counts).
        var schema = new Lazy<LogicalSchema>(() => IrOps.InferSchema(input));
        ScalarExpr WithoutWidening(ScalarExpr expr) =>
            expr is ScalarExpr.Cast c && FilterShapes.castKeepsValuesOf(IrOps.InferType(schema.Value, c.expr), c.targetType) ? WithoutWidening(c.expr) : expr;
        ScalarExpr Rewrite(ScalarExpr expr)
        {
            switch (expr)
            {
                case ScalarExpr.Aggregation { expr.Value: var argument } a:
                {
                    var same = hoisted.FirstOrDefault(h => h.Item2.Equals(argument));
                    if (same is null && a.kind.IsCount && !a.isDistinct)
                        same = hoisted.FirstOrDefault(h => WithoutWidening(h.Item2).Equals(WithoutWidening(argument)));
                    return same is null ? expr : ScalarExpr.NewAggregation(a.kind, ScalarExpr.NewColumn(same.Item1), a.isDistinct);
                }
                case ScalarExpr.Alias a: return ScalarExpr.NewAlias(Rewrite(a.expr), a.alias);
                case ScalarExpr.Cast c: return ScalarExpr.NewCast(Rewrite(c.expr), c.targetType, c.isStrict);
                case ScalarExpr.Unary u: return ScalarExpr.NewUnary(u.op, Rewrite(u.expr));
                case ScalarExpr.Binary b: return ScalarExpr.NewBinary(b.op, Rewrite(b.left), Rewrite(b.right));
                case ScalarExpr.Conditional c: return ScalarExpr.NewConditional(Rewrite(c.test), Rewrite(c.ifTrue), Rewrite(c.ifFalse));
                case ScalarExpr.Coalesce c: return ScalarExpr.NewCoalesce(ListModule.OfSeq(c.exprs.Select(Rewrite)));
                default: return expr;
            }
        }
        var rewritten = ListModule.OfSeq(aggs.Select(a => Tuple.Create(a.Item1, Rewrite(a.Item2))));
        return (LogicalPlan.NewWithColumns(input, ListModule.OfSeq(hoisted)), rewritten);
    }

    private static bool HoldsSumOrNull(ScalarExpr expr) => expr switch
    {
        ScalarExpr.Aggregation { kind.IsSumOrNull: true } => true,
        ScalarExpr.Aggregation => false,
        _ => ScalarExprOps.children(expr).Any(HoldsSumOrNull),
    };

    /// <summary>
    /// A grouping whose aggregates hold a SumOrNull, as a grouping of plain aggregates and a projection that combines
    /// them: the engine's grouping runs plain aggregates (<c>sum</c>, <c>count</c>) on a fast path, and an aggregate
    /// inside an expression (<c>when(count > 0).then(sum)</c>) on a slow, group by group one (TPC-DS Q4's
    /// pre-aggregation: 307 ms against 110). Null when no aggregate holds a SumOrNull, or with a HAVING, which reads the
    /// aggregates in place.
    /// </summary>
    private static LogicalPlan? SplitSumOrNull(
        LogicalPlan input, FSharpList<ScalarExpr> keys, FSharpList<Tuple<string, ScalarExpr>> aggs, ScalarExpr? having, bool maintainOrder)
    {
        if (having is not null || !aggs.Any(a => HoldsSumOrNull(a.Item2))) return null;
        var inputSchema = IrOps.InferSchema(input);
        var schema = new Lazy<LogicalSchema>(() => inputSchema);
        List<Tuple<string, ScalarExpr>> plain = [];
        ScalarExpr PlainColumn(ScalarExpr aggregate)
        {
            if (plain.FirstOrDefault(p => p.Item2.Equals(aggregate)) is { } found) return ScalarExpr.NewColumn(found.Item1);
            string name = $"__plain_aggregate_{plain.Count}";
            plain.Add(Tuple.Create(name, aggregate));
            return ScalarExpr.NewColumn(name);
        }
        // Each aggregate a plain one of the grouping; a SumOrNull its sum where its count is not zero.
        ScalarExpr Combine(ScalarExpr expr)
        {
            switch (expr)
            {
                // Of the distinct values too: there is one exactly when a value is counted.
                case ScalarExpr.Aggregation { kind.IsSumOrNull: true, isDistinct: var distinct, expr.Value: var argument }:
                {
                    var total = PlainColumn(ScalarExpr.NewAggregation(AggKind.Sum, argument, distinct));
                    var counted = PlainColumn(CountOf(schema, argument));
                    var none = ScalarExpr.NewLiteral(LiteralValue.NewNull(IrOps.InferType(inputSchema, expr)));
                    return ScalarExpr.NewConditional(ScalarExpr.NewBinary(BinaryOp.Gt, counted, ScalarExpr.NewLiteral(LiteralValue.NewUInt32(0u))), total, none);
                }
                case ScalarExpr.Aggregation { kind.IsCount: true, isDistinct: false, expr.Value: var argument }:
                    return PlainColumn(CountOf(schema, argument));
                case ScalarExpr.Aggregation:
                    return PlainColumn(expr);
                case ScalarExpr.Alias a: return ScalarExpr.NewAlias(Combine(a.expr), a.alias);
                case ScalarExpr.Cast c: return ScalarExpr.NewCast(Combine(c.expr), c.targetType, c.isStrict);
                case ScalarExpr.Unary u: return ScalarExpr.NewUnary(u.op, Combine(u.expr));
                case ScalarExpr.Binary b: return ScalarExpr.NewBinary(b.op, Combine(b.left), Combine(b.right));
                case ScalarExpr.Conditional c: return ScalarExpr.NewConditional(Combine(c.test), Combine(c.ifTrue), Combine(c.ifFalse));
                case ScalarExpr.Coalesce c: return ScalarExpr.NewCoalesce(ListModule.OfSeq(c.exprs.Select(Combine)));
                default: return expr;
            }
        }
        var combined = aggs.Select(a => (Name: a.Item1, Expr: Combine(a.Item2))).ToList();
        // An aggregate under an expression this cannot rebuild (a function, as the checked sum of an integer, or a window)
        // stays in the grouping: in the projection it would aggregate the groups.
        if (combined.Any(c => ScalarExprOps.dependsOnOtherRows(c.Expr))) return null;
        var grouping = LogicalPlan.NewGroupBy(input, keys, ListModule.OfSeq(plain), null, maintainOrder);
        var aggNames = aggs.Select(a => a.Item1).ToHashSet();
        var columns = IrOps.InferSchema(LogicalPlan.NewGroupBy(input, keys, aggs, null, maintainOrder)).ColumnNames
            .Select(name => aggNames.Contains(name)
                ? Tuple.Create(name, combined.First(c => c.Name == name).Expr)
                : Tuple.Create(name, ScalarExpr.NewColumn(name)));
        return LogicalPlan.NewProject(grouping, ListModule.OfSeq(columns));
    }

    /// <summary>
    /// An as-of join as the engine has it: every left row, over inputs in the order of their <c>on</c> keys. The engine searches
    /// both by it and cannot check it by groups (a wrong match, without a word). They are sorted stably, as ties go by the
    /// order the right rows came in; the left rows return to theirs after, where it is asked for. The other kinds tell the
    /// rows with a match by a column of the right side.
    /// </summary>
    private static LogicalPlan OverSortedInputs(LogicalPlan.JoinAsOf join)
    {
        const string Position = "__asof_position", Match = "__asof_match";
        var (left, right, spec) = (join.left, join.right, join.spec);
        bool numbered = false;
        if (!spec.InputsInOrder)
        {
            if (!IsInOrder(left, spec.LeftOn))
            {
                numbered = spec.MaintainOrder;
                left = LogicalPlan.NewSort(numbered ? LogicalPlan.NewWithRowIndex(left, Position, 0u) : left, Ascending(spec.LeftOn));
            }
            if (!IsInOrder(right, spec.RightOn)) right = LogicalPlan.NewSort(right, Ascending(spec.RightOn));
        }
        if (!spec.How.IsLeft) right = LogicalPlan.NewWithColumns(right, ListModule.OfArray([Tuple.Create(Match, ScalarExpr.NewLiteral(LiteralValue.NewBool(true)))]));
        LogicalPlan plan = LogicalPlan.NewJoinAsOf(left, right, new LogicalAsOfJoinSpec(
            AsofKind.Left, spec.LeftOn, spec.RightOn, spec.LeftBy, spec.RightBy, spec.Strategy, spec.Tolerance, spec.AllowEq, true, spec.MaintainOrder, spec.Suffix));
        if (!spec.How.IsLeft) plan = LogicalPlan.NewFilter(plan, ScalarExpr.NewUnary(spec.How.IsAnti ? UnaryOp.IsNull : UnaryOp.IsNotNull, ScalarExpr.NewColumn(Match)));
        if (numbered) plan = LogicalPlan.NewSort(plan, Ascending(ScalarExpr.NewColumn(Position)));
        return numbered || !spec.How.IsLeft
            ? LogicalPlan.NewProject(plan, ListModule.OfSeq(IrOps.InferSchema(join).ColumnNames.Select(static name => Tuple.Create(name, ScalarExpr.NewColumn(name)))))
            : plan;

        static FSharpList<SortOrder> Ascending(ScalarExpr key) => ListModule.OfArray([new SortOrder(key, false, false)]);
        static bool IsInOrder(LogicalPlan input, ScalarExpr key) => KnownOrder.comesBy(!SamidareConfig.AllowUnstableOrdering, Ascending(key), input);
    }

    /// <summary>
    /// An as-of join that keeps the right rows that are no one's match, which the engine has not: the same without them, whose matches are told
    /// by the number of the right row, then the right rows none of these numbers is of.
    /// </summary>
    private static LogicalPlan WithUnmatchedRight(LogicalPlan.JoinAsOf join)
    {
        const string Row = "__asof_row";
        var spec = join.spec;
        ScalarExpr row = ScalarExpr.NewColumn(Row);
        LogicalPlan right = Once(LogicalPlan.NewWithRowIndex(join.right, Row, 0u));
        LogicalPlan matched = Once(LogicalPlan.NewJoinAsOf(join.left, right, new LogicalAsOfJoinSpec(
            spec.How.IsFull ? AsofKind.Left : AsofKind.Inner, spec.LeftOn, spec.RightOn, spec.LeftBy, spec.RightBy, spec.Strategy, spec.Tolerance, spec.AllowEq, spec.InputsInOrder, spec.MaintainOrder, spec.Suffix)));
        LogicalPlan taken = LogicalPlan.NewProject(LogicalPlan.NewFilter(matched, ScalarExpr.NewUnary(UnaryOp.IsNotNull, row)), ListModule.OfArray([Tuple.Create(Row, row)]));
        LogicalPlan rest = LogicalPlan.NewJoin(right, taken, ListModule.OfArray([row]), ListModule.OfArray([row]), JoinKind.Anti, null, JoinKeyCoalescing.Default, false, spec.MaintainOrder);
        LogicalField[] columns = [.. IrOps.InferSchema(join).Fields];
        string[] ofRight = [.. IrOps.InferSchema(join.right).ColumnNames];
        int left = columns.Length - ofRight.Length;
        return LogicalPlan.NewUnion(
            LogicalPlan.NewProject(matched, ListModule.OfSeq(columns.Select(static c => Tuple.Create(c.Name, ScalarExpr.NewColumn(c.Name))))),
            LogicalPlan.NewProject(rest, ListModule.OfSeq(columns.Select((c, i) => Tuple.Create(c.Name, i < left ? ScalarExpr.NewLiteral(LiteralValue.NewNull(c.DataType)) : ScalarExpr.NewColumn(ofRight[i - left]))))),
            true);

        // Two read it. (Its number is no other's of the plan: those count up from zero.)
        static LogicalPlan Once(LogicalPlan plan) => LogicalPlan.NewShared(Interlocked.Decrement(ref s_lastShared), plan);
    }

    private static int s_lastShared;

    /// <summary>
    /// The inputs of an as-of join with the <c>by</c> keys the engine needs as columns of their own: the computed ones, which it
    /// would read as the columns in them, and all of the right side, whose <c>by</c> columns it drops. And the left's of these, which
    /// its result still has.
    /// </summary>
    private static (LogicalPlan Left, LogicalPlan Right, LogicalAsOfJoinSpec Spec, string[] Added) WithByColumns(LogicalPlan left, LogicalPlan right, LogicalAsOfJoinSpec spec)
    {
        List<string> added = [];
        var (leftInput, leftBy) = AsColumns(left, spec.LeftBy, static key => key.IsColumn, added.Add);
        var (rightInput, rightBy) = AsColumns(right, spec.RightBy, static _ => false, static _ => { });
        return (leftInput, rightInput, new LogicalAsOfJoinSpec(
            spec.How, spec.LeftOn, spec.RightOn, leftBy, rightBy, spec.Strategy, spec.Tolerance, spec.AllowEq, spec.InputsInOrder, spec.MaintainOrder, spec.Suffix), [.. added]);

        static (LogicalPlan Input, FSharpList<ScalarExpr> By) AsColumns(LogicalPlan input, FSharpList<ScalarExpr> by, Func<ScalarExpr, bool> stays, Action<string> add)
        {
            List<Tuple<string, ScalarExpr>> columns = [];
            List<ScalarExpr> keys = [];
            foreach (var (key, i) in by.Select(static (key, i) => (key, i)))
            {
                if (stays(key))
                {
                    keys.Add(key);
                    continue;
                }
                string name = $"__asof_by_{i}";
                columns.Add(Tuple.Create(name, key));
                keys.Add(ScalarExpr.NewColumn(name));
                add(name);
            }
            return (columns.Count == 0 ? input : LogicalPlan.NewWithColumns(input, ListModule.OfSeq(columns)), ListModule.OfSeq(keys));
        }
    }

    /// <summary>A call of a user's method over a group's elements that can take a batch of groups at once.</summary>
    private static bool IsBatchedCallback(ScalarExpr expr) => expr is ScalarExpr.Udf
    {
        invoker: UdfInvoker.GroupSingleBatch { callback: ArrowUdfBatchAdapter.GroupAggregation<IArrowArray> { OverLists: not null } }
            or UdfInvoker.GroupMultiBatch { callback: ArrowUdfBatchAdapter.GroupAggregation<IReadOnlyList<IArrowArray>> { OverLists: not null } },
    };

    private static bool HoldsBatchedCallback(ScalarExpr expr) => IsBatchedCallback(expr) || ScalarExprOps.children(expr).Any(HoldsBatchedCallback);

    /// <summary>
    /// A grouping whose aggregates call a method of the user's own over each group's elements, as a grouping that
    /// gathers each argument of a group into a list and a projection that calls the method once for a batch of groups.
    /// Called group by group, each group crossed into .NET and back on its own (1M rows: 100,000 groups 456 ms, 1,000
    /// groups 12 ms). Null when no aggregate or HAVING calls one, or where an expression around a call reads more than
    /// aggregates and literals: a column, or a function of the rows (they stay group by group).
    /// </summary>
    private static LogicalPlan? SplitGroupCallbacks(
        LogicalPlan input, FSharpList<ScalarExpr> keys, FSharpList<Tuple<string, ScalarExpr>> aggs, ScalarExpr? having, bool maintainOrder)
    {
        if (!aggs.Any(a => HoldsBatchedCallback(a.Item2)) && !(having is not null && HoldsBatchedCallback(having))) return null;
        List<Tuple<string, ScalarExpr>> perGroup = [];
        bool split = true;
        // The method runs on as many threads as the engine (one where the engine is limited to one).
        int threads = (int)Math.Min(CoreConfig.ThreadPoolSize ?? (ulong)Environment.ProcessorCount, int.MaxValue);
        var combined = aggs.Select(a => Tuple.Create(a.Item1, Combine(a.Item2))).ToList();
        var condition = having is null ? null : Combine(having);
        if (!split) return null;

        var outputs = IrOps.InferSchema(LogicalPlan.NewGroupBy(input, keys, aggs, null, maintainOrder)).ColumnNames;
        var grouped = LogicalPlan.NewGroupBy(input, keys, ListModule.OfSeq(perGroup), null, maintainOrder);
        var computed = LogicalPlan.NewWithColumns(grouped, ListModule.OfSeq(combined));
        var kept = condition is null ? computed : LogicalPlan.NewFilter(computed, condition);
        return LogicalPlan.NewProject(kept, ListModule.OfSeq(outputs.Select(static name => Tuple.Create(name, ScalarExpr.NewColumn(name)))));

        // A value of each group the grouping computes, as its column.
        ScalarExpr OfGroup(ScalarExpr value)
        {
            if (perGroup.FirstOrDefault(p => p.Item2.Equals(value)) is { } found) return ScalarExpr.NewColumn(found.Item1);
            string name = $"__group_value_{perGroup.Count}";
            perGroup.Add(Tuple.Create(name, value));
            return ScalarExpr.NewColumn(name);
        }

        ScalarExpr Listed(ScalarExpr argument) =>
            OfGroup(ScalarExpr.NewFunction(ScalarFunction.Implode, ListModule.OfSeq([argument, ScalarExpr.NewLiteral(LiteralValue.NewBool(true))]), LogicalTypes.ListOfUnknown));

        // The expression over the groups' values: a call over its arguments' lists, the rest as the grouping computes it.
        ScalarExpr Combine(ScalarExpr expr)
        {
            switch (expr)
            {
                case ScalarExpr.Literal:
                    return expr;
                case ScalarExpr.Udf { invoker: UdfInvoker.GroupSingleBatch { callback: ArrowUdfBatchAdapter.GroupAggregation<IArrowArray> { OverLists: { } batch } } single } u:
                {
                    Func<IArrowArray, IArrowArray> overLists = lists => batch(lists, threads);
                    return ScalarExpr.NewUdf(u.name, ListModule.OfSeq([Listed(u.args.Head)]), u.returnType, UdfInvoker.NewSingleBatch(overLists, single.clrReturnType));
                }
                case ScalarExpr.Udf { invoker: UdfInvoker.GroupMultiBatch { callback: ArrowUdfBatchAdapter.GroupAggregation<IReadOnlyList<IArrowArray>> { OverLists: { } batch } } multi } u:
                {
                    Func<IReadOnlyList<IArrowArray>, IArrowArray> overLists = lists => batch(lists, threads);
                    return ScalarExpr.NewUdf(u.name, ListModule.OfSeq(u.args.Select(Listed)), u.returnType, UdfInvoker.NewMultiBatch(overLists, multi.clrReturnType));
                }
                case var other when !HoldsBatchedCallback(other):
                    // A column alone is no value of the group; anything else is, as the grouping has it.
                    if (expr is ScalarExpr.Column) split = false;
                    return OfGroup(expr);
                case ScalarExpr.Alias a: return ScalarExpr.NewAlias(Combine(a.expr), a.alias);
                case ScalarExpr.Cast c: return ScalarExpr.NewCast(Combine(c.expr), c.targetType, c.isStrict);
                case ScalarExpr.Unary u: return ScalarExpr.NewUnary(u.op, Combine(u.expr));
                case ScalarExpr.Binary b: return ScalarExpr.NewBinary(b.op, Combine(b.left), Combine(b.right));
                case ScalarExpr.Conditional c: return ScalarExpr.NewConditional(Combine(c.test), Combine(c.ifTrue), Combine(c.ifFalse));
                case ScalarExpr.Coalesce c: return ScalarExpr.NewCoalesce(ListModule.OfSeq(c.exprs.Select(Combine)));
                case ScalarExpr.Function f when !ScalarExprOps.isFrameFunction(f.func):
                    return ScalarExpr.NewFunction(f.func, ListModule.OfSeq(f.args.Select(Combine)), f.returnType);
                default:
                    split = false;
                    return expr;
            }
        }
    }

    /// <summary>The column a predicate that may fail the query is computed in before its filter.</summary>
    private const string RaisingPredicateColumn = "__polars_net_raising_predicate";

    /// <summary>
    /// A cross join under a filter, which the engine runs as a join on the filter's conditions (an inequality join
    /// among them, which keeps no order, and which a cross join required to keep its order would not become): the
    /// pairs come out in LINQ's order, outer row then inner row, by both sides' row positions carried through the join
    /// and sorted on afterwards.
    /// </summary>
    private static LazyFrameHandle LowerFilteredCrossJoin(LazyFrameHandle outer, LazyFrameHandle inner, LogicalPlan.Join cross, ScalarExpr predicate)
    {
        const string outerRow = "__cross_outer_row", innerRow = "__cross_inner_row";
        var joined = PolarsWrapper.Join(
            PolarsWrapper.LazyFrameWithRowIndex(outer, outerRow, 0),
            PolarsWrapper.LazyFrameWithRowIndex(inner, innerRow, 0),
            LowerAll(cross.leftOn),
            LowerAll(cross.rightOn),
            PolarsVocabulary.JoinType(cross.how),
            cross.suffix.OrNull()!,
            PlJoinValidation.ManyToMany,
            PolarsVocabulary.JoinCoalesce(cross.coalesce),
            PlJoinMaintainOrder.None,
            PlJoinSide.None,
            cross.nullsEqual,
            null,
            0UL);
        var filtered = PolarsWrapper.LazyFilter(joined, PolarsScalarLowerer.Lower(predicate));
        var ordered = PolarsWrapper.LazyFrameSort(
            filtered, [PolarsWrapper.Col(outerRow), PolarsWrapper.Col(innerRow)], [false, false], [false, false], maintainOrder: false);
        return PolarsWrapper.LazyFrameDrop(ordered, PolarsWrapper.SelectorCols([outerRow, innerRow]));
    }

    /// <summary>
    /// Which of one side's keys may share their name with another: a column taken again, and all that is computed, which
    /// Polars names after a column (<c>x.A + 2</c>) or a struct's field it reads.
    /// </summary>
    private static bool[] SharedNames(FSharpList<ScalarExpr> keys)
    {
        HashSet<ScalarExpr> seen = [];
        return [.. keys.Select(key => !key.IsColumn || !seen.Add(key))];
    }

    /// <summary>
    /// A join on several keys, two of which may have one name in Polars (<c>new { A = x.C, B = x.C } equals new { y.A, y.B }</c>).
    /// Polars, pushing a later filter into such a join, fails ("joining with repeated key names") or gives wrong rows: such
    /// keys become columns with names of their own.
    /// </summary>
    private static LazyFrameHandle LowerJoinOnNamedKeys(LogicalPlan.Join join, Func<LogicalPlan, LazyFrameHandle> lower)
    {
        var (left, leftOn, leftCopies) = WithCopies(join.left, join.leftOn, "__join_left_key");
        var (right, rightOn, rightCopies) = WithCopies(join.right, join.rightOn, "__join_right_key");
        // Which keys are merged is for the keys as the plan has them to say; here, all are columns.
        var joined = lower(LogicalPlan.NewJoin(
            left, right, leftOn, rightOn, join.how, join.suffix, JoinKeyCoalescing.KeepBoth, join.nullsEqual, join.maintainOrder));
        if (join.how.IsSemi || join.how.IsAnti) return Without(joined, leftCopies);
        var merged = IrOps.CoalescedRightKeys(join.how, join.coalesce, join.leftOn, join.rightOn);
        if (merged.Length == 0) return Without(joined, [.. leftCopies, .. rightCopies]);
        var leftNames = IrOps.InferSchema(join.left).ColumnNames.ToHashSet();
        string OutputName(string name) => leftNames.Contains(name) ? name + (join.suffix.OrNull() ?? IrOps.DefaultRightSuffix) : name;
        // A full join's rows without a left one have the right one's key.
        if (join.how.IsFull)
        {
            var keys = join.leftOn.Zip(join.rightOn, static (l, r) => (Left: ((ScalarExpr.Column)l).name, Right: ((ScalarExpr.Column)r).name)).DistinctBy(static k => k.Left);
            joined = PolarsWrapper.LazyWithColumns(joined, [.. keys.Select(k => PolarsWrapper.Coalesce([PolarsWrapper.Col(k.Left), PolarsWrapper.Col(OutputName(k.Right))]))]);
        }
        return Without(joined, [.. leftCopies, .. rightCopies, .. merged.Select(OutputName)]);

        static LazyFrameHandle Without(LazyFrameHandle frame, string[] columns) =>
            columns.Length == 0 ? frame : PolarsWrapper.LazyFrameDrop(frame, PolarsWrapper.SelectorCols(columns));

        static (LogicalPlan Plan, FSharpList<ScalarExpr> Keys, string[] Copies) WithCopies(LogicalPlan plan, FSharpList<ScalarExpr> keys, string prefix)
        {
            List<Tuple<string, ScalarExpr>> copies = [];
            List<ScalarExpr> on = [];
            foreach (var (key, isShared) in keys.Zip(SharedNames(keys)))
            {
                if (!isShared)
                {
                    on.Add(key);
                    continue;
                }
                string name = $"{prefix}{copies.Count}";
                copies.Add(Tuple.Create(name, key));
                on.Add(ScalarExpr.NewColumn(name));
            }
            return (copies.Count == 0 ? plan : LogicalPlan.NewWithColumns(plan, ListModule.OfSeq(copies)), ListModule.OfSeq(on), [.. copies.Select(static c => c.Item1)]);
        }
    }

    /// <summary>
    /// The sides and keys of a join, with keys that hold decimals of one scale: Polars joins no others, and it gives a decimal
    /// literal the scale of its digits, which the IR does not see. Only such keys ask for the native types, which costs the
    /// typing of both inputs.
    /// </summary>
    private static (LazyFrameHandle Left, LazyFrameHandle Right, ExprHandle[] LeftOn, ExprHandle[] RightOn) WithDecimalKeysAligned(
        SourceBinding[] sources, LogicalPlan.Join join, LazyFrameHandle left, LazyFrameHandle right)
    {
        ExprHandle[] leftOn = LowerAll(join.leftOn), rightOn = LowerAll(join.rightOn);
        if (leftOn.Length != rightOn.Length || !DecimalKeys()) return (left, right, leftOn, rightOn);

        var (leftTypes, rightTypes) = NodeSchemas(sources, join, () => (TypesOf(left, join.leftOn), TypesOf(right, join.rightOn)));
        DataTypeHandle[] common = [.. leftTypes.Zip(rightTypes, NativeOpsApplier.CommonType)];
        return (Cast(left, join.leftOn, leftOn, leftTypes), Cast(right, join.rightOn, rightOn, rightTypes), leftOn, rightOn);

        // One side may be of a type the IR does not know: a decimal on the other tells.
        bool DecimalKeys()
        {
            var (leftSchema, rightSchema) = (IrOps.InferSchema(join.left), IrOps.InferSchema(join.right));
            return join.leftOn.Zip(join.rightOn).Any(keys => HoldsDecimal(IrOps.InferType(leftSchema, keys.First)) || HoldsDecimal(IrOps.InferType(rightSchema, keys.Second)));
        }

        static bool HoldsDecimal(LogicalType type) => type switch
        {
            LogicalType.Arrow { arrowType: Decimal128Type } => true,
            LogicalType.ListOf list => HoldsDecimal(list.element),
            LogicalType.StructOf st => st.fields.Any(static f => HoldsDecimal(f.Item2)),
            _ => false,
        };

        static DataTypeHandle[] TypesOf(LazyFrameHandle input, FSharpList<ScalarExpr> keys) =>
        [
            .. NativeOpsApplier.GetLazySchemaFields(PolarsWrapper.LazySelect(PolarsWrapper.LazyClone(input),
                [.. keys.Select(static (key, i) => PolarsWrapper.Alias(PolarsScalarLowerer.Lower(key), $"__key{i}"))])).Select(static f => f.Type),
        ];

        // A key that is a column is cast in the rows, so that the join still knows it as that column.
        LazyFrameHandle Cast(LazyFrameHandle input, FSharpList<ScalarExpr> keys, ExprHandle[] on, DataTypeHandle[] types)
        {
            List<ExprHandle> columns = [];
            foreach (var (key, i) in keys.Select(static (key, i) => (key, i)))
            {
                if (PolarsWrapper.DataTypeEq(types[i], common[i])) continue;
                if (key is ScalarExpr.Column) columns.Add(NativeOpsApplier.As(PolarsScalarLowerer.Lower(key), types[i], common[i]));
                else on[i] = NativeOpsApplier.As(on[i], types[i], common[i]);
            }
            return columns.Count == 0 ? input : PolarsWrapper.LazyWithColumns(input, [.. columns]);
        }
    }

    /// <summary>
    /// An unpivot row by row, which the engine's own is not (it gives a block of rows for each column): each row with the numbers of its
    /// cells, a list taken apart, and of each column the value of that number.
    /// </summary>
    private static LogicalPlan Exploded(LogicalPlan.Unpivot u)
    {
        const string place = "__unpivot_cell";
        int count = u.cells.Head.Item2.Length;
        ScalarExpr Number(int i) => ScalarExpr.NewLiteral(LiteralValue.NewInt32(i));
        ScalarExpr ValueOf(ScalarExpr[] values)
        {
            ScalarExpr value = values[^1];
            for (int i = values.Length - 2; i >= 0; i--) value = ScalarExpr.NewConditional(ScalarExpr.NewBinary(BinaryOp.Eq, ScalarExpr.NewColumn(place), Number(i)), values[i], value);
            return value;
        }
        ScalarExpr places = ScalarExpr.NewFunction(ScalarFunction.ListOf, ListModule.OfSeq(Enumerable.Range(0, count).Select(Number)), LogicalType.NewListOf(LogicalTypes.Int32));
        LogicalPlan numbered = LogicalPlan.NewExplode(LogicalPlan.NewWithColumns(u.input, ListModule.OfArray([Tuple.Create(place, places)])), ListModule.OfArray([place]), false, false);
        return LogicalPlan.NewProject(numbered, ListModule.OfSeq([.. u.index.Select(static name => Tuple.Create(name, ScalarExpr.NewColumn(name))),
            .. u.cells.Select(cell => Tuple.Create(cell.Item1, ValueOf([.. cell.Item2])))]));
    }

    /// <summary>
    /// A filter whose predicate may fail the query (SEMANTICS.md, Exceptional cases): the engine pushes a predicate
    /// down and merges it with the filters beneath, which would evaluate it on rows they remove. Its conjuncts that
    /// cannot fail filter first, as usual, when the others read only their own row (one reading other rows, a window
    /// or an aggregate, would see fewer of them); the others are computed as a column of the rows left, which the
    /// engine does not push below where it is computed, and the rows are filtered on that column.
    /// </summary>
    private static LazyFrameHandle LowerRaisingFilter(LazyFrameHandle input, ScalarExpr predicate)
    {
        var conjuncts = FilterShapes.conjuncts(predicate);
        var splits = !conjuncts.Any(c => ScalarExprOps.raises(c) && ScalarExprOps.dependsOnOtherRows(c));
        List<ScalarExpr> plain = splits ? [.. conjuncts.Where(c => !ScalarExprOps.raises(c))] : [];
        List<ScalarExpr> raising = splits ? [.. conjuncts.Where(ScalarExprOps.raises)] : [.. conjuncts];
        var lf = plain.Count == 0 ? input : PolarsWrapper.LazyFilter(input, PolarsScalarLowerer.Lower(Conjoined(plain)));
        var computed = PolarsWrapper.LazyWithColumns(lf, [PolarsWrapper.Alias(PolarsScalarLowerer.Lower(Conjoined(raising)), RaisingPredicateColumn)]);
        var filtered = PolarsWrapper.LazyFilter(computed, PolarsWrapper.Col(RaisingPredicateColumn));
        return PolarsWrapper.LazyFrameDrop(filtered, PolarsWrapper.SelectorCols([RaisingPredicateColumn]));

        static ScalarExpr Conjoined(List<ScalarExpr> parts) =>
            parts.Skip(1).Aggregate(parts[0], (acc, c) => ScalarExpr.NewBinary(BinaryOp.And, acc, c));
    }

    private static ExprHandle[] Aliased(IEnumerable<Tuple<string, ScalarExpr>> items) =>
        [.. items.Select(i => PolarsWrapper.Alias(PolarsScalarLowerer.Lower(i.Item2), i.Item1))];

    /// <summary>The rows of a series: Polars makes all of them at once.</summary>
    private static LazyFrameHandle LowerSeries(SeriesSource series)
    {
        return PolarsWrapper.LazySelect(CreateEmptyLazyFrame(),
        [
            PolarsWrapper.Alias(Numbers(series.First, series.Step, series.NumberType), series.Name),
            PolarsWrapper.Alias(Numbers(1, 1, LogicalTypes.Int64), series.Ordinality),
        ]);

        ExprHandle Numbers(long first, long step, LogicalType type)
        {
            // (The stop is not among the numbers: the one that would come next.)
            Int128 stop = first + (Int128)step * series.Count;
            if (stop > long.MaxValue || stop < long.MinValue) throw new NotSupportedException($"A series up to the end of BIGINT ({series.Name}) is not supported by the Polars engine.");
            using var int64 = PolarsVocabulary.ToDataTypeHandle(LogicalTypes.Int64);
            using var numberType = PolarsVocabulary.ToDataTypeHandle(type);
            return PolarsWrapper.ExprCast(PolarsWrapper.IntRange(PolarsWrapper.Lit(first), PolarsWrapper.Lit((long)stop), step, PolarsWrapper.DataTypeExprFromDataType(int64)),
                PolarsWrapper.DataTypeExprFromDataType(numberType), strict: true, wrapNumerical: false);
        }
    }

    private static ExprHandle[] LowerAll(IEnumerable<ScalarExpr> exprs) => [.. exprs.Select(PolarsScalarLowerer.Lower)];

    private static LazyFrameHandle LowerNode(SourceBinding[] sources, Dictionary<int, LazyFrameHandle> shared, LogicalPlan plan)
    {
        LazyFrameHandle Lower(LogicalPlan p) => LowerNode(sources, shared, p);
        switch (plan)
        {
            // A common subplan is lowered once and cached; every occurrence reads a clone of the cached frame, so
            // Polars computes it once. Polars' own common-subplan elimination only finds some such subplans (none
            // nested in another or in an explicit cache), so the IR states them.
            case LogicalPlan.Shared s:
            {
                if (shared.TryGetValue(s.id, out var cachedLf)) return PolarsWrapper.LazyClone(cachedLf);
                var lf = PolarsWrapper.LazyFrameCache(Lower(s.input));
                shared[s.id] = lf;
                return PolarsWrapper.LazyClone(lf);
            }

            case LogicalPlan.Scan scan:
                switch (scan.source)
                {
                    case LogicalPlanSource.Slot slot:
                        if (slot.index < 0 || slot.index >= sources.Length)
                            throw new InvalidOperationException($"[Polars.NET.Linq Bug] Scan slot {slot.index} has no source binding ({sources.Length} bound).");
                        return sources[slot.index] switch
                        {
                            SourceBinding.Table { source: PolarsTableSource pts } => PolarsWrapper.LazyClone(pts.Handle),
                            SourceBinding.Table { source: DeltaKernelSource delta } => delta.Open(),
                            SourceBinding.Table { source: SeriesSource series } => LowerSeries(series),
                            SourceBinding.Table { source: RecursiveTable recursion } => throw new NotSupportedException($"The recursive query {recursion.Name} (WITH RECURSIVE) does not run on Polars, which has no operator that repeats a plan."),
                            SourceBinding.Table other => throw new InvalidOperationException($"Unsupported table source in PolarsPhysicalLowerer: {other.source.Name}"),
                            SourceBinding.InMemory inMemory => MaterializeInMemory(inMemory.rows, inMemory.elementType, scan.schema),
                            _ => throw new ArgumentOutOfRangeException(nameof(plan)),
                        };
                    case LogicalPlanSource.SubqueryRef r:
                        throw new InvalidOperationException($"Unresolved SubqueryRef: {r.subqueryId}");
                    default:
                        return CreateEmptyLazyFrame();
                }

            case LogicalPlan.Filter f when ScalarExprOps.raises(f.predicate):
                return LowerRaisingFilter(Lower(f.input), f.predicate);
            // A filtered cross join whose order is observed; one whose order nothing observes is a plain filter over the
            // unordered join (the engine runs both as a join on the filter's conditions).
            case LogicalPlan.Filter { input: LogicalPlan.Join { how.IsCross: true, maintainOrder: true } cross } f:
                return LowerFilteredCrossJoin(Lower(cross.left), Lower(cross.right), cross, f.predicate);
            case LogicalPlan.Filter f:
                return PolarsWrapper.LazyFilter(Lower(f.input), PolarsScalarLowerer.Lower(f.predicate));

            case LogicalPlan.Project p:
            {
                var (input, projections) = p.projections.Any(x => ScalarExprOps.containsAggregation(x.Item2))
                    ? HoistSumOrNullArguments(IsComputed, p.input, p.projections)
                    : (p.input, p.projections);
                var lf = Lower(input);
                var exprs = Aliased(projections);
                // A Polars select of expressions that read no column (constants) yields a single row; a projection
                // yields one row per input row, so such constants are added as columns, which broadcast to the frame's
                // height, and then selected.
                static bool IsRowIndependent(Tuple<string, ScalarExpr> x) =>
                    ScalarExprOps.collectColumns(x.Item2).IsEmpty && !ScalarExprOps.containsAggregation(x.Item2);
                if (!projections.IsEmpty && projections.All(IsRowIndependent))
                {
                    var withConstants = PolarsWrapper.LazyWithColumns(lf, exprs);
                    return PolarsWrapper.LazySelect(withConstants, [.. projections.Select(x => PolarsWrapper.Col(x.Item1))]);
                }
                return PolarsWrapper.LazySelect(lf, exprs);
            }

            case LogicalPlan.WithColumns w:
                return PolarsWrapper.LazyWithColumns(Lower(w.input), Aliased(w.columns));

            case LogicalPlan.Join j when !j.leftOn.IsEmpty && !j.leftOn.Tail.IsEmpty && (SharedNames(j.leftOn).Contains(true) || SharedNames(j.rightOn).Contains(true)):
                return LowerJoinOnNamedKeys(j, Lower);
            case LogicalPlan.Join j:
            {
                var (left, right, leftOn, rightOn) = WithDecimalKeysAligned(sources, j, Lower(j.left), Lower(j.right));
                return PolarsWrapper.Join(
                    left,
                    right,
                    leftOn,
                    rightOn,
                    PolarsVocabulary.JoinType(j.how),
                    j.suffix.OrNull()!,
                    PlJoinValidation.ManyToMany,
                    PolarsVocabulary.JoinCoalesce(j.coalesce),
                    j.maintainOrder ? PolarsVocabulary.JoinMaintainOrder(j.how) : PlJoinMaintainOrder.None,
                    PlJoinSide.None,
                    j.nullsEqual,
                    null,
                    0UL);
            }

            case LogicalPlan.JoinAsOf { spec: var kept } withRight when kept.How.IsRight || kept.How.IsFull:
                return Lower(WithUnmatchedRight(withRight));
            case LogicalPlan.JoinAsOf { spec: var asked } unsorted when !asked.InputsInOrder || !asked.How.IsLeft:
                return Lower(OverSortedInputs(unsorted));
            case LogicalPlan.JoinAsOf a:
            {
                var (left, right, spec, added) = WithByColumns(a.left, a.right, a.spec);
                var tolerance = spec.Tolerance.OrNull();
                var joined = PolarsWrapper.JoinAsOf(
                    Lower(left),
                    Lower(right),
                    [PolarsScalarLowerer.Lower(spec.LeftOn)],
                    [PolarsScalarLowerer.Lower(spec.RightOn)],
                    spec.LeftBy.IsEmpty ? null! : LowerAll(spec.LeftBy),
                    spec.RightBy.IsEmpty ? null! : LowerAll(spec.RightBy),
                    PolarsVocabulary.AsofStrategy(spec.Strategy),
                    tolerance switch
                    {
                        AsofTolerance.Duration d => DurationFormatter.ToPolarsString(d.Item),
                        AsofTolerance.BackendText t => t.Item,
                        _ => null!,
                    },
                    tolerance is AsofTolerance.Integer i ? i.Item : null,
                    tolerance is AsofTolerance.Float fl ? fl.Item : null,
                    spec.AllowEq,
                    false,
                    spec.Suffix.OrNull()!,
                    PlJoinValidation.ManyToMany,
                    PolarsVocabulary.JoinCoalesce(JoinKeyCoalescing.KeepBoth),
                    spec.MaintainOrder ? PlJoinMaintainOrder.Left : PlJoinMaintainOrder.None,
                    PlJoinSide.None,
                    // Null on / by keys never match (the IR contract; Polars ignores the flag for as-of joins).
                    false,
                    null,
                    0UL);
                return added.Length == 0 ? joined : PolarsWrapper.LazyFrameDrop(joined, PolarsWrapper.SelectorCols(added));
            }

            case LogicalPlan.GroupBy g:
            {
                // An argument whose count its columns give is computed once by its sum, inside the grouping: computed
                // beforehand as a column, it takes the grouping off its fast path (TPC-DS Q4: 110 ms against 300).
                // Calls of a user's method over each group, once for a batch of groups.
                if (SplitGroupCallbacks(g.input, g.keys, g.aggs, g.having.OrNull(), g.maintainOrder) is { } batched) return Lower(batched);
                var schema = new Lazy<LogicalSchema>(() => IrOps.InferSchema(g.input));
                var (input, aggs) = HoistSumOrNullArguments(a => IsComputed(a) && NullsFrom(schema, a) is null, g.input, g.aggs);
                var having = g.having.OrNull();
                if (SplitSumOrNull(input, g.keys, aggs, having, g.maintainOrder) is { } split) return Lower(split);
                var lf = Lower(input);
                var havingH = having is null ? null : PolarsScalarLowerer.Lower(having);
                // Keys that read no column make one group of all rows, also of no row: without rows there is no group.
                if (g.keys.All(static k => ScalarExprOps.collectColumns(k).IsEmpty))
                {
                    var hasRows = PolarsWrapper.Gt(PolarsWrapper.Len(), PolarsWrapper.Lit(0));
                    havingH = havingH is null ? hasRows : PolarsWrapper.And(hasRows, havingH);
                }
                return PolarsWrapper.LazyGroupByAgg(lf, LowerAll(g.keys), Aliased(aggs), havingH!, g.maintainOrder);
            }

            case LogicalPlan.GroupingSets gs:
                return LowerGroupingSets(sources, shared, plan, gs);

            case LogicalPlan.Sort s:
            {
                var lf = Lower(s.input);
                // A key that reads no column is the same for every row: it orders nothing (and the engine rejects a key
                // shorter than the frame), so it is dropped; a sort left without keys keeps the rows as they are.
                var orderings = s.orderings.Where(o => !ScalarExprOps.collectColumns(o.Expr).IsEmpty || ScalarExprOps.containsAggregation(o.Expr)).ToList();
                if (orderings.Count == 0) return lf;
                // LINQ ordering is stable: rows with equal keys keep their input order, unless the configuration lets
                // ties come out in any order. Shuffled row numbers have no ties.
                bool hasTies = orderings is not [{ Expr: ScalarExpr.Function { func.IsShuffleRows: true } }];
                return PolarsWrapper.LazyFrameSort(
                    lf,
                    LowerAll(orderings.Select(o => o.Expr)),
                    [.. orderings.Select(o => o.Descending)],
                    [.. orderings.Select(o => o.NullsLast)],
                    maintainOrder: hasTies && !SamidareConfig.AllowUnstableOrdering);
            }

            case LogicalPlan.Limit l when SlicesOrderedGroups(l.input):
            {
                // Polars (0.55) pushes a slice into a group_by and then, when nothing downstream observes the order of
                // the result (an aggregate, a semi join), drops the group_by's maintain_order although the slice still
                // selects groups by it. The slice is applied as a filter on a row index instead: nothing pushes into
                // the group_by, and the index observes its order. Same window as a slice: [start, start + count) within
                // the rows, start counting from the end when the offset is negative.
                var lf = Lower(l.input);
                const string indexName = "__slice_order_idx";
                var indexed = PolarsWrapper.LazyFrameWithRowIndex(lf, indexName, 0);
                ExprHandle Start() => l.offset >= 0L ? PolarsWrapper.Lit(l.offset) : PolarsWrapper.Add(PolarsWrapper.Len(), PolarsWrapper.Lit(l.offset));
                var window = PolarsWrapper.And(
                    PolarsWrapper.GtEq(PolarsWrapper.Col(indexName), Start()),
                    PolarsWrapper.Lt(PolarsWrapper.Col(indexName), PolarsWrapper.Add(Start(), PolarsWrapper.Lit((long)l.count))));
                var sliced = PolarsWrapper.LazyFilter(indexed, window);
                return PolarsWrapper.LazyFrameDrop(sliced, PolarsWrapper.SelectorCols([indexName]));
            }

            case LogicalPlan.Limit l:
                return PolarsWrapper.LazySlice(Lower(l.input), l.offset, l.count);

            case LogicalPlan.Distinct d:
            {
                var lf = Lower(d.input);
                var selector = d.subset.OrNull() is { IsEmpty: false } columns ? PolarsWrapper.SelectorCols([.. columns]) : null;
                // In order, the row kept is at its own place: of any of equal rows, the first is (the engine's "any" says no place).
                var keep = d.maintainOrder && d.keep.IsAny ? DistinctKeep.First : d.keep;
                return PolarsWrapper.LazyUnique(lf, selector!, PolarsVocabulary.UniqueKeep(keep), maintainOrder: d.maintainOrder);
            }

            case LogicalPlan.Explode e:
                return PolarsWrapper.LazyExplode(Lower(e.input), PolarsWrapper.SelectorCols([.. e.columns]), e.emptyAsNull, e.keepNulls);

            case LogicalPlan.Unpivot u:
                return Lower(Exploded(u));

            case LogicalPlan.Union u:
            {
                var left = Lower(u.left);
                var right = Lower(u.right);
                var (leftFields, rightFields) = NodeSchemas(sources, plan, () => (NativeOpsApplier.GetLazySchemaFields(left), NativeOpsApplier.GetLazySchemaFields(right)));
                var (alignedLeft, alignedRight) = NativeOpsApplier.AlignSides(leftFields, rightFields, left, right);
                var concatenated = PolarsWrapper.LazyConcat([alignedLeft, alignedRight], PlConcatType.Vertical);
                // Without isAll, the first of equal rows (null equal to null), in order.
                return u.isAll
                    ? concatenated
                    : PolarsWrapper.LazyUnique(concatenated, null!, PolarsVocabulary.UniqueKeep(DistinctKeep.First), maintainOrder: true);
            }

            case LogicalPlan.WithRowIndex r:
            {
                // The binding takes the first number as a signed one.
                uint offset = r.offset.ToNullable() ?? 0;
                if (offset <= int.MaxValue) return PolarsWrapper.LazyFrameWithRowIndex(Lower(r.input), r.name, (int)offset);
                var numbered = PolarsWrapper.LazyFrameWithRowIndex(Lower(r.input), r.name, 0);
                return PolarsWrapper.LazyWithColumns(numbered, [PolarsWrapper.Add(PolarsWrapper.Col(r.name), PolarsWrapper.Lit(offset))]);
            }

            case LogicalPlan.Rename r:
                return PolarsWrapper.LazyRename(Lower(r.input), [.. r.existingNames], [.. r.newNames], strict: false);

            case LogicalPlan.Reverse r:
                return PolarsWrapper.LazyFrameReverse(Lower(r.input));

            case LogicalPlan.SkipLast s:
            {
                var withIndex = PolarsWrapper.LazyFrameWithRowIndex(Lower(s.input), "__row_idx", 0);
                // The rows left are counted first: an index plus the count could pass the index type's range.
                var filter = PolarsWrapper.And(
                    PolarsWrapper.Gt(PolarsWrapper.Len(), PolarsWrapper.Lit((uint)s.count)),
                    PolarsWrapper.Lt(PolarsWrapper.Col("__row_idx"), PolarsWrapper.Sub(PolarsWrapper.Len(), PolarsWrapper.Lit((uint)s.count))));
                var filtered = PolarsWrapper.LazyFilter(withIndex, filter);
                return PolarsWrapper.LazyFrameDrop(filtered, PolarsWrapper.SelectorCols(["__row_idx"]));
            }

            case LogicalPlan.HorizontalConcat h:
                return PolarsWrapper.LazyConcat([.. h.inputs.Select(Lower)], PlConcatType.Horizontal, false, true);

            case LogicalPlan.Empty:
                return CreateEmptyLazyFrame();

            default:
                throw new ArgumentOutOfRangeException(nameof(plan));
        }
    }

    private static LazyFrameHandle LowerGroupingSets(
        SourceBinding[] sources, Dictionary<int, LazyFrameHandle> shared, LogicalPlan plan, LogicalPlan.GroupingSets node)
    {
        var spec = node.spec;
        var (input, aggs) = HoistSumOrNullArguments(IsComputed, node.input, spec.Aggs);
        // Every level groups the same input: it is computed once. (An explicit cache also turns off Polars' own
        // common-subplan elimination for the whole plan, so subplans the plan reuses must be explicit too; see
        // LogicalPlan.Shared.)
        var activeLf = PolarsWrapper.LazyFrameCache(LowerNode(sources, shared, input));
        var keyAliasedHandles = Aliased(spec.KeyAliases);
        var aggHandles = Aliased(aggs);
        var outputAliasToKeyIdx = spec.KeyAliases.Select((k, i) => (k.Item1, i)).ToDictionary(p => p.Item1, p => p.i);

        // The column types every level is cast to, read from the schema of a grouping by every key (never collected):
        // a key outside a level's subset becomes a null of the key's type. A literal column takes the type of its first
        // non-null literal across the levels.
        var typeReferenceLiterals = spec.Levels
            .SelectMany(level => level.Item2.Select(kv => (Name: kv.Key, Expr: kv.Value)))
            .OrderBy(x => x.Expr is ScalarExpr.Literal { value: LiteralValue.Null } ? 1 : 0)
            .DistinctBy(x => x.Name)
            .ToDictionary(x => x.Name, x => x.Expr);
        var colTypeMap = NodeSchemas(sources, plan, () =>
        {
            ExprHandle[] referenceKeys = [.. keyAliasedHandles.Select(PolarsWrapper.CloneExpr)];
            ExprHandle[] referenceAggs = [.. aggHandles.Select(PolarsWrapper.CloneExpr)];
            var referenceGrouped = PolarsWrapper.LazyGroupByAgg(PolarsWrapper.LazyClone(activeLf), referenceKeys, referenceAggs, null!, true);
            ExprHandle[] referenceSelect =
            [
                .. spec.OutputColumns.Select(name =>
                    typeReferenceLiterals.TryGetValue(name, out var literal)
                        ? PolarsWrapper.Alias(PolarsScalarLowerer.Lower(literal), name)
                        : PolarsWrapper.Col(name)),
            ];
            return NativeOpsApplier.GetLazySchemaFields(PolarsWrapper.LazySelect(referenceGrouped, referenceSelect)).ToDictionary(f => f.Name, f => f.Type);
        });

        // With merges a level is computed from the smallest finer level, which is cached when it feeds another.
        HashSet<int>[] subsets = [.. spec.Levels.Select(level => level.Item1.ToHashSet())];
        var merges = spec.LevelMerges.OrNull();
        int?[] parents =
        [
            .. subsets.Select(subset => merges is null
                ? (int?)null
                : subsets
                    .Select((other, index) => (other, index))
                    .Where(p => p.other.IsProperSupersetOf(subset))
                    .OrderBy(p => p.other.Count).ThenBy(p => p.index)
                    .Select(p => (int?)p.index)
                    .FirstOrDefault()),
        ];
        var cachedLevels = new Dictionary<int, LazyFrameHandle>();

        LazyFrameHandle GroupLevel(int level, FSharpList<int> subsetIndices)
        {
            if (cachedLevels.TryGetValue(level, out var cached)) return PolarsWrapper.LazyClone(cached);
            LazyFrameHandle levelInput;
            ExprHandle[] keyHandles, aggregates;
            if (parents[level] is { } parent && merges is not null)
            {
                levelInput = GroupLevel(parent, spec.Levels[parent].Item1);
                keyHandles = [.. subsetIndices.Select(i => PolarsWrapper.Col(spec.KeyAliases[i].Item1))];
                aggregates = Aliased(merges);
            }
            else
            {
                levelInput = PolarsWrapper.LazyClone(activeLf);
                keyHandles = [.. subsetIndices.Select(i => PolarsWrapper.CloneExpr(keyAliasedHandles[i]))];
                aggregates = [.. aggHandles.Select(PolarsWrapper.CloneExpr)];
            }
            var grouped = subsetIndices.IsEmpty
                ? PolarsWrapper.LazyGroupByAgg(levelInput, [PolarsWrapper.Alias(PolarsWrapper.Lit(1), "__dummy_rollup_key__")], aggregates, null!, false)
                : PolarsWrapper.LazyGroupByAgg(levelInput, keyHandles, aggregates, null!, spec.MaintainOrder);
            if (parents.Contains(level))
            {
                var cachedLevel = PolarsWrapper.LazyFrameCache(grouped);
                cachedLevels[level] = cachedLevel;
                return PolarsWrapper.LazyClone(cachedLevel);
            }
            return grouped;
        }

        ExprHandle TypedNull(string name)
        {
            var dtExpr = PolarsWrapper.DataTypeExprFromDataType(colTypeMap[name]);
            return PolarsWrapper.Alias(PolarsWrapper.ExprCast(PolarsWrapper.LitNull(), dtExpr, strict: false, wrapNumerical: false), name);
        }

        LazyFrameHandle CompileLevel(int level, FSharpList<int> subsetIndices, FSharpMap<string, ScalarExpr> levelLiterals)
        {
            var grouped = GroupLevel(level, subsetIndices);
            var subsetSet = subsetIndices.ToHashSet();
            ExprHandle[] projected =
            [
                .. spec.OutputColumns.Select(name =>
                {
                    if (levelLiterals.TryGetValue(name, out var literal))
                        return literal is ScalarExpr.Literal { value: LiteralValue.Null } && colTypeMap.ContainsKey(name)
                            ? TypedNull(name)
                            : PolarsWrapper.Alias(PolarsScalarLowerer.Lower(literal), name);
                    if (outputAliasToKeyIdx.TryGetValue(name, out int keyIdx))
                        return subsetSet.Contains(keyIdx) ? PolarsWrapper.Col(name) : TypedNull(name);
                    return PolarsWrapper.Col(name);
                }),
            ];
            return PolarsWrapper.LazySelect(grouped, projected);
        }

        try
        {
            LazyFrameHandle[] levels = [.. spec.Levels.Select((level, i) => CompileLevel(i, level.Item1, level.Item2))];
            return PolarsWrapper.LazyConcat(levels, PlConcatType.Vertical, false, true);
        }
        finally
        {
            foreach (var lf in cachedLevels.Values) lf.Dispose();
        }
    }

    /// <summary>Recursively lowers a LogicalPlan into a LazyFrameHandle, reading each Scan slot from <paramref name="sources"/>.</summary>
    public static LazyFrameHandle LowerPlan(SourceBinding[] sources, LogicalPlan plan)
    {
        var shared = new Dictionary<int, LazyFrameHandle>();
        // Filter-aware sources (a table format kernel) learn which rows the plan keeps and skip what they can.
        var hinted = ScanFilterHints.apply(sources, plan);
        try
        {
            // The engine has no frames: windows are lowered in the functions it has.
            return LowerNode(hinted, shared, PlanOptimizer.ExpandWindowFrames(plan));
        }
        finally
        {
            foreach (var lf in shared.Values) lf.Dispose();
        }
    }
}
