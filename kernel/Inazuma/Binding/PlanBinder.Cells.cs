using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Expressions;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// Aggregates of the rows of one value each: which they are, and the numbers of those values.
internal sealed partial class PlanBinder
{
    /// <summary>
    /// The aggregates of one grouping that are of the rows of one value each: <c>SUM(x) FILTER (WHERE m = 1)</c>, <c>SUM(CASE WHEN m = 2 AND q = 'a' THEN x END)</c>, the same with
    /// <c>ELSE 0</c>, a PIVOT. Those that test the same expressions (<c>m</c>; <c>m</c> and <c>q</c>) are of cells (<see cref="Cell"/>) where there are two values or more:
    /// a row then finds its one state, instead of being tested for each. (Of one value alone the test is as fast, over many groups faster.)
    /// </summary>
    private sealed class CellTests
    {
        private const int FewestValues = 2;

        /// <summary>The runs of numbers a row is tested for before a value of its that may fail counts; of more the aggregates are tested each.</summary>
        private const int MostRuns = 8;

        // What a value's test calls the number of a row.
        private const string Place = "number of the cell", Value = "value of the cell";

        /// <summary>The expressions tested together and the values asked for, each with its number; the register that numbers them, once it is made.</summary>
        private sealed class Tests(ScalarExpr[] of)
        {
            public ScalarExpr[] Of => of;
            public List<LiteralValue[]> Values { get; } = [];
            public Dictionary<FSharpList<LiteralValue>, int> Numbers { get; } = [];

            /// <summary>The numbers each value is asked for by.</summary>
            public Dictionary<ScalarExpr, SortedSet<int>> AskedBy { get; } = new(new ExactExpressions());

            public int? Register { get; set; }
            public bool IsUsed { get; set; }
        }

        private readonly Bound _input;
        private readonly string _node;
        private readonly List<string> _unsupported;
        private readonly List<Tests> _tests = [];

        /// <param name="input">The rows.</param>
        /// <param name="node">What the plan calls the grouping.</param>
        /// <param name="unsupported">Where what is not supported is noted.</param>
        /// <param name="expressions">All that is worked out of its groups.</param>
        public CellTests(Bound input, string node, List<string> unsupported, ReadOnlySpan<ScalarExpr> expressions)
        {
            (_input, _node, _unsupported) = (input, node, unsupported);
            foreach (ScalarExpr e in expressions) Collect(e);
        }

        private void Collect(ScalarExpr e)
        {
            if (OfOneValue(DistinctWhere(e) is var (value, test) ? DistinctOf(value, test) : OrElse(e)?.OfCell ?? e) is var (_, _, of, equal))
            {
                if (Find(equal, add: true) is not var (tests, number)) return;
                if (!tests.AskedBy.TryGetValue(of, out SortedSet<int>? numbers)) tests.AskedBy.Add(of, numbers = []);
                numbers.Add(number);
            }
            else if (e is not (ScalarExpr.Window or ScalarExpr.Subquery))
            {
                foreach (ScalarExpr part in ScalarExprOps.children(e)) Collect(part);
            }
        }

        /// <summary>How many numberings of values aggregates are found by.</summary>
        public int Numbered => _tests.Count(static t => t.IsUsed);

        /// <summary>The aggregate as one of a cell; null, nothing noted: it is none, and bound as any other.</summary>
        public Aggregate? Aggregate(ScalarExpr e)
        {
            if (_tests.Count == 0 || OfOneValue(e) is not var (kind, distinct, value, equal) || Find(equal, add: false) is not var (tests, number) || tests.Values.Count < FewestValues) return null;
            int noted = _unsupported.Count;
            if ((tests.Register ??= _input.Expressions.Placed(tests.Of, tests.Values, _input.Scope, _node)) is var register and not ExpressionBinder.None
                && Read() is var (read, scope)
                && _input.Expressions.Aggregate((ScalarExpr.Aggregation)ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(read), distinct), scope, _node, mayBeNarrow: true) is { } ofAll)
            {
                tests.IsUsed = true;
                return ofAll with { Cell = new(register, number, tests.Values.Count) };
            }
            _unsupported.RemoveRange(noted, _unsupported.Count - noted); // (what is wrong with it is told as it is written)
            return null;

            // The value is computed for every row. One that may fail (a product of decimals, a checked cast) may do so on the rows of the cells that ask for it alone, as it would behind their tests.
            (ScalarExpr, Scope)? Read()
            {
                if (!_input.Expressions.MayFail(value, _input.Scope, _node)) return (value, _input.Scope);
                if (!tests.AskedBy.TryGetValue(value, out SortedSet<int>? numbers)) return null;
                List<(int First, int Last)> runs = [];
                foreach (int n in numbers)
                {
                    if (runs is [.., var (first, last)] && last == n - 1) runs[^1] = (first, n);
                    else runs.Add((n, n));
                }
                if (runs.Count > MostRuns) return null;
                ScalarExpr place = ScalarExpr.NewColumn(Place);
                ScalarExpr asked = runs.Select(r => ScalarExpr.NewBinary(BinaryOp.And, Compared(BinaryOp.GtEq, r.First), Compared(BinaryOp.LtEq, r.Last))).Aggregate(static (one, other) => ScalarExpr.NewBinary(BinaryOp.Or, one, other));
                Scope placed = new([.. _input.Scope.Columns, (Place, tests.Register!.Value, null)]);
                // Numbers added up or counted go to the others' cells whatever they are: nobody reads those. (To make them null costs as much as adding them.) Any other aggregate has nulls there.
                if (!(kind.IsSum || kind.IsSumOrNull || kind.IsCount && !distinct) || _input.Expressions.TypeOf(value, _input.Scope, _node) is not (IntegerType or FloatType or DoubleType or Decimal128Type)) return (WhereHolds(asked, value), placed);
                return _input.Expressions.BindWhere(value, asked, placed, _node) is var register and not ExpressionBinder.None ? (ScalarExpr.NewColumn(Value), new([(Value, register, null)])) : null;

                ScalarExpr Compared(BinaryOp op, int with) => ScalarExpr.NewBinary(op, place, ScalarExpr.NewLiteral(LiteralValue.NewInt32(with)));
            }
        }

        /// <summary>
        /// The distinct values of <c>CASE WHEN test THEN value END</c>, a null one of them, which any other row of the group has: as an expression over aggregates of a cell,
        /// each bound by <paramref name="bound"/>. (What SQL's <c>COUNT(DISTINCT x) FILTER (WHERE m = 1)</c> is made of.) Null, nothing noted: it is none of a cell.
        /// </summary>
        public ScalarExpr? Distinct(ScalarExpr e, Func<ScalarExpr, ScalarExpr> bound)
        {
            if (DistinctWhere(e) is not var (value, test) || Aggregate(DistinctOf(value, test)) is null) return null;
            // Those of the cell, and one more where only other rows are null.
            ScalarExpr values = bound(CountOf(WhereHolds(test, value))), rows = bound(CountOf(WhereHolds(test, s_one))), all = bound(s_all);
            ScalarExpr more = ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.Eq, values, rows), ScalarExpr.NewBinary(BinaryOp.Lt, values, all));
            return ScalarExpr.NewBinary(BinaryOp.Add, bound(DistinctOf(value, test)), ScalarExpr.NewConditional(more, ScalarExpr.NewLiteral(LiteralValue.NewUInt32(1)), ScalarExpr.NewLiteral(LiteralValue.NewUInt32(0))));
        }

        /// <summary>
        /// An aggregate of <c>CASE WHEN test THEN value ELSE constant END</c>, which every other row of the group adds one constant to: as an expression over aggregates of a cell and
        /// the number of the group's rows, each bound by <paramref name="bound"/>. (How a PIVOT is written by hand: <c>SUM(CASE WHEN m = 1 THEN x ELSE 0 END)</c>.) Null, nothing noted: it is none of a cell.
        /// </summary>
        public ScalarExpr? WithOthers(ScalarExpr e, Func<ScalarExpr, ScalarExpr> bound)
        {
            if (OrElse(e) is not var (ofCell, test, constant) || Aggregate(ofCell) is not { } cell) return null;
            AggKind kind = ofCell.kind;
            ScalarExpr own = bound(ofCell);
            if (kind.IsSum) return own; // (0 over no values)
            ScalarExpr rows = bound(CountOf(WhereHolds(test, s_one))), all = bound(s_all);
            if (kind.IsCount) return ScalarExpr.NewBinary(BinaryOp.Add, own, ScalarExpr.NewBinary(BinaryOp.Subtract, all, rows));
            // Without other rows it is the cell's, null where that has no value.
            ScalarExpr other = ScalarExpr.NewCast(constant, LogicalType.NewArrow(ArrowTypes.WithWideDecimals(cell.Type)), false), isNone = ScalarExpr.NewUnary(UnaryOp.IsNull, own);
            ScalarExpr isOther = kind.IsSumOrNull ? isNone : ScalarExpr.NewBinary(BinaryOp.Or, isNone, ScalarExpr.NewBinary(kind.IsMin || kind.IsMinNanLargest ? BinaryOp.Gt : BinaryOp.Lt, own, other));
            return ScalarExpr.NewConditional(ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.Lt, rows, all), isOther), other, own);
        }

        // Such an aggregate as that of the rows the condition holds for alone, the condition, and what the others have: 0 for a sum, any constant for a count, for the least and the greatest one whose order is `<`'s.
        private (ScalarExpr.Aggregation OfCell, ScalarExpr Test, ScalarExpr Constant)? OrElse(ScalarExpr e)
        {
            if (e is not ScalarExpr.Aggregation { isDistinct: false, expr.Value: var of } aggregation) return null;
            AggKind kind = aggregation.kind;
            ScalarExpr.Cast? cast = of as ScalarExpr.Cast;
            if ((cast?.expr ?? of) is not ScalarExpr.Conditional { test: var test, ifTrue: var value, ifFalse: var constant } written) return null;
            bool isTaken = kind.IsSum || kind.IsSumOrNull ? IsZero(constant) : (kind.IsCount || IsExtreme(kind)) && (IsZero(constant) || constant is ScalarExpr.Literal { value: not LiteralValue.Null });
            // (The value alone is then of another type than beside a wider constant: such a one is left as it is.)
            if (!isTaken || _input.Expressions.TypeOf(value, _input.Scope, _node) is not { } type || _input.Expressions.TypeOf(written, _input.Scope, _node) is not { } whole || !ValueTypes.Same(type, whole)) return null;
            if (IsExtreme(kind) && type is not (IntegerType or Decimal128Type or StringType or StringViewType or Date32Type)) return null;
            ScalarExpr own = WhereHolds(test, value);
            return ((ScalarExpr.Aggregation)ScalarExpr.NewAggregation(kind, FSharpOption<ScalarExpr>.Some(cast is null ? own : ScalarExpr.NewCast(own, cast.targetType, cast.isStrict)), false), test, constant);
        }

        private static bool IsZero(ScalarExpr e) => e switch
        {
            ScalarExpr.Cast { expr: var of } => IsZero(of),
            ScalarExpr.Literal { value: var value } => value switch
            {
                LiteralValue.Int8 { Item: 0 } or LiteralValue.Int16 { Item: 0 } or LiteralValue.Int32 { Item: 0 } or LiteralValue.Int64 { Item: 0 } => true,
                LiteralValue.UInt8 { Item: 0 } or LiteralValue.UInt16 { Item: 0 } or LiteralValue.UInt32 { Item: 0 } or LiteralValue.UInt64 { Item: 0 } => true,
                LiteralValue.Float32 { Item: 0 } or LiteralValue.Float64 { Item: 0 } or LiteralValue.Decimal { Item: 0 } => true,
                _ => false,
            },
            _ => false,
        };

        private static ScalarExpr CountOf(ScalarExpr of) => ScalarExpr.NewAggregation(AggKind.Count, FSharpOption<ScalarExpr>.Some(of), false);

        private static readonly ScalarExpr s_all = ScalarExpr.NewAggregation(AggKind.Len, FSharpOption<ScalarExpr>.None, false);

        private static (ScalarExpr Value, ScalarExpr Test)? DistinctWhere(ScalarExpr e) =>
            e is ScalarExpr.Aggregation { kind.IsCount: true, isDistinct: true, expr.Value: ScalarExpr.Conditional { test: var test, ifTrue: var value, ifFalse: ScalarExpr.Literal { value: LiteralValue.Null } } } ? (value, test) : null;

        // The distinct values of the rows a condition holds for.
        private static ScalarExpr DistinctOf(ScalarExpr value, ScalarExpr test) => ScalarExpr.NewAggregation(AggKind.Count,
            FSharpOption<ScalarExpr>.Some(ScalarExpr.NewFunction(ScalarFunction.Filter, ListModule.OfArray([value, test]), LogicalType.Unknown)), true);

        // The tests an aggregate's equalities are of, whatever their order, and the number of the values.
        private (Tests, int)? Find(List<(ScalarExpr Of, LiteralValue Is)> equal, bool add)
        {
            Tests? tests = _tests.Find(t => t.Of.Length == equal.Count && equal.TrueForAll(e => t.Of.Contains(e.Of)));
            if (tests is null)
            {
                if (!add) return null;
                _tests.Add(tests = new([.. equal.Select(static e => e.Of)]));
            }
            LiteralValue[] values = [.. tests.Of.Select(of => equal.Find(e => e.Of.Equals(of)).Is)];
            FSharpList<LiteralValue> key = ListModule.OfArray(values);
            if (tests.Numbers.TryGetValue(key, out int number)) return (tests, number);
            if (!add) return null;
            tests.Numbers.Add(key, tests.Values.Count);
            tests.Values.Add(values);
            return (tests, tests.Values.Count - 1);
        }

        /// <summary>An aggregate of the rows where expressions have one value each: what it is of on those rows, and the equalities. Null for any other expression.</summary>
        private static (AggKind Kind, bool Distinct, ScalarExpr Value, List<(ScalarExpr Of, LiteralValue Is)> Tests)? OfOneValue(ScalarExpr e)
        {
            if (e is not ScalarExpr.Aggregation { expr.Value: var of } aggregation) return null;
            AggKind kind = aggregation.kind;
            // (Distinct values are counted with null as one of them: of the rows a condition holds for, not of a value that is null on the others.)
            if (aggregation.isDistinct && (!kind.IsCount || Where(of) is null)) return null;
            // (Written over the rows a condition holds for, or as a value that is null on the others.)
            if (Where(of) is var (filtered, holds)) of = WhereHolds(holds, kind.IsLen ? s_one : filtered);
            else if (kind.IsLen) return null;
            if (kind.IsLen) kind = AggKind.Count;
            // (Kinds that pass over nulls, for the value is one on the rows of others; and no lists, which are made another way.)
            if (!(kind.IsCount || kind.IsSum || kind.IsSumOrNull || kind.IsMean || IsExtreme(kind) || IsOfBits(kind) || kind.IsStd || kind.IsVar || kind.IsMedian || kind.IsQuantile || kind.IsMode || kind.IsFirstNonNull || kind.IsLastNonNull)) return null;
            ScalarExpr.Cast? cast = of as ScalarExpr.Cast;
            if ((cast?.expr ?? of) is not ScalarExpr.Conditional { test: var test, ifTrue: var value, ifFalse: ScalarExpr.Literal { value: LiteralValue.Null } } || !IsOfARow(value)) return null;
            List<(ScalarExpr, LiteralValue)> tests = [];
            return Equalities(test, tests) ? (kind, aggregation.isDistinct, cast is null ? value : ScalarExpr.NewCast(value, cast.targetType, cast.isStrict), tests) : null;
        }

        private static readonly ScalarExpr s_one = ScalarExpr.NewLiteral(LiteralValue.NewInt32(1));

        // `a = 1 AND b = 'x'`, no expression twice.
        private static bool Equalities(ScalarExpr test, List<(ScalarExpr Of, LiteralValue Is)> found)
        {
            if (test is not ScalarExpr.Binary b) return false;
            if (b.op.IsAnd) return Equalities(b.left, found) && Equalities(b.right, found);
            if (!b.op.IsEq) return false;
            var (of, value) = (b.left, b.right) switch
            {
                (ScalarExpr.Literal, ScalarExpr.Literal) => (null, null),
                (var l, ScalarExpr.Literal r) => (l, r.value),
                (ScalarExpr.Literal l, var r) => (r, l.value),
                _ => ((ScalarExpr?)null, (LiteralValue?)null),
            };
            if (of is null || value is null or LiteralValue.Null || !IsOfARow(of) || found.Exists(f => f.Of.Equals(of))) return false;
            found.Add((of, value));
            return true;
        }
    }
}
