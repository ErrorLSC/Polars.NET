using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;

namespace Kaminari.Seseragi.Files.Pruning;

/// <summary>
/// Compiles a row filter of the query compiler's IR (<see cref="ScalarExpr"/>, semantics in Samidare's
/// IR/SEMANTICS.md) into a <see cref="PruneNode"/> tree that bounds the filter's outcomes on a unit from its
/// statistics. Columns are top-level names of <paramref name="columns"/>, struct fields reached through
/// <c>StructFieldByName</c>; only leaves the columns describe (<see cref="PruneColumns.Leaf"/>) are tested. Whatever is
/// not modelled becomes <see cref="UnknownNode"/>, which only makes pruning weaker. Format-neutral: Parquet row groups
/// and pages, ORC stripes and row groups, Delta and Iceberg data files are all judged by it.
/// </summary>
internal sealed class FilterCompiler(PruneColumns columns)
{
    private static readonly HashSet<int> s_noGuards = [];
    private readonly Dictionary<int, LeafDomain?> _domains = [];
    private readonly HashSet<int> _equalities = [];

    /// <summary>The leaves the filter tests for equality with a value (a Bloom filter can answer those).</summary>
    public IReadOnlyCollection<int> EqualityLeaves => _equalities;

    /// <summary>The leaves the filter reads that statistics can test (after <see cref="Compile(ScalarExpr)"/>).</summary>
    public IEnumerable<LeafDomain> Leaves => _domains.Values.OfType<LeafDomain>();

    /// <summary>The compiled filter; null when it can rule nothing out.</summary>
    public PruneNode? Compile(ScalarExpr filter)
    {
        PruneNode root = Compile(filter, s_noGuards);
        return root is UnknownNode ? null : root;
    }

    /// <param name="expr">The piece of the filter.</param>
    /// <param name="nonNaN">Leaves the enclosing conjunction keeps away from NaN.</param>
    private PruneNode Compile(ScalarExpr expr, HashSet<int> nonNaN)
    {
        switch (expr)
        {
            case ScalarExpr.Alias a:
                return Compile(a.expr, nonNaN);

            case ScalarExpr.Binary b when b.op.IsAnd:
                return And([.. FilterShapes.conjuncts(expr)], nonNaN);

            case ScalarExpr.Binary b when b.op.IsOr:
                return new OrNode([.. FilterShapes.disjuncts(expr).Select(e => Compile(e, nonNaN))]);

            case ScalarExpr.Binary b when b.op.IsStartsWith:
            {
                if (Resolve(b.left) is not { Kind: DomainKind.Bytes } domain || b.right is not ScalarExpr.Literal prefix) return UnknownNode.Instance;
                if (prefix.value is LiteralValue.Null) return new ConstantNode(Outcomes.Null);
                return domain.TryConvert(prefix.value, out Bound bytes) ? new LeafNode(domain, LeafTest.StartsWith, bytes, false) : UnknownNode.Instance;
            }

            case ScalarExpr.Binary b:
                return Comparison(b.op, b.left, b.right, nonNaN);

            case ScalarExpr.Unary u when u.op.IsNot:
                return Compile(u.expr, nonNaN) is var inner && inner is UnknownNode ? inner : new NotNode(inner);

            case ScalarExpr.Unary u when u.op.IsIsNull || u.op.IsIsNotNull || u.op.IsIsNan:
            {
                // Whether a predicate is null (as a row-level change asks of the rows it keeps: NOT p OR p IS NULL).
                if (Resolve(u.expr) is not LeafDomain domain)
                    return !u.op.IsIsNan && Compile(u.expr, nonNaN) is var predicate && predicate is not UnknownNode
                        ? new NullTestNode(predicate, u.op.IsIsNull)
                        : UnknownNode.Instance;
                if (u.op.IsIsNan && domain.Kind != DomainKind.Floating) return UnknownNode.Instance;
                LeafTest test = u.op.IsIsNull ? LeafTest.IsNull : u.op.IsIsNotNull ? LeafTest.IsNotNull : LeafTest.IsNan;
                return new LeafNode(domain, test, default, nonNaN.Contains(domain.Leaf));
            }

            case ScalarExpr.Column when Resolve(expr) is { Shape: LiteralShape.Boolean } boolean:
                return new LeafNode(boolean, LeafTest.Eq, new Bound(Integer: 1), excludeNaN: false);

            case ScalarExpr.Literal { value: LiteralValue.Bool b }:
                return new ConstantNode(b.Item ? Outcomes.True : Outcomes.False);

            case ScalarExpr.Literal { value: LiteralValue.Null }:
                return new ConstantNode(Outcomes.Null);

            case ScalarExpr.InList list when list.source is InListSource.Literals literals:
                return InList(list.expr, literals.Item, list.negated, list.nullsEqual, nonNaN);

            case ScalarExpr.Coalesce c when c.exprs.Length == 2 && c.exprs.Tail.Head is ScalarExpr.Literal fallback:
            {
                Outcomes? outcome = fallback.value switch
                {
                    LiteralValue.Bool b => b.Item ? Outcomes.True : Outcomes.False,
                    LiteralValue.Null => Outcomes.Null,
                    _ => null,
                };
                return outcome is Outcomes o ? new CoalesceNode(Compile(c.exprs.Head, nonNaN), o) : UnknownNode.Instance;
            }

            default:
                return UnknownNode.Instance;
        }
    }

    private AndNode And(List<ScalarExpr> conjuncts, HashSet<int> outer)
    {
        // A NaN guard (x <= +inf, NOT isnan(x)) makes every row the conjunction keeps a number or null at x, so
        // the other conjuncts need not consider NaN there (the C# front end guards >, >= and != this way).
        HashSet<int> nonNaN = outer;
        foreach (ScalarExpr conjunct in conjuncts)
        {
            if (NaNGuardLeaf(conjunct) is int leaf)
            {
                if (ReferenceEquals(nonNaN, outer)) nonNaN = [.. outer];
                nonNaN.Add(leaf);
            }
        }
        return new AndNode([.. conjuncts.Select(c => Compile(c, nonNaN))]);
    }

    private PruneNode Comparison(BinaryOp op, ScalarExpr left, ScalarExpr right, HashSet<int> nonNaN)
    {
        LeafTest? test = op switch
        {
            _ when op.IsEq => LeafTest.Eq,
            _ when op.IsNotEq => LeafTest.NotEq,
            _ when op.IsLt => LeafTest.Lt,
            _ when op.IsLtEq => LeafTest.LtEq,
            _ when op.IsGt => LeafTest.Gt,
            _ when op.IsGtEq => LeafTest.GtEq,
            _ when op.IsEqMissing || op.IsNotEqMissing => LeafTest.EqMissing,
            _ => null,
        };
        if (test is not LeafTest t) return UnknownNode.Instance;
        if (!TrySplit(left, right, out LeafDomain? domain, out LiteralValue? literal, out bool flipped)) return ExpressionComparison(op, left, right, nonNaN);
        bool excludeNaN = nonNaN.Contains(domain!.Leaf);

        if (t == LeafTest.EqMissing)
        {
            PruneNode eq = literal is LiteralValue.Null
                ? new LeafNode(domain, LeafTest.EqMissingNull, default, excludeNaN)
                : domain.TryConvert(literal!, out Bound b) ? EqualityNode(domain, LeafTest.EqMissing, b, excludeNaN) : UnknownNode.Instance;
            return op.IsNotEqMissing && eq is not UnknownNode ? new NotNode(eq) : eq;
        }
        // A comparison with null is null on every row.
        if (literal is LiteralValue.Null) return new ConstantNode(Outcomes.Null);
        if (!domain.TryConvert(literal!, out Bound bound)) return UnknownNode.Instance;
        if (flipped)
        {
            t = t switch
            {
                LeafTest.Lt => LeafTest.Gt,
                LeafTest.LtEq => LeafTest.GtEq,
                LeafTest.Gt => LeafTest.Lt,
                LeafTest.GtEq => LeafTest.LtEq,
                _ => t,
            };
        }
        if (t == LeafTest.Eq) _equalities.Add(domain.Leaf);
        return new LeafNode(domain, t, bound, excludeNaN);
    }

    /// <summary>
    /// A comparison of computed values: integer arithmetic (interval arithmetic on the leaves' bounds, see
    /// <see cref="IntegerRange"/>) with a literal or another such value, or two floating or string leaves.
    /// </summary>
    private PruneNode ExpressionComparison(BinaryOp op, ScalarExpr left, ScalarExpr right, HashSet<int> nonNaN)
    {
        (LeafTest test, bool nullsEqual, bool negated) = op switch
        {
            _ when op.IsEq => (LeafTest.Eq, false, false),
            _ when op.IsNotEq => (LeafTest.NotEq, false, false),
            _ when op.IsLt => (LeafTest.Lt, false, false),
            _ when op.IsLtEq => (LeafTest.LtEq, false, false),
            _ when op.IsGt => (LeafTest.Gt, false, false),
            _ when op.IsGtEq => (LeafTest.GtEq, false, false),
            _ when op.IsEqMissing => (LeafTest.Eq, true, false),
            _ => (LeafTest.Eq, true, true), // NotEqMissing
        };
        PruneNode? node = null;
        if (Leaf(left) is { Kind: DomainKind.Floating or DomainKind.Bytes } l && Leaf(right) is { } r && r.Kind == l.Kind)
        {
            node = new LeafPairNode(l, test, r, nullsEqual, nonNaN.Contains(l.Leaf) && nonNaN.Contains(r.Leaf));
        }
        else
        {
            IntegerRange? a = Range(left), b = Range(right);
            if (a is null && left is ScalarExpr.Literal ll && b is { Key: "int" }) a = Compared(ll.value);
            if (b is null && right is ScalarExpr.Literal rl && a is { Key: "int" }) b = Compared(rl.value);
            if (a is not null && b is not null && a.Key == b.Key) node = new RangeCompareNode(a, test, b, nullsEqual);
        }
        return node is null ? UnknownNode.Instance : negated ? new NotNode(node) : node;

        // A literal compared with an integer value, by its value.
        static IntegerRange? Compared(LiteralValue literal) =>
            LiteralConversion.tryConvert(ValueDomain.WideInteger, literal) is { Value: StoredLiteral.Integer { half: false } i } ? new ConstantRange(i.value, "int", null) : null;
    }

    /// <summary>The leaf an expression names directly (no cast).</summary>
    private LeafDomain? Leaf(ScalarExpr expr) => expr is ScalarExpr.Alias a ? Leaf(a.expr) : Node(expr) is { IsLeaf: true } node ? Domain(node.Leaf) : null;

    /// <summary>
    /// The range of an integer-valued expression (SEMANTICS.md, Arithmetic: operands of one type, a literal of that
    /// type; the engine's integer Divide is not modelled), or null.
    /// </summary>
    private IntegerRange? Range(ScalarExpr expr)
    {
        switch (expr)
        {
            case ScalarExpr.Alias a:
                return Range(a.expr);
            case ScalarExpr.Literal:
                return null;
            case ScalarExpr.Cast c when c.targetType is Samidare.IR.LogicalType.Arrow target && IntegerRange.Limits(target.arrowType) is not null:
                return Range(c.expr) is { Key: "int", Type: { } source } inner && (!c.isStrict || FilterShapes.castKeepsValues(source, target.arrowType))
                    ? new CastRange(inner, target.arrowType)
                    : null;
            case ScalarExpr.Unary u when u.op.IsNegate:
                return Range(u.expr) is { Key: "int", Type: Int8Type or Int16Type or Int32Type or Int64Type } negated ? new NegateRange(negated) : null;
            case ScalarExpr.Binary b:
            {
                Kaminari.Sazanami.Expressions.ArithmeticOp? op = b.op switch
                {
                    _ when b.op.IsAdd => Kaminari.Sazanami.Expressions.ArithmeticOp.Add,
                    _ when b.op.IsSubtract => Kaminari.Sazanami.Expressions.ArithmeticOp.Subtract,
                    _ when b.op.IsMultiply => Kaminari.Sazanami.Expressions.ArithmeticOp.Multiply,
                    _ when b.op.IsTruncatedDivide => Kaminari.Sazanami.Expressions.ArithmeticOp.Divide,
                    _ when b.op.IsModulo => Kaminari.Sazanami.Expressions.ArithmeticOp.Remainder,
                    _ => null,
                };
                if (op is not { } arithmetic) return null;
                IntegerRange? l = Range(b.left), r = Range(b.right);
                if (l is null && b.left is ScalarExpr.Literal ll && r is { Key: "int", Type: { } rt }) l = Operand(ll.value, rt);
                if (r is null && b.right is ScalarExpr.Literal rl && l is { Key: "int", Type: { } lt }) r = Operand(rl.value, lt);
                if (l is not { Key: "int", Type: { } type } || r is not { Key: "int", Type: { } other } || type.TypeId != other.TypeId) return null;
                return new ArithmeticRange(arithmetic, l, r, type);
            }
            default:
            {
                if (Node(expr) is not { IsLeaf: true } node || Domain(node.Leaf) is not { Kind: DomainKind.Integer } domain) return null;
                return domain.Shape switch
                {
                    LiteralShape.Integer => new LeafRange(domain, "int", domain.Type),
                    LiteralShape.Boolean => new LeafRange(domain, "bool", null),
                    LiteralShape.Date => new LeafRange(domain, "date", null),
                    LiteralShape.Decimal => new LeafRange(domain, $"decimal:{domain.Scale}", null),
                    LiteralShape.Time => new LeafRange(domain, $"time:{domain.Unit}", null),
                    LiteralShape.Timestamp => new LeafRange(domain, $"timestamp:{domain.Unit}", null),
                    LiteralShape.TimestampUtc => new LeafRange(domain, $"timestamp-utc:{domain.Unit}", null),
                    _ => null,
                };
            }
        }

        // An operand literal: of the arithmetic's type exactly (no promotion).
        static IntegerRange? Operand(LiteralValue literal, Apache.Arrow.Types.IArrowType type) =>
            literal.DataType.Equals(Samidare.IR.LogicalType.NewArrow(type))
            && LiteralConversion.tryConvert(ValueDomain.WideInteger, literal) is { Value: StoredLiteral.Integer { half: false } i }
                ? new ConstantRange(i.value, "int", type)
                : null;
    }

    private IntegerListNode ListNode(LeafDomain domain, Int128[] values)
    {
        bool blooms = values.Length <= IntegerListNode.MostForBlooms;
        if (blooms) _equalities.Add(domain.Leaf);
        return new(domain, values, blooms);
    }

    private LeafNode EqualityNode(LeafDomain domain, LeafTest test, Bound bound, bool excludeNaN)
    {
        _equalities.Add(domain.Leaf);
        return new LeafNode(domain, test, bound, excludeNaN);
    }

    /// <summary>
    /// <c>x IN (values)</c>. Without <paramref name="nullsEqual"/> (SQL): null on a null x, and on a miss when the
    /// list holds null. With it (.NET Contains): a null x is in a list holding null; never null.
    /// </summary>
    private PruneNode InList(ScalarExpr target, FSharpList<LiteralValue> values, bool negated, bool nullsEqual, HashSet<int> nonNaN)
    {
        if (Resolve(target) is not LeafDomain domain) return UnknownNode.Instance;
        bool excludeNaN = nonNaN.Contains(domain.Leaf), hasNull = false;
        List<Bound> bounds = [];
        foreach (LiteralValue value in values)
        {
            if (value is LiteralValue.Null) { hasNull = true; continue; }
            if (!domain.TryConvert(value, out Bound bound)) return UnknownNode.Instance;
            bounds.Add(bound);
        }
        // (A literal between two whole numbers equals none.)
        Int128[] whole = domain.Kind == DomainKind.Integer ? [.. bounds.Where(static b => !b.Half).Select(static b => b.Integer).Distinct().Order()] : [];
        // No value is in an empty list: false on values, yet null on a null x, as every comparison is.
        PruneNode any = whole.Length > 1 ? ListNode(domain, whole)
            : bounds.Count > 0 ? new OrNode([.. bounds.Select(bound => EqualityNode(domain, LeafTest.Eq, bound, excludeNaN))])
            : new AndNode([new LeafNode(domain, LeafTest.IsNull, default, excludeNaN), new ConstantNode(Outcomes.Null)]);
        PruneNode inList = (nullsEqual, hasNull) switch
        {
            (false, false) => any,
            (false, true) => new OrNode([any, new ConstantNode(Outcomes.Null)]),
            (true, false) => new CoalesceNode(any, Outcomes.False),
            (true, true) => new OrNode([new CoalesceNode(any, Outcomes.False), new LeafNode(domain, LeafTest.EqMissingNull, default, excludeNaN)]),
        };
        return negated ? new NotNode(inList) : inList;
    }

    /// <summary>The floating leaf a conjunct keeps away from NaN (one of the front end's NaN guards).</summary>
    private int? NaNGuardLeaf(ScalarExpr conjunct) =>
        FilterShapes.tryNaNGuardOperand(conjunct) is { } operand && Resolve(operand.Value) is { Kind: DomainKind.Floating } leaf ? leaf.Leaf : null;

    /// <summary>Splits a comparison into its leaf and literal; <paramref name="flipped"/> when the literal is on the left.</summary>
    private bool TrySplit(ScalarExpr left, ScalarExpr right, out LeafDomain? domain, out LiteralValue? literal, out bool flipped)
    {
        (domain, literal, flipped) = (null, null, false);
        if (right is ScalarExpr.Literal rl && Resolve(left) is LeafDomain l) (domain, literal) = (l, rl.value);
        else if (left is ScalarExpr.Literal ll && Resolve(right) is LeafDomain r) (domain, literal, flipped) = (r, ll.value, true);
        return domain is not null;
    }

    /// <summary>
    /// The leaf an expression reads, seeing through casts that keep the order of every value (to the same type, to
    /// <see cref="FilterShapes.castComparesAlike"/>); null when it is no testable leaf.
    /// </summary>
    private LeafDomain? Resolve(ScalarExpr expr)
    {
        switch (expr)
        {
            case ScalarExpr.Cast cast:
            {
                if (Node(cast.expr) is not { IsLeaf: true } leaf || Domain(leaf.Leaf) is not LeafDomain domain) return null;
                return cast.targetType is Samidare.IR.LogicalType.Arrow target && FilterShapes.castComparesAlike(domain.Type, target.arrowType) ? domain : null;
            }
            default:
                return Node(expr) is { IsLeaf: true } node ? Domain(node.Leaf) : null;
        }
    }

    /// <summary>The column or struct field an expression names.</summary>
    private PruneColumn? Node(ScalarExpr expr) => expr switch
    {
        ScalarExpr.Column c => columns.Find(null, c.name),
        ScalarExpr.Function f when f.func.IsStructFieldByName && f.args.Length == 2
                                   && f.args.Tail.Head is ScalarExpr.Literal { value: LiteralValue.String name }
                                   && Node(f.args.Head) is { IsLeaf: false } parent => columns.Find(parent, name.Item),
        _ => null,
    };

    private LeafDomain? Domain(int leaf)
    {
        if (!_domains.TryGetValue(leaf, out LeafDomain? domain))
        {
            domain = columns.Leaf(leaf) is { } column ? LeafDomain.Create(leaf, column) : null;
            _domains[leaf] = domain;
        }
        return domain;
    }
}
