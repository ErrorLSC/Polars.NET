using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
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
    /// An aggregate over the columns of <paramref name="scope"/>; null when it is not supported (noted, as <paramref name="whole"/> where that is given).
    /// A list may be of the rows <paramref name="where"/> is true for alone, and in the order of the keys <paramref name="by"/>.
    /// </summary>
    public Aggregate? Aggregate(ScalarExpr.Aggregation e, Scope scope, string node, ScalarExpr? whole = null, ScalarExpr? where = null, ReadOnlySpan<SortOrder> by = default)
    {
        // The keys a list's values are put in order by: what rows are sorted by.
        List<ListKey> keys = [];
        foreach (SortOrder order in by)
        {
            int key = Bind(order.Expr, scope, node);
            if (key == None || !CanBeKey(key, node)) return null;
            if (!e.kind.IsList)
            {
                Note($"{node}: {ExactExpressions.Text(whole ?? e)}");
                return null;
            }
            // (Values that are all null are in no order.)
            if (TypeOf(key) is not NullType) keys.Add(new(key, PlanBinder.ResultType(ValueTypes.ValueType(TypeOf(key))), new(order.Descending, !order.NullsLast)));
        }
        // The condition whose rows alone a list is of.
        int keep = None;
        if (where is not null)
        {
            keep = Bind(where, scope, node);
            if (keep == None) return null;
            if (!e.kind.IsList || TypeOf(keep) is not (BooleanType or NullType))
            {
                Note($"{node}: {ExactExpressions.Text(whole ?? e)}");
                return null;
            }
        }
        int input = None;
        if (!e.kind.IsLen)
        {
            input = Bind(e.expr.Value, scope, node);
            if (input == None) return null;
        }
        // The least and the greatest value are those of the distinct ones.
        bool distinct = e.isDistinct && !(e.kind.IsMin || e.kind.IsMax || e.kind.IsMinNanLargest || e.kind.IsMaxNanLargest);
        ScalarExpr over = ScalarExpr.NewAggregation(e.kind, input == None ? FSharpOption<ScalarExpr>.None : FSharpOption<ScalarExpr>.Some(Name(input)), distinct);
        IArrowType from = input == None ? NullType.Default : TypeOf(input);
        // A group's list is of the values as the blocks hold them (strings as views), whatever the plan says its items are.
        IArrowType? type = !e.kind.IsList ? TypeOf(over) : StorageTypes.Carried(from) is null ? null : new ListType(PlanBinder.ResultType(ValueTypes.ValueType(from)));
        if (distinct && !(e.kind.IsCount && StorageTypes.TryOf(from) is not null) || !Aggregates(e.kind, from) || type is null)
        {
            if (whole is null) Refuse(over, node);
            else Note($"{node}: {ExactExpressions.Text(whole)}");
            return null;
        }
        return new(e.kind, input, from, input == None ? 0 : _registers[input].Digits, type, whole ?? Shown(over)) { Distinct = distinct, Keep = keep, By = [.. keys] };
    }

    private static bool Aggregates(AggKind kind, IArrowType type)
    {
        // Nothing of lists, maps and structs yet: not their count either, which reads their blocks as values.
        if (kind.IsLen || kind.IsCount) return kind.IsLen || StorageTypes.TryOf(type) is not null;
        // The values of a group as a list: whatever a block holds.
        if (kind.IsList) return StorageTypes.Carried(type) is not null;
        bool isNumber = type is IntegerType or HalfFloatType or FloatType or DoubleType;
        if (kind.IsMean || kind.IsStd || kind.IsVar || kind.IsMedian) return isNumber;
        // The value a fraction of the way through the others: between two of them, of doubles, or one of them (the other ways to pick are not the engine's).
        if (kind is AggKind.Quantile { prob: var fraction, interpolation: var method })
            return fraction is >= 0 and <= 1 && (method.IsLinear ? type is DoubleType : method.IsEquiprobable && (isNumber || type is Decimal128Type));
        if (kind.IsSum || kind.IsSumOrNull) return isNumber || type is BooleanType or Decimal128Type or DurationType;
        if (kind.IsFirst || kind.IsLast || kind.IsFirstNonNull || kind.IsLastNonNull) return StorageTypes.TryOf(type) is not null;
        return (kind.IsMin || kind.IsMax || kind.IsMinNanLargest || kind.IsMaxNanLargest) && StorageTypes.TryOf(type) is not (null or StorageType.Null);
    }

    /// <summary>A register for what an aggregate of the stage before gives.</summary>
    public int Column(Aggregate aggregate) => Add(aggregate.Type, aggregate.Shown, null,
        aggregate.Kind.IsSum || aggregate.Kind.IsSumOrNull ? Math.Min(DecimalMath.MaxDigits, aggregate.Digits + SumDigits) : aggregate.Digits);

    /// <summary>A register for the values of a register of the stage before.</summary>
    public int Column(ExpressionBinder before, int register)
    {
        Register r = before._registers[register];
        return Add(r.Type, r.Shown, null, r.Digits);
    }

    /// <summary>The same for a column that comes from two pipelines, as <paramref name="type"/>, which holds the values of both.</summary>
    public int Column(ExpressionBinder one, int register, ExpressionBinder other, int second, IArrowType type)
    {
        Register a = one._registers[register], b = other._registers[second];
        return Add(type, a.Shown, null, Math.Max(a.Digits, b.Digits));
    }
}
