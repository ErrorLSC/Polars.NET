// The LINQ provider builds generic code at run time (series of element types known only then, user functions'
// return types): its public entry points carry RequiresDynamicCode / RequiresUnreferencedCode, so the analyzer's
// warnings inside it are silenced here.
#pragma warning disable IL2026, IL2060, IL2067, IL2070, IL2072, IL2075, IL2080, IL2087, IL2090, IL2091, IL3050, IL3051

using System.Collections;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Kernels;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Data.Udf;
using Kaminari.Sazanami.Marshalling;
using Microsoft.FSharp.Collections;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Linq.Backend;

/// <summary>Lowers pure symbolic ScalarExpr AST nodes to unmanaged Polars ExprHandle pointers.</summary>
internal static class PolarsScalarLowerer
{
    /// <summary>
    /// Converts an in-memory collection (array or IEnumerable) into a native SeriesHandle. Conversion errors propagate
    /// with their original message instead of being reduced to a generic failure.
    /// </summary>
    public static SeriesHandle CreateSeriesHandle(string name, object? value)
    {
        SeriesHandle Checked(SeriesHandle? h) =>
            h is null || h.IsInvalid
                ? throw new InvalidOperationException($"Converting a {value!.GetType().Name} to a Polars Series produced no series.")
                : h;

        switch (value)
        {
            case System.Array array:
                return Checked(SeriesFactory.Create(name, array));
            case IEnumerable seq and not string:
                var elementType = ClrTypeHelper.TryGetEnumerableElementType(seq.GetType()) ?? typeof(object);
                var createGeneric = typeof(SeriesFactory)
                    .GetMethod(nameof(SeriesFactory.CreateGenericType), BindingFlags.Public | BindingFlags.Static)!
                    .MakeGenericMethod(elementType);
                try
                {
                    return Checked((SeriesHandle?)createGeneric.Invoke(null, [name, seq]));
                }
                catch (TargetInvocationException e) when (e.InnerException is not null)
                {
                    ExceptionDispatchInfo.Capture(e.InnerException).Throw();
                    throw;
                }
            case null:
                throw new ArgumentException("Cannot convert null to a Polars Series.", nameof(value));
            default:
                throw new ArgumentException($"Cannot convert a {value.GetType().Name} to a Polars Series.", nameof(value));
        }
    }

    /// <summary>Materializes a symbolic JsonDataType into a native Polars DataTypeHandle.</summary>
    public static DataTypeHandle LowerJsonDataType(JsonDataType dt) => dt switch
    {
        JsonDataType.Primitive p => PolarsVocabulary.ToDataTypeHandle(p.primitiveType),
        JsonDataType.List l => PolarsWrapper.NewListType(LowerJsonDataType(l.element)),
        JsonDataType.Struct s => PolarsWrapper.NewStructType([.. s.fields.Select(f => f.Item1)], [.. s.fields.Select(f => LowerJsonDataType(f.Item2))]),
        _ => throw new ArgumentOutOfRangeException(nameof(dt)),
    };

    /// <summary>Infers the JSON decode schema for a .NET type and materializes it into a native DataTypeHandle; null when it has none.</summary>
    public static DataTypeHandle? InferPolarsJsonDataType(Type t) =>
        IrOps.TryInferJsonType(t) is { } json ? LowerJsonDataType(json) : null;

    /// <summary>
    /// Strongly-typed zero-boxing conversion from LiteralValue to Polars ExprHandle. The engine's number literals have no
    /// type of their own: they take that of the column beside them, and where there is none (both branches of a
    /// conditional, a constant column) become Int32 or Float64. One of another type is given it by a cast, which the
    /// optimizer folds into a typed literal.
    /// </summary>
    public static ExprHandle LowerLiteral(LiteralValue value)
    {
        switch (value)
        {
            // A typed null keeps its type, so operators (negation, not, a filter) accept it.
            case LiteralValue.Null n when !n.Item.Equals(LogicalType.Unknown) && !n.Item.Equals(LogicalTypes.Null):
                var dt = PolarsVocabulary.ToDataTypeHandle(n.Item);
                return PolarsWrapper.ExprCast(PolarsWrapper.LitNull(), PolarsWrapper.DataTypeExprFromDataType(dt), strict: false, wrapNumerical: false);
            case LiteralValue.Null:
                return PolarsWrapper.LitNull();
            case LiteralValue.Bool v: return PolarsWrapper.Lit(v.Item);
            case LiteralValue.Int8 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.Int8);
            case LiteralValue.Int16 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.Int16);
            case LiteralValue.Int32 v: return PolarsWrapper.Lit(v.Item);
            case LiteralValue.Int64 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.Int64);
            case LiteralValue.UInt8 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.UInt8);
            case LiteralValue.UInt16 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.UInt16);
            case LiteralValue.UInt32 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.UInt32);
            case LiteralValue.UInt64 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.UInt64);
            case LiteralValue.Float16 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.Float16);
            case LiteralValue.Float32 v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.Float32);
            case LiteralValue.Float64 v: return PolarsWrapper.Lit(v.Item);
            case LiteralValue.Decimal v: return PolarsWrapper.Lit(v.Item);
            case LiteralValue.String v: return PolarsWrapper.Lit(v.Item);
            case LiteralValue.Date v: return PolarsWrapper.Lit(v.Item);
            case LiteralValue.DateTime v: return PolarsWrapper.Lit(v.Item);
            case LiteralValue.DateTimeOffset v: return Typed(PolarsWrapper.Lit(v.Item), LogicalTypes.DatetimeUtc);
            case LiteralValue.TimeSpan v: return PolarsWrapper.Lit(v.Item);
            case LiteralValue.TimeOnly v: return PolarsWrapper.Lit(v.Item);
            // A Guid's bytes in .NET order, as its columns hold them; there is no binary literal, but the engine folds this.
            case LiteralValue.Guid v:
                Span<byte> bytes = stackalloc byte[16];
                v.Item.TryWriteBytes(bytes);
                return PolarsWrapper.StrHexDecode(PolarsWrapper.Lit(Convert.ToHexString(bytes)), strict: true);
            // A typed null filtered to no rows and imploded: one empty list, a scalar that broadcasts.
            case LiteralValue.EmptyList e:
                var none = LowerLiteral(LiteralValue.NewNull(e.element));
                return PolarsWrapper.Implode(PolarsWrapper.Filter(none, PolarsWrapper.Lit(false)), maintainOrder: true);
            default:
                throw new ArgumentOutOfRangeException(nameof(value));
        }

        static ExprHandle Typed(ExprHandle literal, LogicalType type)
        {
            using var dt = PolarsVocabulary.ToDataTypeHandle(type);
            return PolarsWrapper.ExprCast(literal, PolarsWrapper.DataTypeExprFromDataType(dt), strict: true, wrapNumerical: false);
        }
    }

    /// <summary>
    /// Literals of one CLR kind (strings or integers, …) as a typed array (a Series of them), or null for another value
    /// (null, a decimal, kinds mixed).
    /// </summary>
    private static System.Array? TryLiteralArray(FSharpList<LiteralValue> values)
    {
        var boxed = new object[values.Length];
        int i = 0;
        foreach (var value in values)
        {
            object? item = value switch
            {
                LiteralValue.String v => v.Item,
                LiteralValue.Int8 v => v.Item,
                LiteralValue.Int16 v => v.Item,
                LiteralValue.Int32 v => v.Item,
                LiteralValue.Int64 v => v.Item,
                LiteralValue.UInt8 v => v.Item,
                LiteralValue.UInt16 v => v.Item,
                LiteralValue.UInt32 v => v.Item,
                LiteralValue.UInt64 v => v.Item,
                LiteralValue.Float32 v => v.Item,
                LiteralValue.Float64 v => v.Item,
                LiteralValue.Bool v => v.Item,
                LiteralValue.Date v => v.Item,
                _ => null,
            };
            if (item is null) return null;
            boxed[i++] = item;
        }
        var elementType = boxed.Length > 0 ? boxed[0].GetType() : typeof(string);
        if (boxed.Any(v => v.GetType() != elementType)) return null;
        var array = System.Array.CreateInstance(elementType, boxed.Length);
        for (int j = 0; j < boxed.Length; j++) array.SetValue(boxed[j], j);
        return array;
    }

    private static System.Array LiteralArray(FSharpList<LiteralValue> values) =>
        TryLiteralArray(values) ?? throw new InvalidOperationException($"[Polars.NET.Linq Bug] Unsupported literals in a value list: {values}");

    /// <summary>A SortOrder as (ExprHandle, isDescending, nullsLast).</summary>
    public static (ExprHandle Expr, bool Descending, bool NullsLast) LowerSortOrder(SortOrder order) =>
        (Lower(order.Expr), order.Descending, order.NullsLast);

    /// <summary>The strftime pattern that reads text by a .NET custom format (a one-letter one is a standard format).</summary>
    private static string ParseFormat(string format) =>
        (format.Length > 1 ? PolarsDateText.TryStrftime(format, "") : null) ?? DateTimeFormatHelper.ToChronoFormat(format)!;

    /// <summary>An item of a .NET string concatenation, which reads a null as the empty string.</summary>
    public static ExprHandle LowerConcatItem(ScalarExpr item) =>
        Lower(ScalarExpr.NewCoalesce(IrList.Of(
            ScalarExpr.NewCast(item, LogicalTypes.String, false),
            ScalarExpr.NewLiteral(LiteralValue.NewString("")))));

    private static ExprHandle[] LowerAll(IEnumerable<ScalarExpr> exprs) => [.. exprs.Select(Lower)];

    /// <summary>
    /// The argument of an aggregate, of a sequence function (a filter, a slice, a list, …), a shift or a cumulative function, which the IR reads as a value
    /// per row (SEMANTICS.md, Aggregates read a value per row). The engine keeps an expression that reads no column one
    /// value long, so such a one is repeated to the length of its context: the group, the window's partition, the frame.
    /// </summary>
    private static ExprHandle LowerPerRow(ScalarExpr expr)
    {
        return ScalarExprOps.collectColumns(expr).IsEmpty && !ScalarExprOps.dependsOnOtherRows(expr) && !HoldsSequence(expr)
            ? PolarsWrapper.ExprRepeat(Lower(expr), PolarsWrapper.Len())
            : Lower(expr);

        // A slice or a sort has its own length; its own argument was repeated.
        static bool HoldsSequence(ScalarExpr expr) =>
            expr is ScalarExpr.Slice or ScalarExpr.SortBy || ScalarExprOps.children(expr).Any(HoldsSequence);
    }

    /// <summary>Lowers a ScalarExpr recursively to an ExprHandle.</summary>
    public static ExprHandle Lower(ScalarExpr expr)
    {
        switch (expr)
        {
            case ScalarExpr.Column c when ScalarExprOps.ElementOf(c.name) > 0:
                throw new NotSupportedException("A lambda over a list's items that reads the item of a lambda around it is not supported by the Polars engine: unnest the outer list (SelectMany) and group its rows again.");
            case ScalarExpr.Column c:
                return PolarsWrapper.Col(c.name);

            // .NET `%` and integer `/` truncate toward zero (the engine floors): one-pass shim kernels.
            case ScalarExpr.Binary { op.IsModulo: true } b:
                return PolarsWrapper.DotNetRem(Lower(b.left), Lower(b.right));
            case ScalarExpr.Binary { op.IsTruncatedDivide: true } b:
                return PolarsWrapper.DotNetDiv(Lower(b.left), Lower(b.right));
            case ScalarExpr.Binary { op.IsStringConcat: true } b:
                return PolarsWrapper.ConcatString([LowerConcatItem(b.left), LowerConcatItem(b.right)], "", ignoreNulls: false);

            // The engine divides by a constant as a product with its reciprocal, which rounds twice (49.0 / 49.0 is then
            // below 1, its floor 0): the quotient itself, unless the reciprocal is exact.
            case ScalarExpr.Binary { op.IsDivide: true, right: ScalarExpr.Literal { value: var divisor } } b when HasInexactReciprocal(divisor):
                return PolarsWrapper.DotNetDiv(Lower(b.left), LowerLiteral(divisor));

            case ScalarExpr.Literal lit:
                return LowerLiteral(lit.value);

            case ScalarExpr.Binary b:
                return LowerBinary(b.op, Lower(b.left), Lower(b.right));

            case ScalarExpr.Unary u:
            {
                var inner = Lower(u.expr);
                return u.op.Tag switch
                {
                    UnaryOp.Tags.Not => PolarsWrapper.Not(inner),
                    UnaryOp.Tags.Negate => PolarsWrapper.Neg(inner),
                    UnaryOp.Tags.IsNull => PolarsWrapper.IsNull(inner),
                    UnaryOp.Tags.IsNotNull => PolarsWrapper.IsNotNull(inner),
                    UnaryOp.Tags.IsNan => PolarsWrapper.ExprIsNan(inner),
                    UnaryOp.Tags.Abs => PolarsWrapper.Abs(inner),
                    _ => throw new ArgumentOutOfRangeException(nameof(expr)),
                };
            }

            case ScalarExpr.Cast c:
            {
                var inner = Lower(c.expr);
                // The engine casts a map's values but never its keys: a map is cast through its entries (a list of
                // key / value structs, cast field by field), then made a map again.
                if (c.targetType is LogicalType.Arrow { arrowType: Apache.Arrow.Types.MapType map })
                {
                    var entries = new Apache.Arrow.Types.ListType(new Apache.Arrow.Field("item", new Apache.Arrow.Types.StructType(
                        [new Apache.Arrow.Field("key", map.KeyField.DataType, false), new Apache.Arrow.Field("value", map.ValueField.DataType, true)]), true));
                    using var entriesType = PolarsVocabulary.ToDataTypeHandle(LogicalType.NewArrow(entries));
                    inner = PolarsWrapper.ExprCast(inner, PolarsWrapper.DataTypeExprFromDataType(entriesType), strict: c.isStrict, wrapNumerical: false);
                }
                // Lists as ones of a fixed size: the engine fails for one of another number of items, whether the cast is strict or not.
                if (c is { isStrict: false, targetType: LogicalType.Arrow { arrowType: FixedSizeListType { ListSize: var size } }, expr: not ScalarExpr.Literal })
                    inner = PolarsWrapper.IfElse(PolarsWrapper.Eq(PolarsWrapper.ListLen(Lower(c.expr)), PolarsWrapper.Lit(size)), inner, PolarsWrapper.LitNull());
                using var dt = PolarsVocabulary.ToDataTypeHandle(c.targetType);
                var dtExpr = PolarsWrapper.DataTypeExprFromDataType(dt);
                // A non-strict numeric cast wraps on overflow, as .NET's unchecked conversion (the engine would give null).
                return PolarsWrapper.ExprCast(inner, dtExpr, strict: c.isStrict, wrapNumerical: !c.isStrict);
            }

            case ScalarExpr.Conditional c:
                return PolarsWrapper.IfElse(Lower(c.test), Lower(c.ifTrue), Lower(c.ifFalse));

            case ScalarExpr.Coalesce c:
                return PolarsWrapper.Coalesce(LowerAll(c.exprs));

            case ScalarExpr.Slice s:
            {
                var target = LowerPerRow(s.target);
                if (s.offset == 0L && s.length < uint.MaxValue) return PolarsWrapper.Head(target, (int)s.length);
                if (s.length == uint.MaxValue) return PolarsWrapper.ExprSlice(target, PolarsWrapper.Lit(s.offset), PolarsWrapper.Lit(long.MaxValue));
                return PolarsWrapper.ExprSlice(target, PolarsWrapper.Lit(s.offset), PolarsWrapper.Lit((long)s.length));
            }

            case ScalarExpr.SortBy s:
                return PolarsWrapper.SortBy(
                    LowerPerRow(s.expr),
                    [.. s.by.Select(o => LowerPerRow(o.Expr))],
                    [.. s.by.Select(o => o.Descending)],
                    [.. s.by.Select(o => o.NullsLast)],
                    multithreaded: true,
                    maintainOrder: true);

            case ScalarExpr.Alias a:
                return PolarsWrapper.Alias(Lower(a.expr), a.alias);

            case ScalarExpr.Aggregation agg:
                return LowerAggregation(agg.kind, agg.expr, agg.isDistinct);

            case ScalarExpr.Window w:
                return LowerWindow(w);

            case ScalarExpr.Function { func: ScalarFunction.ReplaceStrict replace } f when f.args.Length > 0:
            {
                var input = Lower(f.args.Head);
                var oldH = PolarsWrapper.Lit(CreateSeriesHandle("old", LiteralArray(replace.oldValues)));
                var newH = PolarsWrapper.Lit(CreateSeriesHandle("new", LiteralArray(replace.newValues)));
                ExprHandle? fallback = f.args.Tail switch
                {
                    [] => null,
                    [var d] => Lower(d),
                    _ => throw new InvalidOperationException("[Polars.NET.Linq Bug] replace_strict takes at most one default."),
                };
                using var dt = PolarsVocabulary.ToDataTypeHandle(f.returnType);
                return PolarsWrapper.ExprReplaceStrict(input, oldH, newH, fallback!, PolarsWrapper.DataTypeExprFromDataType(dt));
            }

            case ScalarExpr.EnumConvert e:
                throw new InvalidOperationException(
                    $"[Polars.NET.Linq Bug] Enum conversion {e.conversion} of {IrOps.Format(e.expr)} reached lowering unresolved; EnumResolution must run first.");

            // .NET checked narrowing (null where .NET throws, for NarrowOrNull): one shim kernel, element by element
            // (per group, each group's value). An exact sum of integers in Decimal(38, 0), the IR's widest exact
            // integer, is summed in the engine's Int128: the same values, about half the time of its decimal sum.
            // A guarded row keeps its value; elsewhere it is null, which never fails (SEMANTICS.md, Guards).
            case ScalarExpr.Function { func.IsCheckedNarrow: true, args: [var value, var guard] } f:
                return LowerNarrowing(value, f.returnType, nullOnOverflow: false, guard);
            // ANSI division: the dividend is null off the guard's rows, so only guarded rows can fail.
            case ScalarExpr.Function { func: ScalarFunction.CheckedDivide division, args: [var dividend, var divisor, var guard] } f:
            {
                var kind = division.kind.Tag switch
                {
                    DivisionKind.Tags.Divide => PlCheckedDivision.Divide,
                    DivisionKind.Tags.IntegerDivide => PlCheckedDivision.IntegerDivide,
                    _ => PlCheckedDivision.Remainder,
                };
                var (precision, scale) = f.returnType is LogicalType.Arrow { arrowType: Decimal128Type d } ? (d.Precision, d.Scale) : (-1, 0);
                return PolarsWrapper.CheckedDiv(Guarded(Lower(dividend), guard, ReadsNoRow(dividend) && ReadsNoRow(divisor)), Lower(divisor), kind, precision, scale);
            }
            // ANSI CAST to DECIMAL: the checked division by one rounds half away from zero at the result's scale and fails
            // beyond its precision.
            case ScalarExpr.Function { func.IsCheckedRescale: true, args: [var value, var guard] } f:
            {
                var target = (Decimal128Type)((LogicalType.Arrow)f.returnType).arrowType;
                using var one = PolarsVocabulary.ToDataTypeHandle(LogicalTypes.decimalOf(1, 0));
                var divisor = PolarsWrapper.ExprCast(PolarsWrapper.Lit(1), PolarsWrapper.DataTypeExprFromDataType(one), strict: true, wrapNumerical: false);
                return PolarsWrapper.CheckedDiv(Guarded(Lower(value), guard, ReadsNoRow(value)), divisor, PlCheckedDivision.Divide, target.Precision, target.Scale);
            }
            // Rounded first: what the engine's cast is left to do is to look at the digits.
            case ScalarExpr.Function { func.IsRescaleOrNull: true, args: [var value], returnType: LogicalType.Arrow { arrowType: Decimal128Type rescaled } } f:
                return Lower(ScalarExpr.NewCast(
                    ScalarExpr.NewFunction(ScalarFunction.NewRound(RoundMode.HalfAwayFromZero), ListModule.OfArray([value, ScalarExpr.NewLiteral(LiteralValue.NewInt32(rescaled.Scale))]), LogicalType.Unknown), f.returnType, false));
            // A conversion that may fail: only guarded rows reach the kernel with a value.
            case ScalarExpr.Function { func.IsCheckedCast: true, args: [var value, var guard] } f:
            {
                using var target = PolarsVocabulary.ToDataTypeHandle(f.returnType);
                if (f.returnType is LogicalType.Arrow { arrowType: FixedSizeListType })
                    return PolarsWrapper.ExprCast(Guarded(Lower(value), guard, ReadsNoRow(value)), PolarsWrapper.DataTypeExprFromDataType(target), strict: true, wrapNumerical: false);
                return PolarsWrapper.CheckedCast(Guarded(Lower(value), guard, ReadsNoRow(value)), target);
            }
            case ScalarExpr.Function { func.IsNarrowOrNull: true, args: [var value] } f:
                return LowerNarrowing(value, f.returnType, nullOnOverflow: true);

            // .NET 11's conversions between decimals and floating values: shim kernels (the engine's casts round otherwise).
            case ScalarExpr.Function { func.IsDecimalToFloating: true, args: [var value] } f:
            {
                var target = f.returnType switch
                {
                    LogicalType.Arrow { arrowType: FloatType } => PlDataType.Float32,
                    LogicalType.Arrow { arrowType: DoubleType } => PlDataType.Float64,
                    var other => throw new InvalidOperationException($"[Polars.NET.Linq Bug] a decimal converted to {other}"),
                };
                return PolarsWrapper.DotNetDecimalToFloat(Lower(value), target);
            }
            case ScalarExpr.Function { func.IsFloatingToDecimal: true, args: [var value], returnType: LogicalType.Arrow { arrowType: Decimal128Type d } }:
                return PolarsWrapper.DotNetFloatToDecimal(Lower(value), d.Precision, d.Scale);

            // Polars has no cast of text to a date or a time that reads these forms: each parsed in turn, the first that reads it.
            case ScalarExpr.Function { func.IsStrIsoTemporal: true, args: [var text], returnType: var target } when TextShapes.isoTextAs(target, text) is { Value: var parses }:
                return Lower(parses);

            // A list of lists: the engine puts the items of lists one behind another, so a list that is an item goes in as the field of a struct, and is taken out of it.
            case ScalarExpr.Function { func.IsListOf: true, args: { IsEmpty: false } items } f when HoldsLists(f.returnType):
            {
                var wrapped = PolarsWrapper.ConcatList([.. items.Select(item => PolarsWrapper.AsStruct([PolarsWrapper.Alias(Lower(item), "item")]))]);
                return PolarsWrapper.ListEval(wrapped, PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["item"]));
            }

            case ScalarExpr.Function { func: ScalarFunction.VectorDistance { metric: var metric }, args: [var first, var second, var guard] }:
                return LowerVectorDistance(metric, first, second, guard);

            case ScalarExpr.Function { func: ScalarFunction.Extremum { greatest: var greatest, rule: var rule }, args: [var first, var second], returnType: var type }:
                return Lower(ScalarExprOps.extremumWritten(greatest, rule, type is LogicalType.Arrow { arrowType: FloatType or DoubleType }, first, second));

            case ScalarExpr.Function f:
                return LowerFunction(f.func, f.args);

            case ScalarExpr.Udf udf:
                // A callback over a group takes its rows' values; one over rows broadcasts by itself.
                return LowerUdf(
                    udf.invoker is UdfInvoker.GroupSingleBatch or UdfInvoker.GroupMultiBatch ? [.. udf.args.Select(LowerPerRow)] : LowerAll(udf.args),
                    udf.invoker);

            // Literals of another kind (a null among them, decimals): one equality per value, which gives IN's result
            // (true on a match; without nullsEqual null when a side is null and nothing matched).
            case ScalarExpr.InList { source: InListSource.Literals literals } inList
                when TryLiteralArray(literals.Item) is null && !literals.Item.IsEmpty:
            {
                var eq = inList.nullsEqual ? BinaryOp.EqMissing : BinaryOp.Eq;
                var any = literals.Item
                    .Select(v => ScalarExpr.NewBinary(eq, inList.expr, ScalarExpr.NewLiteral(v)))
                    .Aggregate((a, b) => ScalarExpr.NewBinary(BinaryOp.Or, a, b));
                return Lower(inList.negated ? ScalarExpr.NewUnary(UnaryOp.Not, any) : any);
            }

            case ScalarExpr.InList inList:
            {
                var inner = Lower(inList.expr);
                var values = inList.source switch
                {
                    InListSource.Collection c => CreateSeriesHandle("in_vals", c.values),
                    InListSource.Literals l => CreateSeriesHandle("in_vals", LiteralArray(l.Item)),
                    _ => throw new ArgumentOutOfRangeException(nameof(expr)),
                };
                var list = PolarsWrapper.Implode(PolarsWrapper.Lit(values), maintainOrder: false);
                var isIn = PolarsWrapper.IsIn(inner, list, nullsEqual: inList.nullsEqual);
                return inList.negated ? PolarsWrapper.Not(isIn) : isIn;
            }

            case ScalarExpr.Subquery s:
                throw new InvalidOperationException($"[Samidare Bug] Subquery #{s.scope} reached physical lowering: the Decorrelation pass replaces subqueries by joins first.");
            case ScalarExpr.OuterColumn o:
                throw new InvalidOperationException($"[Samidare Bug] Subquery #{o.scope} reached physical lowering: the Decorrelation pass replaces subqueries by joins first.");

            default:
                throw new ArgumentOutOfRangeException(nameof(expr), $"Unsupported expression {expr}");
        }
    }

    /// <summary>
    /// Whether a floating divisor's reciprocal is rounded: that of a power of two is not, as long as it stays a normal
    /// number; a zero's, an infinity's and a NaN's products are the quotients.
    /// </summary>
    private static bool HasInexactReciprocal(LiteralValue divisor)
    {
        return divisor switch
        {
            LiteralValue.Float64 v => Inexact(v.Item, 1000),
            LiteralValue.Float32 v => Inexact(v.Item, 100),
            _ => false,
        };

        static bool Inexact(double value, int exponents) =>
            value != 0 && double.IsFinite(value) && !(double.IsPow2(Math.Abs(value)) && Math.Abs(Math.ILogB(value)) < exponents);
    }

    private static ExprHandle LowerBinary(BinaryOp op, ExprHandle left, ExprHandle right) => op.Tag switch
    {
        BinaryOp.Tags.Eq => PolarsWrapper.Eq(left, right),
        BinaryOp.Tags.NotEq => PolarsWrapper.Neq(left, right),
        BinaryOp.Tags.EqMissing => PolarsWrapper.EqMissing(left, right),
        BinaryOp.Tags.NotEqMissing => PolarsWrapper.NeqMissing(left, right),
        BinaryOp.Tags.Lt => PolarsWrapper.Lt(left, right),
        BinaryOp.Tags.LtEq => PolarsWrapper.LtEq(left, right),
        BinaryOp.Tags.Gt => PolarsWrapper.Gt(left, right),
        BinaryOp.Tags.GtEq => PolarsWrapper.GtEq(left, right),
        BinaryOp.Tags.And => PolarsWrapper.And(left, right),
        BinaryOp.Tags.Or => PolarsWrapper.Or(left, right),
        BinaryOp.Tags.Xor => PolarsWrapper.Xor(left, right),
        BinaryOp.Tags.BitAnd => PolarsWrapper.And(left, right),
        BinaryOp.Tags.BitOr => PolarsWrapper.Or(left, right),
        BinaryOp.Tags.Add => PolarsWrapper.Add(left, right),
        BinaryOp.Tags.Subtract => PolarsWrapper.Sub(left, right),
        BinaryOp.Tags.Multiply => PolarsWrapper.Mul(left, right),
        BinaryOp.Tags.Divide => PolarsWrapper.Div(left, right),
        BinaryOp.Tags.Modulo or BinaryOp.Tags.TruncatedDivide =>
            throw new InvalidOperationException("[Polars.NET.Linq Bug] Modulo / TruncatedDivide are lowered before their operands"),
        BinaryOp.Tags.FloorDivide => PolarsWrapper.FloorDiv(left, right),
        BinaryOp.Tags.Power => PolarsWrapper.DotNetPow(left, right),
        BinaryOp.Tags.StringConcat => throw new InvalidOperationException("[Polars.NET.Linq Bug] StringConcat is lowered before its operands"),
        BinaryOp.Tags.Contains => PolarsWrapper.StrContains(left, right, literal: false, strict: false),
        BinaryOp.Tags.StartsWith => PolarsWrapper.StrStartsWith(left, right),
        BinaryOp.Tags.EndsWith => PolarsWrapper.StrEndsWith(left, right),
        BinaryOp.Tags.Like => PolarsWrapper.StrContains(left, right, literal: true, strict: false),
        BinaryOp.Tags.RegexMatch => PolarsWrapper.StrContains(left, right, literal: false, strict: false),
        _ => throw new ArgumentOutOfRangeException(nameof(op)),
    };

    private static ExprHandle LowerAggregation(AggKind kind, Microsoft.FSharp.Core.FSharpOption<ScalarExpr>? argument, bool isDistinct)
    {
        // The count of a constant that is not null is the engine's own row count, which its grouping computes on its fast path.
        if (kind.IsCount && !isDistinct && argument.OrNull() is ScalarExpr.Literal { value: not LiteralValue.Null }) return PolarsWrapper.Len();
        if (!isDistinct && argument.OrNull() is { } elements && TryReduceLists(kind, elements) is { } reduced) return reduced;
        ExprHandle input;
        if (argument.OrNull() is { } e)
        {
            var h = LowerPerRow(e);
            input = isDistinct && !kind.IsCount ? PolarsWrapper.ExprUnique(h) : h;
        }
        else input = PolarsWrapper.Col("*");

        switch (kind)
        {
            case AggKind.Std std: return PolarsWrapper.Std(input, std.ddof);
            case AggKind.Var var: return PolarsWrapper.Var(input, var.ddof);
            case AggKind.Quantile q: return PolarsWrapper.Quantile(input, q.prob, PolarsVocabulary.QuantileMethod(q.interpolation));
        }
        return kind.Tag switch
        {
            AggKind.Tags.Sum => PolarsWrapper.Sum(input),
            // The engine sums no values to 0: null unless a value is counted (distinct or not, the same test).
            AggKind.Tags.SumOrNull => PolarsWrapper.IfElse(
                PolarsWrapper.Gt(Lower(ScalarExpr.NewAggregation(AggKind.Count, argument, false)), LowerLiteral(LiteralValue.NewUInt32(0u))),
                PolarsWrapper.Sum(input),
                PolarsWrapper.LitNull()),
            AggKind.Tags.Mean => PolarsWrapper.Mean(input),
            // IR Min is .NET Min: NaN as soon as one value is NaN (nan_min is min on non-floating values).
            AggKind.Tags.Min => PolarsWrapper.NanMin(input),
            AggKind.Tags.Max => PolarsWrapper.Max(input),
            // The engine's min skips NaN unless every value is NaN; nan_max propagates it.
            AggKind.Tags.MinNanLargest => PolarsWrapper.Min(input),
            AggKind.Tags.MaxNanLargest => PolarsWrapper.NanMax(input),
            AggKind.Tags.Count => isDistinct ? PolarsWrapper.NUnique(input) : PolarsWrapper.Count(input),
            AggKind.Tags.First => PolarsWrapper.First(input, false),
            AggKind.Tags.Last => PolarsWrapper.Last(input, false),
            AggKind.Tags.FirstNonNull => PolarsWrapper.First(input, true),
            AggKind.Tags.LastNonNull => PolarsWrapper.Last(input, true),
            AggKind.Tags.Median => PolarsWrapper.Median(input),
            // The modes in order, the first of them.
            AggKind.Tags.Mode => PolarsWrapper.First(PolarsWrapper.Sort(PolarsWrapper.Mode(PolarsWrapper.DropNulls(input)), descending: ((AggKind.Mode)kind).greatest, nullsLast: true, multithreaded: false, maintainOrder: false, limit: null), false),
            // IR List keeps the input's order (an order-observing aggregate): the streaming engine reorders otherwise.
            AggKind.Tags.List => PolarsWrapper.Implode(input, maintainOrder: true),
            AggKind.Tags.Len => PolarsWrapper.Len(),
            AggKind.Tags.Regression => throw new NotSupportedException("Covariances, correlations and regressions (corr, covar_pop, regr_slope, ...) have no form on the Polars backend."),
            AggKind.Tags.Numbers => throw new NotSupportedException("The skewness, the kurtosis, the careful sum and the product of a group's numbers (skewness, kurtosis, fsum, favg, product) have no form on the Polars backend."),
            AggKind.Tags.MedianDeviation => throw new NotSupportedException("The median distance from the median (mad) has no form on the Polars backend."),
            AggKind.Tags.Counts => throw new NotSupportedException("What is made of how often each value comes (entropy, histogram, approx_top_k) has no form on the Polars backend."),
            AggKind.Tags.BitAnd or AggKind.Tags.BitOr or AggKind.Tags.BitXor => throw new NotSupportedException("The bits of a group's integers put together (bit_and, bit_or, bit_xor) have no form on the Polars backend."),
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };
    }

    /// <summary>
    /// The sum, count, max or min of the elements of the rows' lists (a group's <c>SelectMany</c>) as the sum, max or min of
    /// each row's list sum, length, max or min: the same values, several times faster than spreading the lists into a group's
    /// values first, for counts always, for the others where the elements are numbers that are never null (the
    /// <c>ListElements</c> typed): over lists with nulls, of decimals or of texts the engine reduces each list slower. Null
    /// when the aggregation is not one of those.
    /// </summary>
    private static ExprHandle? TryReduceLists(AggKind kind, ScalarExpr argument) => (kind.Tag, argument) switch
    {
        (AggKind.Tags.Sum, ScalarExpr.Function { func.IsListElements: true, args: [var lists], returnType: LogicalType.Arrow }) =>
            PolarsWrapper.Sum(PolarsWrapper.ListSum(LowerPerRow(lists))),
        // A widened element (Sum of int in Int64) is widened in its list, where each row's sum cannot overflow.
        (AggKind.Tags.Sum, ScalarExpr.Cast { expr: ScalarExpr.Function { func.IsListElements: true, args: [var lists], returnType: LogicalType.Arrow } } cast) =>
            PolarsWrapper.Sum(PolarsWrapper.ListSum(LowerPerRow(ScalarExpr.NewCast(lists, LogicalType.NewListOf(cast.targetType), cast.isStrict)))),
        // IR Max skips NaN, as the engine's max of each list does; IR Min (NaN as soon as one is) is the engine's min over
        // integers only. A null or empty list has none.
        (AggKind.Tags.Max, ScalarExpr.Function { func.IsListElements: true, args: [var lists], returnType: LogicalType.Arrow }) =>
            PolarsWrapper.Max(PolarsWrapper.ListMax(LowerPerRow(lists))),
        (AggKind.Tags.Min, ScalarExpr.Function { func.IsListElements: true, args: [var lists], returnType: LogicalType.Arrow { arrowType: not (FloatType or DoubleType) } }) =>
            PolarsWrapper.Min(PolarsWrapper.ListMin(LowerPerRow(lists))),
        // Null elements are counted, as LINQ does; a null list has none. The engine's count is an index (UInt32).
        (AggKind.Tags.Count, ScalarExpr.Unary { op.IsIsNotNull: true, expr: ScalarExpr.Function { func.IsListElements: true, args: [var lists] } }) =>
            CastTo(PolarsWrapper.Sum(PolarsWrapper.ListLen(LowerPerRow(lists))), PlDataType.UInt32),
        _ => null,
    };

    private static ExprHandle CastTo(ExprHandle input, PlDataType type)
    {
        using var dt = PolarsWrapper.NewPrimitiveType((int)type);
        return PolarsWrapper.ExprCast(input, PolarsWrapper.DataTypeExprFromDataType(dt), strict: false, wrapNumerical: false);
    }

    private static ExprHandle LowerWindow(ScalarExpr.Window w)
    {
        if (!w.frame.IsPartition) throw new InvalidOperationException("[Polars.NET.Linq Bug] a window with a frame reached the engine (WindowFrames).");
        var inner = Lower(w.expr);
        // The engine's window needs a partition or an order: all rows are those of one value.
        var partitions = w.partitionBy.IsEmpty ? [PolarsWrapper.Lit(true)] : LowerAll(w.partitionBy);
        // The engine orders a window by its keys in one direction, nulls at one end: keys in mixed directions or null
        // placements are each replaced by its dense rank in its own direction, nulls at its own end.
        IReadOnlyList<SortOrder> orderBy = w.orderBy;
        if (orderBy.Count > 1 && orderBy.Skip(1).Any(o => o.Descending != orderBy[0].Descending || o.NullsLast != orderBy[0].NullsLast))
        {
            orderBy =
            [
                .. orderBy.Select(o =>
                {
                    var dense = ScalarExpr.NewFunction(
                        ScalarFunction.NewRank(Kaminari.Samidare.IR.RankMethod.Dense, null),
                        IrList.Of(o.Expr, ScalarExpr.NewLiteral(LiteralValue.NewBool(o.Descending))),
                        LogicalTypes.UInt32);
                    long nullRank = o.NullsLast ? long.MaxValue : 0L;
                    var key = ScalarExpr.NewFunction(
                        ScalarFunction.FillNull,
                        IrList.Of(ScalarExpr.NewCast(dense, LogicalTypes.Int64, false), ScalarExpr.NewLiteral(LiteralValue.NewInt64(nullRank))),
                        LogicalTypes.Int64);
                    return new SortOrder(key, false, false);
                }),
            ];
        }
        var orders = LowerAll(orderBy.Select(o => o.Expr));
        bool descending = orderBy.Count > 0 && orderBy[0].Descending;
        bool nullsLast = orderBy.Count > 0 && orderBy[0].NullsLast;
        return PolarsWrapper.Over(
            inner,
            partitions,
            orders,
            descending: descending,
            nullsLast: nullsLast,
            multithreaded: true,
            maintainOrder: true,
            mappingCode: PlWindowMapping.GroupsToRows);
    }

    private static ExprHandle LowerNarrowing(ScalarExpr value, LogicalType returnType, bool nullOnOverflow, ScalarExpr? guard = null)
    {
        var target = returnType switch
        {
            LogicalType.Arrow { arrowType: Int8Type } => PlDataType.Int8,
            LogicalType.Arrow { arrowType: Int16Type } => PlDataType.Int16,
            LogicalType.Arrow { arrowType: Int32Type } => PlDataType.Int32,
            LogicalType.Arrow { arrowType: Int64Type } => PlDataType.Int64,
            LogicalType.Arrow { arrowType: UInt8Type } => PlDataType.UInt8,
            LogicalType.Arrow { arrowType: UInt16Type } => PlDataType.UInt16,
            LogicalType.Arrow { arrowType: UInt32Type } => PlDataType.UInt32,
            LogicalType.Arrow { arrowType: UInt64Type } => PlDataType.UInt64,
            var other => throw new InvalidOperationException($"[Polars.NET.Linq Bug] a checked narrowing to {other}"),
        };
        ExprHandle valueH;
        if (value is ScalarExpr.Aggregation
            {
                kind.IsSum: true,
                expr.Value: ScalarExpr.Cast
                {
                    expr: ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: Int64Type } } integers,
                    targetType: LogicalType.Arrow { arrowType: Decimal128Type { Scale: 0 } },
                },
            } sum)
        {
            using var int128 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int128);
            if (!sum.isDistinct && integers is ScalarExpr.Cast { expr: ScalarExpr.Function { func.IsListElements: true, args: [var lists], returnType: LogicalType.Arrow } } listed)
            {
                // The elements of the rows' lists (TryReduceLists): each row's list summed in Int128, then the rows.
                using var int128s = PolarsWrapper.NewListType(int128);
                var longs = LowerPerRow(ScalarExpr.NewCast(lists, LogicalType.NewListOf(listed.targetType), listed.isStrict));
                var wide = PolarsWrapper.ExprCast(longs, PolarsWrapper.DataTypeExprFromDataType(int128s), strict: false, wrapNumerical: false);
                valueH = PolarsWrapper.Sum(PolarsWrapper.ListSum(wide));
            }
            else
            {
                var cast = PolarsWrapper.ExprCast(LowerPerRow(integers), PolarsWrapper.DataTypeExprFromDataType(int128), strict: false, wrapNumerical: false);
                valueH = PolarsWrapper.Sum(sum.isDistinct ? PolarsWrapper.ExprUnique(cast) : cast);
            }
        }
        else valueH = Lower(value);
        return PolarsWrapper.DotNetCheckedNarrow(Guarded(valueH, guard, ReadsNoRow(value)), target, nullOnOverflow: nullOnOverflow);
    }

    /// <summary>
    /// The input of a raising kernel restricted to its guard's rows: null where the guard is not true (a null input
    /// never raises), unchanged without a guard or under literal true.
    /// </summary>
    /// <remarks>
    /// An input that reads no row (<paramref name="readsNoRow"/>: <c>checked(int.MaxValue + 1)</c>) is evaluated once and
    /// broadcast to the rows afterwards, even to none: it reaches the kernel only when the frame has rows, as LINQ to
    /// Objects computes nothing over no elements.
    /// </remarks>
    private static ExprHandle Guarded(ExprHandle input, ScalarExpr? guard, bool readsNoRow = false)
    {
        var guarded = guard switch
        {
            null or ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } } => input,
            _ => PolarsWrapper.IfElse(Lower(guard), input, PolarsWrapper.LitNull()),
        };
        return readsNoRow ? PolarsWrapper.IfElse(PolarsWrapper.Gt(PolarsWrapper.Len(), PolarsWrapper.Lit(0)), guarded, PolarsWrapper.LitNull()) : guarded;
    }

    /// <summary>Whether an expression reads no row: literals and what is computed from them alone.</summary>
    private static bool ReadsNoRow(ScalarExpr expr) => expr switch
    {
        ScalarExpr.Literal => true,
        ScalarExpr.Binary b => ReadsNoRow(b.left) && ReadsNoRow(b.right),
        ScalarExpr.Unary u => ReadsNoRow(u.expr),
        ScalarExpr.Cast c => ReadsNoRow(c.expr),
        ScalarExpr.Alias a => ReadsNoRow(a.expr),
        ScalarExpr.Conditional c => ReadsNoRow(c.test) && ReadsNoRow(c.ifTrue) && ReadsNoRow(c.ifFalse),
        ScalarExpr.Coalesce c => c.exprs.All(ReadsNoRow),
        ScalarExpr.Function { args.IsEmpty: false } f => f.args.All(ReadsNoRow),
        _ => false,
    };

    /// <summary>
    /// What a metric says of two vectors, by the engine's arithmetic of lists, which is item by item. It fails for two of different lengths whatever the row, and
    /// passes null items over: both are looked for first, and such a row, off the guard's rows null as any other there, goes into the arithmetic as null.
    /// </summary>
    private static ExprHandle LowerVectorDistance(VectorMetric metric, ScalarExpr first, ScalarExpr second, ScalarExpr guard)
    {
        string what = metric.IsEuclidean ? "distance" : metric.IsInnerProduct ? "inner product" : "cosine similarity";
        var lengths = Checked(Differ(), $"Two vectors of different lengths have no {what}. Leave the rows of another length out before it is computed (WHERE len(v) = ...).");
        var nulls = Checked(PolarsWrapper.Or(HasNull(X()), HasNull(Y())), $"An item of a vector is NULL, and without it there is no {what}. Leave such rows out before it is computed, or give the item a value.");
        return PolarsWrapper.IfElse(lengths, PolarsWrapper.IfElse(nulls, Measured(), PolarsWrapper.LitNull()), PolarsWrapper.LitNull());

        ExprHandle X() => Guarded(Lower(first), guard, ReadsNoRow(first) && ReadsNoRow(second));
        ExprHandle Y() => Lower(second);
        ExprHandle Differ() => PolarsWrapper.Neq(PolarsWrapper.ListLen(X()), PolarsWrapper.ListLen(Y()));
        ExprHandle Alike() => PolarsWrapper.IfElse(Differ(), PolarsWrapper.LitNull(), X());

        ExprHandle Measured()
        {
            if (metric.IsEuclidean)
                return PolarsWrapper.Sqrt(PolarsWrapper.ListSum(PolarsWrapper.Mul(PolarsWrapper.Sub(Alike(), Y()), PolarsWrapper.Sub(Alike(), Y()))));
            if (metric.IsInnerProduct) return Product(Alike, Y);
            // From -1 to 1, also where rounding takes the quotient past it; a NaN (the largest to the engine) stays one; without items null.
            return PolarsWrapper.IfElse(PolarsWrapper.Gt(PolarsWrapper.ListLen(X()), PolarsWrapper.Lit(0)),
                PolarsWrapper.IfElse(PolarsWrapper.ExprIsNan(Cosine()), Cosine(),
                    PolarsWrapper.IfElse(PolarsWrapper.Gt(Cosine(), PolarsWrapper.Lit(1)), PolarsWrapper.Lit(1),
                        PolarsWrapper.IfElse(PolarsWrapper.Lt(Cosine(), PolarsWrapper.Lit(-1)), PolarsWrapper.Lit(-1), Cosine()))),
                PolarsWrapper.LitNull());
        }

        ExprHandle Cosine() => PolarsWrapper.Div(Product(Alike, Y), PolarsWrapper.Mul(PolarsWrapper.Sqrt(Product(Alike, Alike)), PolarsWrapper.Sqrt(Product(Y, Y))));

        static ExprHandle Product(Func<ExprHandle> x, Func<ExprHandle> y) => PolarsWrapper.ListSum(PolarsWrapper.Mul(x(), y()));

        static ExprHandle HasNull(ExprHandle lists) =>
            PolarsWrapper.ListGet(PolarsWrapper.ListEval(lists, PolarsWrapper.Any(PolarsWrapper.IsNull(PolarsWrapper.Col("")), ignoreNulls: false)), PolarsWrapper.Lit(0), nullOnOob: true);

        static ExprHandle Checked(ExprHandle wrong, string message) =>
            PolarsWrapper.DotNetAssertCount(PolarsWrapper.IfElse(wrong, PolarsWrapper.Lit(1L), PolarsWrapper.Lit(0L)), 0, 0, QueryErrorKind.InvalidOperation.Tag, message, QueryErrorKind.InvalidOperation.Tag, message);
    }

    private static ExprHandle LowerUdf(ExprHandle[] args, UdfInvoker invoker)
    {
        switch (invoker)
        {
            case UdfInvoker.Call { Item: var call }:
                return LowerCall(args, call);
            case UdfInvoker.SingleBatch s:
                return PolarsWrapper.Map(args[0], (Func<IArrowArray, IArrowArray>)s.callback, NativeDataTypeResolver.GetDataTypeHandle(s.clrReturnType));
            case UdfInvoker.MultiBatch m:
                return PolarsWrapper.MapMany(args[0], args[1..], (Func<IReadOnlyList<IArrowArray>, IArrowArray>)m.callback, NativeDataTypeResolver.GetDataTypeHandle(m.clrReturnType));
            case UdfInvoker.GroupSingleBatch g:
                return PolarsWrapper.Apply(args[0], ((ArrowUdfBatchAdapter.GroupAggregation<IArrowArray>)g.callback).PerGroup, NativeDataTypeResolver.GetDataTypeHandle(g.clrReturnType), returnsScalar: g.returnsScalar);
            case UdfInvoker.GroupMultiBatch g:
                return PolarsWrapper.ApplyMany(args[0], args[1..], ((ArrowUdfBatchAdapter.GroupAggregation<IReadOnlyList<IArrowArray>>)g.callback).PerGroup, NativeDataTypeResolver.GetDataTypeHandle(g.clrReturnType), returnsScalar: g.returnsScalar);
            case UdfInvoker.StringPredicate p:
                return PolarsWrapper.MapStringPredicate(args[0], p.predicate);
            case UdfInvoker.StringTransform t:
                return PolarsWrapper.MapStringTransform(args[0], t.transform);
            case UdfInvoker.StringToList l:
                return PolarsWrapper.MapStringToList(args[0], l.mapper);
            default:
                throw new ArgumentOutOfRangeException(nameof(invoker));
        }
    }

    // A call of .NET on each row: a callback over the batches of its inputs.
    private static ExprHandle LowerCall(ExprHandle[] args, UserCall call)
    {
        Type[] types = [.. call.Parameters.Select(static p => p.Type)];
        DataTypeHandle result = NativeDataTypeResolver.GetDataTypeHandle(call.ResultType);
        if (types is [var only] && !call.IsGuarded)
        {
            ParameterExpression value = Expression.Parameter(typeof(object));
            Func<object?, object?> one = Expression.Lambda<Func<object?, object?>>(Over([value]), value).Compile();
            return PolarsWrapper.Map(args[0], ArrowUdfBatchAdapter.CreateSingle(x => Stored(one(x)), only, call.ResultType), result);
        }
        ParameterExpression row = Expression.Parameter(typeof(object[]));
        Func<object?[], object?> method = Expression.Lambda<Func<object?[], object?>>(Over([.. types.Select((_, i) => Expression.ArrayIndex(row, Expression.Constant(i)))]), row).Compile();
        return PolarsWrapper.MapMany(args[0], args[1..], call.IsGuarded
            ? ArrowUdfBatchAdapter.CreateMulti(xs => xs[types.Length] is true ? Stored(method(xs)) : null, [.. types, typeof(bool)], call.ResultType)
            : ArrowUdfBatchAdapter.CreateMulti(xs => Stored(method(xs)), types, call.ResultType), result);

        // The call with its parameters taken out of boxes, its result put in one.
        Expression Over(Expression[] values) => Expression.Block(call.Parameters,
            [.. call.Parameters.Zip(values, static (p, value) => Expression.Assign(p, Expression.Convert(value, p.Type))), Expression.Convert(call.Body, typeof(object))]);

        // A boxed enum as its number, a character as its text.
        object? Stored(object? given) => given switch
        {
            Enum e => Convert.ChangeType(e, ClrTypeHelper.UnwrapCoreType(call.ResultType), System.Globalization.CultureInfo.InvariantCulture),
            char c when call.ResultType == typeof(string) => c.ToString(),
            _ => given,
        };
    }

    private static string? StringLiteral(ScalarExpr e) => e is ScalarExpr.Literal { value: LiteralValue.String s } ? s.Item : null;

    // Whether a type is one of lists whose items are lists or maps, whatever those hold (an Enum has no Arrow type).
    private static bool HoldsLists(LogicalType type) =>
        LogicalTypes.tryItem(type) is { Value: var item } && (item is LogicalType.Arrow { arrowType: MapType } || LogicalTypes.tryItem(item) is not null);

    private static ExprHandle LowerFunction(ScalarFunction fn, FSharpList<ScalarExpr> args)
    {
        ExprHandle L(ScalarExpr e) => Lower(e);
        // What is worked out for each item of a list: as many values as it has, also where the body reads no item. (An aggregate in it would be of the items there, not of the group's rows.)
        ExprHandle OfItem(ScalarExpr body) => ScalarExprOps.containsAggregation(body) || ScalarExprOps.containsWindow(body)
            ? throw new NotSupportedException("An aggregate or a window function in a lambda over a list's items is not supported by the Polars engine: compute it in a projection before (`let` in a query expression) and read its value in the lambda.")
            : ScalarExprOps.readsElement(body) ? Lower(body)
            : PolarsWrapper.IfElse(PolarsWrapper.Or(PolarsWrapper.IsNull(PolarsWrapper.Col("")), PolarsWrapper.IsNotNull(PolarsWrapper.Col(""))), Lower(body), Lower(body));
        switch (fn, args)
        {
            // Math
            case ({ IsAbs: true }, [var a]): return PolarsWrapper.Abs(L(a));
            case (ScalarFunction.Round r, [var a]): return PolarsWrapper.Round(L(a), 0u, PolarsVocabulary.RoundMode(r.mode));
            case (ScalarFunction.Round r, [var a, ScalarExpr.Literal decimals]):
            {
                uint digits = decimals.value switch
                {
                    LiteralValue.Int32 d => (uint)Math.Max(0, d.Item),
                    LiteralValue.Int64 d => (uint)Math.Max(0L, d.Item),
                    LiteralValue.UInt32 d => d.Item,
                    LiteralValue.UInt8 d => d.Item,
                    LiteralValue.Int16 d => (uint)Math.Max((short)0, d.Item),
                    _ => 0u,
                };
                return PolarsWrapper.Round(L(a), digits, PolarsVocabulary.RoundMode(r.mode));
            }
            case ({ IsFloor: true }, [var a]): return PolarsWrapper.Floor(L(a));
            case ({ IsCeil: true }, [var a]): return PolarsWrapper.Ceil(L(a));
            case ({ IsTruncate: true }, [var a]): return PolarsWrapper.Truncate(L(a), 0u);
            case ({ IsSign: true }, [var a]): return PolarsWrapper.Sign(L(a));
            case ({ IsSqrt: true }, [var a]): return PolarsWrapper.Sqrt(L(a));
            case ({ IsCbrt: true }, [var a]): return PolarsWrapper.Cbrt(L(a));
            case ({ IsExp: true }, [var a]): return PolarsWrapper.Exp(L(a));
            case ({ IsLog: true }, [var a]): return PolarsWrapper.Log(L(a), PolarsWrapper.Lit(Math.E));
            case ({ IsLog: true }, [var a, var b]): return PolarsWrapper.Log(L(a), L(b));
            case ({ IsPow: true }, [var a, var b]): return PolarsWrapper.Pow(L(a), L(b));
            case ({ IsSin: true }, [var a]): return PolarsWrapper.Sin(L(a));
            case ({ IsCos: true }, [var a]): return PolarsWrapper.Cos(L(a));
            case ({ IsTan: true }, [var a]): return PolarsWrapper.Tan(L(a));
            case ({ IsAsin: true }, [var a]): return PolarsWrapper.ArcSin(L(a));
            case ({ IsAcos: true }, [var a]): return PolarsWrapper.ArcCos(L(a));
            case ({ IsAtan: true }, [var a]): return PolarsWrapper.ArcTan(L(a));
            case ({ IsAtan2: true }, [var y, var x]): return PolarsWrapper.ArcTan2(L(y), L(x));
            case ({ IsSinh: true }, [var a]): return PolarsWrapper.Sinh(L(a));
            case ({ IsCosh: true }, [var a]): return PolarsWrapper.Cosh(L(a));
            case ({ IsTanh: true }, [var a]): return PolarsWrapper.Tanh(L(a));
            case ({ IsClamp: true }, [var v, var min, var max]): return PolarsWrapper.Clip(L(v), L(min), L(max));

            // String
            case ({ IsToUpper: true }, [var a]): return PolarsWrapper.StrToUpper(L(a));
            case ({ IsToLower: true }, [var a]): return PolarsWrapper.StrToLower(L(a));
            // (Polars' own to_titlecase makes other words of some: HELLO is Hello there, and 2nd stays.)
            case ({ IsToTitlecase: true }, [var a]): return PolarsWrapper.Map(L(a), TextFunctions.TitleCased, NativeDataTypeResolver.GetDataTypeHandle(typeof(string)));
            case ({ IsLenChars: true }, [var a]): return PolarsWrapper.StrLenChars(L(a));
            case ({ IsLenBytes: true }, [var a]): return PolarsWrapper.StrLenBytes(L(a));
            case ({ IsReverse: true }, [var a]): return PolarsWrapper.StrReverse(L(a));
            case ({ IsSlice: true }, [var a, var offset, var length]): return PolarsWrapper.StrSlice(L(a), L(offset), L(length));
            case ({ IsSplitExact: true }, [var a, var by, ScalarExpr.Literal { value: LiteralValue.Int32 n }]):
                return PolarsWrapper.StrSplitExact(L(a), L(by), n.Item, inclusive: false);
            case ({ IsReplace: true }, [var a, var pat, var v, ScalarExpr.Literal { value: LiteralValue.Int64 n }]):
                return PolarsWrapper.StrReplace(L(a), L(pat), L(v), literal: false, n: n.Item);
            case ({ IsReplaceAll: true }, [var a, var pat, var v]):
                return PolarsWrapper.StrReplaceAll(L(a), L(pat), L(v), literal: false);
            case ({ IsReplaceAll: true }, [var a, var pat, var v, ScalarExpr.Literal { value: LiteralValue.Bool literal }]):
                return PolarsWrapper.StrReplaceAll(L(a), L(pat), L(v), literal: literal.Item);
            case ({ IsStrip: true }, [var a, var m]): return PolarsWrapper.StrStripChars(L(a), L(m));
            case ({ IsStripStart: true }, [var a, var m]): return PolarsWrapper.StrStripCharsStart(L(a), L(m));
            case ({ IsStripEnd: true }, [var a, var m]): return PolarsWrapper.StrStripCharsEnd(L(a), L(m));
            case ({ IsFormatString: true }, [var format, ..]):
                return PolarsWrapper.FormatString(
                    StringLiteral(format) ?? throw new InvalidOperationException("format must be string literal"),
                    [.. args.Tail.Select(LowerConcatItem)]);
            case ({ IsConcatString: true }, [var separator, ..]):
                return PolarsWrapper.ConcatString([.. args.Tail.Select(LowerConcatItem)], StringLiteral(separator) ?? "", ignoreNulls: false);
            case ({ IsFillNull: true }, [var e, var v]): return PolarsWrapper.FillNull(L(e), L(v));
            case ({ IsPadStart: true }, [var t, var w, ScalarExpr.Literal { value: LiteralValue.String pad }]):
                return PolarsWrapper.StrPadStart(L(t), L(w), pad.Item);
            case ({ IsPadEnd: true }, [var t, var w, ScalarExpr.Literal { value: LiteralValue.String pad }]):
                return PolarsWrapper.StrPadEnd(L(t), L(w), pad.Item);
            case (ScalarFunction.Normalize n, [var t]): return PolarsWrapper.StrNormalize(L(t), n.form);
            // Polars has no test: a text in the form is equal to itself normalized.
            case (ScalarFunction.IsNormalized n, [var t]): return PolarsWrapper.Eq(L(t), PolarsWrapper.StrNormalize(L(t), n.form));
            case ({ IsStrContains: true }, [var t, var p, ScalarExpr.Literal { value: LiteralValue.Bool literal }]):
                return PolarsWrapper.StrContains(L(t), L(p), literal: literal.Item, strict: false);
            case ({ IsStartsWith: true }, [var t, var p]): return PolarsWrapper.StrStartsWith(L(t), L(p));
            case ({ IsEndsWith: true }, [var t, var p]): return PolarsWrapper.StrEndsWith(L(t), L(p));
            // Polars finds bytes and splits into lists: the same values by its patterns and lists.
            case ({ IsStrPosition: true }, [var t, ScalarExpr.Literal { value: LiteralValue.String sub }]):
                return L(TextShapes.position(t, sub.Item));
            case ({ IsSplitPart: true }, [var t, ScalarExpr.Literal { value: LiteralValue.String by }, ScalarExpr.Literal { value: LiteralValue.Int64 n }]):
                return L(TextShapes.splitPart(t, by.Item, n.Item));
            case ({ IsStrFind: true }, [var t, var p, ScalarExpr.Literal { value: LiteralValue.Bool literal }]):
                return PolarsWrapper.StrFind(L(t), L(p), literal: literal.Item, strict: false);
            case ({ IsStrSplit: true }, [var t, var by, ScalarExpr.Literal { value: LiteralValue.Bool literal }]):
                return PolarsWrapper.StrSplit(L(t), L(by), inclusive: false, literal: literal.Item, strict: false);
            case ({ IsStrSplit: true }, [var t, var by]):
                return PolarsWrapper.StrSplit(L(t), L(by), inclusive: false, literal: true, strict: false);
            case ({ IsStrSplitN: true }, [var t, var by, ScalarExpr.Literal { value: LiteralValue.Int32 n }]):
            {
                // The native split pads a struct with nulls up to n fields; the IR's list holds only the pieces.
                ExprHandle[] fields = [.. Enumerable.Range(0, n.Item).Select(i => PolarsWrapper.StructFieldByIndex(PolarsWrapper.StrSplitN(L(t), L(by), n.Item), i))];
                return PolarsWrapper.ListDropNulls(PolarsWrapper.ConcatList(fields));
            }
            case ({ IsStrExtract: true }, [var t, var pat, ScalarExpr.Literal { value: LiteralValue.Int32 index }]):
                return PolarsWrapper.StrExtract(L(t), L(pat), index.Item);
            case ({ IsStrExtractGroups: true }, [var t, ScalarExpr.Literal { value: LiteralValue.String pat }]):
                return PolarsWrapper.StrExtractGroups(L(t), pat.Item);
            case ({ IsStrExtractAll: true }, [var t, var pat]): return PolarsWrapper.StrExtractAll(L(t), L(pat));
            case ({ IsStrCountMatches: true }, [var t, var pat, ScalarExpr.Literal { value: LiteralValue.Bool literal }]):
                return PolarsWrapper.StrCountMatches(L(t), L(pat), literal: literal.Item);

            // Temporal
            case ({ IsDtYear: true }, [var a]): return PolarsWrapper.DtYear(L(a));
            case ({ IsDtMonth: true }, [var a]): return PolarsWrapper.DtMonth(L(a));
            case ({ IsDtDay: true }, [var a]): return PolarsWrapper.DtDay(L(a));
            case ({ IsDtOrdinalDay: true }, [var a]): return PolarsWrapper.DtOrdinalDay(L(a));
            case ({ IsDtWeekday: true }, [var a]): return PolarsWrapper.DtWeekday(L(a));
            case ({ IsDtHour: true }, [var a]): return PolarsWrapper.DtHour(L(a));
            case ({ IsDtMinute: true }, [var a]): return PolarsWrapper.DtMinute(L(a));
            case ({ IsDtSecond: true }, [var a]): return PolarsWrapper.DtSecond(L(a));
            case ({ IsDtMillisecond: true }, [var a]): return PolarsWrapper.DtMillisecond(L(a));
            case ({ IsDtMicrosecond: true }, [var a]): return PolarsWrapper.DtMicrosecond(L(a));
            case ({ IsDtNanosecond: true }, [var a]): return PolarsWrapper.DtNanosecond(L(a));
            case ({ IsDtDate: true }, [var a]): return PolarsWrapper.DtDate(L(a));
            case ({ IsDtTime: true }, [var a]): return PolarsWrapper.DtTime(L(a));
            case ({ IsDtTotalDays: true }, [var a]): return PolarsWrapper.DtTotalDays(L(a), fractional: true);
            case ({ IsDtTotalHours: true }, [var a]): return PolarsWrapper.DtTotalHours(L(a), fractional: true);
            case ({ IsDtTotalMinutes: true }, [var a]): return PolarsWrapper.DtTotalMinutes(L(a), fractional: true);
            case ({ IsDtTotalSeconds: true }, [var a]): return PolarsWrapper.DtTotalSeconds(L(a), fractional: true);
            case ({ IsDtTotalMilliseconds: true }, [var a]): return PolarsWrapper.DtTotalMilliseconds(L(a), fractional: true);
            case ({ IsDtTotalMicroseconds: true }, [var a]): return PolarsWrapper.DtTotalMicroseconds(L(a), fractional: true);
            case ({ IsDtTotalNanoseconds: true }, [var a]): return PolarsWrapper.DtTotalNanoseconds(L(a), fractional: true);
            case ({ IsStrToDatetime: true }, [var e, ScalarExpr.Literal { value: LiteralValue.String format }, ScalarExpr.Literal { value: LiteralValue.Bool exact }]):
            {
                string? chrono = string.IsNullOrEmpty(format.Item) ? null : ParseFormat(format.Item);
                return PolarsWrapper.StrToDatetime(e: L(e), unit: PlTimeUnit.Microseconds, timeZone: null!, format: chrono!, strict: false, exact: exact.Item, cache: true, ambiguous: PolarsWrapper.Lit("raise"));
            }
            case ({ IsStrToDatetime: true }, [var e, ScalarExpr.Literal { value: LiteralValue.Null }, ScalarExpr.Literal { value: LiteralValue.Bool exact }]):
                return PolarsWrapper.StrToDatetime(e: L(e), unit: PlTimeUnit.Microseconds, timeZone: null!, format: null!, strict: false, exact: exact.Item, cache: true, ambiguous: PolarsWrapper.Lit("raise"));
            case ({ IsStrToDate: true }, [var e, ScalarExpr.Literal { value: LiteralValue.String format }, ScalarExpr.Literal { value: LiteralValue.Bool exact }]):
                return PolarsWrapper.StrToDate(L(e), ParseFormat(format.Item), strict: false, exact: exact.Item, cache: true);
            case ({ IsStrToDate: true }, [var e, ScalarExpr.Literal { value: LiteralValue.Null }, ScalarExpr.Literal { value: LiteralValue.Bool exact }]):
                return PolarsWrapper.StrToDate(L(e), format: null!, strict: false, exact: exact.Item, cache: true);
            case ({ IsStrToTime: true }, [var e, ScalarExpr.Literal { value: LiteralValue.String format }, ScalarExpr.Literal { value: LiteralValue.Bool exact }]):
                return PolarsWrapper.StrToTime(L(e), ParseFormat(format.Item), strict: false, exact: exact.Item, cache: true);
            case ({ IsStrToTime: true }, [var e, ScalarExpr.Literal { value: LiteralValue.Null }, ScalarExpr.Literal { value: LiteralValue.Bool exact }]):
                return PolarsWrapper.StrToTime(L(e), format: null!, strict: false, exact: exact.Item, cache: true);
            case ({ IsDtFromParts: true }, [var year, var month, var day]): return LowerDateFromParts(L(year), L(month), L(day));
            case ({ IsDtIsLeapYear: true }, [var e]): return PolarsWrapper.DtIsLeapYear(L(e));
            case ({ IsDtToString: true }, [var e, ScalarExpr.Literal { value: LiteralValue.String format }]):
                return PolarsWrapper.DtToString(L(e), DateTimeFormatHelper.ToChronoFormat(format.Item)!);
            case (ScalarFunction.DtToText text, [var e]):
                return PolarsDateText.TryStrftime(text.format, text.culture) is { } strftime
                    ? PolarsWrapper.DtToString(L(e), strftime)
                    : throw new InvalidOperationException($"[Polars.NET.Linq Bug] date text '{text.format}' of culture '{text.culture}', which IsDateTextSupported refuses");
            case (ScalarFunction.FloatToText text, [var e]):
            {
                var symbols = text.symbols;
                return PolarsWrapper.DotNetFloatToString(
                    L(e), symbols.NegativeSign, symbols.PositiveSign, symbols.DecimalSeparator, symbols.NaN, symbols.PositiveInfinity, symbols.NegativeInfinity);
            }
            case (ScalarFunction.CustomNumberText text, [var e]): return LowerCustomNumber(L(e), text.pattern, text.symbols, text.grouping);
            case (ScalarFunction.PercentText text, [var e]):
            {
                var (symbols, layout) = (text.symbols, text.layout);
                return PolarsWrapper.DotNetPercentText(L(e), text.digits, symbols.NegativeSign, symbols.DecimalSeparator, symbols.NaN, symbols.PositiveInfinity,
                    symbols.NegativeInfinity, layout.Symbol, layout.GroupSeparator, [.. layout.Sizes], layout.PositivePattern, layout.NegativePattern);
            }
            case (ScalarFunction.FloatScientific text, [var e]):
            {
                var symbols = text.symbols;
                return PolarsWrapper.DotNetFloatScientific(L(e), text.letter, text.precision, symbols.NegativeSign, symbols.PositiveSign, symbols.DecimalSeparator,
                    symbols.NaN, symbols.PositiveInfinity, symbols.NegativeInfinity);
            }
            case (ScalarFunction.FixedText text, [var e]):
            {
                var (symbols, grouping) = (text.symbols, text.grouping?.Value);
                return PolarsWrapper.DotNetFixedText(L(e), text.digits, symbols.NegativeSign, symbols.DecimalSeparator, symbols.NaN, symbols.PositiveInfinity,
                    symbols.NegativeInfinity, grouping?.Separator, grouping is null ? [] : [.. grouping.Sizes], grouping?.NegativePattern ?? 1);
            }
            case ({ IsDtOffsetBy: true }, [var e, ScalarExpr.Literal { value: LiteralValue.TimeSpan offset }]):
                return PolarsWrapper.DtOffsetBy(L(e), PolarsWrapper.Lit(DurationFormatter.ToPolarsString(offset.Item)));
            // The engine's calendar offset clamps the day to the month's last.
            case ({ IsDtOffsetMonths: true }, [var e, ScalarExpr.Literal { value: LiteralValue.Int32 months }]):
                return PolarsWrapper.DtOffsetBy(L(e), PolarsWrapper.Lit($"{months.Item}mo"));
            // Each row's months, as the offset's text: null months are a null offset (a concatenation in .NET's way reads them as "").
            case ({ IsDtOffsetMonths: true }, [var e, var months]):
            {
                using var text = PolarsVocabulary.ToDataTypeHandle(LogicalTypes.String);
                var count = PolarsWrapper.ExprCast(L(months), PolarsWrapper.DataTypeExprFromDataType(text), strict: false, wrapNumerical: false);
                return PolarsWrapper.DtOffsetBy(L(e), PolarsWrapper.ConcatString([count, PolarsWrapper.Lit("mo")], "", ignoreNulls: false));
            }
            // The instant's wall clock in the zone, the zone then dropped.
            case (ScalarFunction.DtInZone zone, [var e]):
                return PolarsWrapper.DtReplaceTimeZone(PolarsWrapper.DtConvertTimeZone(L(e), zone.zone), null, PolarsWrapper.Lit("raise"), PlNonExistent.Raise);

            // Struct & List
            case ({ IsStructFieldByIndex: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Int64 index }]):
                return PolarsWrapper.StructFieldByIndex(L(a), index.Item);
            case ({ IsStructFieldByIndex: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Int32 index }]):
                return PolarsWrapper.StructFieldByIndex(L(a), index.Item);
            case ({ IsStructFieldByName: true }, [var a, ScalarExpr.Literal { value: LiteralValue.String name }]):
                return PolarsWrapper.StructFieldByName(L(a), [name.Item]);
            // An index below 0 names no item (SEMANTICS.md, ListGet): the engine would count it from the end.
            case ({ IsListGet: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Int32 { Item: >= 0 } or LiteralValue.Int64 { Item: >= 0 } } index]):
                return PolarsWrapper.ListGet(L(a), L(index), nullOnOob: true);
            case ({ IsListGet: true }, [var a, var index]):
                return PolarsWrapper.ListGet(L(a), PolarsWrapper.IfElse(PolarsWrapper.Lt(L(index), PolarsWrapper.Lit(0)), PolarsWrapper.LitNull(), L(index)), nullOnOob: true);
            case (ScalarFunction.ListContains c, [var a, var item]): return PolarsWrapper.ListContains(L(a), L(item), nullsEqual: c.nullsEqual);
            case ({ IsListLen: true }, [var a]): return PolarsWrapper.ListLen(L(a));
            case ({ IsMapGet: true }, [var map, var key]): return PolarsWrapper.MapGet(L(map), L(key));
            case ({ IsMapContainsKey: true }, [var map, var key]): return PolarsWrapper.MapContainsKey(L(map), L(key));
            case ({ IsMapLen: true }, [var map]): return PolarsWrapper.MapLen(L(map));
            case ({ IsMapKeys: true }, [var map]): return PolarsWrapper.MapKeys(L(map));
            case ({ IsMapValues: true }, [var map]): return PolarsWrapper.MapValues(L(map));
            // [key; value; ...; guard]: Polars fails on a null key of any row, so off the guard's rows the map is made of no
            // entry, and is null (SEMANTICS.md, Guards).
            case ({ IsMapOf: true }, var entries) when entries.Length % 2 == 1 && entries.Length > 1:
            {
                ExprHandle Entries()
                {
                    var items = new ExprHandle[entries.Length / 2];
                    for (int i = 0; i < items.Length; i++)
                        items[i] = PolarsWrapper.AsStruct([PolarsWrapper.Alias(L(entries[2 * i]), "key"), PolarsWrapper.Alias(L(entries[2 * i + 1]), "value")]);
                    return PolarsWrapper.ConcatList(items);
                }
                var guard = entries[entries.Length - 1];
                if (guard is ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } }) return PolarsWrapper.ListToMap(Entries());
                var reached = PolarsWrapper.IfElse(L(guard), Entries(), PolarsWrapper.ListHead(Entries(), PolarsWrapper.Lit(0)));
                return PolarsWrapper.IfElse(L(guard), PolarsWrapper.ListToMap(reached), PolarsWrapper.LitNull());
            }
            // The modes in order, the first of them: none, and null, for a list without an item.
            case (ScalarFunction.ListMode { greatest: var greatest }, [var a]):
                return PolarsWrapper.ListGet(PolarsWrapper.ListSort(PolarsWrapper.ListEval(PolarsWrapper.ListDropNulls(L(a)), PolarsWrapper.Mode(PolarsWrapper.Col(""))), descending: greatest, nullsLast: true, maintainOrder: false), PolarsWrapper.Lit(0), nullOnOob: true);
            case ({ IsListUniqueBy: true }, _): throw new NotSupportedException("The items of a list whose keys differ (list_unique_by) are not supported by the Polars engine.");
            case ({ IsListGroupBy: true }, _): throw new NotSupportedException("The items of a list by their keys (list_group_by) are not supported by the Polars engine.");
            case ({ IsListPosition: true }, _): throw new NotSupportedException("The place of an item in a list (list_position) is not supported by the Polars engine.");
            case ({ IsListSelect: true }, _): throw new NotSupportedException("The items of a list by their numbers (list_select, list_where, list_resize) are not supported by the Polars engine.");
            // (A null list has no items, and one without items none.)
            case ({ IsListFlatten: true }, [var a]): return PolarsWrapper.ListEval(L(a), PolarsWrapper.Explode(PolarsWrapper.Col(""), emptyAsNull: false, keepNulls: false));
            case ({ IsListIndices: true } or { IsSeriesCount: true }, _):
                throw new NotSupportedException("range and generate_series over the values of a row or of a query, and as lists, are not supported by the Polars engine.");
            case ({ IsListFold: true }, _): throw new NotSupportedException("A state led through the items of a list (Aggregate(seed, f), list_reduce) is not supported by the Polars engine.");
            case ({ IsMapOfEntries: true } or { IsListZip: true } or { IsListNumbers: true }, _):
                throw new NotSupportedException("Lists side by side (list_zip, map_entries), the numbers of a list's items (WITH ORDINALITY, (x, i) -> ...) and a map of a list of entries (map_from_entries) are not supported by the Polars engine.");
            // Each row's items as a list (a literal item is the same in every row).
            case ({ IsListOf: true }, var items) when items.Length > 0:
                return PolarsWrapper.ConcatList([.. items.Select(L)]);
            case (ScalarFunction.IsIn i, [var a, var b]): return PolarsWrapper.IsIn(L(a), L(b), nullsEqual: i.nullsEqual);
            case ({ IsListSum: true }, [var a]): return PolarsWrapper.ListSum(L(a));
            case ({ IsListMean: true }, [var a]): return PolarsWrapper.ListMean(L(a));
            case ({ IsListMin: true }, [var a]): return PolarsWrapper.ListMin(L(a));
            case ({ IsListMax: true }, [var a]): return PolarsWrapper.ListMax(L(a));
            // Null items left out with their separators: the engine's own rule.
            case (ScalarFunction.ListJoin { skipNulls: true }, [var a, ScalarExpr.Literal { value: LiteralValue.String separator }]):
                return PolarsWrapper.ListJoin(L(a), separator.Item, ignoreNulls: true);
            case ({ IsListJoin: true }, [var a, ScalarExpr.Literal { value: LiteralValue.String separator }]):
            {
                // Elements join as their string form (an Enum as its name), a null as "".
                var emptyForNull = LowerConcatItem(ScalarExpr.NewColumn(""));
                return PolarsWrapper.ListJoin(PolarsWrapper.ListEval(L(a), emptyForNull), separator.Item, ignoreNulls: false);
            }
            case ({ IsListHead: true }, [var a, var c]): return PolarsWrapper.ListHead(L(a), L(c));
            case ({ IsListTail: true }, [var a, var c]): return PolarsWrapper.ListTail(L(a), L(c));
            // An offset or a length below 0 is 0, and a null length gives a null list (SEMANTICS.md); the engine would
            // count an offset from the list's end, and take a null length for the rest of the list.
            case ({ IsListSlice: true }, [var a, var offset, var length]):
            {
                static ScalarExpr NotBelowZero(ScalarExpr count)
                {
                    if (count is ScalarExpr.Literal { value: LiteralValue.Int32 { Item: >= 0 } or LiteralValue.Int64 { Item: >= 0 } }) return count;
                    var zero = ScalarExpr.NewLiteral(LiteralValue.NewInt64(0));
                    return ScalarExpr.NewConditional(ScalarExpr.NewBinary(BinaryOp.Lt, count, zero), zero, count);
                }

                var sliced = PolarsWrapper.ListSlice(L(a), L(NotBelowZero(offset)), L(NotBelowZero(length)));
                return length is ScalarExpr.Literal { value: not LiteralValue.Null } ? sliced : PolarsWrapper.IfElse(PolarsWrapper.IsNull(L(length)), PolarsWrapper.LitNull(), sliced);
            }
            case ({ IsListUnique: true }, [var a]): return PolarsWrapper.ListEval(L(a), PolarsWrapper.ExprUnique(PolarsWrapper.Col("")));
            case ({ IsListReverse: true }, [var a]): return PolarsWrapper.ListEval(L(a), PolarsWrapper.Reverse(PolarsWrapper.Col("")));
            case ({ IsListSort: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Bool descending }]):
                // A null item is the smallest (SEMANTICS.md): first going up, last going down.
                return PolarsWrapper.ListSort(L(a), descending: descending.Item, nullsLast: descending.Item, maintainOrder: false);
            case ({ IsListIntersection: true }, [var a, var b]): return PolarsWrapper.ListSetIntersection(L(a), L(b));
            case ({ IsListUnion: true }, [var a, var b]): return PolarsWrapper.ListSetUnion(L(a), L(b));
            // (The engine's list of lists is their items one behind another, null where one of them is null.)
            case ({ IsListConcat: true }, [var a, var b]): return PolarsWrapper.ConcatList([L(a), L(b)]);
            // The engine's difference puts the last item in the place of one taken out; its intersection keeps the first list's order.
            case ({ IsListDifference: true }, [var a, var b]): return PolarsWrapper.ListSetIntersection(L(a), PolarsWrapper.ListSetDifference(L(a), L(b)));
            case ({ IsListAny: true }, [var t, var condition]):
                return PolarsWrapper.ListGet(PolarsWrapper.ListEval(L(t), PolarsWrapper.Any(OfItem(condition), ignoreNulls: false)), PolarsWrapper.Lit(0), nullOnOob: true);
            case ({ IsListAll: true }, [var t, var condition]):
                return PolarsWrapper.ListGet(PolarsWrapper.ListEval(L(t), PolarsWrapper.All(OfItem(condition), ignoreNulls: false)), PolarsWrapper.Lit(0), nullOnOob: true);
            case ({ IsListEval: true }, [var t, var mapper]): return PolarsWrapper.ListEval(L(t), OfItem(mapper));
            case ({ IsListFilter: true }, [var t, var condition]):
                return PolarsWrapper.ListEval(L(t), PolarsWrapper.Filter(PolarsWrapper.Col(""), OfItem(condition)));

            // JSON
            case ({ IsStrJsonPathMatch: true }, [var a, var b]): return PolarsWrapper.StrJsonPathMatch(L(a), L(b));
            case ({ IsStructJsonEncode: true }, [var a]): return PolarsWrapper.StructJsonEncode(L(a));
            case ({ IsAsStruct: true }, _): return PolarsWrapper.AsStruct(LowerAll(args));
            case (ScalarFunction.StrJsonDecode decode, [var a]):
            {
                using var dt = LowerJsonDataType(decode.targetType);
                return PolarsWrapper.StrJsonDecode(L(a), PolarsWrapper.DataTypeExprFromDataType(dt));
            }

            // Window & Extensions
            case ({ IsShift: true }, [var a, var b]): return PolarsWrapper.Shift(LowerPerRow(a), L(b));
            // The engine's rolling groups: the window (index + offset, index + offset + length] of an integer index.
            case (ScalarFunction.RollingWindow rolling, [var aggregate, ScalarExpr.Column index]):
                return PolarsWrapper.ExprRolling(L(aggregate), PolarsWrapper.Col(index.name), $"{rolling.length}i", $"{rolling.offset}i", PlClosedInterval.Right);
            case (ScalarFunction.Diff diff, [var a, var b]): return PolarsWrapper.Diff(L(a), L(b), PolarsVocabulary.NullBehavior(diff.nullBehavior));
            case (ScalarFunction.Rank rank, [var a, ScalarExpr.Literal { value: LiteralValue.Bool descending }]):
                return PolarsWrapper.Rank(L(a), PolarsVocabulary.RankMethod(rank.method), descending.Item, rank.seed.ToNullable());
            case ({ IsPctChange: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Int64 n }]): return PolarsWrapper.PctChange(L(a), n.Item);
            case (ScalarFunction.Interpolate interpolate, [var a]): return PolarsWrapper.Interpolate(L(a), PolarsVocabulary.InterpolationMethod(interpolate.method));
            case ({ IsInterpolateBy: true }, [var a, var b]): return PolarsWrapper.InterpolateBy(L(a), L(b));
            case ({ IsCumSum: true }, [var a]): return PolarsWrapper.CumSum(LowerPerRow(a), false);
            case ({ IsCumSum: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Bool reverse }]): return PolarsWrapper.CumSum(LowerPerRow(a), reverse.Item);
            case ({ IsCumMin: true }, [var a]): return PolarsWrapper.CumMin(LowerPerRow(a), false);
            case ({ IsCumMin: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Bool reverse }]): return PolarsWrapper.CumMin(LowerPerRow(a), reverse.Item);
            case ({ IsCumMax: true }, [var a]): return PolarsWrapper.CumMax(LowerPerRow(a), false);
            case ({ IsForwardFill: true }, [var a]): return PolarsWrapper.FillNullWithStrategy(LowerPerRow(a), PlFillNullStrategy.Forward, null);
            case ({ IsCumMax: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Bool reverse }]): return PolarsWrapper.CumMax(LowerPerRow(a), reverse.Item);
            case ({ IsCumProd: true }, [var a]): return PolarsWrapper.CumProd(LowerPerRow(a), false);
            case ({ IsCumProd: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Bool reverse }]): return PolarsWrapper.CumProd(LowerPerRow(a), reverse.Item);
            case ({ IsCumCount: true }, [var a]): return PolarsWrapper.CumCount(LowerPerRow(a), false);
            case ({ IsCumCount: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Bool reverse }]): return PolarsWrapper.CumCount(LowerPerRow(a), reverse.Item);
            case ({ IsRegexEscape: true }, [var a]): return PolarsWrapper.StrEscapeRegex(L(a));
            case ({ IsHead: true }, [var a, var b]): return PolarsWrapper.StrHead(L(a), L(b));
            case ({ IsTail: true }, [var a, var b]): return PolarsWrapper.StrTail(L(a), L(b));
            case (ScalarFunction.StrToInteger toInteger, [var a, var b]):
                return PolarsWrapper.StrToInteger(L(a), L(b), PolarsVocabulary.ToDataTypeHandle(toInteger.targetType), strict: false);
            case ({ IsStrToDecimal: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Int32 scale }]): return PolarsWrapper.StrToDecimal(L(a), scale.Item);
            // Of a byte[] (Convert.ToHexString, ToBase64String): a binary value.
            case ({ IsHexEncode: true }, [var a]): return PolarsWrapper.BinHexEncode(L(a));
            case ({ IsHexDecode: true }, [var a]): return PolarsWrapper.StrHexDecode(L(a), false);
            case ({ IsBase64Encode: true }, [var a]): return PolarsWrapper.BinBase64Encode(L(a));
            case ({ IsBase64Decode: true }, [var a]): return PolarsWrapper.StrBase64Decode(L(a), false);
            case (ScalarFunction.Digest digest, [var a]):
            {
                DigestKind kind = digest.algorithm.IsMd5 ? DigestKind.Md5 : digest.algorithm.IsSha1 ? DigestKind.Sha1 : DigestKind.Sha256;
                return PolarsWrapper.Map(L(a), values => TextFunctions.Digested(values, kind), NativeDataTypeResolver.GetDataTypeHandle(typeof(byte[])));
            }
            case ({ IsEditDistance: true } or { IsHashValues: true }, _):
                throw new NotSupportedException("The edit distance of two texts (levenshtein) and the hash of values (hash) are not supported by the Polars engine.");
            case ({ IsTextSimilarity: true }, _):
                throw new NotSupportedException("The likeness of two texts (damerau_levenshtein, hamming, jaccard, jaro_similarity, jaro_winkler_similarity) is not supported by the Polars engine.");
            case ({ IsGraphemeCount: true } or { IsGraphemeSlice: true }, _):
                throw new NotSupportedException("Texts counted in grapheme clusters (length_grapheme, substring_grapheme, left_grapheme, right_grapheme) are not supported by the Polars engine; length, substring, left and right count characters.");
            case ({ IsPathPart: true } or { IsPathNames: true } or { IsPathJoin: true }, _):
                throw new NotSupportedException("SQL's functions of paths (parse_path, parse_filename, parse_dirname, parse_dirpath, path_join) are not supported by the Polars engine.");
            case ({ IsStripAccents: true } or { IsOverlay: true } or { IsUrlEncode: true } or { IsUrlDecode: true } or { IsByteSizeText: true } or { IsParsedByteSize: true } or { IsBinaryDecode: true } or { IsNumberOfBytes: true }, _):
                throw new NotSupportedException("strip_accents, overlay, url_encode, url_decode, format_bytes, parse_formatted_bytes, from_binary, md5_number_lower and md5_number_upper are not supported by the Polars engine.");
            case ({ IsUuidVersion: true } or { IsUuidTime: true }, _):
                throw new NotSupportedException("What a UUID says of itself (uuid_extract_version, uuid_extract_timestamp) is not supported by the Polars engine.");
            case ({ IsBinaryEncode: true } or { IsNumberInBase: true } or { IsBarText: true } or { IsEquiWidthBins: true }, _):
                throw new NotSupportedException("Digits to a base (bin, to_binary, to_base), bars (bar) and bins (equi_width_bins) are not supported by the Polars engine.");
            case (ScalarFunction.JsonRead or ScalarFunction.JsonReadAll or ScalarFunction.JsonMade or ScalarFunction.JsonChanged or ScalarFunction.JsonEntries, _) or ({ IsJsonValid: true }, _):
                throw new NotSupportedException("SQL's functions of JSON (->, ->>, json_..., to_json) are not supported by the Polars engine.");
            case (ScalarFunction.FormattedText, _):
                throw new NotSupportedException("A width, places or groups of digits in format() and printf() are not supported by the Polars engine; {} and %s are.");
            case ({ IsRandomNumber: true } or { IsRandomUuid: true } or { IsAscendingUuid: true }, _):
                throw new NotSupportedException("Random values (random(), uuid(), uuidv7()) are not supported by the Polars engine.");

            // Bitwise operations
            case ({ IsBitLeftShift: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Int32 n }]): return PolarsWrapper.BitLeftShift(L(a), n.Item);
            case ({ IsBitRightShift: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Int32 n }]): return PolarsWrapper.BitRightShift(L(a), n.Item);
            case ({ IsBitwiseCountOnes: true }, [var a]): return PolarsWrapper.BitwiseCountOnes(L(a));
            case ({ IsBitwiseLeadingZeros: true }, [var a]): return PolarsWrapper.BitwiseLeadingZeros(L(a));
            case ({ IsBitwiseTrailingZeros: true }, [var a]): return PolarsWrapper.BitwiseTrailingZeros(L(a));

            // Series & Group-Level Operations
            case ({ IsImplode: true }, [var a]): return PolarsWrapper.Implode(LowerPerRow(a), maintainOrder: true);
            case ({ IsImplode: true }, [var a, ScalarExpr.Literal { value: LiteralValue.Bool maintainOrder }]): return PolarsWrapper.Implode(LowerPerRow(a), maintainOrder: maintainOrder.Item);
            case ({ IsNUnique: true }, [var a]): return PolarsWrapper.NUnique(LowerPerRow(a));
            case ({ IsUnique: true }, [var a]): return PolarsWrapper.ExprUnique(LowerPerRow(a));
            case ({ IsReverseRows: true }, [var a]): return PolarsWrapper.Reverse(LowerPerRow(a));
            case ({ IsListElements: true }, [var a]): return PolarsWrapper.Explode(LowerPerRow(a), emptyAsNull: false, keepNulls: false);
            case ({ IsShuffleRows: true }, [var a]): return PolarsWrapper.ExprShuffle(LowerPerRow(a), null);
            case ({ IsIsFirstDistinct: true }, [var a]): return PolarsWrapper.ExprIsFirstDistinct(LowerPerRow(a));
            // The first of the values whose key is the least (greatest), as LINQ's MinBy / MaxBy: the engine's min_by /
            // max_by leave ties undefined (the streaming engine picks any). Null and NaN keys are passed over, as there.
            case ({ IsMinBy: true }, [var a, var by]):
                return PolarsWrapper.First(PolarsWrapper.Filter(LowerPerRow(a), PolarsWrapper.Eq(LowerPerRow(by), PolarsWrapper.Min(LowerPerRow(by)))), ignoreNulls: false);
            case ({ IsMaxBy: true }, [var a, var by]):
                return PolarsWrapper.First(PolarsWrapper.Filter(LowerPerRow(a), PolarsWrapper.Eq(LowerPerRow(by), PolarsWrapper.Max(LowerPerRow(by)))), ignoreNulls: false);
            case ({ IsFilter: true }, [var a, var predicate]): return PolarsWrapper.Filter(LowerPerRow(a), L(predicate));
            case (ScalarFunction.Quantile quantile, [var a, ScalarExpr.Literal { value: LiteralValue.Float64 q }]):
                return PolarsWrapper.Quantile(LowerPerRow(a), q.Item, PolarsVocabulary.QuantileMethod(quantile.method));
            case ({ IsSeriesGet: true }, [var a, var index]): return PolarsWrapper.Get(LowerPerRow(a), L(index), nullOnOob: true);
            case ({ IsFloatOrderKey: true }, [var value]): return PolarsWrapper.DotNetFloatOrderKey(L(value));
            case ({ IsGuidOrderKey: true }, [var value]): return PolarsWrapper.Map(L(value), GuidOrder.Keys, NativeDataTypeResolver.GetDataTypeHandle(typeof(Guid)));
            case ({ IsCharCode: true }, [var value]): return PolarsWrapper.DotNetCharCode(L(value));
            case ({ IsCharOfCode: true }, [var value]): return PolarsWrapper.DotNetCharOfCode(L(value));
            case ({ IsCompareOrdinal: true }, [var a, var b]): return PolarsWrapper.DotNetCompareOrdinal(L(a), L(b));
            case ({ IsCompareOrdinalIgnoreCase: true }, [var a, var b]): return PolarsWrapper.DotNetCompareOrdinalIgnoreCase(L(a), L(b));
            case ({ IsFoldOrdinal: true }, [var value]): return PolarsWrapper.DotNetFoldOrdinal(L(value));
            case ({ IsSignBit: true }, [var value]): return PolarsWrapper.DotNetSignBit(L(value));
            case ({ IsLog10: true }, [var value]): return PolarsWrapper.DotNetMath(L(value), 0);
            case ({ IsLog2: true }, [var value]): return PolarsWrapper.DotNetMath(L(value), 1);
            case ({ IsAsinh: true }, [var value]): return PolarsWrapper.DotNetMath(L(value), 2);
            case ({ IsAcosh: true }, [var value]): return PolarsWrapper.DotNetMath(L(value), 3);
            case ({ IsAtanh: true }, [var value]): return PolarsWrapper.DotNetMath(L(value), 4);
            case ({ IsGamma: true } or { IsLogGamma: true } or { IsEvenFromZero: true } or { IsFloorRemainder: true } or { IsNextAfter: true } or { IsGreatestCommonDivisor: true }
                or { IsLeastCommonMultiple: true } or { IsFactorial: true } or { IsCombinations: true }, _):
                throw new NotSupportedException($"{fn.Name}: gamma, lgamma, even, fmod, nextafter, gcd, lcm, factorial and binom are not supported by the Polars engine.");
            case ({ IsIEEERemainder: true }, [var x, var y]): return PolarsWrapper.DotNetMath(L(x), L(y), 0);
            case ({ IsScaleB: true }, [var x, var n]): return PolarsWrapper.DotNetMath(L(x), L(n), 1);
            case ({ IsFusedMultiplyAdd: true }, [var a, var b, var c]): return PolarsWrapper.DotNetFusedMultiplyAdd(L(a), L(b), L(c));
            case ({ IsILogB: true }, [var value]): return PolarsWrapper.DotNetILogB(L(value));
            case (ScalarFunction.IntegerHex hex, [var value]): return PolarsWrapper.DotNetIntegerHex(L(value), hex.upper);
            // The order key holds the bytes in the order of the text: its hex digits, grouped 8-4-4-4-12.
            case (ScalarFunction.GuidText text, [var value]):
            {
                var hex = PolarsWrapper.BinHexEncode(PolarsWrapper.Map(L(value), GuidOrder.Keys, NativeDataTypeResolver.GetDataTypeHandle(typeof(Guid))));
                if (text.format is 'N') return hex;
                ExprHandle Part(long start, long length) => PolarsWrapper.StrSlice(PolarsWrapper.CloneExpr(hex), PolarsWrapper.Lit(start), PolarsWrapper.Lit(length));
                var dashed = PolarsWrapper.ConcatString([Part(0, 8), Part(8, 4), Part(12, 4), Part(16, 4), Part(20, 12)], "-", ignoreNulls: false);
                hex.Dispose();
                return text.format switch
                {
                    'B' => PolarsWrapper.ConcatString([PolarsWrapper.Lit("{"), dashed, PolarsWrapper.Lit("}")], "", ignoreNulls: false),
                    'P' => PolarsWrapper.ConcatString([PolarsWrapper.Lit("("), dashed, PolarsWrapper.Lit(")")], "", ignoreNulls: false),
                    _ => dashed,
                };
            }
            // Off the guard's rows the value is null, which is always listed (SEMANTICS.md, Guards).
            case (ScalarFunction.RequireListed listed, [var value, var guard]):
            {
                List<long> asInt64 = [];
                foreach (var v in listed.values)
                    if (v.BoxedValue is not ulong u || u <= long.MaxValue) asInt64.Add(Convert.ToInt64(v.BoxedValue));
                // Values beyond Int64 (a UInt64 enum): the engine's own unmapped-value error remains.
                return asInt64.Count == listed.values.Length
                    ? PolarsWrapper.RequireListedInts(Guarded(L(value), guard), [.. asInt64], listed.message)
                    : L(value);
            }
            case (ScalarFunction.AssertCount assert, [var count, var value, var guard]):
            {
                // A row the guard leaves out counts as the least the check allows.
                var counted = guard.Equals(ScalarExprOps.unguarded)
                    ? count
                    : ScalarExpr.NewConditional(guard, ScalarExpr.NewCast(count, LogicalTypes.Int64, false), ScalarExpr.NewLiteral(LiteralValue.NewInt64(assert.check.Min)));
                // A native check, element by element: the streaming engine runs it (a managed callback made it fall back).
                var check = assert.check;
                var ok = PolarsWrapper.DotNetAssertCount(L(counted), check.Min, check.Max.ToNullable(), check.TooFew.Kind.Tag, check.TooFew.Message, check.TooMany.Kind.Tag, check.TooMany.Message);
                return PolarsWrapper.IfElse(ok, L(value), PolarsWrapper.LitNull());
            }

            default:
                throw new InvalidOperationException($"Unsupported function in PolarsScalarLowerer: {fn.Name}");
        }
    }

    /// <summary>
    /// The date of a year, month and day in the proleptic Gregorian calendar, null where there is none or .NET has none.
    /// The engine's own constructor fails the whole query on such a row. A native kernel reads each part once (written
    /// out as arithmetic, each part was repeated a dozen times, and nested dates grew the plan beyond memory).
    /// </summary>
    /// <summary>The sections of a custom numeric format as the native kernel takes them (DotNetCustomNumber).</summary>
    private static ExprHandle LowerCustomNumber(ExprHandle value, NumberPattern pattern, NumberTextSymbols symbols, NumberGrouping grouping)
    {
        NumberSection?[] sections = [pattern.Positive, pattern.Negative?.Value, pattern.Zero?.Value];
        var texts = new System.Text.StringBuilder();
        int[] lengths = new int[6], numbers = new int[21];
        for (int i = 0; i < 3; i++)
        {
            if (sections[i] is not { } section)
                continue;
            lengths[2 * i] = System.Text.Encoding.UTF8.GetByteCount(section.Prefix);
            lengths[2 * i + 1] = System.Text.Encoding.UTF8.GetByteCount(section.Suffix);
            texts.Append(section.Prefix).Append(section.Suffix);
            ReadOnlySpan<int> row = [1, section.MinInteger, section.MinFraction, section.MaxFraction, section.Grouped ? 1 : 0, section.Scale, section.HasDigits ? 1 : 0];
            row.CopyTo(numbers.AsSpan(7 * i));
        }
        return PolarsWrapper.DotNetCustomNumber(value, System.Text.Encoding.UTF8.GetBytes(texts.ToString()), lengths, numbers, symbols.NegativeSign,
            symbols.DecimalSeparator, symbols.NaN, symbols.PositiveInfinity, symbols.NegativeInfinity, grouping.Separator, [.. grouping.Sizes]);
    }

    private static ExprHandle LowerDateFromParts(ExprHandle year, ExprHandle month, ExprHandle day) =>
        PolarsWrapper.DotNetDateFromParts(year, month, day);

    /// <summary>
    /// Lowers a CLR constant of the given type, to be stored into a column of <paramref name="columnType"/>, to a
    /// native literal ExprHandle (an enum constant takes the column's representation).
    /// </summary>
    public static ExprHandle LowerConstant(object? value, Type t, LogicalType columnType) =>
        Lower(PlanOptimizer.ResolveEnumAssignment(LogicalSchema.Empty, columnType, ScalarExprOps.toLiteral(value, t)));
}
