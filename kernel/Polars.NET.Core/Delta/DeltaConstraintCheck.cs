using System.Collections.Frozen;
using System.Buffers.Binary;
using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Lakehouse.Delta;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Wrappers;
using Polars.NET.Core.Linq.Backend;
using DeltaType = Kaminari.Seseragi.Lakehouse.Delta.Schema.DeltaType;
using PrimitiveType = Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType;
using DeltaArrayType = Kaminari.Seseragi.Lakehouse.Delta.Schema.ArrayType;
using DeltaDecimalType = Kaminari.Seseragi.Lakehouse.Delta.Schema.DecimalType;
using DeltaMapType = Kaminari.Seseragi.Lakehouse.Delta.Schema.MapType;
using DeltaStructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;

namespace Polars.NET.Core.Delta;

/// <summary>
/// Enforces a table's CHECK constraints and column invariants (<see cref="Constraints"/>) on the rows a write adds,
/// as Spark does: each expression is bound with Spark's semantics (SqlFrontend.BindSparkExpression), and a row whose
/// result is false or null fails the write with <see cref="DeltaConstraintViolationException"/>. The check streams
/// with the rows: each batch's results are computed by the engine, and only a batch holding a violation is read.
/// </summary>
internal static class DeltaConstraintCheck
{
    /// <summary>
    /// The rows (table columns, logical names; consumed) filtered by a check of every constraint of the table, which
    /// passes every row and fails the query on the first violating one; the rows themselves when the table has none.
    /// </summary>
    /// <exception cref="DeltaProtocolException">A constraint is not an expression this kernel can enforce.</exception>
    public static LazyFrameHandle Apply(LazyFrameHandle rows, DeltaStructType schema, IReadOnlyDictionary<string, string>? configuration)
    {
        IReadOnlyList<DeltaConstraint> constraints = Constraints.Of(schema, configuration ?? FrozenDictionary<string, string>.Empty);
        if (constraints.Count == 0) return rows;
        (string, LogicalType)[] columns = TableExpressions.Columns(schema);
        ExprHandle? passes = null;
        foreach (DeltaConstraint constraint in constraints)
        {
            ExprHandle check = Checked(constraint, columns);
            passes = passes is null ? check : PolarsWrapper.And(passes, check);
        }
        return PolarsWrapper.LazyFilter(rows, passes!);
    }

    /// <summary>
    /// A new CHECK constraint bound over the table's columns, as a write will bind it: refused when it is not a
    /// Boolean expression this kernel can enforce.
    /// </summary>
    /// <exception cref="DeltaException">The expression cannot be a CHECK constraint of the table.</exception>
    public static BoundSparkExpression BindNew(DeltaStructType schema, string name, string expression)
    {
        return TableExpressions.Bind(expression, TableExpressions.Columns(schema), SparkExpressionUse.Check, DateTimeOffset.UtcNow,
            e => new DeltaException($"The CHECK constraint '{name}' ({expression}) cannot be added: {e.Reason}", e));
    }

    /// <summary>A bound expression's value over the row, cast to the column's type (a value that does not fit is null).</summary>
    internal static ExprHandle ColumnValue(ScalarExpr expr, DeltaType type)
    {
        using DataTypeHandle target = DeltaKernelScan.EngineType(type);
        return PolarsWrapper.ExprCast(PolarsScalarLowerer.Lower(expr), PolarsWrapper.DataTypeExprFromDataType(target), strict: false, wrapNumerical: false);
    }

    /// <summary>A Boolean expression true on every row, which fails the query on a row violating the constraint.</summary>
    private static ExprHandle Checked(DeltaConstraint constraint, (string, LogicalType)[] columns)
    {
        BoundSparkExpression bound = TableExpressions.Bind(constraint.Text, columns, SparkExpressionUse.Check, DateTimeOffset.UtcNow, e => new DeltaProtocolException(
            $"The table's CHECK constraint {constraint.Name} ({constraint.Expression}) cannot be enforced by this kernel: {e.Reason}"));
        // The values a violation reports: the columns and struct fields the expression reads, by name.
        string[] paths = [.. TableExpressions.ReadPaths(bound.Expr).Order(StringComparer.Ordinal)];
        ExprHandle violated = PolarsWrapper.Not(PolarsWrapper.FillNull(PolarsScalarLowerer.Lower(bound.Expr), PolarsWrapper.Lit(false)));
        ExprHandle payload = PolarsWrapper.AsStruct(
        [
            PolarsWrapper.Alias(violated, "violated"),
            .. paths.Select((path, i) => PolarsWrapper.Alias(PathExpr(path), $"v{i}")),
        ]);
        using DataTypeHandle boolean = NativeDataTypeResolver.GetDataTypeHandle(typeof(bool));
        return PolarsWrapper.Map(payload, batch => Passes(batch, constraint, paths), boolean);

        // True for every row of a batch, or the violation of its first violating row (relayed to the caller).
        static IArrowArray Passes(IArrowArray batch, DeltaConstraint constraint, string[] paths)
        {
            var payload = (StructArray)batch;
            var violated = (BooleanArray)payload.Fields[0];
            for (int i = 0; i < violated.Length; i++)
            {
                if (violated.GetValue(i) == true)
                {
                    KeyValuePair<string, string>[] values = [.. paths.Select((path, f) => KeyValuePair.Create(path, TableExpressions.SparkText(payload.Fields[f + 1], i)))];
                    throw ManagedErrorRelay.Capture(new DeltaConstraintViolationException(constraint.Name, constraint.Expression, values));
                }
            }
            return ConstantArrays.Of(new ArrowScalar(BooleanType.Default, true), violated.Length);
        }
    }

    private static ExprHandle PathExpr(string path)
    {
        string[] parts = path.Split('.');
        ExprHandle e = PolarsWrapper.Col(parts[0]);
        for (int i = 1; i < parts.Length; i++) e = PolarsWrapper.StructFieldByName(e, [parts[i]]);
        return e;
    }

}
