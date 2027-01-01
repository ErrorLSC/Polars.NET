using A = Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Linq.Backend;
using Polars.NET.Core.Wrappers;

namespace Polars.NET.Core.Delta;

/// <summary>
/// A table's column defaults (<see cref="Constraints.ColumnDefaults"/>, feature allowColumnDefaults) as engine
/// constants: what a write gives a column its rows lack (an append, a merge's inserted rows), as Spark does. A value
/// given for the column, null included, is kept. Bound once per write, so <c>current_timestamp()</c> is one instant
/// for all its rows.
/// </summary>
internal sealed class DeltaColumnDefaults
{
    private readonly (string Column, ScalarExpr Value, DeltaType Type)[] _columns;

    private DeltaColumnDefaults((string, ScalarExpr, DeltaType)[] columns) => _columns = columns;

    /// <summary>The columns that have a default.</summary>
    public IEnumerable<string> Names => _columns.Select(c => c.Column);

    /// <summary>The table's column defaults, bound as of <paramref name="now"/> (the write's time).</summary>
    /// <exception cref="DeltaProtocolException">A default is not a constant this kernel can compute, or not of the
    /// column's type.</exception>
    public static DeltaColumnDefaults Of(StructType schema, DateTimeOffset now)
    {
        return new DeltaColumnDefaults(TableExpressions.Defaults(schema, now));
    }

    /// <summary>
    /// Checks a default about to be declared for a column of the schema, as Spark checks it when it is declared: a
    /// constant this kernel can compute, of a type that can be stored in the column (Spark's store assignment:
    /// numbers into numbers, any value into text and text into any, dates and timestamps into each other, null into
    /// anything), whose value fits the column (computed once, as Spark computes it).
    /// </summary>
    /// <param name="schema">The table's columns.</param>
    /// <param name="column">The column, a top-level column of the schema.</param>
    /// <param name="expression">The default.</param>
    /// <exception cref="DeltaException">The default is not valid for the column.</exception>
    public static void Validate(StructType schema, string column, string expression)
    {
        ScalarExpr value = TableExpressions.StorableDefault(schema, column, expression, DateTimeOffset.UtcNow);

        // Computed once, as the column's type: a value that does not fit fails here rather than at the first write. Over one
        // row: a failing computation that reads no row runs only where there are rows (none, nothing is computed).
        ExprHandle computed = DeltaConstraintCheck.ColumnValue(value, schema.Field(column)!.Type);
        try
        {
            using DataFrameHandle none = PolarsWrapper.DataFrameNew([]);
            var oneRow = PolarsWrapper.LazySelect(PolarsWrapper.DataFrameToLazy(none), [PolarsWrapper.Alias(PolarsWrapper.Lit(0), "row")]);
            using DataFrameHandle result = PolarsWrapper.LazyCollect(
                PolarsWrapper.LazySelect(oneRow, [PolarsWrapper.Alias(computed, "v")]), PlEngine.Auto);
        }
        // The engine relays a failing conversion or arithmetic as .NET's own exception (see ManagedErrorRelay).
        catch (Exception e) when (e is PolarsException or ArithmeticException or InvalidCastException or FormatException)
        {
            throw TableExpressions.DefaultRefused(column, expression, $"its value cannot be stored in the column: {(e is PolarsException { InnerException: { } inner } ? inner : e).Message}", e);
        }
    }

    /// <summary>The columns with a default a frame's columns lack.</summary>
    public HashSet<string> Missing(IEnumerable<string> present) => TableExpressions.Lacking(Names, present);

    /// <summary>The rows (table columns; consumed) with the <paramref name="columns"/> set to their defaults, on the
    /// rows <paramref name="where"/> holds for (each call one expression) when given, the other rows' values kept.</summary>
    public LazyFrameHandle Fill(LazyFrameHandle rows, IReadOnlySet<string> columns, Func<ExprHandle>? where = null)
    {
        ExprHandle[] filled =
        [
            .. _columns.Where(c => columns.Contains(c.Column)).Select(c =>
            {
                ExprHandle value = DeltaConstraintCheck.ColumnValue(c.Value, c.Type);
                return PolarsWrapper.Alias(where is null ? value : PolarsWrapper.IfElse(where(), value, PolarsWrapper.Col(c.Column)), c.Column);
            }),
        ];
        return filled.Length == 0 ? rows : PolarsWrapper.LazyWithColumns(rows, filled);
    }
}
