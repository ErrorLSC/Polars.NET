using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>What a table asks of each row (a CHECK constraint, an invariant), bound over its columns.</summary>
/// <param name="Rule">The rule as the table keeps it.</param>
/// <param name="Holds">What holds of a row that keeps it; false or null of one that breaks it.</param>
/// <param name="Reads">The columns and struct fields it reads, by name: whose values a violation tells.</param>
internal sealed record TableCheck(DeltaConstraint Rule, ScalarExpr Holds, string[][] Reads);

/// <summary>The Spark SQL expressions a table keeps (CHECK constraints, generated columns, defaults), bound over its columns with Spark's semantics for whichever engine computes them.</summary>
internal static class TableExpressions
{
    /// <summary>The table's column defaults in its columns' types, bound as of <paramref name="now"/> (the write's time).</summary>
    /// <exception cref="DeltaProtocolException">A default is not a constant this kernel can compute, or not of the column's type.</exception>
    public static (string Column, ScalarExpr Value, DeltaType Type)[] Defaults(StructType schema, DateTimeOffset now)
    {
        IReadOnlyList<DeltaColumnDefault> defaults = Constraints.ColumnDefaults(schema);
        if (defaults.Count == 0) return [];
        // The table's columns, so that a default reading one is refused as such.
        (string, LogicalType)[] columns = Columns(schema);
        List<(string, ScalarExpr, DeltaType)> bound = [];
        foreach (DeltaColumnDefault column in defaults)
        {
            DeltaType type = schema.Field(column.Column)!.Type;
            // As Spark assigns a default: converted to the column's type.
            string text = $"CAST(({column.Expression}) AS {type})";
            BoundSparkExpression value = Bind(text, columns, SparkExpressionUse.Default, now, e =>
                new DeltaProtocolException($"The default of the column {column.Column} ({column.Expression}) cannot be computed by this kernel: {e.Reason}"));
            bound.Add((column.Column, value.Expr, type));
        }
        return [.. bound];
    }

    /// <summary>
    /// A default about to be declared for a column, as Spark checks it then: a constant this kernel can compute, of a type that can be stored in the column (Spark's store assignment:
    /// numbers into numbers, any value into text and text into any, dates and timestamps into each other, null into anything). Whether the value fits the column shows as it is worked out,
    /// which is the caller's to do, once.
    /// </summary>
    /// <param name="schema">The table's columns.</param>
    /// <param name="column">The column, a top-level column of the schema.</param>
    /// <param name="expression">The default.</param>
    /// <param name="now">The time it is worked out at.</param>
    /// <returns>The value in the column's type.</returns>
    /// <exception cref="DeltaException">The default is not valid for the column.</exception>
    public static ScalarExpr StorableDefault(StructType schema, string column, string expression, DateTimeOffset now)
    {
        DeltaType type = schema.Field(column)!.Type;
        LogicalType declared = LogicalTypeOf(type);
        (string, LogicalType)[] columns = Columns(schema);
        BoundSparkExpression value = Bound(expression);
        if (!CanStoreAssign(value.Type, declared))
            throw DefaultRefused(column, expression, $"a value of type {SqlFrontend.SparkTypeName(value.Type)} cannot be stored in a column of type {SqlFrontend.SparkTypeName(declared)}.");
        return Bound($"CAST(({expression}) AS {type})").Expr;

        BoundSparkExpression Bound(string text) => Bind(text, columns, SparkExpressionUse.Default, now, e => DefaultRefused(column, expression, e.Reason, e));
    }

    /// <summary>A default that is not valid for its column.</summary>
    public static DeltaException DefaultRefused(string column, string expression, string why, Exception? cause = null) => new($"The default {expression} of the column {column} is not valid: {why}", cause);

    // Whether Spark stores a value of a type in a column of another (its ANSI store assignment).
    private static bool CanStoreAssign(LogicalType from, LogicalType to) => from.Display == to.Display || (KindOf(from), KindOf(to)) switch
    {
        (Kind.Null, _) => true,
        (Kind.Numeric, Kind.Numeric) => true,
        (Kind.Datetime, Kind.Datetime) => true,
        (not Kind.Other, Kind.Text) => true,
        (Kind.Text, not Kind.Other) => true,
        _ => false,
    };

    private enum Kind { Null, Numeric, Text, Boolean, Datetime, Binary, Other }

    private static Kind KindOf(LogicalType type) => type switch
    {
        LogicalType.Arrow { arrowType: var t } => t switch
        {
            Apache.Arrow.Types.NullType => Kind.Null,
            Apache.Arrow.Types.BooleanType => Kind.Boolean,
            Apache.Arrow.Types.Int8Type or Apache.Arrow.Types.Int16Type or Apache.Arrow.Types.Int32Type or Apache.Arrow.Types.Int64Type
                or Apache.Arrow.Types.FloatType or Apache.Arrow.Types.DoubleType or Apache.Arrow.Types.Decimal128Type => Kind.Numeric,
            Apache.Arrow.Types.StringType or Apache.Arrow.Types.StringViewType or Apache.Arrow.Types.LargeStringType => Kind.Text,
            Apache.Arrow.Types.Date32Type or Apache.Arrow.Types.TimestampType => Kind.Datetime,
            Apache.Arrow.Types.BinaryType or Apache.Arrow.Types.BinaryViewType or Apache.Arrow.Types.LargeBinaryType => Kind.Binary,
            _ => Kind.Other,
        },
        _ => Kind.Other,
    };

    /// <summary>The table's generated columns, bound over its columns.</summary>
    /// <param name="schema">The table's columns.</param>
    /// <param name="declaring">The columns are being declared (a table created with them): a refusal says the expression is not valid rather than that this kernel cannot compute it.</param>
    /// <exception cref="DeltaProtocolException">A generation expression is not one this kernel can compute.</exception>
    public static (string Column, ScalarExpr Value, DeltaType Type)[] Generated(StructType schema, bool declaring = false)
    {
        IReadOnlyList<DeltaGeneratedColumn> generated = Constraints.GeneratedColumns(schema);
        if (generated.Count == 0) return [];
        (string, LogicalType)[] columns = Columns(schema);
        var names = generated.Select(g => g.Column).ToHashSet(StringComparer.Ordinal);
        List<(string, ScalarExpr, DeltaType)> bound = [];
        foreach (DeltaGeneratedColumn column in generated)
        {
            DeltaException Refused(string why) => declaring
                ? new DeltaException($"The generated column {column.Column} ({column.Expression}) is not valid: {why}")
                : new DeltaProtocolException($"The generated column {column.Column} ({column.Expression}) cannot be computed by this kernel: {why}");
            BoundSparkExpression value = Bind(column.Expression, columns, SparkExpressionUse.Generated, DateTimeOffset.UtcNow, e => Refused(e.Reason));
            if (value.Columns.Contains(column.Column, StringComparer.Ordinal))
                throw Refused("it reads the column itself.");
            if (value.Columns.FirstOrDefault(names.Contains) is { } other)
                throw Refused($"it reads the generated column {other}.");
            DeltaType type = schema.Field(column.Column)!.Type;
            LogicalType declared = LogicalTypeOf(type);
            if (!SameType(value.Type, declared))
                throw Refused($"its type {SqlFrontend.SparkTypeName(value.Type)} is not the column's, {SqlFrontend.SparkTypeName(declared)}.");
            bound.Add((column.Column, value.Expr, type));
        }
        return [.. bound];
    }

    /// <summary>Whether a value of the expression's type is one of the column's (Spark makes them equal).</summary>
    private static bool SameType(LogicalType value, LogicalType column) =>
        value.Display == column.Display || (IsText(value) && IsText(column));

    private static bool IsText(LogicalType t) =>
        t is LogicalType.Arrow { arrowType: Apache.Arrow.Types.StringType or Apache.Arrow.Types.StringViewType or Apache.Arrow.Types.LargeStringType };

    /// <summary>The table's CHECK constraints and invariants, bound over its columns, for a write to ask of its rows.</summary>
    /// <param name="schema">The table's columns.</param>
    /// <param name="configuration">The table's properties, which hold its constraints.</param>
    /// <exception cref="DeltaProtocolException">A constraint is not an expression this kernel can enforce.</exception>
    public static TableCheck[] Checks(StructType schema, IReadOnlyDictionary<string, string> configuration)
    {
        IReadOnlyList<DeltaConstraint> rules = Constraints.Of(schema, configuration);
        if (rules.Count == 0) return [];
        (string, LogicalType)[] columns = Columns(schema);
        return [.. rules.Select(rule =>
        {
            ScalarExpr holds = Bind(rule.Text, columns, SparkExpressionUse.Check, DateTimeOffset.UtcNow,
                e => new DeltaProtocolException($"The table's CHECK constraint {rule.Name} ({rule.Expression}) cannot be enforced by this kernel: {e.Reason}")).Expr;
            return new TableCheck(rule, holds, ReadPaths(holds));
        })];
    }

    /// <summary>Why a CHECK constraint cannot be bound over the columns of <paramref name="schema"/>; null when it can.</summary>
    public static string? Unenforceable(StructType schema, string expression)
    {
        try
        {
            SqlFrontend.BindSparkExpression(expression, Columns(schema), SparkExpressionUse.Check, DeltaSession.TimeZone, DateTimeOffset.UtcNow);
            return null;
        }
        catch (SqlException e)
        {
            return e.Reason;
        }
    }

    /// <summary>
    /// Refuses changing (dropping, renaming, retyping) the column at <paramref name="path"/> when a CHECK constraint or a
    /// generated column reads it, a field inside it or the column holding it, with Spark's messages
    /// (checkDependentExpressions). An expression this kernel cannot bind refuses the change too: whether it reads the
    /// column is unknown.
    /// </summary>
    /// <exception cref="DeltaException">An expression depends on the column.</exception>
    public static void RefuseDependents(Snapshot snapshot, IReadOnlyList<string> path)
    {
        StructType schema = snapshot.Schema;
        (string, LogicalType)[] columns = Columns(schema);
        string column = string.Join('.', path);
        string[] constraints = [.. snapshot.Metadata.Configuration
            .Where(p => p.Key.StartsWith(Constraints.ConfigurationPrefix, StringComparison.OrdinalIgnoreCase) && Reads(p.Value, SparkExpressionUse.Check))
            .Select(p => $"{p.Key} -> {p.Value}")];
        if (constraints.Length > 0)
            throw new DeltaException(
                $"Cannot alter column {column} because this column is referenced by the following check constraint(s):\n{string.Join('\n', constraints)}");
        string[] generated = [.. Constraints.GeneratedColumns(schema)
            .Where(g => Reads(g.Expression, SparkExpressionUse.Generated))
            .Select(g => $"{g.Column} -> {g.Expression}")];
        if (generated.Length > 0)
            throw new DeltaException(
                $"Cannot alter column {column} because this column is referenced by the following generated column(s):\n{string.Join('\n', generated)}");

        // As Spark: the change touches an expression when one path is a prefix of the other (names in any case).
        bool Reads(string expression, SparkExpressionUse use)
        {
            BoundSparkExpression bound = Bind(expression, columns, use, DateTimeOffset.UtcNow, e => new DeltaException(
                $"Cannot alter column {column}: this kernel cannot read the expression {expression} ({e.Reason}), so whether it reads the "
                + "column is unknown; drop the constraint or generated column first.", e));
            return ReadPaths(bound.Expr).Any(read =>
                read.Zip(path).All(p => string.Equals(p.First, p.Second, StringComparison.OrdinalIgnoreCase)));
        }
    }

    /// <summary>
    /// A new CHECK constraint bound over the table's columns, as a write will bind it: refused when it is not a
    /// Boolean expression this kernel can enforce.
    /// </summary>
    /// <exception cref="DeltaException">The expression cannot be a CHECK constraint of the table.</exception>
    public static BoundSparkExpression BindNewCheck(StructType schema, string name, string expression)
    {
        return Bind(expression, Columns(schema), SparkExpressionUse.Check, DateTimeOffset.UtcNow,
            e => new DeltaException($"The CHECK constraint '{name}' ({expression}) cannot be added: {e.Reason}", e));
    }

    /// <summary>The table's columns as the binder takes them: by name, as IR types.</summary>
    public static (string, LogicalType)[] Columns(StructType schema) => [.. schema.Fields.Select(f => (f.Name, LogicalTypeOf(f.Type)))];

    /// <summary>
    /// An expression bound over <paramref name="columns"/> with Spark's semantics, in the session time zone; a binder
    /// refusal is thrown as <paramref name="refused"/> makes it.
    /// </summary>
    public static BoundSparkExpression Bind(
        string expression, (string, LogicalType)[] columns, SparkExpressionUse use, DateTimeOffset now, Func<SqlException, Exception> refused)
    {
        try
        {
            return SqlFrontend.BindSparkExpression(expression, columns, use, DeltaSession.TimeZone, now);
        }
        catch (SqlException e)
        {
            throw refused(e);
        }
    }

    /// <summary>Of <paramref name="columns"/>, those not <paramref name="present"/>.</summary>
    public static HashSet<string> Lacking(IEnumerable<string> columns, IEnumerable<string> present)
    {
        var have = present.ToHashSet(StringComparer.Ordinal);
        return [.. columns.Where(n => !have.Contains(n))];
    }

    /// <summary>
    /// The columns an expression reads, each once, in the order of their names: a column by its name alone, a struct's field by the names down to it. (Not joined: a name may have a dot.)
    /// </summary>
    public static string[][] ReadPaths(ScalarExpr expr)
    {
        List<string[]> paths = [];
        Visit(expr);
        return [.. paths.DistinctBy(static p => string.Join('\0', p), StringComparer.Ordinal).OrderBy(static p => string.Join('.', p), StringComparer.Ordinal)];

        void Visit(ScalarExpr e)
        {
            if (PathOf(e) is { } path)
            {
                paths.Add(path);
                return;
            }
            foreach (ScalarExpr child in ScalarExprOps.children(e)) Visit(child);
        }

        static string[]? PathOf(ScalarExpr e) => e switch
        {
            ScalarExpr.Column c => [c.name],
            ScalarExpr.Function { func.IsStructFieldByName: true, args: [var inner, ScalarExpr.Literal { value: LiteralValue.String field }] }
                when PathOf(inner) is { } parent => [.. parent, field.Item],
            _ => null,
        };
    }

    /// <summary>The IR type a table column is read as, for the binder (TIMESTAMP an instant, TIMESTAMP_NTZ not).</summary>
    public static LogicalType LogicalTypeOf(DeltaType type) => DeltaArrow.TypeOf(type) is { } arrow ? LogicalType.NewArrow(arrow) : LogicalType.Unknown;

    /// <summary>A value as Spark writes it in a violation: dates as days and timestamps as microseconds since the
    /// epoch, floating values as Java does, <c>null</c> for null; a map as Spark shows one, <c>{k -> v, ...}</c> (Spark's
    /// own violation message names the map's Java object instead).</summary>
    public static string SparkText(IArrowArray array, int i)
    {
        if (array.IsNull(i)) return "null";
        return array switch
        {
            BooleanArray a => a.GetValue(i) == true ? "true" : "false",
            Int8Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            Int16Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            Int32Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            Int64Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            DoubleArray a => JavaNumbers.Double(a.GetValue(i)!.Value),
            FloatArray a => JavaNumbers.Float(a.GetValue(i)!.Value),
            // From the unscaled value: a decimal(38) beyond .NET's decimal (28 digits) is printed too.
            Decimal128Array a => DecimalText.Format(
                ArrowBytes.Unscaled(a, i), ((Decimal128Type)a.Data.DataType).Scale, strip: false),
            Date32Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            TimestampArray a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            StringViewArray a => a.GetString(i),
            StringArray a => a.GetString(i),
            MapArray m => "{" + string.Join(", ", Enumerable.Range(m.ValueOffsets[i], m.ValueOffsets[i + 1] - m.ValueOffsets[i])
                .Select(e => SparkText(m.Keys, e) + " -> " + SparkText(m.Values, e))) + "}",
            _ => array.Data.DataType.Name,
        };
    }
}
