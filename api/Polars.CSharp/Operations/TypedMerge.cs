using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Microsoft.FSharp.Core;
using Polars.CSharp.Linq;
using Polars.NET.Core;
using Polars.NET.Core.Linq;
using Kaminari.Samidare;
using Polars.NET.Core.Linq.Backend;
using Kaminari.Samidare.IR;
using Pl = Polars.CSharp.Polars;

namespace Polars.CSharp;

internal static class MergePropertyHelper
{
    public static string ExtractPropertyName<TTarget, TProp>(Expression<Func<TTarget, TProp>> propertyLambda)
    {
        var body = propertyLambda.Body;
        while (body is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } u)
        {
            body = u.Operand;
        }

        if (body is MemberExpression member)
            return member.Member.Name;

        throw new ArgumentException($"Expression '{propertyLambda}' must refer directly to a property of {typeof(TTarget).Name}.");
    }
}

/// <summary>
/// Compiles the conditions of typed merge clauses into engine expressions over the merge's columns (the target's by
/// name, the source's with <c>suffix</c>), for frame merges and table merges alike.
/// </summary>
internal static class TypedMergeCompile
{
    /// <summary>A condition over a matched pair of rows.</summary>
    public static Expr Matched<TTarget, TSource>(Expression<Func<TTarget, TSource, bool>> condition, string suffix, LogicalSchema schema)
    {
        ArgumentNullException.ThrowIfNull(condition);
        var ctx = TranslationContext.NewMerge(condition.Parameters[0].Name ?? "target", condition.Parameters[1].Name ?? "source", suffix);
        return Compile(ctx, schema, condition, "Condition");
    }

    /// <summary>A condition over a source row (one no target row matches).</summary>
    public static Expr OfSource<TSource>(Expression<Func<TSource, bool>> condition, string suffix, LogicalSchema schema)
    {
        ArgumentNullException.ThrowIfNull(condition);
        var ctx = TranslationContext.NewMerge("", condition.Parameters[0].Name ?? "source", suffix);
        return Compile(ctx, schema, condition, "Source condition");
    }

    /// <summary>A condition over a target row (one no source row matches).</summary>
    public static Expr OfTarget<TTarget>(Expression<Func<TTarget, bool>> condition, LogicalSchema schema)
    {
        ArgumentNullException.ThrowIfNull(condition);
        var ctx = TranslationContext.NewEntity(condition.Parameters[0].Name ?? "target");
        return Compile(ctx, schema, condition, "Target condition");
    }

    private static Expr Compile(TranslationContext ctx, LogicalSchema schema, LambdaExpression condition, string what)
    {
        // Captured values folded into constants, then translated natively.
        var body = QueryCompiler.EvaluateCapturedValues(condition.Body);
        var handle = PolarsExprCompiler.TryCompile(ctx, schema, body)
            ?? throw new NotSupportedException($"{what} expression '{condition}' could not be translated natively.");
        return new Expr(handle);
    }
}

/// <summary>
/// Provides strongly-typed setters for updating Target columns during a Merge operation.
/// </summary>
/// <typeparam name="TTarget">The target entity or record type.</typeparam>
/// <typeparam name="TSource">The source entity or record type.</typeparam>
public class TypedMergeUpdateSetterBuilder<TTarget, TSource>
{
    private readonly string _sourceSuffix;
    private readonly LogicalSchema _schema;
    internal Dictionary<string, IntoExprColumn> Setters { get; } = [];

    internal TypedMergeUpdateSetterBuilder(string sourceSuffix, LogicalSchema schema)
    {
        _sourceSuffix = sourceSuffix;
        _schema = schema;
    }

    /// <summary>
    /// Updates a specific column using an expression referencing Target and Source.
    /// </summary>
    public TypedMergeUpdateSetterBuilder<TTarget, TSource> Set<TProp>(
        Expression<Func<TTarget, TProp>> targetProperty,
        Expression<Func<TTarget, TSource, TProp>> valueExpression)
    {
        string colName = MergePropertyHelper.ExtractPropertyName(targetProperty);

        // 1. Fold external closure references
        var evaluatedBody = QueryCompiler.EvaluateCapturedValues(valueExpression.Body);

        // 2. Build strongly-typed Merge context
        var targetParam = valueExpression.Parameters[0].Name ?? "target";
        var sourceParam = valueExpression.Parameters[1].Name ?? "source";
        var ctx = TranslationContext.NewMerge(targetParam, sourceParam, _sourceSuffix);

        // 3. Translate expression natively
        var exprHandleOpt = PolarsExprCompiler.TryCompileAssignment(ctx, _schema, PolarsExprCompiler.ColumnType(_schema, colName), evaluatedBody);
        if (exprHandleOpt is null)
        {
            throw new NotSupportedException($"Expression '{valueExpression}' could not be translated to a native Polars expression.");
        }

        Setters[colName] = new Expr(exprHandleOpt);
        return this;
    }

    /// <summary>
    /// Updates a specific target column using an expression directly over the Source entity.
    /// </summary>
    public TypedMergeUpdateSetterBuilder<TTarget, TSource> Set<TProp>(
        Expression<Func<TTarget, TProp>> targetProperty,
        Expression<Func<TSource, TProp>> valueExpression)
    {
        string colName = MergePropertyHelper.ExtractPropertyName(targetProperty);

        // 1. Fold external closure references
        var evaluatedBody = QueryCompiler.EvaluateCapturedValues(valueExpression.Body);

        // 2. Source-only context: target is empty string
        var sourceParam = valueExpression.Parameters[0].Name ?? "source";
        var ctx = TranslationContext.NewMerge("", sourceParam, _sourceSuffix);

        // 3. Translate expression natively
        var exprHandleOpt = PolarsExprCompiler.TryCompileAssignment(ctx, _schema, PolarsExprCompiler.ColumnType(_schema, colName), evaluatedBody);
        if (exprHandleOpt is null)
        {
            throw new NotSupportedException($"Expression '{valueExpression}' could not be translated to a native Polars expression.");
        }

        Setters[colName] = new Expr(exprHandleOpt);
        return this;
    }

    /// <summary>
    /// Updates a specific column with a constant value.
    /// </summary>
    public TypedMergeUpdateSetterBuilder<TTarget, TSource> Set<TProp>(
        Expression<Func<TTarget, TProp>> targetProperty,
        TProp value)
    {
        string colName = MergePropertyHelper.ExtractPropertyName(targetProperty);
        var handle = PolarsScalarLowerer.LowerConstant(value!, typeof(TProp), PolarsExprCompiler.ColumnType(_schema, colName));
        Setters[colName] = new Expr(handle);
        return this;
    }
}

/// <summary>
/// Provides strongly-typed setters for inserting new rows during a Merge operation.
/// </summary>
/// <typeparam name="TTarget">The target entity or record type.</typeparam>
/// <typeparam name="TSource">The source entity or record type.</typeparam>
public class TypedMergeInsertSetterBuilder<TTarget, TSource>
{
    private readonly string _sourceSuffix;
    private readonly LogicalSchema _schema;
    internal Dictionary<string, IntoExprColumn> Setters { get; } = [];

    internal TypedMergeInsertSetterBuilder(string sourceSuffix, LogicalSchema schema)
    {
        _sourceSuffix = sourceSuffix;
        _schema = schema;
    }

    /// <summary>
    /// Sets a target column value from an expression over the Source entity.
    /// </summary>
    public TypedMergeInsertSetterBuilder<TTarget, TSource> Set<TProp>(
        Expression<Func<TTarget, TProp>> targetProperty,
        Expression<Func<TSource, TProp>> valueExpression)
    {
        string colName = MergePropertyHelper.ExtractPropertyName(targetProperty);

        // 1. Fold external closure references
        var evaluatedBody = QueryCompiler.EvaluateCapturedValues(valueExpression.Body);

        // 2. Source-only context: target is empty string
        var sourceParam = valueExpression.Parameters[0].Name ?? "source";
        var ctx = TranslationContext.NewMerge("", sourceParam, _sourceSuffix);

        // 3. Translate expression natively
        var exprHandleOpt = PolarsExprCompiler.TryCompileAssignment(ctx, _schema, PolarsExprCompiler.ColumnType(_schema, colName), evaluatedBody);
        if (exprHandleOpt is null)
        {
            throw new NotSupportedException($"Expression '{valueExpression}' could not be translated to a native Polars expression.");
        }

        Setters[colName] = new Expr(exprHandleOpt);
        return this;
    }

    /// <summary>
    /// Sets a target column value to a constant value.
    /// </summary>
    public TypedMergeInsertSetterBuilder<TTarget, TSource> Set<TProp>(
        Expression<Func<TTarget, TProp>> targetProperty,
        TProp value)
    {
        string colName = MergePropertyHelper.ExtractPropertyName(targetProperty);
        var handle = PolarsScalarLowerer.LowerConstant(value!, typeof(TProp), PolarsExprCompiler.ColumnType(_schema, colName));
        Setters[colName] = new Expr(handle);
        return this;
    }
}

/// <summary>
/// Provides strongly-typed setters for updating target rows no source row matches: values read the target's columns only.
/// </summary>
/// <typeparam name="TTarget">The target entity or record type.</typeparam>
public class TypedMergeTargetSetterBuilder<TTarget>
{
    private readonly LogicalSchema _schema;
    internal Dictionary<string, IntoExprColumn> Setters { get; } = [];

    internal TypedMergeTargetSetterBuilder(LogicalSchema schema) => _schema = schema;

    /// <summary>Sets a target column to an expression over the target row.</summary>
    public TypedMergeTargetSetterBuilder<TTarget> Set<TProp>(
        Expression<Func<TTarget, TProp>> targetProperty,
        Expression<Func<TTarget, TProp>> valueExpression)
    {
        string colName = MergePropertyHelper.ExtractPropertyName(targetProperty);
        var evaluatedBody = QueryCompiler.EvaluateCapturedValues(valueExpression.Body);
        var ctx = TranslationContext.NewEntity(valueExpression.Parameters[0].Name ?? "target");
        var handle = PolarsExprCompiler.TryCompileAssignment(ctx, _schema, PolarsExprCompiler.ColumnType(_schema, colName), evaluatedBody)
            ?? throw new NotSupportedException($"Expression '{valueExpression}' could not be translated to a native Polars expression.");
        Setters[colName] = new Expr(handle);
        return this;
    }

    /// <summary>Sets a target column to a constant value.</summary>
    public TypedMergeTargetSetterBuilder<TTarget> Set<TProp>(Expression<Func<TTarget, TProp>> targetProperty, TProp value)
    {
        string colName = MergePropertyHelper.ExtractPropertyName(targetProperty);
        Setters[colName] = new Expr(PolarsScalarLowerer.LowerConstant(value!, typeof(TProp), PolarsExprCompiler.ColumnType(_schema, colName)));
        return this;
    }
}

/// <summary>
/// Action builder for the matched row condition in a typed merge.
/// </summary>
public class MergeMatchedAction<TTarget, TSource>
{
    private readonly string _sourceSuffix;
    internal MergeActionType ActionType { get; private set; } = MergeActionType.MatchedUpdate;
    internal Dictionary<string, IntoExprColumn>? Setters { get; private set; }

    private readonly LogicalSchema _schema;

    internal MergeMatchedAction(string sourceSuffix, LogicalSchema schema)
    {
        _sourceSuffix = sourceSuffix;
        _schema = schema;
    }

    /// <summary>
    /// Updates matched target rows. Optionally configures column-level overrides.
    /// </summary>
    /// <remarks>
    /// Without <paramref name="set"/>, every property the source has takes the source's value, except where that value
    /// is null: the target keeps its own unless the merge has <see cref="MergeBuilderBase{TBuilder}.IncludeNulls"/>.
    /// A property set by <paramref name="set"/> takes its value, null included.
    /// </remarks>
    public void Update(Action<TypedMergeUpdateSetterBuilder<TTarget, TSource>>? set = null)
    {
        ActionType = MergeActionType.MatchedUpdate;
        if (set != null)
        {
            var sb = new TypedMergeUpdateSetterBuilder<TTarget, TSource>(_sourceSuffix, _schema);
            set(sb);
            Setters = sb.Setters;
        }
    }

    /// <summary>
    /// Deletes matched target rows.
    /// </summary>
    public void Delete()
    {
        ActionType = MergeActionType.MatchedDelete;
        Setters = null;
    }
}

/// <summary>
/// Action builder for rows not matched in the target table.
/// </summary>
public class MergeNotMatchedByTargetAction<TTarget, TSource>
{
    private readonly string _sourceSuffix;
    internal Dictionary<string, IntoExprColumn>? Setters { get; private set; }

    private readonly LogicalSchema _schema;

    internal MergeNotMatchedByTargetAction(string sourceSuffix, LogicalSchema schema)
    {
        _sourceSuffix = sourceSuffix;
        _schema = schema;
    }

    /// <summary>
    /// Inserts a new row with optional column overrides.
    /// </summary>
    public void Insert(Action<TypedMergeInsertSetterBuilder<TTarget, TSource>>? set = null)
    {
        if (set != null)
        {
            var sb = new TypedMergeInsertSetterBuilder<TTarget, TSource>(_sourceSuffix, _schema);
            set(sb);
            Setters = sb.Setters;
        }
    }
}

/// <summary>
/// Action builder for target rows not matched by any source row.
/// </summary>
public class MergeNotMatchedBySourceAction<TTarget>
{
    private readonly LogicalSchema? _schema;
    internal MergeActionType ActionType { get; private set; } = MergeActionType.NotMatchedBySourceDelete;
    internal Dictionary<string, IntoExprColumn>? Setters { get; private set; }

    /// <summary>An action that can only delete (it has no columns to set values over).</summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public MergeNotMatchedBySourceAction() { }

    internal MergeNotMatchedBySourceAction(LogicalSchema schema) => _schema = schema;

    /// <summary>
    /// Deletes target rows that do not exist in the incoming source.
    /// </summary>
    public void Delete()
    {
        ActionType = MergeActionType.NotMatchedBySourceDelete;
        Setters = null;
    }

    /// <summary>
    /// Updates target rows that do not exist in the incoming source: the columns <paramref name="set"/> names, from
    /// the target row's values (there is no source row).
    /// </summary>
    public void Update(Action<TypedMergeTargetSetterBuilder<TTarget>> set)
    {
        ArgumentNullException.ThrowIfNull(set);
        var sb = new TypedMergeTargetSetterBuilder<TTarget>(_schema ?? throw new InvalidOperationException("This action has no merge to update rows of."));
        set(sb);
        ActionType = MergeActionType.NotMatchedBySourceUpdate;
        Setters = sb.Setters;
    }
}

/// <summary>
/// A strongly-typed builder for Polars Merge operations.
/// </summary>
/// <typeparam name="TTarget">Type representing target entities/rows.</typeparam>
/// <typeparam name="TSource">Type representing incoming source delta entities/rows.</typeparam>
public class TypedMergeBuilder<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TTarget, TSource> : MergeBuilderBase<TypedMergeBuilder<TTarget, TSource>>
{
    internal TypedMergeBuilder(LazyFrame target, LazyFrame source, string[] on)
        : base(target, source, on)
    {
    }

    /// <summary>
    /// Applies actions (Update or Delete) when a row is matched between Target and Source.
    /// </summary>
    public TypedMergeBuilder<TTarget, TSource> WhenMatched(
            Expression<Func<TTarget, TSource, bool>> condition,
            Action<MergeMatchedAction<TTarget, TSource>> then)
    {
        ArgumentNullException.ThrowIfNull(then);
        Expr condExpr = TypedMergeCompile.Matched(condition, _tmpSfx, TranslationSchema);
        var act = new MergeMatchedAction<TTarget, TSource>(_tmpSfx, TranslationSchema);
        then(act);

        _actions.Add((_actions.Count + 1, act.ActionType, condExpr, act.Setters));
        return this;
    }

    /// <summary>
    /// Unconditional matched action (Update or Delete).
    /// </summary>
    public TypedMergeBuilder<TTarget, TSource> WhenMatched(
        Action<MergeMatchedAction<TTarget, TSource>> then)
    {
        var act = new MergeMatchedAction<TTarget, TSource>(_tmpSfx, TranslationSchema);
        then(act);

        _actions.Add((_actions.Count + 1, act.ActionType, Pl.Lit(true), act.Setters));
        return this;
    }

    /// <summary>
    /// Inserts a new row when a source row does not match any target row, filtered by condition.
    /// </summary>
    public TypedMergeBuilder<TTarget, TSource> WhenNotMatchedByTarget(
            Expression<Func<TSource, bool>> condition,
            Action<MergeNotMatchedByTargetAction<TTarget, TSource>> then)
    {
        ArgumentNullException.ThrowIfNull(then);
        Expr condExpr = TypedMergeCompile.OfSource(condition, _tmpSfx, TranslationSchema);
        var act = new MergeNotMatchedByTargetAction<TTarget, TSource>(_tmpSfx, TranslationSchema);
        then(act);

        _actions.Add((_actions.Count + 1, MergeActionType.NotMatchedInsert, condExpr, act.Setters));
        return this;
    }

    /// <summary>
    /// Unconditionally inserts a new row when a source row does not match any target row.
    /// </summary>
    public TypedMergeBuilder<TTarget, TSource> WhenNotMatchedByTarget(
        Action<MergeNotMatchedByTargetAction<TTarget, TSource>> then)
    {
        var act = new MergeNotMatchedByTargetAction<TTarget, TSource>(_tmpSfx, TranslationSchema);
        then(act);

        _actions.Add((_actions.Count + 1, MergeActionType.NotMatchedInsert, Pl.Lit(true), act.Setters));
        return this;
    }

    /// <summary>
    /// Deletes target rows when they do not match any row in the incoming source.
    /// </summary>
    public TypedMergeBuilder<TTarget, TSource> WhenNotMatchedBySource(
        Expression<Func<TTarget, bool>> condition,
        Action<MergeNotMatchedBySourceAction<TTarget>> then)
    {
        ArgumentNullException.ThrowIfNull(then);
        Expr condExpr = TypedMergeCompile.OfTarget(condition, TranslationSchema);
        var act = new MergeNotMatchedBySourceAction<TTarget>(TranslationSchema);
        then(act);

        _actions.Add((_actions.Count + 1, act.ActionType, condExpr, act.Setters));
        return this;
    }

    /// <summary>
    /// Unconditionally deletes target rows when they do not match any row in the incoming source.
    /// </summary>
    public TypedMergeBuilder<TTarget, TSource> WhenNotMatchedBySource(
        Action<MergeNotMatchedBySourceAction<TTarget>> then)
    {
        var act = new MergeNotMatchedBySourceAction<TTarget>(TranslationSchema);
        then(act);

        _actions.Add((_actions.Count + 1, act.ActionType, Pl.Lit(true), act.Setters));
        return this;
    }

    /// <summary>
    /// Returns the compiled Polars LazyFrame execution plan for this merge.
    /// </summary>
    public LazyFrame ToLazyFrame()
    {
        _srcSchemaCache = _source.CollectSchema().ToFrozenDictionary();
        _tgtSchemaCache = _target.Schema.ToFrozenDictionary();
        ValidateMergePhase();
        return BuildAst();
    }

    /// <summary>
    /// Executes the merge operation eagerly and materializes as a DataFrame.
    /// </summary>
    public DataFrame ToDataFrame(Engine engine = Engine.Auto)
    {
        return ToLazyFrame().Collect(engine);
    }

    /// <summary>
    /// Executes the merge operation eagerly and materializes as a DataFrame, with the rows its clauses inserted, updated
    /// and deleted.
    /// </summary>
    public DataFrame ToDataFrame(out MergeCounts counts, Engine engine = Engine.Auto)
    {
        _srcSchemaCache = _source.CollectSchema().ToFrozenDictionary();
        _tgtSchemaCache = _target.Schema.ToFrozenDictionary();
        ValidateMergePhase();
        return Collect(engine, out counts);
    }

    /// <summary>
    /// Executes the merge operation and materializes directly into strongly-typed target entities.
    /// </summary>
    public List<TTarget> ToList(Engine engine = Engine.Auto)
    {
        using var df = ToDataFrame(engine);
        var cursor = df.Rows<TTarget>();
        return cursor.ToList();
    }

    /// <summary>
    /// Executes the merge operation and materializes directly into strongly-typed target entities, with the rows its
    /// clauses inserted, updated and deleted.
    /// </summary>
    public List<TTarget> ToList(out MergeCounts counts, Engine engine = Engine.Auto)
    {
        using var df = ToDataFrame(out counts, engine);
        return df.Rows<TTarget>().ToList();
    }
    /// <summary>
    /// Compiles the merge plan into an IQueryable pipeline for further native LINQ queries.
    /// </summary>
    [RequiresDynamicCode(AotMessages.LinqProvider)]
    [RequiresUnreferencedCode(AotMessages.LinqProvider)]
    public IQueryable<TTarget> AsQueryable()
    {
        var lf = ToLazyFrame();
        return new PolarsQuery<TTarget>(lf.Handle, CSharpRowCursorMaterializer.Instance, QueryLanguage.CSharp);
    }
}

/// <summary>
/// Extension methods enabling strongly-typed Merge operations on IQueryable and LazyFrames.
/// </summary>
public static class TypedMergeExtensions
{
    /// <summary>
    /// Uniformly extracts a LazyFrame from an IQueryable, converting in-memory sequences when necessary.
    /// </summary>
    internal static LazyFrame ResolveLazyFrame<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IEnumerable<T> sequence)
    {
        // Branch 1: Native Polars-backed queryable
        if (sequence is IPolarsPlanSource planSource)
        {
            return new LazyFrame(planSource.GetCompiledLazyFrameHandle());
        }

        // Branch 2: In-memory sequence (e.g., EnumerableQuery<T> from list.AsQueryable())
        if (sequence is IEnumerable<T> inMemoryRows)
        {
            var df = DataFrame.FromRows(inMemoryRows);
            return df.Lazy();
        }

        throw new NotSupportedException(
            $"Queryable of type '{sequence.GetType().Name}' cannot be converted to a Polars LazyFrame. " +
            $"Ensure it implements IPolarsPlanSource or IEnumerable<{typeof(T).Name}>.");
    }

    /// <summary>
    /// Initiates a strongly-typed Merge builder between two queries.
    /// Supports both native Polars queries and in-memory collections.
    /// </summary>
    [RequiresDynamicCode(AotMessages.LinqProvider)]
    [RequiresUnreferencedCode(AotMessages.LinqProvider)]
    public static TypedMergeBuilder<TTarget, TSource> Merge<TTarget, TSource, TKey>(
        this IEnumerable<TTarget> target,
        IEnumerable<TSource> source,
        Expression<Func<TTarget, TKey>> targetKey,
        Expression<Func<TSource, TKey>> sourceKey)
    {
        var targetLf = ResolveLazyFrame(target);
        var sourceLf = ResolveLazyFrame(source);

        string[] onKeys = ExtractKeyNames(targetKey, sourceKey);
        return new TypedMergeBuilder<TTarget, TSource>(targetLf, sourceLf, onKeys);
    }

    /// <summary>
    /// Overload when target is queryable but source is directly a DataFrame/LazyFrame.
    /// </summary>
    [RequiresDynamicCode(AotMessages.LinqProvider)]
    [RequiresUnreferencedCode(AotMessages.LinqProvider)]
    public static TypedMergeBuilder<TTarget, TSource> Merge<TTarget, TSource, TKey>(
        this IEnumerable<TTarget> target,
        DataFrame source,
        Expression<Func<TTarget, TKey>> targetKey,
        Expression<Func<TSource, TKey>> sourceKey)
    {
        return target.Merge(source.AsQueryable<TSource>(), targetKey, sourceKey);
    }

    private static string[] ExtractKeyNames<TTarget, TSource, TKey>(
        Expression<Func<TTarget, TKey>> targetKey,
        Expression<Func<TSource, TKey>> sourceKey) => KeyNames(targetKey, sourceKey).Target;

    /// <summary>The column names of the target's and the source's key selectors, pairwise.</summary>
    internal static (string[] Target, string[] Source) KeyNames<TTarget, TSource, TKey>(
        Expression<Func<TTarget, TKey>> targetKey,
        Expression<Func<TSource, TKey>> sourceKey)
    {
        static string[] GetNames(LambdaExpression expr)
        {
            var cleanBody = expr.Body is UnaryExpression u ? u.Operand : expr.Body;

            // Single Column: t => t.Id
            if (cleanBody is MemberExpression m)
                return [m.Member.Name];

            // Anonymous object or ValueTuple: t => new { t.A, t.B } or t => (t.A, t.B)
            if (cleanBody is NewExpression ne)
            {
                // Anonymous object: Member.Name
                if (ne.Members != null && ne.Members.Count > 0)
                {
                    return [.. ne.Members.Select(mem => mem.Name)];
                }

                // ValueTuple (t.A, t.B)
                var argNames = ne.Arguments.Select(arg =>
                {
                    var cleanArg = arg is UnaryExpression ua ? ua.Operand : arg;
                    if (cleanArg is MemberExpression ma)
                        return ma.Member.Name;
                    throw new ArgumentException($"Cannot resolve column name from key argument: '{arg}'.");
                }).ToArray();

                if (argNames.Length > 0)
                    return argNames;
            }

            throw new ArgumentException($"Unsupported key selector expression: '{expr}'. Use single property (x => x.Id), anonymous object (x => new {{ x.A, x.B }}), or tuple (x => (x.A, x.B)).");
        }

        var targetCols = GetNames(targetKey);
        var sourceCols = GetNames(sourceKey);

        if (targetCols.Length != sourceCols.Length)
        {
            throw new ArgumentException("Target key and Source key must have the same number of columns.");
        }

        return (targetCols, sourceCols);
    }
    /// <summary>
    /// Initiates a strongly-typed Merge operation between two DataFrames.
    /// </summary>
    [RequiresDynamicCode(AotMessages.LinqProvider)]
    [RequiresUnreferencedCode(AotMessages.LinqProvider)]
    public static TypedMergeBuilder<TTarget, TSource> Merge<TTarget, TSource, TKey>(
        this DataFrame target,
        DataFrame source,
        Expression<Func<TTarget, TKey>> targetKey,
        Expression<Func<TSource, TKey>> sourceKey)
    {
        return target.AsQueryable<TTarget>().Merge(source.AsQueryable<TSource>(), targetKey, sourceKey);
    }
}
