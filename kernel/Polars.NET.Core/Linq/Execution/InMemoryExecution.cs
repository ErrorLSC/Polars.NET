// The LINQ provider builds generic code at run time (rows of element types known only then): its public entry points
// carry RequiresDynamicCode / RequiresUnreferencedCode, so the analyzer's warnings inside it are silenced here.
#pragma warning disable IL2026, IL2060, IL2067, IL2070, IL2072, IL2075, IL2080, IL2087, IL2090, IL2091, IL3050, IL3051

using System.Linq.Expressions;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Marshalling;
using Polars.NET.Core.Linq.Backend;

namespace Polars.NET.Core.Linq.Execution;

/// <summary>
/// Executing a pipeline that needs the full LINQ-to-Objects fallback: the longest natively compilable prefix runs in
/// Polars, and the rest of the pipeline runs via EnumerableQuery over its materialized rows.
/// </summary>
internal static class InMemoryExecution
{
    /// <summary>
    /// For a pipeline that needs full LINQ-to-Objects fallback, finds the longest prefix of its method-call chain that
    /// compiles without it. Returns the call at which LINQ-to-Objects takes over and the prefix expression that call
    /// consumes, or null when no non-trivial prefix runs natively. <paramref name="effectiveExpr"/> must be the tree the
    /// caller later rewrites, since the prefix is identified by reference.
    /// </summary>
    public static (MethodCallExpression Consumer, Expression Prefix)? TryFindNativePrefix(IQueryProvider provider, Expression effectiveExpr)
    {
        static bool IsQueryable(Type t) => typeof(IQueryable).IsAssignableFrom(t);

        // No step over groups is native but the one that makes them.
        static bool IsStepOverGroups(MethodCallExpression call) =>
            call.Method.Name is not ("GroupBy" or "GroupJoin")
            && ClrTypeHelper.TryGetEnumerableElementType(call.Type) is { } element
            && QueryCompiler.IsGroupingType(element);

        bool CompilesNatively(Expression prefix)
        {
            try
            {
                return provider.CreateQuery(prefix) is IInternalQueryExplainable q && q.IsNativelyExecutable();
            }
            catch
            {
                return false;
            }
        }

        // Method calls along the source spine, outermost first.
        for (var e = effectiveExpr;
             e is MethodCallExpression call && call.Object is null && call.Arguments.Count > 0 && IsQueryable(call.Arguments[0].Type);
             e = call.Arguments[0])
        {
            var consumer = (MethodCallExpression)e;
            var prefix = consumer.Arguments[0];
            // ThenBy needs the ordered sequence its OrderBy produced, so the two are never split.
            bool splitsOrdering = consumer.Method.Name is "ThenBy" or "ThenByDescending";
            if (prefix is MethodCallExpression source && !splitsOrdering && !IsStepOverGroups(source) && CompilesNatively(prefix)) return (consumer, prefix);
        }
        return null;
    }

    /// <summary>Executes the full LINQ expression pipeline in-memory via .NET EnumerableQuery LINQ-to-Objects engine.</summary>
    public static IEnumerable<T> ExecuteRootInMemory<T>(Expression effectiveExpr)
    {
        if (!QueryCompiler.TryFindRootQueryable(effectiveExpr, out var rootExpr, out var rootType))
            throw new InvalidOperationException($"Failed to locate root queryable for in-memory execution: {effectiveExpr}");
        var rootConst = (ConstantExpression)rootExpr;
        var rootQueryable = (IQueryable)rootConst.Value!;
        var rootElemType = ClrTypeHelper.TryGetEnumerableElementType(rootType) ?? rootQueryable.ElementType;
        var casted = LinqReflectionCache.GetEnumerableMethod("Cast", 1, [rootElemType]).Invoke(null, [rootQueryable]);
        var inMemoryArray = LinqReflectionCache.GetEnumerableMethod("ToArray", 1, [rootElemType]).Invoke(null, [casted]);
        var inMemoryQueryable = (IQueryable)LinqReflectionCache.GetQueryableMethod("AsQueryable", 1, [rootElemType]).Invoke(null, [inMemoryArray])!;
        var replacement = Expression.Constant(inMemoryQueryable, typeof(IQueryable<>).MakeGenericType(rootElemType));
        var inMemoryExpr = new RootReplacer(rootConst.Value!, replacement).Visit(effectiveExpr);
        return inMemoryQueryable.Provider.CreateQuery<T>(inMemoryExpr);
    }

    private sealed class RootReplacer(object root, ConstantExpression replacement) : ExpressionVisitor
    {
        protected override Expression VisitConstant(ConstantExpression node) =>
            node.Value is not null && (ReferenceEquals(node.Value, root) || typeof(IPolarsPlanSource).IsAssignableFrom(node.Type))
                ? replacement
                : base.VisitConstant(node);
    }

    private sealed class NodeReplacer(Expression target, Expression replacement) : ExpressionVisitor
    {
        public override Expression? Visit(Expression? node) => ReferenceEquals(node, target) ? replacement : base.Visit(node);
    }

    /// <summary>Replaces the queries of an expression that read nothing around them by their results.</summary>
    private sealed class QueryEvaluator : ExpressionVisitor
    {
        public static readonly QueryEvaluator Instance = new();

        public override Expression? Visit(Expression? node)
        {
            bool isQuery = node switch
            {
                ConstantExpression { Value: IPolarsPlanSource } => true,
                MemberExpression captured => ReadsTable(captured),
                MethodCallExpression call => call.Method.DeclaringType == typeof(Queryable) && ReadsTable(call) && QueryCompiler.ReadsNoParameter(call),
                _ => false,
            };
            if (!isQuery) return base.Visit(node);
            var value = Expression.Lambda<Func<object?>>(Expression.Convert(node!, typeof(object))).Compile().Invoke();
            if (value is IQueryable query)
            {
                var rows = LinqReflectionCache.GetEnumerableMethod("ToArray", 1, [query.ElementType]).Invoke(null, [query]);
                value = LinqReflectionCache.GetQueryableMethod("AsQueryable", 1, [query.ElementType]).Invoke(null, [rows]);
            }
            return Expression.Constant(value, node!.Type);
        }

        // Its source is a table, not the groups already made.
        private static bool ReadsTable(Expression source) => source switch
        {
            ConstantExpression constant => constant.Value is IPolarsPlanSource,
            // A query a lambda captured.
            MemberExpression member => typeof(IQueryable).IsAssignableFrom(member.Type)
                && QueryCompiler.TryEvaluate(member, out var captured) && captured is IPolarsPlanSource,
            MethodCallExpression { Arguments: [var first, ..] } => ReadsTable(first),
            UnaryExpression unary => ReadsTable(unary.Operand),
            _ => false,
        };
    }

    /// <summary>
    /// Executes a pipeline that needs LINQ-to-Objects: the longest natively compilable prefix runs in Polars, and the
    /// rest of the pipeline runs via EnumerableQuery over the materialized prefix rows. Falls back to replaying the
    /// whole pipeline over the in-memory root when no prefix runs natively.
    /// </summary>
    public static IEnumerable<T> Execute<T>(IQueryProvider provider, Expression effectiveExpr)
    {
        if (TryFindNativePrefix(provider, effectiveExpr) is { } split
            && ClrTypeHelper.TryGetEnumerableElementType(split.Prefix.Type) is { } rowType)
        {
            var prefixQuery = provider.CreateQuery(split.Prefix);
            var rows = LinqReflectionCache.GetEnumerableMethod("ToArray", 1, [rowType]).Invoke(null, [prefixQuery]);
            var localRows = (IQueryable)LinqReflectionCache.GetQueryableMethod("AsQueryable", 1, [rowType]).Invoke(null, [rows])!;
            if (split.Prefix.Type.IsAssignableFrom(localRows.GetType()))
            {
                var suffixExpr = new NodeReplacer(split.Prefix, Expression.Constant(localRows, split.Prefix.Type)).Visit(effectiveExpr)!;
                // Steps over groups run here by design, not as a fallback: they order as the engine does, and other queries
                // they read run in the engine, once.
                if (QueryCompiler.IsGroupingType(rowType)) suffixExpr = QueryCompiler.OrderTextOrdinally(QueryEvaluator.Instance.Visit(suffixExpr)!);
                return localRows.Provider.CreateQuery<T>(suffixExpr);
            }
        }
        return ExecuteRootInMemory<T>(effectiveExpr);
    }
}
