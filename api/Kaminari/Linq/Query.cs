using System.Collections;
using System.Linq.Expressions;
using System.Reflection;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Marshalling;
using Microsoft.FSharp.Core;

namespace Kaminari.Linq;

/// <summary>
/// A query over rows, built with LINQ and run by the managed engine when its rows are asked for (<c>ToList</c>,
/// <c>foreach</c>): the whole of it, or none. A query the engine cannot run as a whole is refused with a
/// <see cref="NotSupportedException"/> that names the parts, before a row is read; no step of it is ever run over the rows
/// in memory instead. One that ends in one value (<c>Count</c>, <c>First</c>, <c>Sum</c>, ...) runs there and then, by the same rule.
/// Made by <see cref="QueryExtensions.AsQuery{T}(IEnumerable{T})"/>.
/// </summary>
public sealed class Query<T> : IOrderedQueryable<T>, IRootQuery, IInternalQueryExplainable, IInternalPlanSource, IBoundQuery
{
    private readonly QueryProvider _provider;
    private readonly bool _isRoot;

    internal Query(QueryProvider provider, Expression? expression)
    {
        _provider = provider;
        _isRoot = expression is null;
        Expression = expression ?? Expression.Constant(this, typeof(IQueryable<T>));
    }

    /// <inheritdoc/>
    public Type ElementType => typeof(T);

    /// <inheritdoc/>
    public Expression Expression { get; }

    /// <inheritdoc/>
    public IQueryProvider Provider => _provider;

    /// <summary>Runs the query: it is compiled and refused here, and its rows are read as they are asked for.</summary>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole.</exception>
    public IEnumerator<T> GetEnumerator()
    {
        var (query, folding) = Bind();
        return PlanRun.Rows<T>(query, folding).GetEnumerator();
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    ILogicalTableSource? IRootQuery.Root => _isRoot ? _provider.Root : null;

    private Expression Compiled => QueryCompiler.SelectGroupsLast(Expression);

    private CompiledPipeline Compile(bool mergeDiagnostics) =>
        QueryCompiler.Compile(EngineBackend.Instance, _provider.Root, typeof(T), Compiled, mergeDiagnostics);

    // Whether the elements are made of the plan's rows in memory, not read as they are.
    private static string? MadeInMemory(CompiledPipeline pipeline)
    {
        if (QueryCompiler.IsGroupingType(typeof(T))) return "groups of rows (IGrouping)";
        return pipeline.Stages.LastOrDefault() switch
        {
            LinqStage.Chunk => "chunks of rows (arrays)",
            LinqStage.AggregateBy => "pairs of a key and what its rows fold to (AggregateBy)",
            { } last when QueryCompiler.IsPostCollect(last) => "made of the rows after they are read",
            _ => null,
        };
    }

    // The elements as another type than the rows are: a cast to a base class or an interface at the end, or elements that are
    // no rows at all (object, an interface: of a query handed on as one of those). Read as what they are asked for, they would be
    // other objects than the rows.
    private QueryRefusedException? Upcast()
    {
        if (Expression is MethodCallExpression { Method.Name: nameof(Queryable.Cast) or nameof(Queryable.OfType), Arguments: [var source] } call
            && call.Method.DeclaringType == typeof(Queryable)
            && ClrTypeHelper.TryGetEnumerableElementType(source.Type) is { } rows
            && rows != typeof(T))
            return Refusals.Upcast(typeof(T), rows);
        // (Groups are elements of their own, refused as such.)
        return !QueryCompiler.IsGroupingType(typeof(T)) && (typeof(T) == typeof(object) || typeof(T).IsInterface || typeof(T).IsAbstract) ? Refusals.Upcast(typeof(T), null) : null;
    }

    // The entities of joins still spread over the plan's columns, packed as the members of the element they are.
    private static CompiledLogicalQuery Packed(CompiledLogicalQuery compiled) =>
        compiled.RowShape.IsEmpty
            ? compiled
            : QueryCompiler.PackRow(compiled.RowShape, compiled.Plan, typeof(T)) switch
            {
                RowPacking.Packed packed => new(packed.Item, compiled.Sources, compiled.Residual, RowShape.Empty, compiled.RowsMayBeMissing),
                { IsUnresolvable: true } => new(compiled.Plan, compiled.Sources, ClientResidual.LinqToObjects, compiled.RowShape, compiled.RowsMayBeMissing),
                _ => compiled,
            };

    /// <summary>The query bound for the engine, or its refusal: nothing is read here.</summary>
    private (CompiledQuery Query, NullFolding Folding) Bind()
    {
        if (Upcast() is { } upcast) throw upcast;
        CompiledPipeline pipeline = Compile(false);
        if (pipeline.Compiled.Residual.IsLinqToObjects) throw Refusals.Client(Reason(pipeline));
        if (MadeInMemory(pipeline) is { } elements) throw Refusals.Elements(elements);
        CompiledLogicalQuery compiled = Packed(pipeline.Compiled);
        switch (compiled.Residual)
        {
            case { IsLinqToObjects: true }:
                throw Refusals.Client("the elements hold a row of a join none of whose columns the query reads.");
            case ClientResidual.RowOps ops:
                throw Refusals.Client(
                    $"{Reason(pipeline)} The steps that are not the engine's: {string.Join("; ", ops.Ops.Select(static op => op.Lambda.ToString()))}.");
        }
        return (PlanRun.Bind(compiled.Plan, compiled.Sources, _provider.Options), PlanRun.Folding(compiled.RowsMayBeMissing));

        static string Reason(CompiledPipeline pipeline) =>
            pipeline.FallbackDiagnostic?.Value is { } reason ? reason : "a step of it is not one the engine has, or reads what an earlier such step made.";
    }

    void IBoundQuery.EnsureRuns() => Bind();

    /// <summary>The plan the compiler makes of the query, as text.</summary>
    internal string Plan => IrOps.Format(Compile(false).Compiled.Plan);

    CompiledLogicalQuery IInternalQueryExplainable.CompileLogicalQuery() => Compile(false).Compiled;

    // The plan of this query for a query that reads it (a side of its join, a subquery): one that is the engine's as a whole.
    FSharpOption<Tuple<LogicalPlan, SourceBinding[]>>? IInternalQueryExplainable.TryGetPureLogicalPlan()
    {
        CompiledPipeline pipeline = Compile(true);
        if (MadeInMemory(pipeline) is not null) return null;
        CompiledLogicalQuery compiled = pipeline.Compiled.RowShape.HasPathScopes ? Packed(pipeline.Compiled) : pipeline.Compiled;
        return ClientResidualOps.isNative(compiled.Residual) ? FSharpOption<Tuple<LogicalPlan, SourceBinding[]>>.Some(Tuple.Create(compiled.Plan, compiled.Sources)) : null;
    }

    bool IInternalQueryExplainable.IsNativelyExecutable()
    {
        CompiledPipeline pipeline = Compile(false);
        return MadeInMemory(pipeline) is null && ClientResidualOps.isNative(Packed(pipeline.Compiled).Residual);
    }

    ILogicalTableSource IInternalQueryExplainable.RootTable => _provider.Root;

    Expression IInternalQueryExplainable.CompiledExpression => Compiled;

    Tuple<CompiledLogicalQuery, bool, FSharpOption<Tuple<Type, Func<object, object>>>> IInternalPlanSource.GetLogicalPlanInfo()
    {
        if (Upcast() is { } upcast) throw upcast;
        CompiledPipeline pipeline = Compile(false);
        return Tuple.Create(pipeline.Compiled, MadeInMemory(pipeline) is not null || !ClientResidualOps.isNative(pipeline.Compiled.Residual), (FSharpOption<Tuple<Type, Func<object, object>>>)null!);
    }
}

/// <summary>The provider of the queries over one table: it makes the queries of their steps, and runs those that end in one value.</summary>
internal sealed class QueryProvider(ILogicalTableSource root, EngineOptions? options) : IQueryProvider
{
    /// <summary>The table every query of this provider reads first.</summary>
    public ILogicalTableSource Root => root;

    /// <summary>The engine's options: null for those it has of itself.</summary>
    public EngineOptions? Options => options;

    public IQueryable CreateQuery(Expression expression)
    {
        Type element = ClrTypeHelper.TryGetEnumerableElementType(expression.Type)
            ?? throw new ArgumentException($"The expression is no sequence: it is of type {expression.Type}.", nameof(expression));
        return (IQueryable)Activator.CreateInstance(
            typeof(Query<>).MakeGenericType(element), BindingFlags.Instance | BindingFlags.NonPublic, null, [this, expression], null)!;
    }

    public IQueryable<TElement> CreateQuery<TElement>(Expression expression) => new Query<TElement>(this, expression);

    public object? Execute(Expression expression) =>
        ExecuteOf.MakeGenericMethod(expression.Type).Invoke(this, BindingFlags.DoNotWrapExceptions, null, [expression], null);

    /// <summary>The value a query ends in.</summary>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole.</exception>
    public TResult Execute<TResult>(Expression expression) =>
        expression is MethodCallExpression call && call.Method.DeclaringType == typeof(Queryable) && QueryCompiler.IsScalarReductionMethod(call.Method)
            ? Terminals.Execute<TResult>(this, call)
            : throw Refusals.Terminal(expression is MethodCallExpression { Method.Name: var name } ? name : expression.NodeType.ToString());

    private static readonly MethodInfo ExecuteOf = typeof(QueryProvider).GetMethod(nameof(Execute), 1, [typeof(Expression)])!;
}
