using System.Collections;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Kaminari.Inazuma;
using Kaminari.Linq;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Marshalling;
using Microsoft.FSharp.Core;

namespace Kaminari;

/// <summary>
/// A query over rows, built with LINQ and run by the managed engine when its rows are asked for (<c>ToList</c>,
/// <c>foreach</c>): the whole of it, or none. A query the engine cannot run as a whole is refused with a
/// <see cref="NotSupportedException"/> that names the parts, before a row is read; no step of it is ever run over the rows
/// in memory instead. One that ends in one value (<c>Count</c>, <c>First</c>, <c>Sum</c>, ...) runs there and then, by the same rule.
/// Made by the <c>Scan</c> methods of <see cref="Query"/>, over files and rows in memory, and by <see cref="QueryExtensions.AsQuery{T}(IEnumerable{T})"/>.
/// </summary>
public sealed class Query<T> : IOrderedQueryable<T>, IRootQuery, IInternalQueryExplainable, IInternalPlanSource, IBoundQuery
{
    private readonly QueryProvider _provider;
    private readonly bool _isRoot;

    // Where the query upcasts its elements (to object, an interface, a base class): the query of the rows as the type they are, which
    // runs in its place, and whose elements are then handed on as T.
    private readonly Lazy<IBoundQuery?> _rowsUpcast;

    // Where the elements are made of the rows, groups or chunks: the query that gives the rows, and hands on what it makes of them.
    private readonly Lazy<IBoundQuery?> _made;

    internal Query(QueryProvider provider, Expression? expression)
    {
        _provider = provider;
        _isRoot = expression is null;
        Expression = expression ?? Expression.Constant(this, typeof(IQueryable<T>));
        _rowsUpcast = new(() =>
            !_isRoot && ElementUpcast.TryStrip(Expression) is { } rows && ClrTypeHelper.TryGetEnumerableElementType(rows.Type) is { } row && typeof(T).IsAssignableFrom(row)
                ? (IBoundQuery)_provider.CreateQuery(rows)
                : null);
        _made = new(() => _isRoot ? null : ChunksQuery.TryCreate(_provider, Compiled) ?? GroupsQuery.TryCreate(_provider, Expression, typeof(T)));
    }

    /// <inheritdoc/>
    public Type ElementType => typeof(T);

    /// <inheritdoc/>
    public Expression Expression { get; }

    /// <inheritdoc/>
    public IQueryProvider Provider => _provider;

    /// <summary>Runs the query: it is compiled and refused here, and its rows are read as they are asked for.</summary>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole.</exception>
    public IEnumerator<T> GetEnumerator() => ((IBoundQuery)this).Elements<T>();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    ILogicalTableSource? IRootQuery.Root => _isRoot ? _provider.Root : null;

    // The query that runs in place of this one, whose elements are handed on as T.
    private IBoundQuery? InPlace => _rowsUpcast.Value ?? _made.Value;

    private Expression Compiled => QueryCompiler.SelectGroupsLast(QueryCompiler.CollectGivenSequences(QueryCompiler.FoldLists(QueryCompiler.RewriteWhereFSharp(Expression))));

    private CompiledPipeline Compile(bool mergeDiagnostics, bool rowsAlone = false) =>
        QueryCompiler.Compile(EngineBackend.Instance, _provider.Root, typeof(T), Compiled, mergeDiagnostics, rowsAlone);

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

    // Elements asked for as another type than the rows are, beyond what `_rowsUpcast` tells apart (a cast to a type the rows are
    // not known to be of, a step over objects it does not see through): read as what they are asked for, they would be other
    // objects than the rows.
    private QueryRefusedException? Upcast()
    {
        if (QueryCall.Of(Expression) is { Name: nameof(Queryable.Cast) or nameof(Queryable.OfType), Arguments: [var source] }
            && ClrTypeHelper.TryGetEnumerableElementType(source.Type) is { } rows
            && rows != typeof(T))
            return Refusals.Upcast(typeof(T), rows);
        // (Groups are elements of their own; a sequence for each row, the matches of a GroupJoin or the items of a list in order, is read as a list of its rows.)
        return !QueryCompiler.IsGroupingType(typeof(T)) && !(typeof(T).IsGenericType && typeof(T).GetGenericTypeDefinition() is var of && (of == typeof(IEnumerable<>) || of == typeof(IOrderedEnumerable<>))) && (typeof(T) == typeof(object) || typeof(T).IsInterface || typeof(T).IsAbstract) ? Refusals.Upcast(typeof(T), null) : null;
    }

    // The entities of joins still spread over the plan's columns, packed as the members of the element they are.
    private static CompiledLogicalQuery Packed(CompiledLogicalQuery compiled) =>
        compiled.RowShape.IsEmpty
            ? compiled
            : QueryCompiler.PackRow(compiled.RowShape, compiled.Plan, typeof(T)) switch
            {
                RowPacking.Packed packed => new(packed.Item, compiled.Sources, compiled.Residual, RowShape.Empty, compiled.RowsMayBeMissing, compiled.InOrder),
                { IsUnresolvable: true } => new(compiled.Plan, compiled.Sources, ClientResidual.LinqToObjects, compiled.RowShape, compiled.RowsMayBeMissing, compiled.InOrder),
                _ => compiled,
            };

    /// <summary>The query bound for the engine, or its refusal: nothing is read here.</summary>
    private ValueTask<(CompiledQuery Query, RowReading Reading)> BindAsync(bool async, CancellationToken cancellationToken) => LiveTables.PlanAsync(() =>
    {
        var (compiled, reading) = Planned();
        return (PlanRun.Bind(compiled.Plan, compiled.Sources, _provider.Options, compiled.InOrder), reading);
    }, async, cancellationToken);

    /// <summary>The query's plan, the engine's as a whole, or its refusal.</summary>
    private (CompiledLogicalQuery Compiled, RowReading Reading) Planned()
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
        return (compiled, RowReading.Of(compiled.RowsMayBeMissing, (string member, out string read, out Type type) => QueryCompiler.TryFindMissingMemberRead(pipeline.Stages, member, out read, out type)));

        static string Reason(CompiledPipeline pipeline) =>
            pipeline.FallbackDiagnostic?.Value is { } reason ? reason : "a step of it is not one the engine has, or reads what an earlier such step made.";
    }

    /// <summary>Runs the query: its rows as a frame, whose columns are the members of <typeparamref name="T"/> in their order; without <paramref name="async"/> the task is done when it returns.</summary>
    /// <param name="folding">Which rows of nulls alone are missing objects; null: those the query says.</param>
    /// <param name="name">The name of the column of rows that are one value each; null: that of the column they come from (<see cref="ValueNames"/>).</param>
    /// <param name="async">Whether to await the sources.</param>
    /// <param name="cancellationToken">Gives up.</param>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole, or its elements are no rows.</exception>
    /// <exception cref="InvalidOperationException">A member that holds no null would get one.</exception>
    internal async ValueTask<DataFrame<T>> CollectAsync(NullFolding? folding, string? name, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (InPlace is { } other)
        {
            await other.PlannedAsync(async, cancellationToken).ConfigureAwait(false); // (Of elements that are made of the rows this is the refusal.)
            throw Refusals.Upcast(typeof(T), null);
        }
        var (compiled, reading) = await LiveTables.PlanAsync(Planned, async, cancellationToken).ConfigureAwait(false);
        CompiledQuery query = PlanRun.Bind(compiled.Plan, compiled.Sources, _provider.Options, compiled.InOrder);
        if (folding is { } said) reading = reading with { Folding = said };
        FrameColumns columns = FrameColumns.Of(query.Schema, FileColumns.MembersOf<T>(), name ?? ValueNames.Of(compiled.Plan, compiled.Sources, query.Schema.FieldsList[0].Name));
        HeldRows rows = new(columns.Schema, await HeldRows.GatherAsync(query.Execute(), columns.Shape, async, cancellationToken).ConfigureAwait(false));
        try
        {
            RowReader<T>.EnsureReads(rows, columns.Needed, reading);
            return new(rows, columns.Nodes, reading.Folding, columns.AreValues);
        }
        catch
        {
            rows.Dispose();
            throw;
        }
    }

    void IBoundQuery.EnsureRuns()
    {
        if (InPlace is { } other) other.EnsureRuns();
        else DualMode.Sync(BindAsync(false, CancellationToken.None));
    }

    async ValueTask<PlannedRows> IBoundQuery.PlannedAsync(bool async, CancellationToken cancellationToken)
    {
        if (InPlace is { } other) return await other.PlannedAsync(async, cancellationToken).ConfigureAwait(false);
        CompiledLogicalQuery compiled = (await LiveTables.PlanAsync(Planned, async, cancellationToken).ConfigureAwait(false)).Compiled;
        return new(compiled.Plan, compiled.Sources, compiled.InOrder, _provider.Options, typeof(T), FileColumns.MembersOf<T>());
    }

    PlannedRows IBoundQuery.Beneath() => InPlace?.Beneath() ?? DualMode.Sync(((IBoundQuery)this).PlannedAsync(false, CancellationToken.None));

    async ValueTask<IEnumerable> IBoundQuery.ElementsAsync(bool async, CancellationToken cancellationToken) =>
        await ((IBoundQuery)this).ListAsync<T>(async, cancellationToken).ConfigureAwait(false);

    IEnumerator<TAs> IBoundQuery.Elements<TAs>()
    {
        if (InPlace is { } other) return other.Elements<TAs>();
        var (query, reading) = DualMode.Sync(BindAsync(false, CancellationToken.None));
        IEnumerable<T> rows = PlanRun.Rows<T>(query, reading);
        return (rows as IEnumerable<TAs> ?? rows.Cast<TAs>()).GetEnumerator();
    }

    async IAsyncEnumerable<TAs> IBoundQuery.ElementsAsync<TAs>([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (InPlace is { } other)
        {
            await foreach (TAs row in other.ElementsAsync<TAs>(cancellationToken).ConfigureAwait(false)) yield return row;
            yield break;
        }
        var (query, reading) = await BindAsync(true, cancellationToken).ConfigureAwait(false);
        await foreach (T row in PlanRun.RowsAsync<T>(query, reading, cancellationToken).ConfigureAwait(false)) yield return (TAs)(object?)row!;
    }

    async ValueTask<List<TAs>> IBoundQuery.ListAsync<TAs>(bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (InPlace is { } other) return await other.ListAsync<TAs>(async, cancellationToken).ConfigureAwait(false);
        var (query, reading) = await BindAsync(async, cancellationToken).ConfigureAwait(false);
        List<T> rows = await PlanRun.ListAsync<T>(query, reading, int.MaxValue, async, cancellationToken).ConfigureAwait(false);
        return rows as List<TAs> ?? [.. rows.Cast<TAs>()];
    }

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

    /// <summary>The query as a table for SQL: the table it reads, where it has no step, else its plan.</summary>
    /// <exception cref="NotSupportedException">It is not the engine's as a whole.</exception>
    internal ILogicalTableSource AsTable()
    {
        if (_isRoot) return _provider.Root;
        if (_rowsUpcast.Value is Query<T> rows) return rows.AsTable();
        if (((IInternalQueryExplainable)this).TryGetPureLogicalPlan()?.Value is var (plan, sources) && Upcast() is null) return SqlFrontend.Table(ClrTypeHelper.NameOf(typeof(T)), plan, sources);
        ((IBoundQuery)this).EnsureRuns();
        throw Refusals.Elements(ClrTypeHelper.NameOf(typeof(T)));
    }

    bool IInternalQueryExplainable.IsNativelyExecutable()
    {
        CompiledPipeline pipeline = Compile(false);
        return MadeInMemory(pipeline) is null && ClientResidualOps.isNative(Packed(pipeline.Compiled).Residual);
    }

    ILogicalTableSource IInternalQueryExplainable.RootTable => _provider.Root;

    Expression IInternalQueryExplainable.CompiledExpression => Compiled;

    Tuple<CompiledLogicalQuery, bool, FSharpOption<Tuple<Type, Func<object, object>>>> IInternalPlanSource.GetLogicalPlanInfo(bool rowsAlone)
    {
        // (Whatever type the elements are asked for as, the rows are the same, and so is how many there are.)
        if (_rowsUpcast.Value is { } rows) return ((IInternalPlanSource)rows).GetLogicalPlanInfo(rowsAlone);
        if (Upcast() is { } upcast) throw upcast;
        CompiledPipeline pipeline = Compile(false, rowsAlone);
        return Tuple.Create(pipeline.Compiled, MadeInMemory(pipeline) is not null || !ClientResidualOps.isNative(pipeline.Compiled.Residual), (FSharpOption<Tuple<Type, Func<object, object>>>)null!);
    }
}

/// <summary>The provider of the queries over one table: it makes the queries of their steps, and runs those that end in one value.</summary>
internal sealed class QueryProvider(ILogicalTableSource root, EngineOptions? options) : IQueryProvider
{
    /// <summary>The table every query of this provider reads first.</summary>
    public ILogicalTableSource Root => TableAsk.Latest(root);

    /// <summary>The engine's options: null for those it has of itself.</summary>
    public EngineOptions? Options => options;

    public IQueryable CreateQuery(Expression expression)
    {
        Type element = ClrTypeHelper.TryGetEnumerableElementType(expression.Type)
            ?? throw new ArgumentException($"The expression is no sequence: it is of type {expression.Type}.", nameof(expression));
        return ElementCode.Of(element).Query(this, expression);
    }

    // (What only names find, and trimming would take away: the operators a tree over decimals is built with, by the compiler's code in the caller.)
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicMethods, typeof(decimal))]
    public IQueryable<TElement> CreateQuery<TElement>(Expression expression) => new Query<TElement>(this, expression);

    public object? Execute(Expression expression) =>
        DualMode.Sync(ExecuteAsync(expression, async: false, CancellationToken.None));

    private ValueTask<object?> ExecuteAsync(Expression expression, bool async, CancellationToken cancellationToken) =>
        ElementCode.Of(expression.Type).ExecuteAsync(this, expression, async, cancellationToken);

    /// <summary>The value a query ends in.</summary>
    /// <exception cref="NotSupportedException">The query cannot run in the engine as a whole.</exception>
    public TResult Execute<TResult>(Expression expression) => DualMode.Sync(ExecuteAsync<TResult>(expression, async: false, CancellationToken.None));

    /// <summary>The same, awaited where the engine waits for a source; without <paramref name="async"/> the task is done when it returns.</summary>
    public async ValueTask<TResult> ExecuteAsync<TResult>(Expression expression, bool async, CancellationToken cancellationToken)
    {
        // One element of rows asked for as another type than they are: the element as the type it is, handed on. (None of a value type is null.)
        if (ElementUpcast.TryStripTerminal(expression) is { } narrowed)
            return await ExecuteAsync(narrowed, async, cancellationToken).ConfigureAwait(false) is { } element ? (TResult)element : default!;
        return QueryCompiler.IsScalarTerminal(expression)
            ? await Terminals.ExecuteAsync<TResult>(this, (MethodCallExpression)expression, async, cancellationToken).ConfigureAwait(false)
            : throw Refusals.Terminal(QueryCall.NameOf(expression));
    }
}
