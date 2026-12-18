using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Kaminari.Samidare.IR;
using Polars.NET.Core.Linq.Backend;
using Polars.NET.Core;
using Polars.NET.Core.Merging;
using Pl = Polars.CSharp.Polars;
using Kaminari.Sazanami.Concurrency;

namespace Polars.CSharp;

/// <summary>
/// A Delta table whose rows are <typeparamref name="TRow"/>s, at a path or in Unity Catalog (see
/// <see cref="Delta.Table{TRow}"/>, <see cref="UnityCatalog.Table{TRow}"/>). Nothing is read until an operation runs.
/// </summary>
/// <typeparam name="TRow">The type of the table's rows: its properties name the columns.</typeparam>
public sealed class DeltaTable<TRow>
{
    private readonly TypedTableTarget _target;

    internal DeltaTable(TypedTableTarget target) => _target = target;

    /// <summary>
    /// Starts a merge of <paramref name="source"/> into the table, as SQL <c>MERGE INTO</c> (Spark with Delta), the rows
    /// matched by <paramref name="targetKey"/> = <paramref name="sourceKey"/>; <see cref="TypedTableMergeBuilder{TTarget, TSource}.Execute"/>
    /// commits it. The source may be a list, an array, or a query (<c>df.AsQueryable&lt;T&gt;()</c>, LINQ over a frame).
    /// </summary>
    /// <example>
    /// <code>
    /// Delta.Table&lt;Product&gt;("./lake/products")
    ///     .Merge(changes, t =&gt; t.Id, s =&gt; s.ProductId)
    ///     .WhenMatched((t, s) =&gt; s.Deleted, m =&gt; m.Delete())
    ///     .WhenMatched(m =&gt; m.Update(set =&gt; set.Set(t =&gt; t.Price, (t, s) =&gt; s.Price)))
    ///     .WhenNotMatchedByTarget(n =&gt; n.Insert())
    ///     .Execute();
    /// </code>
    /// </example>
    [RequiresDynamicCode(AotMessages.LinqProvider)]
    [RequiresUnreferencedCode(AotMessages.LinqProvider)]
    public TypedTableMergeBuilder<TRow, TSource> Merge<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey>(
        IEnumerable<TSource> source, Expression<Func<TRow, TKey>> targetKey, Expression<Func<TSource, TKey>> sourceKey) =>
        _target.Merge(source, targetKey, sourceKey);
}

/// <summary>
/// An Apache Iceberg table whose rows are <typeparamref name="TRow"/>s, at a path or in a REST catalog (see
/// <see cref="Iceberg.Table{TRow}"/>, <see cref="IcebergRestCatalog.Table{TRow}"/>). Nothing is read until an operation runs.
/// </summary>
/// <typeparam name="TRow">The type of the table's rows: its properties name the columns.</typeparam>
public sealed class IcebergTable<TRow>
{
    private readonly TypedTableTarget _target;

    internal IcebergTable(TypedTableTarget target) => _target = target;

    /// <summary>
    /// Starts a merge of <paramref name="source"/> into the table, as SQL <c>MERGE INTO</c> (Spark with Iceberg), the
    /// rows matched by <paramref name="targetKey"/> = <paramref name="sourceKey"/>; <see cref="TypedTableMergeBuilder{TTarget, TSource}.Execute"/>
    /// commits it as one snapshot. The source may be a list, an array, or a query (<c>df.AsQueryable&lt;T&gt;()</c>, LINQ over a frame).
    /// </summary>
    [RequiresDynamicCode(AotMessages.LinqProvider)]
    [RequiresUnreferencedCode(AotMessages.LinqProvider)]
    public TypedTableMergeBuilder<TRow, TSource> Merge<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey>(
        IEnumerable<TSource> source, Expression<Func<TRow, TKey>> targetKey, Expression<Func<TSource, TKey>> sourceKey) =>
        _target.Merge(source, targetKey, sourceKey);
}

/// <summary>
/// A table's merge of <paramref name="source"/> by <paramref name="keys"/> with <paramref name="clauses"/> (consumed), blocking
/// or asynchronous (<paramref name="async"/>; cancelled until its commit is sent).
/// </summary>
internal delegate ValueTask<MergeRowCounts> TableMerge(LazyFrame source, string[] keys, IReadOnlyList<MergeClause> clauses, bool async, CancellationToken cancellationToken);

/// <summary>
/// Where a typed table's operations go: its rows (for the column types expressions are compiled against), the suffix its
/// merge gives source columns, and its merge.
/// </summary>
internal sealed class TypedTableTarget(Func<LazyFrame> scan, string sourceSuffix, TableMerge merge)
{
    [RequiresDynamicCode(AotMessages.LinqProvider)]
    [RequiresUnreferencedCode(AotMessages.LinqProvider)]
    public TypedTableMergeBuilder<TTarget, TSource> Merge<TTarget, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, TKey>(
        IEnumerable<TSource> source, Expression<Func<TTarget, TKey>> targetKey, Expression<Func<TSource, TKey>> sourceKey)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(targetKey);
        ArgumentNullException.ThrowIfNull(sourceKey);
        (string[] keys, string[] sourceKeys) = TypedMergeExtensions.KeyNames(targetKey, sourceKey);
        LazyFrame rows = TypedMergeExtensions.ResolveLazyFrame(source);

        // A source key named otherwise is merged under the target's name too (its own column is passed over by clauses
        // of whole rows, and stays readable as itself).
        int[] renamed = [.. Enumerable.Range(0, keys.Length).Where(i => keys[i] != sourceKeys[i])];
        if (renamed.Length > 0)
        {
            using PolarsSchema columns = rows.CollectSchema();
            foreach (int i in renamed)
            {
                if (columns.ContainsKey(keys[i]))
                    throw new ArgumentException($"The source's key '{sourceKeys[i]}' is merged as the table's '{keys[i]}', but the source has a column "
                                                + $"'{keys[i]}' of its own: rename it, or key the source by it.", nameof(sourceKey));
            }
            rows = rows.WithColumns([.. renamed.Select(i => Pl.Col(sourceKeys[i]).Alias(keys[i]))]);
        }

        LogicalSchema schema;
        string[] shared;
        using (LazyFrame table = scan())
        {
            schema = PolarsExprCompiler.MergeSchema(PolarsExprCompiler.SchemaOf(table.Handle), PolarsExprCompiler.SchemaOf(rows.Handle), sourceSuffix);
            using PolarsSchema tableColumns = table.CollectSchema(), sourceColumns = rows.CollectSchema();
            shared = [.. tableColumns.Names.Where(sourceColumns.ContainsKey)];
        }
        return new TypedTableMergeBuilder<TTarget, TSource>(rows, keys, schema, sourceSuffix, shared, merge);
    }
}

/// <summary>
/// A strongly-typed merge into a Delta or Iceberg table: the clauses are evaluated in the order they are added, and
/// each row takes the first whose state and condition hold; a row no clause takes stays as it is. With no clause,
/// matched rows are updated to the source's and the others inserted (an upsert). The table's rules apply, as in Spark:
/// a source row whose key is null matches nothing, a target row matched by more than one source row fails the merge
/// as the format's check says, source properties the table lacks are passed over by clauses of whole rows, and a clause of
/// whole rows sets the table's columns the source has (the others keep their value in an update, take their default in
/// an insert).
/// </summary>
/// <typeparam name="TTarget">The type of the table's rows.</typeparam>
/// <typeparam name="TSource">The type of the source's rows.</typeparam>
public sealed class TypedTableMergeBuilder<TTarget, TSource>
{
    private readonly LazyFrame _source;
    private readonly string[] _keys;
    private readonly LogicalSchema _schema;
    private readonly string _suffix;
    private readonly string[] _shared;
    private readonly TableMerge _merge;
    private readonly List<(MergeClauseKind Kind, Expr Condition, Dictionary<string, IntoExprColumn>? Set)> _clauses = [];

    // shared: the table's columns the source has (those a clause of whole rows sets).
    internal TypedTableMergeBuilder(LazyFrame source, string[] keys, LogicalSchema schema, string suffix, string[] shared, TableMerge merge)
    {
        _source = source;
        _keys = keys;
        _schema = schema;
        _suffix = suffix;
        _shared = shared;
        _merge = merge;
    }

    /// <summary>Updates or deletes the matched target rows that meet <paramref name="condition"/>.</summary>
    public TypedTableMergeBuilder<TTarget, TSource> WhenMatched(Expression<Func<TTarget, TSource, bool>> condition, Action<MergeMatchedAction<TTarget, TSource>> then) =>
        Matched(TypedMergeCompile.Matched(condition, _suffix, _schema), then);

    /// <summary>Updates or deletes the matched target rows.</summary>
    public TypedTableMergeBuilder<TTarget, TSource> WhenMatched(Action<MergeMatchedAction<TTarget, TSource>> then) => Matched(Pl.Lit(true), then);

    /// <summary>Inserts the source rows no target row matches that meet <paramref name="condition"/>.</summary>
    public TypedTableMergeBuilder<TTarget, TSource> WhenNotMatchedByTarget(Expression<Func<TSource, bool>> condition, Action<MergeNotMatchedByTargetAction<TTarget, TSource>> then) =>
        NotMatchedByTarget(TypedMergeCompile.OfSource(condition, _suffix, _schema), then);

    /// <summary>Inserts the source rows no target row matches.</summary>
    public TypedTableMergeBuilder<TTarget, TSource> WhenNotMatchedByTarget(Action<MergeNotMatchedByTargetAction<TTarget, TSource>> then) =>
        NotMatchedByTarget(Pl.Lit(true), then);

    /// <summary>Updates or deletes the target rows no source row matches that meet <paramref name="condition"/>. Reads the whole table.</summary>
    public TypedTableMergeBuilder<TTarget, TSource> WhenNotMatchedBySource(Expression<Func<TTarget, bool>> condition, Action<MergeNotMatchedBySourceAction<TTarget>> then) =>
        NotMatchedBySource(TypedMergeCompile.OfTarget(condition, _schema), then);

    /// <summary>Updates or deletes the target rows no source row matches. Reads the whole table.</summary>
    public TypedTableMergeBuilder<TTarget, TSource> WhenNotMatchedBySource(Action<MergeNotMatchedBySourceAction<TTarget>> then) =>
        NotMatchedBySource(Pl.Lit(true), then);

    /// <summary>Runs the merge, as one commit of the table.</summary>
    /// <returns>The table rows its clauses inserted, updated and deleted.</returns>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Delta.DeltaException">For a Delta table: the merge is not valid for it, a
    /// target row is matched by more than one source row, or the commit failed.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">For an Iceberg table: likewise.</exception>
    public MergeCounts Execute() => DualMode.Sync(ExecuteCore(async: false, default));

    /// <inheritdoc cref="Execute"/>
    /// <param name="cancellationToken">Cancels the merge until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<MergeCounts> ExecuteAsync(CancellationToken cancellationToken = default) => ExecuteCore(async: true, cancellationToken).AsTask();

    private async ValueTask<MergeCounts> ExecuteCore(bool async, CancellationToken cancellationToken)
    {
        // A clause of whole rows sets the table's columns the source has (its type's properties may be fewer than the
        // table's): the others keep their value in an update and take their default in an insert, as named columns do.
        // No clause: an upsert of whole rows.
        IEnumerable<(MergeClauseKind Kind, Expr Condition, Dictionary<string, IntoExprColumn>? Set)> given = _clauses.Count > 0
            ? _clauses
            : [(MergeClauseKind.MatchedUpdate, Pl.Lit(true), null), (MergeClauseKind.NotMatchedInsert, Pl.Lit(true), null)];
        List<MergeClause> clauses = [.. given.Select(c => new MergeClause(c.Kind, c.Condition.CloneHandle(), c.Set is { } set
            ? [.. set.Select(static s => new MergeAssignment(s.Key, s.Value.Consume().CloneHandle()))]
            : c.Kind is MergeClauseKind.MatchedUpdate or MergeClauseKind.NotMatchedInsert
                ? [.. _shared.Select(column => new MergeAssignment(column, Pl.Col(column + _suffix).CloneHandle()))]
                : null))];
        return MergeCounts.Of(await _merge(_source, _keys, clauses, async, cancellationToken).ConfigureAwait(false));
    }

    private TypedTableMergeBuilder<TTarget, TSource> Matched(Expr condition, Action<MergeMatchedAction<TTarget, TSource>> then)
    {
        ArgumentNullException.ThrowIfNull(then);
        var action = new MergeMatchedAction<TTarget, TSource>(_suffix, _schema);
        then(action);
        _clauses.Add((action.ActionType == MergeActionType.MatchedDelete ? MergeClauseKind.MatchedDelete : MergeClauseKind.MatchedUpdate, condition, action.Setters));
        return this;
    }

    private TypedTableMergeBuilder<TTarget, TSource> NotMatchedByTarget(Expr condition, Action<MergeNotMatchedByTargetAction<TTarget, TSource>> then)
    {
        ArgumentNullException.ThrowIfNull(then);
        var action = new MergeNotMatchedByTargetAction<TTarget, TSource>(_suffix, _schema);
        then(action);
        _clauses.Add((MergeClauseKind.NotMatchedInsert, condition, action.Setters));
        return this;
    }

    private TypedTableMergeBuilder<TTarget, TSource> NotMatchedBySource(Expr condition, Action<MergeNotMatchedBySourceAction<TTarget>> then)
    {
        ArgumentNullException.ThrowIfNull(then);
        var action = new MergeNotMatchedBySourceAction<TTarget>(_schema);
        then(action);
        _clauses.Add((action.ActionType == MergeActionType.NotMatchedBySourceUpdate ? MergeClauseKind.NotMatchedBySourceUpdate : MergeClauseKind.NotMatchedBySourceDelete,
            condition, action.Setters));
        return this;
    }
}
