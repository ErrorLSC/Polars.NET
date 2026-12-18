using Polars.NET.Core.Iceberg;
using Polars.NET.Core.Merging;
using Kaminari.Sazanami.Concurrency;

namespace Polars.CSharp;

/// <summary>
/// Merges rows into an Apache Iceberg table, as SQL <c>MERGE INTO</c> (Spark with Iceberg 1.12): the clauses are
/// evaluated in the order they are added, and each row takes the first whose state and condition hold; a row no clause
/// takes stays as it is. Conditions and values see the table's columns as <c>m.Target(name)</c> and the source's as
/// <c>m.Source(name)</c>. With no clause, matched rows are updated to the source's and the others inserted (an upsert).
/// <para>
/// A source row whose key is null matches nothing. With an update of matched rows, a table row matched by more than one
/// source row fails the merge. The table's <c>write.merge.mode</c> says how rows are changed: copy-on-write (the
/// default) writes the data files holding changed rows again; merge-on-read writes updated and inserted rows to new data
/// files and the rows they replace to position delete files. A merge that only inserts appends; one that changes
/// nothing commits nothing.
/// </para>
/// </summary>
public sealed class IcebergMergeBuilder
{
    private readonly LazyFrame _source;
    private readonly string[] _keys;
    private readonly Func<LazyFrame> _table; // the table's rows, for selectors in setters (opened when first asked for)
    private readonly TableMerge _merge;
    private readonly MergeContext _ctx = new(global::Polars.NET.Core.Merging.MergeJoin.SourceSuffix);
    private readonly List<(MergeClauseKind Kind, Expr Condition, Dictionary<string, IntoExprColumn>? Set)> _clauses = [];
    private LazyFrame? _tableRows;

    internal IcebergMergeBuilder(LazyFrame source, string[] keys, Func<LazyFrame> table, TableMerge merge)
    {
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Length == 0) throw new ArgumentException("A merge needs at least one key.", nameof(keys));
        _source = source;
        _keys = keys;
        _table = table;
        _merge = merge;
    }

    /// <summary>
    /// Updates the matched table rows (that meet <paramref name="condition"/>): the columns <paramref name="set"/> names,
    /// or (none) every table column, to the source's values (source columns the table lacks are passed over; a source lacking
    /// a table column is refused, as Spark's <c>UPDATE SET *</c>, unless the merge has <c>canEvolve</c>: then it keeps its value).
    /// </summary>
    public IcebergMergeBuilder WhenMatchedUpdate(Func<MergeContext, Expr>? condition = null, Action<MergeSetterBuilder>? set = null) =>
        Add(MergeClauseKind.MatchedUpdate, condition, set);

    /// <summary>Deletes the matched table rows (that meet <paramref name="condition"/>).</summary>
    public IcebergMergeBuilder WhenMatchedDelete(Func<MergeContext, Expr>? condition = null) => Add(MergeClauseKind.MatchedDelete, condition, null);

    /// <summary>
    /// Inserts the source rows no table row matches (that meet <paramref name="condition"/>): the columns
    /// <paramref name="set"/> names (the others their write defaults, else null), or (none) the source row (its columns the
    /// table lacks passed over; a source lacking a table column is refused, as Spark's <c>INSERT *</c>, unless the merge has
    /// <c>canEvolve</c>: then the column takes its write default, else null).
    /// </summary>
    public IcebergMergeBuilder WhenNotMatchedInsert(Func<MergeContext, Expr>? condition = null, Action<MergeSetterBuilder>? set = null) =>
        Add(MergeClauseKind.NotMatchedInsert, condition, set);

    /// <summary>
    /// Updates the table rows no source row matches (that meet <paramref name="condition"/>): the columns
    /// <paramref name="set"/> names, from the table's columns only (those rows have no source row). Reads the whole table.
    /// </summary>
    public IcebergMergeBuilder WhenNotMatchedBySourceUpdate(Action<MergeSetterBuilder> set, Func<MergeContext, Expr>? condition = null)
    {
        ArgumentNullException.ThrowIfNull(set);
        return Add(MergeClauseKind.NotMatchedBySourceUpdate, condition, set);
    }

    /// <summary>Deletes the table rows no source row matches (that meet <paramref name="condition"/>). Reads the whole table.</summary>
    public IcebergMergeBuilder WhenNotMatchedBySourceDelete(Func<MergeContext, Expr>? condition = null) => Add(MergeClauseKind.NotMatchedBySourceDelete, condition, null);

    /// <summary>Runs the merge, as one snapshot of the table.</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No such table.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The merge is not valid for the table (a key or
    /// a column set is not its own, a clause of rows no source row matches reads the source), a table row is matched by
    /// more than one source row with an update of matched rows, or the commit failed.</exception>
    /// <returns>The table rows its clauses inserted, updated and deleted.</returns>
    public MergeCounts Execute() => DualMode.Sync(ExecuteCore(async: false, default));

    /// <inheritdoc cref="Execute"/>
    /// <param name="cancellationToken">Cancels the merge until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public Task<MergeCounts> ExecuteAsync(CancellationToken cancellationToken = default) => ExecuteCore(async: true, cancellationToken).AsTask();

    private async ValueTask<MergeCounts> ExecuteCore(bool async, CancellationToken cancellationToken)
    {
        List<MergeClause> clauses = [.. _clauses.Select(c => new MergeClause(c.Kind, c.Condition.CloneHandle(),
            c.Set is null ? null : [.. c.Set.Select(static s => new MergeAssignment(s.Key, s.Value.Consume().CloneHandle()))]))];
        return MergeCounts.Of(await _merge(_source, _keys, clauses, async, cancellationToken).ConfigureAwait(false));
    }

    private IcebergMergeBuilder Add(MergeClauseKind kind, Func<MergeContext, Expr>? condition, Action<MergeSetterBuilder>? set)
    {
        Dictionary<string, IntoExprColumn>? setters = null;
        if (set is not null)
        {
            var builder = new MergeSetterBuilder(_ctx, _tableRows ??= _table());
            set(builder);
            setters = builder.Setters;
        }
        _clauses.Add((kind, condition is null ? Polars.Lit(true) : condition(_ctx), setters));
        return this;
    }
}

public partial class LazyFrame
{
    /// <summary>
    /// Starts a merge of this frame's rows into the Apache Iceberg table at a path, by <paramref name="mergeKeys"/> (see
    /// <see cref="IcebergMergeBuilder"/>); <see cref="IcebergMergeBuilder.Execute"/> runs it.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="mergeKeys">The columns that identify a row, present in both this frame and the table.</param>
    /// <param name="canEvolve">Whether the merge evolves the table's schema (as Spark's <c>MERGE WITH SCHEMA EVOLUTION</c>):
    /// this frame's columns a clause takes (every one for a clause of whole rows, <see cref="IcebergMergeBuilder.WhenMatchedUpdate"/>
    /// or <see cref="IcebergMergeBuilder.WhenNotMatchedInsert"/> without assignments; else those a matched update's or an
    /// insert's assignments name) are added where the table lacks them and widened where they hold wider values, in the
    /// merge's commit, and assigned structs may lack fields (written with the field's write default, or null); false passes
    /// over the columns the table lacks.</param>
    /// <param name="branch">The branch whose rows are merged into (null: <c>main</c>): its snapshot read and the new one committed to
    /// it, the table's current snapshot left as it is. Refused for a missing branch and for a tag.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under instead of being committed to the branch
    /// (null: committed), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <example>
    /// <code>
    /// rows.MergeIceberg("./lake/items", ["Id"])
    ///     .WhenMatchedDelete(m => m.Source("Status") == "Deleted")
    ///     .WhenMatchedUpdate(set: s => s.Set("Stock", m => m.Target("Stock") + m.Source("Stock")))
    ///     .WhenNotMatchedInsert()
    ///     .Execute();
    /// </code>
    /// </example>
    public IcebergMergeBuilder MergeIceberg(string location, string[] mergeKeys, bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        new(this, mergeKeys, () => ScanIceberg(location, reference: branch, cloudOptions: cloudOptions),
            (source, keys, clauses, async, cancellationToken) =>
                IcebergKernelWrite.MergeAsync(location, source.CloneHandle(), keys, clauses, canEvolve, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken,
                    branch, wapId));
}

public partial class DataFrame
{
    /// <inheritdoc cref="LazyFrame.MergeIceberg"/>
    public IcebergMergeBuilder MergeIceberg(string location, string[] mergeKeys, bool canEvolve = false, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        Lazy().MergeIceberg(location, mergeKeys, canEvolve, branch, wapId, cloudOptions);
}
