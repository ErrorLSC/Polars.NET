using Kaminari.Inazuma.Lakehouse;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Concurrency;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using FoundTables = System.Collections.Concurrent.ConcurrentDictionary<(object? Catalog, string Key), Kaminari.Samidare.IR.ILogicalTableSource>;

namespace Kaminari.Sql;

// Catalogs added to this one, whose tables are named behind their name; and this one, added to another.
public sealed partial class SqlCatalog : ITableCatalog
{
    /// <summary>Adds the tables of a lakehouse, which SQL names behind this name: <c>catalog.Add("lake", Lakehouse.Delta("/data/lake"))</c>, then <c>FROM lake.sales</c>. They are changed where <see cref="Lakehouse.Delta"/> says so. Nothing is read here but whether it is there.</summary>
    /// <param name="name">The first part of the tables' names, found in any case. No table of this catalog has the same.</param>
    /// <param name="lakehouse">The tables. A text may read them without <see cref="AllowFileReads"/>: the program said so here.</param>
    /// <exception cref="ArgumentException">There is a table or a catalog of this name.</exception>
    /// <exception cref="DirectoryNotFoundException">There is no such directory.</exception>
    public void Add(string name, Lakehouse lakehouse)
    {
        ArgumentNullException.ThrowIfNull(lakehouse);
        EnsureIsFree(name);
        lakehouse.EnsureIsThere();
        _tables.Put(name, SqlTable.NewCatalog(lakehouse));
    }

    /// <summary>Adds the tables and views of another catalog, which SQL names behind this name: <c>FROM other.sales</c>. They are read, not changed. Its views keep its functions, its time zone and what it allows; it stays its owner's to dispose.</summary>
    /// <param name="name">The first part of the tables' names, found in any case. No table of this catalog has the same.</param>
    /// <param name="catalog">The other catalog.</param>
    /// <exception cref="ArgumentException">There is a table or a catalog of this name, or the other catalog is this one, or has this one in it.</exception>
    public void Add(string name, SqlCatalog catalog)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        EnsureIsFree(name);
        if (catalog.Holds(this)) throw new ArgumentException(ReferenceEquals(catalog, this) ? "A catalog is not added to itself." : "The catalog has this one in it, and would be in itself.", nameof(catalog));
        _tables.Put(name, SqlTable.NewCatalog(catalog));
    }

    private void EnsureIsFree(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (_tables.Has(name)) throw new ArgumentException($"The catalog has a table, a view or a catalog '{name}' (case does not tell names apart). Remove it first to put another in its place.", nameof(name));
    }

    // Whether a catalog is this one, or in it at any depth.
    private bool Holds(SqlCatalog other)
    {
        HashSet<SqlCatalog> seen = [this];
        Queue<SqlCatalog> held = new([this]);
        while (held.TryDequeue(out SqlCatalog? catalog))
        {
            if (ReferenceEquals(catalog, other)) return true;
            foreach (var (_, table) in catalog._tables.Listed)
            {
                if (table is SqlTable.Catalog { Item: SqlCatalog inner } && seen.Add(inner)) held.Enqueue(inner);
            }
        }
        return false;
    }

    FSharpOption<FSharpList<SqlTableColumn>>? ITableCatalog.ColumnsOf(FSharpList<SqlIdentifier> name) => _tables.ColumnsOf(name.Tail);

    bool ITableCatalog.Knows(string table) => _tables.Has(table);

    // A table of this catalog is a query of this catalog, which follows what becomes of it.
    async ValueTask<ILogicalTableSource> ITableCatalog.FindAsync(FSharpList<SqlIdentifier> name, bool async, CancellationToken cancellationToken)
    {
        try
        {
            return (await QueryAsync(Read("SELECT * FROM " + SqlNameText.written(name.Tail), false, [], []), async, cancellationToken).ConfigureAwait(false)).Statement;
        }
        catch (SqlException e)
        {
            throw new SqlTableUnreadable(e.Reason, e.Suggestion);
        }
    }

    ValueTask<(string, string)[]> ITableCatalog.ListAsync(FSharpList<SqlIdentifier> name, bool async, CancellationToken cancellationToken) => name.Length == 1
        ? new([.. SqlFrontend.Listed(_tables)])
        : _tables.CatalogOf(name.Tail.Head)?.Value is { } inner ? inner.ListAsync(name.Tail, async, cancellationToken)
        : throw new SqlTableUnreadable($"There is no catalog {name.Tail.Head.Text} in {name.Head.Text}", null);

    // What a name of several parts is, if its first is a catalog that was added. (What a run finds taken away is looked for once more: there may be another of the name, and what is told of it is of now.)
    private async ValueTask<SqlOutside?> OutsideAsync(FSharpList<SqlIdentifier> name, FoundTables found, bool async, CancellationToken cancellationToken)
    {
        if (_tables.CatalogOf(name.Head)?.Value is not { } catalog) return null;
        (object, string) key = (catalog, SqlNameText.written(name));
        try
        {
            if (!found.TryGetValue(key, out ILogicalTableSource? table) || TableAsk.Latest(table) is MissingTable) found[key] = table = await catalog.FindAsync(name, async, cancellationToken).ConfigureAwait(false);
            return SqlOutside.NewFound(table);
        }
        catch (SqlTableUnreadable e)
        {
            return SqlOutside.NewUnreadable(e.reason, e.hint);
        }
        catch (SqlException e)
        {
            return SqlOutside.NewUnreadable(e.Reason, e.Suggestion);
        }
    }

    // The table of an added catalog that a statement makes or changes.
    private async ValueTask<FSharpOption<SqlOutsideTarget>> TargetAsync(SqlStatementText statement, FSharpList<SqlIdentifier> name, bool async, CancellationToken cancellationToken)
    {
        try
        {
            return FSharpOption<SqlOutsideTarget>.Some(_tables.CatalogOf(name.Head)?.Value switch
            {
                Lakehouse lakehouse => await lakehouse.TargetAsync(name, statement.Creates, async, cancellationToken).ConfigureAwait(false),
                null => throw statement.Error(SqlNameText.span(name), $"Unknown catalog {name.Head.Text}", $"A table of this catalog has a name of one part. The program adds a lakehouse: catalog.Add(\"{name.Head.Text}\", Lakehouse.Delta(directory, canWrite: true))."),
                _ => throw statement.Error(SqlNameText.span(name), $"{name.Head.Text} is another catalog, whose tables are read here, not changed", "They are changed by statements of its own."),
            });
        }
        catch (SqlTableUnreadable e)
        {
            throw statement.Error(SqlNameText.span(name), e.reason, e.hint?.Value!);
        }
    }

    // A statement whose rows go to a table of a lakehouse. All of it is planned over one version of each table, the one it writes to among them: a commit that came in between is found as its own is made.
    private async ValueTask<long> WriteAsync(SqlStatementText statement, bool async, CancellationToken cancellationToken)
    {
        FoundTables found = [];
        await ReadingAsync(statement, found, async, cancellationToken).ConfigureAwait(false);
        SqlChange? change = await LiveTables.PlanAsync(() => SqlFrontend.Change(DualMode.Sync(ReadingAsync(statement, found, false, CancellationToken.None)), statement)?.Value, async, cancellationToken).ConfigureAwait(false);
        if (change is null) return 0;
        SqlOutsideChange outside = change.Outside.Value;
        DeltaTarget target = (DeltaTarget)outside.Target.Handle;
        DeltaDefinition? definition = !outside.Creates ? null
            : DeltaDefinition.Of(change.Columns, [.. outside.Options.PartitionedBy.Select(static p => p.Text)], Properties(statement, outside.Options), target.Snapshot, outside.Replaces);
        DeltaWrite write = new(target.Directory, target.Snapshot, definition);
        if (change.Counted is SqlCounted.Marked or SqlCounted.Removed) return await ChangeAsync(statement, change, target, write, async, cancellationToken).ConfigureAwait(false);
        if (change.Rows?.Value is not { } rows) return await write.RunAsync(null, static _ => { }, false, async, cancellationToken).ConfigureAwait(false);
        Query query = new(write.Plan(rows, [.. outside.Left]));
        try
        {
            return await write.RunAsync(query.Execution, batch => CheckNotNull(statement, change, [batch]), target.IsReadBy(rows), async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (IsOfValue(e))
        {
            await ExplainAsync(statement, change, query, e, async, cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    // An UPDATE or a DELETE: its query gives the rows it takes alone, those of the files that are written again are read as they are.
    private static async ValueTask<long> ChangeAsync(SqlStatementText statement, SqlChange change, DeltaTarget target, DeltaWrite write, bool async, CancellationToken cancellationToken)
    {
        SqlOutsideChange outside = change.Outside.Value;
        bool updates = change.Counted == SqlCounted.Marked;
        Query? query = change.Rows?.Value is { } rows ? new(updates ? write.Plan(rows, [.. outside.Left]) : rows) : null;
        try
        {
            return await write.ChangeAsync(target.Scan, query?.Execution, updates, outside.Condition, static rows => new Query(rows).Execution, batch => CheckNotNull(statement, change, [batch]), async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (updates && IsOfValue(e))
        {
            await ExplainAsync(statement, change, query!, e, async, cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    private static Dictionary<string, string> Properties(SqlStatementText statement, SqlTableOptions options)
    {
        Dictionary<string, string> properties = [];
        foreach (var (name, value) in options.Properties)
        {
            if (!properties.TryAdd(name.Text, value)) throw statement.Error(name.Span, $"The property {name.Text} is given twice", null!);
        }
        return properties;
    }

    // The tables of the catalog a statement shows, listed.
    private CatalogListing Listing(SqlStatementText statement, FSharpList<SqlIdentifier> name, FoundTables found)
    {
        if (_tables.CatalogOf(name.Head)?.Value is not { } catalog) throw statement.Error(SqlNameText.span(name), $"Unknown catalog {name.Head.Text}", "SHOW TABLES names what there is: a CATALOG has tables of its own.");
        return (CatalogListing)found.GetOrAdd((catalog, ""), _ => new CatalogListing(catalog, name, statement));
    }

    internal static PlannedTable Shown((string, string)[] tables) => Told(["name", "kind"], [.. tables.Select(static t => (string?[])[t.Item1, t.Item2])]);
}
