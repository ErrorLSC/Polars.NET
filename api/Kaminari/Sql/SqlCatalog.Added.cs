using Apache.Arrow;
using Kaminari.Inazuma.Lakehouse;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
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

    FSharpOption<(string, string)[]>? ITableCatalog.PropertiesOf(FSharpList<SqlIdentifier> name) => _tables.PropertiesOf(name.Tail);

    bool ITableCatalog.Knows(string table) => _tables.Has(table);

    // A table of this catalog is a query of this catalog, which follows what becomes of it.
    async ValueTask<ILogicalTableSource> ITableCatalog.FindAsync(SqlTableRead table, bool async, CancellationToken cancellationToken)
    {
        try
        {
            return (await QueryAsync(Read("SELECT * FROM " + new SqlTableRead(table.Name.Tail, table.Version).Written, false, [], []), async, cancellationToken).ConfigureAwait(false)).Statement;
        }
        catch (SqlException e)
        {
            throw new SqlTableUnreadable(e.Reason, e.Suggestion);
        }
    }

    ValueTask<ILogicalTableSource> ITableCatalog.TellAsync(FSharpList<SqlIdentifier> name, SqlTold told, bool async, CancellationToken cancellationToken) =>
        name.Length > 2 && _tables.CatalogOf(name.Tail.Head)?.Value is { } inner ? inner.TellAsync(name.Tail, told, async, cancellationToken)
        : throw new SqlTableUnreadable($"{SqlNameText.shown(name)} is no table of a lakehouse, and has no versions", null);

    ValueTask<(string, string)[]> ITableCatalog.ListAsync(FSharpList<SqlIdentifier> name, bool async, CancellationToken cancellationToken) => name.Length == 1
        ? new([.. SqlFrontend.Listed(_tables)])
        : _tables.CatalogOf(name.Tail.Head)?.Value is { } inner ? inner.ListAsync(name.Tail, async, cancellationToken)
        : throw new SqlTableUnreadable($"There is no catalog {name.Tail.Head.Text} in {name.Head.Text}", null);

    // What a name of several parts is, if its first is a catalog that was added. (What a run finds taken away is looked for once more: there may be another of the name, and what is told of it is of now.)
    private async ValueTask<SqlOutside?> OutsideAsync(SqlTableRead read, FoundTables found, bool async, CancellationToken cancellationToken)
    {
        if (_tables.CatalogOf(read.Name.Head)?.Value is not { } catalog) return null;
        (object, string) key = (catalog, read.Written);
        try
        {
            if (!found.TryGetValue(key, out ILogicalTableSource? table) || TableAsk.Latest(table) is MissingTable) found[key] = table = await catalog.FindAsync(read, async, cancellationToken).ConfigureAwait(false);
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
                Lakehouse lakehouse => await lakehouse.TargetAsync(name, statement.Creates, statement.AltersIfExists, async, cancellationToken).ConfigureAwait(false),
                null => throw statement.Error(SqlNameText.span(name), $"Unknown catalog {name.Head.Text}", $"A table of this catalog has a name of one part. The program adds a lakehouse: catalog.Add(\"{name.Head.Text}\", Lakehouse.Delta(directory, canWrite: true))."),
                _ => throw statement.Error(SqlNameText.span(name), $"{name.Head.Text} is another catalog, whose tables are read here, not changed", "They are changed by statements of its own."),
            });
        }
        catch (SqlTableUnreadable e)
        {
            throw Refused(statement, SqlNameText.span(name), e);
        }
    }

    // A statement whose rows go to a table of a lakehouse. All of it is planned over one version of each table, the one it writes to among them: a commit that came in between is found as its own is made.
    private async ValueTask<long> WriteAsync(SqlStatementText statement, bool async, CancellationToken cancellationToken)
    {
        FoundTables found = [];
        await ReadingAsync(statement, found, async, cancellationToken).ConfigureAwait(false);
        PlannedTable? source = null;
        AwaitedRows? awaited = null;
        SqlChange? change = await LiveTables.PlanAsync(Changed, async, cancellationToken).ConfigureAwait(false);
        if (change is null) return 0;
        SqlOutsideChange outside = change.Outside.Value;
        DeltaTarget target = (DeltaTarget)outside.Target.Handle;
        if (outside.Alteration?.Value is { } alteration)
        {
            try
            {
                await DeltaAlteration.RunAsync(target, change.Name, alteration, static rows => new Query(rows).Execution, async, cancellationToken).ConfigureAwait(false);
                return 0;
            }
            catch (SqlTableUnreadable e)
            {
                throw Refused(statement, change.Span, e);
            }
        }
        if (statement.Upkeep?.Value is { } upkeep) return await KeepAsync(statement, upkeep, change, target, async, cancellationToken).ConfigureAwait(false);
        DeltaDefinition? definition = !outside.Creates ? null
            : DeltaDefinition.Of(change.Columns, [.. outside.Options.PartitionedBy.Select(static p => p.Text)],
                [.. outside.Options.ClusteredBy.Select(static c => ColumnNames.Quoted(c.Select(static p => p.Text)))], Properties(statement, outside.Options), target.Snapshot, outside.Replaces, change.Rows is not null, static rows => new Query(rows).Execution);
        DeltaWrite write = new(target.Directory, target.Snapshot, definition);
        if (change.Counted is SqlCounted.Marked or SqlCounted.Removed)
        {
            // (What MERGE takes rows from is read once, whatever gives them; its rows then stand where the statement was planned over them.)
            using DataFrame? read = source is null ? null : await new Query(source).CollectAsync(async, cancellationToken).ConfigureAwait(false);
            PlannedTable? taken = change.Rows?.Value;
            if (read is not null) taken = new(taken!.Name, taken.Schema, taken.Plan, [.. taken.Sources.Select(s => s is SourceBinding.Table { source: var table } && ReferenceEquals(table, awaited) ? SourceBinding.NewTable(read.Rows.Table) : s)], taken.InAnyOrder);
            return await ChangeAsync(statement, change, taken, target, write, read?.Rows.Count, async, cancellationToken).ConfigureAwait(false);
        }
        if (change.Rows?.Value is not { } rows) return await write.RunAsync(null, static _ => { }, false, async, cancellationToken).ConfigureAwait(false);
        Query query = new(write.Plan(rows, [.. outside.Left], adds: definition is null));
        try
        {
            return await write.RunAsync(query.Execution, batch => CheckNotNull(statement, change, [batch]), target.IsReadBy(rows), async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (IsOfValue(e))
        {
            await ExplainAsync(statement, change, query, e, async, cancellationToken).ConfigureAwait(false);
            throw;
        }

        SqlChange? Changed()
        {
            SqlReading reading = DualMode.Sync(ReadingAsync(statement, found, false, CancellationToken.None));
            if (statement.Merge is null) return SqlFrontend.Change(reading, statement)?.Value;
            source = SqlFrontend.MergeSource(reading, statement);
            return SqlFrontend.Merge(reading, statement, awaited = new(source.Schema));
        }
    }

    // OPTIMIZE, VACUUM, RESTORE: gives how many files were replaced or deleted.
    private static async ValueTask<long> KeepAsync(SqlStatementText statement, SqlUpkeep upkeep, SqlChange change, DeltaTarget target, bool async, CancellationToken cancellationToken)
    {
        try
        {
            switch (upkeep)
            {
                case SqlUpkeep.Vacuum vacuum:
                    return (await DeltaUpkeep.VacuumAsync(target.Directory, target.Snapshot!, change.Name, vacuum.hours?.Value, tells: false, async, cancellationToken).ConfigureAwait(false)).Count;
                case SqlUpkeep.Restore restored:
                    await DeltaUpkeep.RestoreAsync(target, change.Name, restored.Item, async, cancellationToken).ConfigureAwait(false);
                    return 0;
                case SqlUpkeep.Optimize laid:
                    DeltaUpkeep.EnsureLaidOut(target.Snapshot!, change.Name, !laid.zOrderBy.IsEmpty, laid.where is not null, laid.full);
                    break;
            }
        }
        catch (SqlTableUnreadable e)
        {
            throw Refused(statement, change.Span, e);
        }
        SqlUpkeep.Optimize optimize = (SqlUpkeep.Optimize)upkeep;
        string[] zOrderBy = [.. optimize.zOrderBy.Select(ColumnOf)];
        DeltaWrite write = new(target.Directory, target.Snapshot, null);
        if (await write.OptimizeAsync(target.Scan, change.Rows?.Value, change.Outside.Value.Condition, zOrderBy, optimize.full, static rows => new Query(rows).Execution, async, cancellationToken).ConfigureAwait(false) is { } replaced) return replaced;
        string[] partitions = [.. target.Snapshot!.PartitionColumns];
        throw statement.Error(optimize.where.Value.Span, $"OPTIMIZE takes whole partitions of {change.Name}, and this condition asks its rows",
            partitions.Length == 0 ? "The table has no partitions: leave the condition out." : $"It is made of the columns the table is partitioned by alone: {string.Join(", ", partitions)}.");

        string ColumnOf(SqlIdentifier column)
        {
            try
            {
                return DeltaUpkeep.ZOrderColumn(target.Snapshot!, column.Text);
            }
            catch (SqlTableUnreadable e)
            {
                throw Refused(statement, column.Span, e);
            }
        }
    }

    // What a lakehouse refuses, as an error of the statement where it names what it asks of it.
    private static SqlException Refused(SqlStatementText statement, SqlSpan at, SqlTableUnreadable e) => statement.Error(at, e.reason, e.hint?.Value!);

    // Stands for rows that are read once the statement is planned.
    private sealed class AwaitedRows(LogicalSchema schema) : ILogicalTableSource
    {
        public string Name => "source";

        public LogicalSchema Schema => schema;
    }

    // An UPDATE, a DELETE or a MERGE: its query gives the rows alone that something is done with, those of the files that are written again are read as they are.
    private static async ValueTask<long> ChangeAsync(SqlStatementText statement, SqlChange change, PlannedTable? rows, DeltaTarget target, DeltaWrite write, long? sourceRows, bool async, CancellationToken cancellationToken)
    {
        SqlOutsideChange outside = change.Outside.Value;
        SqlMerge? merge = statement.Merge?.Value;
        bool writes = change.Counted == SqlCounted.Marked;
        if (writes) rows = write.Plan(rows!, [.. outside.Left], adds: merge?.Clauses.Any(static c => c.Match.IsNotMatched && !c.Action.IsNothing) == true);
        DeltaChange what = merge is null
            ? new(writes ? DeltaOperation.Update : DeltaOperation.Delete, [("predicate", JsonText.StringArray([outside.Condition]))])
            : new(DeltaOperation.Merge, Parameters(statement, merge, outside.Condition), SqlChanges.updatesMatched(merge), sourceRows!.Value);
        try
        {
            return await write.ChangeAsync(target.Scan, rows, what, static rows => new Query(rows).Execution, batch => CheckNotNull(statement, change, [batch]), async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (writes && IsOfValue(e))
        {
            await ExplainAsync(statement, change, new(rows!), e, async, cancellationToken).ConfigureAwait(false);
            throw;
        }
        catch (RowMetTwiceException)
        {
            throw await MetTwiceAsync(statement, merge!, change, new(rows!), target, async, cancellationToken).ConfigureAwait(false);
        }
    }

    // What the log says of a MERGE, as Spark does.
    private static (string, string)[] Parameters(SqlStatementText statement, SqlMerge merge, string on)
    {
        return [("predicate", JsonText.StringArray([on])), ("matchedPredicates", Of(SqlMergeMatch.Matched)), ("notMatchedPredicates", Of(SqlMergeMatch.NotMatched)), ("notMatchedBySourcePredicates", Of(SqlMergeMatch.NotMatchedBySource))];

        string Of(SqlMergeMatch kind) => JsonText.ObjectArray(merge.Clauses.Where(c => c.Match.Equals(kind) && !c.Action.IsNothing).Select(c =>
        {
            Dictionary<string, string> clause = new() { ["actionType"] = c.Action switch { { IsDelete: true } => "delete", { IsInsert: true } or { IsInsertAll: true } => "insert", _ => "update" } };
            if (c.Condition?.Value is { } condition) clause["predicate"] = statement.Text.Substring(condition.Span.Start, condition.Span.Length);
            return clause;
        }));
    }

    // Looks for a row of the table that meets several of the source, which is known to be there.
    private static async ValueTask<SqlException> MetTwiceAsync(SqlStatementText statement, SqlMerge merge, SqlChange change, Query merged, DeltaTarget target, bool async, CancellationToken cancellationToken)
    {
        string file = Quoted(SqlChanges.File), row = Quoted(SqlChanges.Row);
        using SqlCatalog steps = new();
        steps.Add("merged", merged);
        ILogicalTableSource rows = target.Rows(change.Name);
        steps.Add("target", new Query(SqlFrontend.Table(change.Name, LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), rows.Schema), [SourceBinding.NewTable(rows)])));
        string several = "SELECT " + file + ", " + row + ", count(*) AS times FROM merged WHERE " + file + " IS NOT NULL GROUP BY ALL HAVING count(*) > 1 LIMIT 1";
        using DataFrame found = await steps.Query("SELECT t.*, s.times FROM target t JOIN (" + several + ") s ON t." + file + " = s." + file + " AND t." + row + " = s." + row).CollectAsync(async, cancellationToken).ConfigureAwait(false);
        RecordBatch batch = found.Rows[0];
        return MeetsSeveral(statement, merge, change.Name, ((Int64Array)batch.Arrays.Last()).GetValue(0)!.Value, RowText(batch, change.Columns, 0));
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

    // What a statement tells of a table in a catalog that was added.
    private CatalogTelling Telling(SqlStatementText statement, FSharpList<SqlIdentifier> name, SqlTold told, FoundTables found)
    {
        if (_tables.CatalogOf(name.Head)?.Value is not { } catalog) throw statement.Error(SqlNameText.span(name), $"Unknown catalog {name.Head.Text}", "SHOW TABLES names what there is: a CATALOG has tables of its own.");
        return (CatalogTelling)found.GetOrAdd((catalog, ""), _ => new CatalogTelling(catalog, name, told, statement));
    }

    // What is looked up for the statement itself, whose rows are of no query; null for any other.
    private OutsideTable? Asked(SqlStatementText statement, FoundTables found) =>
        statement.ShownFrom?.Value is { } shown ? Listing(statement, shown, found)
        : statement.Told?.Value is var (name, told) ? Telling(statement, name, told, found)
        : null;

    internal static PlannedTable Shown((string, string)[] tables) => Told(["name", "kind"], [.. tables.Select(static t => (string?[])[t.Item1, t.Item2])]);
}
