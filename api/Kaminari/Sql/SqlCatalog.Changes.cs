using System.Data.Common;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Display;
using Microsoft.FSharp.Collections;

namespace Kaminari.Sql;

// The tables that SQL makes: their rows, held here, and the statements that put others in their place.
public sealed partial class SqlCatalog
{
    private readonly Dictionary<ILogicalTableSource, HeldRows> _made = new(ReferenceEqualityComparer.Instance);
    private bool _disposed;

    /// <summary>Frees the tables that SQL made. A query that runs over them goes on to its end; one that begins later fails. What the program added stays its own.</summary>
    public void Dispose()
    {
        _disposed = true;
        foreach (HeldRows rows in _made.Values) rows.Dispose();
        _made.Clear();
    }

    private async ValueTask<long> ChangeAsync(SqlReading reading, SqlStatementText statement, bool async, CancellationToken cancellationToken)
    {
        if (statement.Merge?.Value is { } merge) return await MergeAsync(reading, statement, merge, async, cancellationToken).ConfigureAwait(false);
        if (SqlFrontend.TryUpdate(reading, statement)?.Value is { } update) return await UpdateAsync(statement, update, async, cancellationToken).ConfigureAwait(false);
        SqlChange? change = SqlFrontend.Change(reading, statement)?.Value;
        if (change is null)
        {
            NameMade();
            LetGo();
            return 0;
        }
        long before = change.Counted == SqlCounted.Removed ? RowsOf(change.Name)!.Count : 0;
        RecordBatch[] batches = change.Rows is null ? [] : await GatherAsync(statement, change, async, cancellationToken).ConfigureAwait(false);
        long given = batches.Sum(static b => (long)b.Length);
        long marked = change.Counted == SqlCounted.Marked ? batches.Sum(static b => b.Length - ArrowNulls.Count(b.Arrays.Last())) : 0;
        Keep(statement, change, batches);
        return change.Counted switch
        {
            SqlCounted.Written => given,
            SqlCounted.Marked => marked,
            SqlCounted.Removed => before - given,
            _ => 0,
        };
    }

    // First the rows taken are looked for, by what the condition reads alone; then the batches that have one are written again, and the table shares the others.
    private async ValueTask<long> UpdateAsync(SqlStatementText statement, SqlUpdate update, bool async, CancellationToken cancellationToken)
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        HeldRows old = RowsOf(update.Name)!;
        using RowMarks marks = new(old.Starts);
        long taken = 0;
        using (IBatchStream rows = new Query(update.Taken) { Now = now }.Execution.Execute())
        {
            while (await rows.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
            {
                using (batch)
                {
                    marks.Mark(((UInt32Array)batch.Column(0)).Values);
                    taken += batch.Length;
                }
            }
        }
        int[] replaced = marks.Batches;
        using HeldRows marked = Marked(old, marks, replaced);
        SqlChange change = SqlFrontend.Changed(update, marked.Table);
        if (taken == 0)
        {
            _ = new Query(change.Rows.Value).Execution; // what is wrong with the values is said all the same
            return 0;
        }
        Keep(statement, change, await GatherAsync(statement, change, async, cancellationToken, now).ConfigureAwait(false), replaced);
        return taken;
    }

    // Batches of a table with a column more: whether each row is marked.
    private static HeldRows Marked(HeldRows rows, RowMarks marks, int[] batches)
    {
        Field mark = new(SqlChanges.Mark, BooleanType.Default, false);
        return new(new Schema([.. rows.Schema.FieldsList, mark], null), [.. batches.Select(b =>
        {
            using BooleanArray marked = marks.Take(b);
            return ArrowBatches.SliceShared(new Schema([.. rows[b].Schema.FieldsList, mark], null), [.. rows[b].Arrays, marked], 0, rows[b].Length);
        })]);
    }

    // The source is read once, as rows of its own; then the table's rows and the new ones are worked out, each marked with what was done; then those that stay are taken.
    private async ValueTask<long> MergeAsync(SqlReading reading, SqlStatementText statement, SqlMerge merge, bool async, CancellationToken cancellationToken)
    {
        const string Mark = SqlChanges.Mark, Number = SqlChanges.Number;
        using DataFrame source = await new Query(SqlFrontend.MergeSource(reading, statement)).CollectAsync(async, cancellationToken).ConfigureAwait(false);
        SqlChange change = SqlFrontend.Merge(reading, statement, source.Rows.Table);
        RecordBatch[] batches = await GatherAsync(statement, change, async, cancellationToken).ConfigureAwait(false);
        using DataFrame merged = new(new HeldRows(new Query(change.Rows.Value).Execution.Schema, batches));
        using SqlCatalog steps = new();
        steps.Add("merged", merged);

        // (What meets several rows of the source is there several times.)
        (long Row, long Times)? several = null;
        using (DbDataReader found = await steps.Query($"""SELECT "{Number}", count(*) FROM merged WHERE "{Number}" IS NOT NULL GROUP BY 1 HAVING count(*) > 1 LIMIT 1""").ReaderAsync(async, cancellationToken).ConfigureAwait(false))
        {
            if (async ? await found.ReadAsync(cancellationToken).ConfigureAwait(false) : found.Read()) several = (Convert.ToInt64(found.GetValue(0)), found.GetInt64(1));
        }
        if (several is var (row, times) && SqlChanges.updatesMatched(merge))
        {
            HeldRows old = RowsOf(change.Name)!;
            (int batch, int at) = old.Find(row);
            throw MeetsSeveral(statement, merge, change.Name, times, RowText(old[batch], change.Columns, at));
        }

        string columns = string.Join(", ", change.Columns.Select(static c => Quoted(c.Name)));
        // (A row of the source that no clause inserts has neither a number nor a mark.)
        string stays = $"""WHERE coalesce("{Mark}", 0) NOT IN ({SqlChanges.Deleted}, {SqlChanges.AloneDeleted})""";
        string left = several is null
            ? $"""SELECT {columns} FROM merged {stays} AND ("{Number}" IS NOT NULL OR "{Mark}" IS NOT NULL)"""
            : $"""
               SELECT {columns} FROM merged WHERE "{Number}" IS NULL AND "{Mark}" IS NOT NULL
               UNION ALL SELECT {columns} FROM (SELECT DISTINCT ON ("{Number}") * FROM merged WHERE "{Number}" IS NOT NULL ORDER BY "{Number}", "{Mark}" NULLS LAST) {stays}
               """;
        // (A new row has no number, and one of the table is counted once.)
        string counted = several is null ? $"""SELECT count("{Mark}") FROM merged""" : $"""SELECT count(DISTINCT CASE WHEN "{Mark}" IS NOT NULL THEN "{Number}" END) + count(*) FILTER (WHERE "{Mark}" = {SqlChanges.Inserted}) FROM merged""";
        long changed;
        using (DbDataReader count = await steps.Query(counted).ReaderAsync(async, cancellationToken).ConfigureAwait(false))
        {
            _ = async ? await count.ReadAsync(cancellationToken).ConfigureAwait(false) : count.Read();
            changed = count.GetInt64(0);
        }
        Keep(statement, change, await HeldRows.GatherAsync(steps.Query(left).Execution.Execute(), null, async, cancellationToken).ConfigureAwait(false));
        return changed;
    }

    private static SqlException MeetsSeveral(SqlStatementText statement, SqlMerge merge, string table, long times, string row) => statement.Error(merge.On.Span,
        $"A row of {table} meets {times} rows of {merge.SourceName.Text}, and can be updated by one alone: {row}",
        $"Make the condition tell them apart, or the source give one row for each: USING (SELECT DISTINCT ON (key) * FROM ... ORDER BY key, day DESC) AS {merge.SourceName.Text}.");

    // The rows a statement gives. Where a value fails, the column it is for is looked for, which the engine's error does not know: only then is each worked out alone.
    private static async ValueTask<RecordBatch[]> GatherAsync(SqlStatementText statement, SqlChange change, bool async, CancellationToken cancellationToken, DateTimeOffset? now = null)
    {
        Query query = new(change.Rows.Value) { Now = now };
        try
        {
            return await RowsAsync(query, async, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (IsOfValue(e))
        {
            await ExplainAsync(statement, change, query, e, async, cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    private static ValueTask<RecordBatch[]> RowsAsync(Query of, bool async, CancellationToken cancellationToken) => HeldRows.GatherAsync(of.Execution.Execute(), null, async, cancellationToken);

    private static bool IsOfValue(Exception e) => e is InvalidCastException or OverflowException;

    // Fails with the column that a value which failed is for, if it is one's.
    private static async ValueTask ExplainAsync(SqlStatementText statement, SqlChange change, Query query, Exception e, bool async, CancellationToken cancellationToken)
    {
        using SqlCatalog steps = new();
        steps.Add("made", query);
        // (Of a condition the statement has, or of a mark, it is no column's.)
        if (await FailsAsync("count(*)").ConfigureAwait(false) || change.Rows.Value.Schema.ColumnNames.Contains(SqlChanges.Mark) && await FailsAsync(Quoted(SqlChanges.Mark)).ConfigureAwait(false)) return;
        foreach (SqlTableColumn column in change.Columns)
        {
            if (!await FailsAsync(Quoted(column.Name)).ConfigureAwait(false)) continue;
            // (Without the expression behind it, and for .NET's own sentence of arithmetic one of the type.)
            int expression = e.Message.IndexOf(": checked_", StringComparison.Ordinal);
            string why = e is OverflowException && e.Message == new OverflowException().Message ? "a number is outside the range of the type" : expression < 0 ? e.Message : e.Message[..expression];
            throw statement.Error(change.Span, $"A value for the column {column.Name} of {change.Name} ({SqlFrontend.SqlTypeName(column.Type)}) fails: {why}", null!);
        }

        // (Put together, not interpolated: what stands in an interpolated text is a value.)
        async ValueTask<bool> FailsAsync(string what)
        {
            try
            {
                foreach (RecordBatch batch in await RowsAsync(steps.Query("SELECT " + what + " FROM made"), async, cancellationToken).ConfigureAwait(false)) batch.Dispose();
                return false;
            }
            catch (Exception other) when (IsOfValue(other))
            {
                return true;
            }
        }
    }

    private static string Quoted(string name) => $"\"{name.Replace("\"", "\"\"")}\"";

    // Puts the rows a statement gives in the place of a table's, or of some of its batches, or behind them, if they may be there; takes them over.
    private void Keep(SqlStatementText statement, SqlChange change, RecordBatch[] batches, int[]? replaced = null)
    {
        try
        {
            CheckNotNull(statement, change, batches);
        }
        catch
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
            throw;
        }
        // (A mark behind the columns is none of the table's: the batches are cut to its columns, each of the type it came in: texts lie as views, with offsets or as a dictionary.)
        RecordBatch[] own = [.. batches.Select(b => ArrowBatches.SliceShared(
            new Schema([.. change.Columns.Select((c, i) => new Field(c.Name, b.Column(i).Data.DataType, !c.NotNull))], null), [.. b.Arrays.Take(change.Columns.Length)], 0, b.Length))];
        foreach (RecordBatch batch in batches) batch.Dispose();
        HeldRows rows = replaced is not null ? RowsOf(change.Name)!.Replace(replaced, own)
            : change.Appends ? RowsOf(change.Name)!.Append(own)
            : new(new Schema([.. change.Columns.Select(static c => new Field(c.Name, LogicalTypes.tryArrow(c.Type).Value, !c.NotNull))], null), own) { Owner = nameof(SqlCatalog) };
        ILogicalTableSource table = rows.Table.Named(change.Name);
        _made.Add(table, rows);
        _tables.PutMade(change.Name, change.Columns, table);
        LetGo();
    }

    private static void CheckNotNull(SqlStatementText statement, SqlChange change, RecordBatch[] batches)
    {
        int at = 0;
        foreach (SqlTableColumn column in change.Columns)
        {
            if (column.NotNull && System.Array.Find(batches, b => ArrowNulls.Count(b.Column(at)) > 0) is { } batch)
            {
                // (One is there: it is looked for once.)
                int row = Enumerable.Range(0, batch.Length).First(r => ValueText.Of(batch.Column(at), r, most: 8) == "null");
                throw statement.Error(change.Span, $"The column {column.Name} of {change.Name} is NOT NULL, and a row has none there: {RowText(batch, change.Columns, row)}",
                    $"Give it a value, coalesce({column.Name}, 0) or a DEFAULT of the column, or leave such rows out: WHERE {column.Name} IS NOT NULL.");
            }
            at++;
        }
    }

    // A row for a message: its first columns, by name.
    private static string RowText(RecordBatch batch, FSharpList<SqlTableColumn> columns, int row)
    {
        const int Most = 4;
        IEnumerable<string> values = columns.Take(Most).Select((c, i) => $"{c.Name} = {ValueText.Of(batch.Column(i), row, most: 40)}");
        return $"({string.Join(", ", values)}{(columns.Length > Most ? ", ..." : "")})";
    }

    private HeldRows? RowsOf(string table) => _tables.MadeRowsOf(table)?.Value is { } source ? _made[source] : null;

    // (A table given another name: its rows are told by that where a plan is explained.)
    private void NameMade()
    {
        foreach (var (name, table) in _tables.Listed)
        {
            if (table is not SqlTable.Made { Item1: var columns, Item2: MemoryBatchSource source } || source.Name == name) continue;
            _made.Remove(source, out HeldRows? made);
            ILogicalTableSource renamed = source.Named(name);
            _made.Add(renamed, made!);
            _tables.PutMade(name, columns, renamed);
        }
    }

    // Lets go of the rows no table has any more: a run that reads them holds them to its end, and a query takes those there are each time it runs.
    private void LetGo()
    {
        HashSet<ILogicalTableSource> kept = new(_tables.MadeRows, ReferenceEqualityComparer.Instance);
        foreach ((ILogicalTableSource source, HeldRows made) in _made.Where(m => !kept.Contains(m.Key)).ToArray())
        {
            _made.Remove(source);
            made.Dispose();
        }
    }
}
