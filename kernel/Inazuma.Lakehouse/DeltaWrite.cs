using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Microsoft.FSharp.Collections;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>
/// The rows of a query written to a Delta table as one version: into files split by partition and size, checked as the table asks of every writer (NOT NULL, CHECK constraints, column
/// invariants, generated columns), and committed, or nothing of it stays.
/// </summary>
/// <param name="directory">The table's directory.</param>
/// <param name="read">The version the rows were worked out over; null: there is no table.</param>
/// <param name="definition">The table to be, in the place of the one there is; null: rows are added to that.</param>
internal sealed partial class DeltaWrite(string directory, Snapshot? read, DeltaDefinition? definition)
{
    private const string Check = "\u0002check";

    private readonly StructType _schema = definition?.Table.Schema ?? read!.Schema;
    private readonly string[] _partitions = definition?.Table.Partitions ?? [.. read!.PartitionColumns];
    private readonly IReadOnlyDictionary<string, string> _properties = (definition?.Table.Metadata ?? read!.Metadata).Configuration;

    private DeltaConstraint[] _checks = [];
    private string[][][] _checked = []; // what each of them reads

    /// <summary>
    /// The rows as the table takes them, each column in its type: those of generated columns that were <paramref name="left"/> out are worked out, and behind the columns lies for each check
    /// of the table whether a row breaks it.
    /// </summary>
    /// <param name="rows">The rows, with the table's columns under their names.</param>
    /// <param name="left">The columns no value is given for.</param>
    /// <param name="adds">Whether rows are among them that are new.</param>
    /// <exception cref="DeltaProtocolException">The table has an expression that is not understood here.</exception>
    /// <exception cref="NotSupportedException">The rows have values for an identity column, or need some.</exception>
    public PlannedTable Plan(PlannedTable rows, IReadOnlyCollection<string> left, bool adds)
    {
        // (A row that is there keeps its value.)
        if (IdentityColumns.Of(_schema).FirstOrDefault(c => adds || !left.Contains(c.Name)) is { } identity)
            throw new NotSupportedException($"The column '{identity.Name}' of the Delta table at '{directory}' is an identity column, whose values the table gives: {(adds ? "rows are not added to such tables by SQL yet" : "it is not set by an UPDATE")}.");
        return Checked(rows, left);
    }

    // The same, and behind it all what was done with each row, and its place, where they come with those.
    private PlannedTable Checked(PlannedTable rows, IReadOnlyCollection<string> left)
    {
        Dictionary<string, ScalarExpr> generated = TableExpressions.Generated(_schema).ToDictionary(static g => g.Column, static g => g.Value, StringComparer.Ordinal);
        Dictionary<string, LogicalType> given = rows.Schema.Fields.ToDictionary(static f => f.Name, static f => f.DataType, StringComparer.Ordinal);
        Tuple<string, ScalarExpr>[] places = [.. ((string[])[SqlChanges.Mark, SqlChanges.File, SqlChanges.Row]).Where(given.ContainsKey).Select(static c => Tuple.Create(c, ScalarExpr.NewColumn(c)))];
        LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), rows.Schema), ListModule.OfSeq([.. _schema.Fields.Select(field =>
        {
            LogicalType type = TableExpressions.LogicalTypeOf(field.Type);
            ScalarExpr value = ScalarExpr.NewColumn(field.Name);
            bool isMade = false;
            if (generated.TryGetValue(field.Name, out ScalarExpr? made))
            {
                // (Of the rows of a MERGE some may have a value for it.)
                string unset = SqlChanges.Unset + field.Name;
                isMade = left.Contains(field.Name) || given.ContainsKey(unset);
                if (left.Contains(field.Name)) value = made;
                else if (isMade) value = ScalarExpr.NewConditional(ScalarExpr.NewColumn(unset), ScalarExpr.NewCast(made, type, true), ScalarExpr.NewCast(value, type, true));
            }
            return Tuple.Create(field.Name, !isMade && given[field.Name].Display == type.Display ? value : ScalarExpr.NewCast(value, type, true));
        }), .. places]));
        _checks = [.. Constraints.Of(_schema, _properties)];
        if (_checks.Length > 0)
        {
            var columns = TableExpressions.Columns(_schema);
            BoundSparkExpression[] bound = [.. _checks.Select(check => TableExpressions.Bind(check.Text, columns, Kaminari.Samidare.Sql.SparkExpressionUse.Check, DateTimeOffset.UtcNow,
                e => new DeltaProtocolException($"The table's CHECK constraint {check.Name} ({check.Expression}) cannot be enforced by this kernel: {e.Reason}")))];
            _checked = [.. bound.Select(static b => TableExpressions.ReadPaths(b.Expr))];
            ScalarExpr no = ScalarExpr.NewLiteral(LiteralValue.NewBool(false));
            plan = LogicalPlan.NewProject(plan, ListModule.OfSeq(
            [
                .. _schema.Fields.Select(static f => Tuple.Create(f.Name, ScalarExpr.NewColumn(f.Name))),
                // (Null breaks a check too.)
                .. bound.Select((b, i) => Tuple.Create(Check + i, ScalarExpr.NewUnary(UnaryOp.Not, ScalarExpr.NewCoalesce(ListModule.OfArray([b.Expr, no]))))),
                .. places,
            ]));
        }
        return SqlFrontend.Table(rows.Name, plan, [SourceBinding.NewTable(rows)]);
    }

    /// <summary>Writes the rows of a query (<see cref="Plan"/>) and commits them; gives how many there are. Null: none, for a table that is only made.</summary>
    /// <param name="query">The query.</param>
    /// <param name="inspect">Sees each batch before it is written, and may refuse it.</param>
    /// <param name="readsTable">Whether the rows were worked out of the table's own.</param>
    /// <param name="async">Whether files and the log are waited for without a thread.</param>
    /// <param name="cancellationToken">Ends the write, until its commit is sent.</param>
    /// <exception cref="DeltaInvariantViolationException">A row breaks a rule of the table.</exception>
    /// <exception cref="DeltaCommitConflictException">Another writer changed what this write hangs on.</exception>
    public async ValueTask<long> RunAsync(CompiledQuery? query, Action<RecordBatch> inspect, bool readsTable, bool async, CancellationToken cancellationToken)
    {
        bool isNew = !Directory.Exists(directory);
        using TrackingFileSystem files = new(new LocalFileSystem(directory));
        bool isDone = false;
        try
        {
            var (added, rows) = query is null ? ([], 0) : await WriteAsync(files, query, inspect, async, cancellationToken).ConfigureAwait(false);
            long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            Transaction transaction = definition is null ? Transaction.Start(files, read!, "WRITE") : definition.Table.BeginDescribed(files);
            if (definition is null)
            {
                transaction.WithParameter("mode", "Append").WithParameter("partitionBy", JsonText.StringArray(_partitions));
                if (readsTable) transaction.ReadPredicate(null).ReadFiles(read!.Files);
            }
            foreach (AddAction add in DataFiles.Added(added, _schema, _partitions, now, _properties, checkNotNull: true)) transaction.Add(add);
            await TableCommits.CommitAsync(transaction, files, directory, async, cancellationToken).ConfigureAwait(false);
            isDone = true;
            return rows;
        }
        finally
        {
            await files.RollbackAsync(async, CancellationToken.None).ConfigureAwait(false);
            // (A directory made for a table that did not come to be goes too, if nobody has put anything into it.)
            if (!isDone && isNew && Directory.Exists(directory) && !Directory.EnumerateFiles(directory, "*", SearchOption.AllDirectories).Any()) Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>Runs a whole statement again, over what the table is then, where another writer came before its commit.</summary>
    public static ValueTask<long> RetriedAsync(Func<bool, CancellationToken, ValueTask<long>> statement, bool async, CancellationToken cancellationToken) => ConflictRetry.RunAsync(statement, ConflictRetry.DefaultAttempts, async, cancellationToken);

    private async ValueTask<(List<WrittenFile> Files, long Rows)> WriteAsync(TrackingFileSystem files, CompiledQuery query, Action<RecordBatch> inspect, bool async, CancellationToken cancellationToken)
    {
        using DeltaFiles written = new(files, _schema, _partitions, _properties, isChangeData: false);
        try
        {
            using (IBatchStream run = query.Execute())
            {
                while (await run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
                {
                    using (batch)
                    {
                        if (batch.Length == 0) continue;
                        inspect(batch);
                        Verify(batch);
                        written.Write(batch);
                    }
                    await written.HoldMemoryAsync(async).ConfigureAwait(false);
                }
            }
            return (await written.FinishAsync(async).ConfigureAwait(false), written.Rows);
        }
        catch
        {
            await written.GiveUpAsync(async).ConfigureAwait(false);
            throw;
        }
    }

    // What the table asks of each row; of rows that are only moved to other files its constraints alone.
    private void Verify(RecordBatch batch, bool areMoved = false)
    {
        for (int f = 0; f < _schema.Fields.Count && !areMoved; f++)
        {
            if (DataFiles.NullInside(batch.Column(f), _schema.Fields[f]) is { } path) throw new DeltaNotNullViolationException([path]);
        }
        for (int c = 0; c < _checks.Length; c++)
        {
            BooleanArray broken = (BooleanArray)batch.Column(_schema.Fields.Count + c);
            for (int row = 0; row < broken.Length; row++)
            {
                if (broken.GetValue(row) != true) continue;
                throw new DeltaConstraintViolationException(_checks[c].Name, _checks[c].Expression, [.. _checked[c].Select(path => KeyValuePair.Create(string.Join('.', path), ValueAt(batch, path, row)))]);
            }
        }
    }

    private string ValueAt(RecordBatch batch, string[] path, int row)
    {
        int at = batch.Schema.GetFieldIndex(path[0]);
        IArrowArray array = batch.Column(at);
        foreach (string part in path.Skip(1))
        {
            if (array.IsNull(row)) return "null";
            StructArray record = (StructArray)array;
            array = record.Fields[((Apache.Arrow.Types.StructType)record.Data.DataType).GetFieldIndex(part)];
        }
        return TableExpressions.SparkText(array, row);
    }
}
