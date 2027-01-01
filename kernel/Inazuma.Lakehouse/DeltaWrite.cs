using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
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
internal sealed class DeltaWrite(string directory, Snapshot? read, DeltaDefinition? definition)
{
    private const string Check = "\u0002check";

    private readonly StructType _schema = definition?.Schema ?? read!.Schema;
    private readonly string[] _partitions = definition?.Partitions ?? [.. read!.PartitionColumns];
    private readonly IReadOnlyDictionary<string, string> _properties = (definition?.Metadata ?? read!.Metadata).Configuration;

    private DeltaConstraint[] _checks = [];
    private string[][] _checked = []; // what each of them reads

    /// <summary>
    /// The rows as the table takes them, each column in its type: those of generated columns that were <paramref name="left"/> out are worked out, and behind the columns lies for each check
    /// of the table whether a row breaks it.
    /// </summary>
    /// <param name="rows">The rows, with the table's columns under their names.</param>
    /// <param name="left">The columns no value is given for.</param>
    /// <exception cref="DeltaProtocolException">The table has an expression that is not understood here.</exception>
    public PlannedTable Plan(PlannedTable rows, IReadOnlyCollection<string> left)
    {
        Dictionary<string, ScalarExpr> generated = TableExpressions.Generated(_schema).Where(g => left.Contains(g.Column)).ToDictionary(static g => g.Column, static g => g.Value, StringComparer.Ordinal);
        Dictionary<string, LogicalType> given = rows.Schema.Fields.ToDictionary(static f => f.Name, static f => f.DataType, StringComparer.Ordinal);
        LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), rows.Schema), ListModule.OfSeq(_schema.Fields.Select(field =>
        {
            LogicalType type = TableExpressions.LogicalTypeOf(field.Type);
            bool isMade = generated.TryGetValue(field.Name, out ScalarExpr? value);
            value ??= ScalarExpr.NewColumn(field.Name);
            return Tuple.Create(field.Name, !isMade && given[field.Name].Display == type.Display ? value : ScalarExpr.NewCast(value, type, true));
        })));
        _checks = [.. Constraints.Of(_schema, _properties)];
        if (_checks.Length > 0)
        {
            var columns = TableExpressions.Columns(_schema);
            BoundSparkExpression[] bound = [.. _checks.Select(check => TableExpressions.Bind(check.Text, columns, Kaminari.Samidare.Sql.SparkExpressionUse.Check, DateTimeOffset.UtcNow,
                e => new DeltaProtocolException($"The table's CHECK constraint {check.Name} ({check.Expression}) cannot be enforced by this kernel: {e.Reason}")))];
            _checked = [.. bound.Select(static b => (string[])[.. TableExpressions.ReadPaths(b.Expr).Order(StringComparer.Ordinal)])];
            ScalarExpr no = ScalarExpr.NewLiteral(LiteralValue.NewBool(false));
            plan = LogicalPlan.NewProject(plan, ListModule.OfSeq(
            [
                .. _schema.Fields.Select(static f => Tuple.Create(f.Name, ScalarExpr.NewColumn(f.Name))),
                // (Null breaks a check too.)
                .. bound.Select((b, i) => Tuple.Create(Check + i, ScalarExpr.NewUnary(UnaryOp.Not, ScalarExpr.NewCoalesce(ListModule.OfArray([b.Expr, no]))))),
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
            Transaction transaction = definition is null ? Transaction.Start(files, read!, "WRITE") : definition.Begin(files, read, query is not null);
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
        StructField[] inFiles = [.. _schema.Fields.Where(f => !_partitions.Contains(f.Name))];
        // (For Iceberg's readers the partition columns are in the files too.)
        if (IcebergCompat.WritesIcebergFiles(_properties)) inFiles = [.. inFiles, .. _partitions.Select(p => _schema.Field(p)!)];
        int[] data = [.. inFiles.Select(f => IndexOf(f.Name))], keys = [.. _partitions.Select(IndexOf)];
        Schema schema = new([.. _schema.Fields.Select((f, i) => DataFiles.InFile(query.Schema.FieldsList[i], f))], null);
        bool isMapped = TableFeatures.ColumnMappingModeOf(_properties) != ColumnMappingMode.None;
        int prefix = FilePrefixes.ForDataFiles(_properties);
        List<(string Path, Dictionary<string, string?> Values)> named = [];
        DatasetSink<Dictionary<string, string?>>? sink = null;
        long rows = 0;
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
                        sink ??= new(new DatasetSinkSettings(new TableFileStore(files), new TableFiles(inFiles), keys, [.. keys.Select(static _ => true)], data, MaxRowsPerFile: 0,
                            (long)Math.Min(DataFiles.TargetFileSize(_properties), long.MaxValue), DatasetSink<object>.DefaultBudget, Environment.ProcessorCount, SyncOnCommit: false), Describe, PathFor);
                        // (The batch's arrays, under the names the files have: not to be disposed apart.)
                        sink.Write([new RecordBatch(schema, [.. schema.FieldsList.Select((f, i) => isMapped ? ArrowRelabel.Of(batch.Column(i), f.DataType) : batch.Column(i))], batch.Length)]);
                        rows += batch.Length;
                    }
                    await sink.HoldMemoryAsync(async).ConfigureAwait(false);
                }
            }
            if (sink is null) return ([], 0);
            Dictionary<string, Dictionary<string, string?>> valuesOf = named.ToDictionary(static n => n.Path, static n => n.Values, StringComparer.Ordinal);
            return ([.. (await sink.FinishAsync(async).ConfigureAwait(false)).Select(f => new WrittenFile(f.Path, valuesOf[f.Path], f.Bytes, (ParquetFooter)f.Footer!))], rows);
        }
        catch
        {
            // (The files that were completed are deleted with all others of the write.)
            if (sink is not null) await sink.GiveUpAsync(async).ConfigureAwait(false);
            throw;
        }
        finally
        {
            sink?.Dispose();
        }

        int IndexOf(string column) => _schema.Fields.Select(static f => f.Name).ToList().IndexOf(column);

        Dictionary<string, string?> Describe(PartitionRow? row)
        {
            Dictionary<string, string?> values = new(StringComparer.Ordinal);
            for (int p = 0; p < _partitions.Length; p++) values[_partitions[p]] = DataFiles.PartitionText(row!.Value.Keys[p], row.Value.Row, _schema.Field(_partitions[p])!.Type);
            // (An empty text is none for a partition.)
            string[] missing = [.. _partitions.Where(p => values[p] is null && !_schema.Field(p)!.Nullable)];
            return missing.Length == 0 ? values : throw new DeltaNotNullViolationException(missing);
        }

        string PathFor(Dictionary<string, string?> values, long index)
        {
            string path = DataFiles.PathOf(_schema, _partitions, values, index, changeData: false, prefix, ".snappy.parquet");
            files.Track(path);
            named.Add((path, values));
            return path;
        }
    }

    // What the table asks of each row.
    private void Verify(RecordBatch batch)
    {
        for (int f = 0; f < _schema.Fields.Count; f++)
        {
            if (DataFiles.NullInside(batch.Column(f), _schema.Fields[f]) is { } path) throw new DeltaNotNullViolationException([path]);
        }
        for (int c = 0; c < _checks.Length; c++)
        {
            BooleanArray broken = (BooleanArray)batch.Column(_schema.Fields.Count + c);
            for (int row = 0; row < broken.Length; row++)
            {
                if (broken.GetValue(row) != true) continue;
                throw new DeltaConstraintViolationException(_checks[c].Name, _checks[c].Expression, [.. _checked[c].Select(path => KeyValuePair.Create(path, ValueAt(batch, path, row)))]);
            }
        }
    }

    private string ValueAt(RecordBatch batch, string path, int row)
    {
        string[] parts = path.Split('.');
        int at = batch.Schema.GetFieldIndex(parts[0]);
        IArrowArray array = batch.Column(at);
        foreach (string part in parts.Skip(1))
        {
            if (array.IsNull(row)) return "null";
            StructArray record = (StructArray)array;
            array = record.Fields[((Apache.Arrow.Types.StructType)record.Data.DataType).GetFieldIndex(part)];
        }
        return TableExpressions.SparkText(array, row);
    }

    // Parquet files as Spark writes them: field ids where the table maps its columns, whole bounds, for the log to cut.
    private sealed class TableFiles(StructField[] columns) : DatasetFileFormat
    {
        private ParquetFileFormat? _files;

        public override string Extension => ".parquet";

        public override void Prepare(Schema schema, bool sideBySide, int threads, bool measured)
        {
            var (written, maps) = DataFiles.WriterSchema(schema, columns);
            _files = new(new ParquetWriteOptions { Compression = Compression.Snappy, StatisticsTruncateLength = null, StoreArrowSchema = false, MapColumns = maps }, takeBatches: false);
            _files.Prepare(written, sideBySide, threads, measured);
        }

        public override DatasetFileWriter Open(Stream stream) => _files!.Open(stream);
    }
}
