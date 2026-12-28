using Apache.Arrow;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Parquet;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Files;

/// <summary>
/// The files of a <see cref="ParquetDataset"/> as a table: a run reads the columns it needs, and of the rows those that pass the filters the
/// reader applies itself, decoding the other columns for them alone. Row groups and pages that hold none are not read.
/// </summary>
/// <param name="name">The table's name.</param>
/// <param name="dataset">The files; the caller's.</param>
/// <param name="declaredOrder">What is made of the order the files declare of their rows: trusted, as readers of such declarations do, unless said otherwise.</param>
internal sealed class ParquetBatchSource(string name, ParquetDataset dataset, DeclaredOrder declaredOrder = DeclaredOrder.Trust) : IBatchSource, ISourceStatistics, IColumnStatisticsSource, ISourceOrdering
{
    private readonly ParquetDatasetStatistics _statistics = new(dataset);
    private readonly Schema _schema = SchemaOf(dataset);

    /// <summary>The table of the Parquet files at a path, a directory or a glob.</summary>
    public static ParquetBatchSource Open(string pathOrGlob, ParquetDatasetOptions? options = null, DeclaredOrder declaredOrder = DeclaredOrder.Trust) =>
        new(Path.GetFileNameWithoutExtension(pathOrGlob), ParquetDataset.Open(pathOrGlob, options), declaredOrder);

    public string Name => name;

    public LogicalSchema Schema => field ??= new(ListModule.OfSeq(_schema.FieldsList.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    public FSharpOption<long>? EstimatedRows => _statistics.EstimatedRows;

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => _statistics.TryGetColumnStatistics(column);

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => _statistics.TryGetColumnRange(column);

    /// <summary>
    /// The order the rows come in, where every file declares one that its footer proves of the whole file and a read can check, and the files follow
    /// each other in it (<see cref="ParquetDataset.CheckedOrder"/>): the keys that are columns of the table. The declaration is trusted, or a read the plan leans on it
    /// for checks them (<see cref="DeclaredOrder.Check"/>), or it is ignored and no order said.
    /// A key the footers count no null of is in order with the nulls at either end, and said to be.
    /// </summary>
    public FSharpList<Kaminari.Samidare.IR.ColumnOrder> RowOrder => field ??= ListModule.OfSeq((declaredOrder == DeclaredOrder.Ignore ? [] : dataset.CheckedOrder)
        .TakeWhile(key => _schema.GetFieldIndex(key.Path[0]) >= 0)
        .Select(key => new Kaminari.Samidare.IR.ColumnOrder(key.Path[0], key.Descending, dataset.HoldsNoNull(key) ? FSharpValueOption<bool>.None : FSharpValueOption<bool>.Some(!key.NullsFirst))));

    // Partition columns come with the others.
    private static Schema SchemaOf(ParquetDataset dataset)
    {
        using ParquetDatasetReader reader = dataset.OpenReader();
        return reader.Schema;
    }

    public bool Filters(ScalarExpr filter)
    {
        // The reader takes the numbers of a file's rows by themselves alone.
        if (dataset.Options.FileRowIndexColumn is { } numbers && ScalarExprOps.collectColumns(filter) is { Count: > 1 } read && read.Contains(numbers)) return false;
        using ParquetDatasetReader reader = dataset.OpenReader(new ParquetReadOptions { Filter = filter, FilterRows = true });
        return reader.FiltersExactly;
    }

    public bool ReadsFields => true;

    public bool ReadsFromEnd => true;

    // (Which rows a file leaves out by their keys only reading them tells.)
    public long Skips(long rows, bool fromEnd) => dataset.Files.Any(static f => f.Exclude is not null) ? 0 : rows;

    public long? ExactRows => _statistics.ExactRows;

    public IBatchStream Open(IReadOnlyList<int> columns) => Open(new SourceRead(columns));

    public bool ChecksOrder => declaredOrder == DeclaredOrder.Check && !RowOrder.IsEmpty;

    public IBatchStream Open(SourceRead read)
    {
        string[] names = [.. read.Columns.Select(c => _schema.FieldsList[c].Name)];
        bool checks = read.InOrder && declaredOrder == DeclaredOrder.Check;
        ParquetDatasetReader reader = dataset.OpenReader(new ParquetReadOptions
        {
            // (A column of which some fields are read is named by their paths alone.)
            Columns = read.Fields is null ? names : [.. names.Where((_, c) => read.Fields[c] is null)],
            ColumnPaths = read.Fields is null ? null : [.. names.SelectMany((n, c) => read.Fields[c]?.Select(path => (string[])[n, .. path]) ?? [])],
            Filter = read.Filter,
            FilterRows = read.Filter is not null || read.Tests.Count > 0,
            RowTests = read.Tests,
            MaxDegreeOfParallelism = read.Threads,
            // (Where the order is checked the row groups are read whole: a row behind the first ones may belong before them.)
            MaxRows = checks ? null : read.MostRows,
            SkipRows = read.SkipRows,
            FromEnd = read.FromEnd,
            MayEnd = read.MayEnd,
            // A row group's rows are checked whole before the first of them is given; the footers' statistics order the row groups, and the files.
            // Only the keys said: what the file declares behind them no plan leans on. (Asked where it is checked alone: the order of many files costs their footers.)
            VerifySortingColumns = checks,
            SortingKeysVerified = checks ? RowOrder.Length : null,
            SortingBreakAdvice = $"a sort was left out of the query for it, a join merges its sides by it, or groups are made as its rows come. Open the table '{name}' with DeclaredOrder.Ignore to have the query run without it.",
        });
        // The reader gives them in the files' order, and with them the file's path and the rows' numbers where it has those.
        int[] places = [.. names.Select(n => reader.Schema.GetFieldIndex(n))];
        return new Batches(new Schema([.. places.Select((at, c) => read.Fields?[c] is null ? _schema.FieldsList[read.Columns[c]] : reader.Schema.FieldsList[at])], null), reader, places);
    }

    private sealed class Batches(Schema schema, ParquetDatasetReader reader, int[] places) : IBatchStream
    {
        private readonly bool _asRead = places.AsSpan().SequenceEqual([.. Enumerable.Range(0, reader.Schema.FieldsList.Count)]);
        private readonly int[] _others = [.. Enumerable.Range(0, reader.Schema.FieldsList.Count).Except(places)];
        private IEnumerator<RecordBatch>? _waited;
        private IAsyncEnumerator<RecordBatch>? _awaited; // the first read says which

        public Schema Schema => schema;

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_awaited is not null) return DualMode.Sync(NextAsync(_awaited));
            _waited ??= reader.ReadBatches().GetEnumerator();
            return _waited.MoveNext() ? InOrder(_waited.Current) : null;
        }

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            if (_waited is not null) return new(ReadNextRecordBatch(cancellationToken));
            cancellationToken.ThrowIfCancellationRequested();
            return NextAsync(_awaited ??= reader.ReadBatchesAsync().GetAsyncEnumerator(CancellationToken.None));
        }

        private async ValueTask<RecordBatch?> NextAsync(IAsyncEnumerator<RecordBatch> batches) =>
            await batches.MoveNextAsync().ConfigureAwait(false) ? InOrder(batches.Current) : null;

        private RecordBatch InOrder(RecordBatch batch)
        {
            if (_asRead) return batch;
            foreach (int other in _others) batch.Column(other).Dispose();
            return new(schema, places.Select(batch.Column), batch.Length);
        }

        public void Dispose()
        {
            _waited?.Dispose();
            if (_awaited is not null) _ = CloseAsync(_awaited, reader);
            else reader.Dispose();
        }

        // What was read ahead is let go by the pool's threads: no one waits for them here, where one of them may be the caller.
        private static async Task CloseAsync(IAsyncEnumerator<RecordBatch> batches, ParquetDatasetReader reader)
        {
            try
            {
                await batches.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // A failure of rows no one asked for.
            }
            reader.Dispose();
        }
    }
}
