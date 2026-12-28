using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Files;

/// <summary>A column of a table over files.</summary>
/// <param name="Name">The name the table gives it.</param>
/// <param name="Column">The dataset's column it is.</param>
/// <param name="Given">
/// The type the table gives it in, where that is not the dataset's: times and lengths of time in microseconds, instants as the times they are in UTC where it has no zone.
/// </param>
internal readonly record struct TableColumn(string Name, string Column, IArrowType? Given = null);

/// <summary>What a read asks of a dataset's reader, by the names of the dataset's columns.</summary>
/// <param name="Columns">The columns read, but those of which some fields are read alone (<paramref name="Paths"/>).</param>
/// <param name="Paths">The fields read of struct columns, each a path from the column's name down; null where every column is read whole.</param>
/// <param name="Filter">The rows asked for; null for all.</param>
/// <param name="Tests">Tests of the rows needed that the reader may apply too.</param>
/// <param name="Read">The read as the engine asks for it: its threads, and how many rows from where.</param>
internal sealed record DatasetRead(IReadOnlyList<string> Columns, IReadOnlyList<string[]>? Paths, ScalarExpr? Filter, IReadOnlyList<IRowTest> Tests, SourceRead Read);

/// <summary>
/// The files of a dataset as a table, whatever their format: a run reads the columns it needs, and of the rows those that pass the filters
/// the format's reader applies itself. What a format's files say of themselves its own source adds.
/// </summary>
internal abstract class DatasetBatchSource : IBatchSource
{
    private readonly Field[] _fields; // the table's columns, under its names
    private readonly TableColumn[] _columns;
    private readonly Dictionary<string, string>? _renamed; // the dataset's name of each column; null where the table's are the same
    private readonly Dictionary<string, StoredTimes>? _times; // the table's columns given in another type than the files'
    private readonly ArrowConversion?[] _conversions; // to that type
    private readonly string? _rowNumbers;

    /// <param name="name">The table's name.</param>
    /// <param name="dataset">The dataset's columns.</param>
    /// <param name="columns">Those of them that are the table's, under its names; null for all as they are.</param>
    /// <param name="rowNumbers">The dataset's column of the rows' numbers in their files, if it has one.</param>
    protected DatasetBatchSource(string name, Schema dataset, IReadOnlyList<TableColumn>? columns, string? rowNumbers)
    {
        Name = name;
        _columns = columns is null ? [.. dataset.FieldsList.Select(static f => new TableColumn(f.Name, f.Name))] : [.. columns];
        _fields = [.. _columns.Select(c => dataset.GetFieldByName(c.Column) is var f && f.Name == c.Name && c.Given is null ? f : new Field(c.Name, c.Given ?? f.DataType, f.IsNullable, f.Metadata))];
        _renamed = _columns.All(static c => c.Name == c.Column) ? null : _columns.ToDictionary(static c => c.Name, static c => c.Column, StringComparer.Ordinal);
        _conversions = [.. _columns.Select(c => c.Given is { } given ? ConversionOf(dataset.GetFieldByName(c.Column).DataType, given, c.Name) : null)];
        _times = _columns.All(static c => c.Given is null) ? null : _columns.Where(static c => c.Given is not null).ToDictionary(static c => c.Name, c => StoredAs(dataset.GetFieldByName(c.Column).DataType), StringComparer.Ordinal);
        _rowNumbers = rowNumbers;
    }

    public string Name { get; }

    public LogicalSchema Schema => field ??= new(ListModule.OfSeq(_fields.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    /// <summary>A reader of the dataset for a read.</summary>
    protected abstract IDatasetBatchReader OpenReader(DatasetRead read);

    /// <summary>The dataset's name of a column of the table.</summary>
    protected string ColumnOf(string name) => _renamed is null ? name : _renamed.GetValueOrDefault(name, name);

    /// <summary>The table's name of a column of the dataset; null where it is not one of the table's.</summary>
    protected string? NameOf(string column)
    {
        foreach (TableColumn c in _columns)
        {
            if (c.Column == column) return c.Name;
        }
        return null;
    }

    public bool Filters(ScalarExpr filter)
    {
        if (OfFiles(filter) is not { } renamed) return false;
        // A reader takes the numbers of a file's rows by themselves alone.
        if (_rowNumbers is { } numbers && ScalarExprOps.collectColumns(renamed) is { Count: > 1 } read && read.Contains(numbers)) return false;
        using IDatasetBatchReader reader = OpenReader(new([], null, renamed, [], new SourceRead([])));
        return reader.FiltersExactly;
    }

    public virtual bool ReadsFields => false;

    public virtual bool ReadsFromEnd => false;

    public virtual long Skips(long rows, bool fromEnd) => 0;

    public virtual long? ExactRows => null;

    public virtual bool ChecksOrder => false;

    public IBatchStream Open(IReadOnlyList<int> columns) => Open(new SourceRead(columns));

    public IBatchStream Open(SourceRead read)
    {
        string[] names = [.. read.Columns.Select(c => _columns[c].Column)];
        IDatasetBatchReader reader = OpenReader(new(
            // (A column of which some fields are read is named by their paths alone.)
            read.Fields is null ? names : [.. names.Where((_, c) => read.Fields[c] is null)],
            read.Fields is null ? null : [.. names.SelectMany((n, c) => read.Fields[c]?.Select(path => (string[])[n, .. path]) ?? [])],
            read.Filter is { } filter ? OfFiles(filter) ?? throw new InvalidOperationException($"The files of the table '{Name}' are not read by the filter {filter}.") : null,
            _renamed is null ? read.Tests : [.. read.Tests.Select(t => new RenamedTest(t, [.. t.Columns.Select(ColumnOf)]))],
            read));
        // The reader gives them in the files' order, and with them the file's path and the rows' numbers where it has those.
        int[] places = [.. names.Select(n => reader.Schema.GetFieldIndex(n))];
        Field[] fields = [.. places.Select((at, c) => read.Fields?[c] is null ? _fields[read.Columns[c]] : Named(reader.Schema.FieldsList[at], _fields[read.Columns[c]].Name))];
        return new Batches(new Schema(fields, null), reader, places, [.. read.Columns.Select(c => _conversions[c])]);
    }

    // The filter as the reader takes it: over the dataset's columns, its times compared as the files hold them; null where the reader does not take it.
    private ScalarExpr? OfFiles(ScalarExpr filter) => _times is null ? Renamed(filter) : TimeFilters.OfFiles(filter, _times) is { } taken ? Renamed(taken) : null;

    /// <summary>Whether values of the table's column that differ among the files' may be equal in it.</summary>
    protected bool Merges(string name) => _times?.GetValueOrDefault(name).IsFiner == true;

    private static StoredTimes StoredAs(IArrowType type) => type switch
    {
        TimestampType t => new(!string.IsNullOrEmpty(t.Timezone), t.Unit == TimeUnit.Nanosecond, IsSpan: false),
        DurationType d => new(false, d.Unit == TimeUnit.Nanosecond, IsSpan: true),
        _ => throw new ArgumentException($"{type.Name} values are no times."),
    };

    // (The counts of instants from the epoch are those of the times they are in UTC: the unit alone is converted.)
    private static ArrowConversion ConversionOf(IArrowType files, IArrowType given, string name) =>
        ArrowWidening.TryCompile(files is TimestampType t ? new TimestampType(t.Unit, ((TimestampType)given).Timezone) : files, given, new(Lossy: true), name, out ArrowConversion? conversion, out ArrowConversionError? error)
            ? conversion
            : throw new ArgumentException(error.Message);

    private ScalarExpr Renamed(ScalarExpr filter) => _renamed is null
        ? filter
        : ScalarExprOps.substitute(FuncConvert.FromFunc((string name) => _renamed.TryGetValue(name, out string? column) && column != name
            ? FSharpOption<ScalarExpr>.Some(ScalarExpr.NewColumn(column))
            : FSharpOption<ScalarExpr>.None), filter);

    private static Field Named(Field field, string name) => new(name, field.DataType, field.IsNullable, field.Metadata);

    /// <summary>A test that reads its columns under the dataset's names.</summary>
    private sealed class RenamedTest(IRowTest test, IReadOnlyList<string> columns) : IRowTest
    {
        public IReadOnlyList<string> Columns => columns;

        public IReadOnlyList<IArrowType> Types => test.Types;

        public bool Asks => test.Asks;

        public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep) => test.Keep(columns, length, keep);
    }

    private sealed class Batches(Schema schema, IDatasetBatchReader reader, int[] places, ArrowConversion?[] conversions) : IBatchStream
    {
        private readonly bool _asRead = conversions.All(static c => c is null) && places.AsSpan().SequenceEqual([.. Enumerable.Range(0, reader.Schema.FieldsList.Count)])
            && schema.FieldsList.Select(static f => f.Name).SequenceEqual(reader.Schema.FieldsList.Select(static f => f.Name));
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
            return new(schema, places.Select((at, c) => conversions[c] is { } to ? Converted(batch.Column(at), to) : batch.Column(at)), batch.Length);
        }

        private static IArrowArray Converted(IArrowArray column, ArrowConversion to)
        {
            // The same memory where the unit is.
            if (to.IsIdentity) return ArrowArrayFactory.BuildArray(new ArrayData(to.Target, column.Length, column.NullCount, column.Offset, column.Data.Buffers));
            using (column) return to.Convert(column);
        }

        public void Dispose()
        {
            _waited?.Dispose();
            if (_awaited is not null) _ = CloseAsync(_awaited, reader);
            else reader.Dispose();
        }

        // What was read ahead is let go by the pool's threads: no one waits for them here, where one of them may be the caller.
        private static async Task CloseAsync(IAsyncEnumerator<RecordBatch> batches, IDatasetBatchReader reader)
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
