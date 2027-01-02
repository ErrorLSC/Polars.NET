using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Files;

/// <summary>A column of a table over files.</summary>
/// <param name="Name">The name the table gives it.</param>
/// <param name="Column">The dataset's column it is.</param>
/// <param name="Given">
/// The type the table gives it in, where that is not the dataset's: times and lengths of time in microseconds, instants as the times they are in UTC where it has no zone,
/// UUIDs as Guids, whole numbers as narrower ones, of which a value beyond the range fails the read. (Decimals of 32 and 64 bits are given in 128 without being asked for so.)
/// </param>
internal readonly record struct TableColumn(string Name, string Column, IArrowType? Given = null);

/// <summary>What a read asks of a dataset's reader, by the names of the dataset's columns.</summary>
/// <param name="Columns">The columns read, but those of which some fields are read alone (<paramref name="Paths"/>).</param>
/// <param name="Paths">The fields read of struct columns, each a path from the column's name down; null where every column is read whole.</param>
/// <param name="Filter">The rows asked for; null for all.</param>
/// <param name="Tests">Tests of the rows needed that the reader may apply too.</param>
/// <param name="Read">The read as the engine asks for it: its threads, and how many rows from where.</param>
internal sealed record DatasetRead(IReadOnlyList<string> Columns, IReadOnlyList<string[]>? Paths, ScalarExpr? Filter, IReadOnlyList<IRowTest> Tests, SourceRead Read)
{
    /// <summary>The columns of decimals the reader reads in 64 bits: those asked for so, and those its filter alone reads. Only of a source that can (<see cref="INarrowDecimals"/>); null: none.</summary>
    public IReadOnlyCollection<string>? NarrowDecimals { get; init; }
}

/// <summary>
/// The files of a dataset as a table, whatever their format: a run reads the columns it needs, and of the rows those that pass the filters
/// the format's reader applies itself. What a format's files say of themselves its own source adds.
/// </summary>
internal abstract class DatasetBatchSource : INarrowDecimals, ISourceDecoding
{
    private readonly Field[] _fields; // the table's columns, under its names
    private readonly TableColumn[] _columns;
    private readonly Dictionary<string, string>? _renamed; // the dataset's name of each column; null where the table's are the same
    private readonly Dictionary<string, StoredValues>? _stored; // the table's columns given in another type than the files'
    private readonly ArrowConversion?[] _conversions; // to that type
    private readonly IArrowType[] _held; // the types the dataset has the table's columns in
    private readonly string? _rowNumbers;

    /// <param name="name">The table's name.</param>
    /// <param name="dataset">The dataset's columns.</param>
    /// <param name="columns">Those of them that are the table's, under its names; null for all as they are.</param>
    /// <param name="options">How the dataset was opened; null where it is one file that is no dataset.</param>
    protected DatasetBatchSource(string name, Schema dataset, IReadOnlyList<TableColumn>? columns, DatasetOptions? options)
    {
        Name = name;
        _columns = columns is null ? [.. dataset.FieldsList.Select(static f => new TableColumn(f.Name, f.Name))] : [.. columns];
        // The engine computes with decimals of 128 bits alone.
        foreach (ref TableColumn c in _columns.AsSpan())
        {
            if (c.Given is null && dataset.GetFieldByName(c.Column).DataType is var own && ArrowTypes.WithWideDecimals(own) is var wide && !ReferenceEquals(own, wide)) c = c with { Given = wide };
        }
        _fields = [.. _columns.Select(c => dataset.GetFieldByName(c.Column) is var f && f.Name == c.Name && c.Given is null ? f : new Field(c.Name, c.Given ?? f.DataType, f.IsNullable, f.Metadata))];
        _renamed = _columns.All(static c => c.Name == c.Column) ? null : _columns.ToDictionary(static c => c.Name, static c => c.Column, StringComparer.Ordinal);
        _held = [.. _columns.Select(c => dataset.GetFieldByName(c.Column).DataType)];
        _conversions = [.. _columns.Select(c => c.Given is { } given ? ConversionOf(dataset.GetFieldByName(c.Column).DataType, given, c.Name) : null)];
        _stored = _columns.All(static c => c.Given is null) ? null : _columns.Where(static c => c.Given is not null).ToDictionary(static c => c.Name, c => StoredAs(dataset.GetFieldByName(c.Column).DataType), StringComparer.Ordinal);
        _rowNumbers = options?.FileRowIndexColumn;
        foreach (var (column, conversion) in _columns.Zip(_conversions))
        {
            if (conversion is not null) options?.Given?.TryAdd(column.Column, conversion); // (there already where another table is of the same files)
        }
    }

    public string Name { get; }

    public abstract string Kind { get; }

    // (That a column comes as a dictionary is how it is stored: to a query it is of the dictionary's values.)
    public LogicalSchema Schema => field ??= new(ListModule.OfSeq(_fields.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(ValueTypes.ValueType(f.DataType)), f.IsNullable))));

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
        using IDatasetBatchReader reader = OpenReader(new([], null, renamed, [], new SourceRead([])) { NarrowDecimals = Narrow(renamed, [], []) });
        return reader.FiltersExactly;
    }

    /// <summary>What a row costs before a value of it is decoded (<see cref="ISourceDecoding"/>): none in formats that keep a column's values together.</summary>
    public virtual double RowCost => 0;

    public virtual bool ReadsFields => false;

    // (One given in another type than the dataset's is converted to that anyway.)
    public bool GivesNarrow(int column) => _conversions[column] is null && _held[column] is Decimal128Type { Precision: <= 18, Scale: >= 0 } && ReadsNarrow(_columns[column].Column);

    /// <summary>Whether the format's reader reads the dataset's column <paramref name="name"/>, of decimals of at most 18 digits, in 64 bits (<see cref="DatasetRead.NarrowDecimals"/>).</summary>
    protected virtual bool ReadsNarrow(string name) => false;

    public virtual bool ReadsFromEnd => false;

    public virtual long Skips(long rows, bool fromEnd) => 0;

    public virtual long? ExactRows => null;

    public virtual bool ChecksOrder => false;

    public IBatchStream Open(IReadOnlyList<int> columns) => Open(new SourceRead(columns));

    public IBatchStream Open(SourceRead read)
    {
        string[] names = [.. read.Columns.Select(c => _columns[c].Column)];
        ScalarExpr? files = read.Filter is null ? null : OfFiles(read.Filter) ?? throw new InvalidOperationException($"The files of the table '{Name}' are not read by the filter {read.Filter}.");
        IReadOnlyCollection<string>? narrow = Narrow(files, names, read.NarrowDecimals ?? []);
        IDatasetBatchReader reader = OpenReader(new(
            // (A column of which some fields are read is named by their paths alone.)
            read.Fields is null ? names : [.. names.Where((_, c) => read.Fields[c] is null)],
            read.Fields is null ? null : [.. names.SelectMany((n, c) => read.Fields[c]?.Select(path => (string[])[n, .. path]) ?? [])],
            files,
            _renamed is null && _stored is null && narrow is null ? read.Tests : [.. read.Tests.Select(t => OfFiles(t, narrow))],
            read) { NarrowDecimals = narrow });
        // The reader gives them in the files' order, and with them the file's path and the rows' numbers where it has those.
        int[] places = [.. names.Select(n => reader.Schema.GetFieldIndex(n))];
        Field[] fields = [.. places.Select((at, c) => read.Fields?[c] is null ? _fields[read.Columns[c]] : Named(reader.Schema.FieldsList[at], _fields[read.Columns[c]].Name))];
        // (Rows are counted, for messages, where the read gives all of them from its start on.)
        long? first = read.Filter is null && read.Tests.Count == 0 && !read.FromEnd ? read.SkipRows : null;
        var conversions = new ArrowConversion?[fields.Length];
        for (int c = 0; c < fields.Length; c++)
        {
            conversions[c] = _conversions[read.Columns[c]];
            if (read.NarrowDecimals?[c] == true) fields[c] = new(fields[c].Name, Narrowed(fields[c].DataType), fields[c].IsNullable, fields[c].Metadata);
            // A struct read by some of its fields is converted as what is read of it.
            if (read.Fields?[c] is null || conversions[c] is null) continue;
            IArrowType wide = ArrowTypes.WithWideDecimals(fields[c].DataType);
            conversions[c] = ReferenceEquals(wide, fields[c].DataType) ? null : ConversionOf(fields[c].DataType, wide, fields[c].Name);
            fields[c] = new(fields[c].Name, wide, fields[c].IsNullable, fields[c].Metadata);
        }
        return new Batches(new Schema(fields, null), reader, places, conversions, [.. read.Columns.Select(c => _held[c])], Name, first);
    }

    // The test as the reader asks it: of the dataset's columns, as the files hold them.
    private FileTest OfFiles(IRowTest test, IReadOnlyCollection<string>? narrow)
    {
        int[] places = [.. test.Columns.Select(c => System.Array.FindIndex(_columns, own => own.Name == c))];
        // (A test may ask for decimals in 64 bits itself, as the reader then reads them.)
        ArrowConversion?[] conversions = [.. places.Select((p, c) => test.Types[c] is Decimal64Type ? null : narrow?.Contains(_columns[p].Column) == true ? ConversionOf(Narrowed(_held[p]), _held[p], _columns[p].Name) : _conversions[p])];
        return new(test, [.. places.Select(p => _columns[p].Column)], [.. places.Select((p, c) => test.Types[c] is Decimal64Type ? test.Types[c] : narrow?.Contains(_columns[p].Column) == true ? Narrowed(_held[p]) : _conversions[p] is null ? test.Types[c] : _held[p])],
            conversions.Any(static c => c is not null) ? conversions : null);
    }

    /// <summary>The dataset's columns read in 64 bits: of the columns <paramref name="names"/> those asked for so, and of a filter's those read for it alone.</summary>
    private HashSet<string>? Narrow(ScalarExpr? filter, string[] names, bool[] asked)
    {
        HashSet<string> narrow = [.. names.Where((_, c) => c < asked.Length && asked[c])];
        foreach (string column in filter is null ? (IEnumerable<string>)[] : ScalarExprOps.collectColumns(filter))
        {
            if (!names.Contains(column) && System.Array.FindIndex(_columns, c => c.Column == column) is >= 0 and var own && GivesNarrow(own)) narrow.Add(column);
        }
        return narrow.Count == 0 ? null : narrow;
    }

    private static Decimal64Type Narrowed(IArrowType type) => type is Decimal128Type { Precision: <= 18 } d ? new(d.Precision, d.Scale) : throw new ArgumentException($"{type.Name} values are not given in 64 bits.");

    // The filter as the reader takes it: over the dataset's columns, its values compared as the files hold them; null where the reader does not take it.
    private ScalarExpr? OfFiles(ScalarExpr filter) => _stored is null ? Renamed(filter) : StoredFilters.OfFiles(filter, _stored, HoldsAll) is { } taken ? Renamed(taken) : null;

    // The type of a column of whole numbers given as narrower ones where the files say that none of theirs is beyond it.
    private IArrowType? HoldsAll(string name)
    {
        IArrowType given = _columns.First(c => c.Name == name).Given!;
        return RangeOf(name) is var (least, greatest) && ArrowWidening.Range((IntegerType)given) is var (low, high) && least >= low && greatest <= high ? given : null;
    }

    /// <summary>The bounds of the whole numbers of a column of the table, where the files say them.</summary>
    protected virtual (Int128 Least, Int128 Greatest)? RangeOf(string name) => null;

    /// <summary>Whether values of the table's column that differ among the files' may be equal in it.</summary>
    protected bool Merges(string name) => _stored?.GetValueOrDefault(name).IsFiner == true;

    private static StoredValues StoredAs(IArrowType type) => ValueTypes.ValueType(type) switch
    {
        TimestampType t => new(string.IsNullOrEmpty(t.Timezone) ? StoredKind.Times : StoredKind.Instants, t.Unit == TimeUnit.Nanosecond),
        DurationType d => new(StoredKind.Spans, d.Unit == TimeUnit.Nanosecond),
        IntegerType => new(StoredKind.Integers),
        var uuid when ArrowTypes.IsUuid(uuid) => new(StoredKind.Uuids),
        var other when !ReferenceEquals(ArrowTypes.WithWideDecimals(other), other) => new(StoredKind.Decimals),
        _ => throw new ArgumentException($"{type.Name} values are given as they are."),
    };

    // (The counts of instants from the epoch are those of the times they are in UTC: the unit alone is converted.)
    private static ArrowConversion ConversionOf(IArrowType files, IArrowType given, string name) => ArrowTypes.IsUuid(ValueTypes.ValueType(files)) ? new GuidConversion(given) :
        ArrowWidening.TryCompile(files is TimestampType t ? new TimestampType(t.Unit, ((TimestampType)given).Timezone) : files, given, new(Lossy: true, Narrow: true), name, out ArrowConversion? conversion, out ArrowConversionError? error)
            ? conversion
            : throw new ArgumentException(error.Message);

    private ScalarExpr Renamed(ScalarExpr filter) => _renamed is null
        ? filter
        : ScalarExprOps.substitute(FuncConvert.FromFunc((string name) => _renamed.TryGetValue(name, out string? column) && column != name
            ? FSharpOption<ScalarExpr>.Some(ScalarExpr.NewColumn(column))
            : FSharpOption<ScalarExpr>.None), filter);

    private static Field Named(Field field, string name) => new(name, field.DataType, field.IsNullable, field.Metadata);

    /// <summary>A test that reads its columns under the dataset's names, and as the files hold them.</summary>
    private sealed class FileTest(IRowTest test, IReadOnlyList<string> columns, IReadOnlyList<IArrowType> types, ArrowConversion?[]? conversions) : IRowTest
    {
        public IReadOnlyList<string> Columns => columns;

        public IReadOnlyList<IArrowType> Types => types;

        public bool Asks => test.Asks;

        public bool ComesFirst => test.ComesFirst;

        public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep)
        {
            if (conversions is null)
            {
                test.Keep(columns, length, keep);
                return;
            }
            if (!test.Asks) return;
            var given = new IArrowArray[columns.Length];
            int made = 0;
            try
            {
                for (; made < given.Length; made++) given[made] = conversions[made]?.Retype(columns[made]) ?? columns[made];
                test.Keep(given, length, keep);
            }
            catch (IntegerRangeException)
            {
                // All rows stay: the value fails the query as its column is given.
            }
            finally
            {
                for (int c = 0; c < made; c++)
                {
                    if (conversions[c] is { IsIdentity: false }) given[c].Dispose();
                }
            }
        }
    }

    private sealed class Batches(Schema schema, IDatasetBatchReader reader, int[] places, ArrowConversion?[] conversions, IArrowType[] held, string table, long? first) : IBatchStream
    {
        private long? _row = first; // the first one's of the next batch among the table's; null where they are not counted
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
            try
            {
                return _waited.MoveNext() ? InOrder(_waited.Current) : null;
            }
            catch (Exception e) when ((e as IntegerRangeException ?? e.InnerException as IntegerRangeException) is { } range)
            {
                throw Beyond(e, range);
            }
        }

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
        {
            if (_waited is not null) return new(ReadNextRecordBatch(cancellationToken));
            cancellationToken.ThrowIfCancellationRequested();
            return NextAsync(_awaited ??= reader.ReadBatchesAsync().GetAsyncEnumerator(CancellationToken.None));
        }

        private async ValueTask<RecordBatch?> NextAsync(IAsyncEnumerator<RecordBatch> batches)
        {
            try
            {
                return await batches.MoveNextAsync().ConfigureAwait(false) ? InOrder(batches.Current) : null;
            }
            catch (Exception e) when ((e as IntegerRangeException ?? e.InnerException as IntegerRangeException) is { } range)
            {
                throw Beyond(e, range);
            }
        }

        // A number beyond the member it is read into: the batches come in order, so it is in the one after those given.
        private OverflowException Beyond(Exception error, IntegerRangeException range)
        {
            int c = schema.GetFieldIndex(range.Path);
            if (c < 0 || conversions[c] is not { } to) return new(error.Message, error); // one within a record or a list
            // (Of a dictionary the place is that of an entry.)
            string row = _row is { } before && held[c] is IntegerType ? $" in row {before + range.Index} (the first is 0)" : "";
            return new($"The column '{range.Path}' of '{table}' holds {range.Value}{row}, beyond the range of the member read from it ({ArrowTypes.Describe(to.Target)}): declare the member as {MemberColumns.NameOf(held[c])}.", error);
        }

        private RecordBatch InOrder(RecordBatch batch)
        {
            if (_asRead) return batch;
            foreach (int other in _others) batch.Column(other).Dispose();
            var columns = new IArrowArray[places.Length];
            for (int c = 0; c < columns.Length; c++) columns[c] = batch.Column(places[c]);
            for (int c = 0; c < columns.Length; c++)
            {
                // (The threads that decode converted most: DatasetOptions.Given. Left are the numbers of the rows.)
                if (conversions[c] is not { } to || ArrowTypes.SameType(columns[c].Data.DataType, to.Target)) continue;
                IArrowArray held = columns[c];
                try
                {
                    columns[c] = to.Retype(held);
                }
                catch (IntegerRangeException)
                {
                    foreach (IArrowArray column in columns) column.Dispose();
                    throw;
                }
                if (!to.IsIdentity) held.Dispose();
            }
            _row += batch.Length;
            return new(schema, columns, batch.Length);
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
