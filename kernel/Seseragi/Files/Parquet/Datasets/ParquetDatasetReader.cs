using Kaminari.Sazanami.Rows;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet.Reading;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// Reads a dataset's files in order, each as <see cref="ParquetFile.OpenReader(ParquetReadOptions?)"/> does with the
/// options given, into batches of one schema: batches never span files. With
/// <see cref="ParquetReadOptions.MaxDegreeOfParallelism"/> above 1 the row groups of several files are decoded side by
/// side ahead of the consumer, on that many threads and within one reader's in-flight memory, files opened and
/// planned ahead (<see cref="DatasetOptions.MaxFilesInFlight"/>), requests to a remote store bounded apart
/// (<see cref="DatasetOptions.MaxRequestsInFlight"/>, those of the files read first let in first); with 1, from
/// local files and memory file after file on the calling thread, from other stores (whose requests wait on the
/// network) as with several threads, on one.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item><see cref="ParquetReadOptions.Columns"/> and <see cref="ParquetReadOptions.ColumnPaths"/> name the dataset's
/// columns (all of them when both are null): columns from files and partition columns. Batches hold the columns from
/// files in the dataset's order (a partition column of the same name in its place, holding the path's value), then
/// the other partition columns, then the file path.</item>
/// <item>A file's column converts to the dataset's type: as it is when the types agree (nullability aside); else by a
/// lossless widening (wider integers, floats holding the integers, decimals of no fewer digits, finer time units, dates
/// into timestamps, struct fields matched by name — those the file has beyond the dataset's left out —, the elements
/// of lists and maps, dictionaries into their values and back); by an approximating conversion only with
/// <see cref="DatasetOptions.AllowLossyCasts"/>; else the read fails naming the file and the column. A column
/// or struct field a file lacks is an error, or nulls with <see cref="DatasetOptions.AllowMissingColumns"/>
/// (always when united by name).</item>
/// <item><see cref="ParquetReadOptions.Filter"/>: its conjuncts over partition columns only decide which files are
/// read (exactly, on the files' partition values); the others prune (and with <see cref="ParquetReadOptions.FilterRows"/>
/// filter) every file read, partition columns replaced by the file's values and columns the file lacks by nulls.
/// Conjuncts over a column a file's values convert into lossily, or with struct fields it lacks, do not prune that
/// file; where the file's own filtering cannot be exact, the dataset filters its rows after the conversion, so that
/// <see cref="FiltersExactly"/> holds for every file.</item>
/// <item><see cref="ParquetReadOptions.RowIndexColumn"/> numbers the rows across the files, in the order listed, as if
/// they were one (the numbers of each file follow the previous files' row counts, rows of files left out included):
/// the first column.</item>
/// <item><see cref="ParquetReadOptions.MaxRows"/> counts the rows delivered across the files.</item>
/// <item><see cref="DatasetOptions.FileRowIndexColumn"/> numbers each file's rows from 0 (their positions, before
/// filters and the rows a file's selection leaves out): the last column. Conjuncts over it alone select a file's rows
/// before they are read where their shapes allow, else filter the rows after; files left out are not opened for it.</item>
/// <item><see cref="ParquetReadOptions.RowGroups"/> and <see cref="ParquetReadOptions.Rows"/> number per file: they
/// are refused (rows are selected per file by <see cref="ParquetDatasetFile.Rows"/>).</item>
/// </list>
/// Errors in a file name it.
/// </remarks>
public sealed class ParquetDatasetReader : IDisposable, IAsyncDisposable, IDatasetBatchReader
{
    private readonly ParquetDataset _dataset;
    private readonly ParquetReadOptions _options;
    private readonly DatasetShape _shape;                 // the columns, the filter's split and the batches' conversion
    private readonly bool[] _read;                        // the files a filter over partition columns leaves
    private readonly (VariantField Field, DatasetShape.Made Made)[] _made; // the VariantFields, each file's reader taking them out

    /// <summary>
    /// The <see cref="ParquetReadOptions.VariantFields"/> checked against the dataset's columns: each from a VARIANT
    /// column (taken out by each file's reader; a file lacking it lacks the field), not one the filter reads.
    /// </summary>
    /// <exception cref="ArgumentException">A field names no VARIANT column of the dataset, its path or type is refused, or the filter reads it.</exception>
    private static (VariantField, DatasetShape.Made)[] Made(ParquetReadOptions options, Apache.Arrow.Schema columns)
    {
        if (options.VariantFields is not { Count: > 0 } fields) return [];
        string[] filtered = options.Filter is { } filter ? [.. ScalarExprOps.collectColumns(filter)] : [];
        List<(VariantField, DatasetShape.Made)> made = [];
        foreach (VariantField f in fields)
        {
            ArgumentNullException.ThrowIfNull(f);
            Field? source = columns.GetFieldByName(f.Column);
            if (source is null) // a partition column cannot be a VARIANT (nor shadow one: partition values are no structs)
                throw new ArgumentException($"VariantFields: the dataset has no column '{f.Column}' from files.", nameof(options));
            if (source.Metadata?.GetValueOrDefault("ARROW:extension:name") != VariantReads.ExtensionName)
                throw new ArgumentException($"VariantFields: '{f.Column}' is not a VARIANT column.", nameof(options));
            if (filtered.Contains(f.Name))
                throw new ArgumentException($"VariantFields: the filter reads '{f.Name}', which is taken out of a variant (filters read the dataset's columns).", nameof(options));
            made.Add((f, new DatasetShape.Made(VariantReads.Output(f, options.ViewTypes).Field, f.Column)));
        }
        return [.. made];
    }

    internal ParquetDatasetReader(ParquetDataset dataset, ParquetReadOptions options)
    {
        options.Validate();
        if (options.RowGroups is not null)
            throw new ArgumentException("Row groups are numbered per file: a dataset reads them all (select rows per file with ParquetDatasetFile.Rows).", nameof(options));
        if (options.Rows is not null)
            throw new ArgumentException("Rows are numbered per file: select them with ParquetDatasetFile.Rows.", nameof(options));
        if (options is { FromEnd: true, RowIndexColumn: not null })
            throw new ArgumentException("Rows read from the end are not numbered across the files: that takes the rows of all files before.", nameof(options));
        if (options is { SkipRows: > 0 } and not { Filter: null, RowTests.Count: 0, RowIndexColumn: null } || options.SkipRows > 0 && dataset.Files.Any(static f => f.Exclude is not null || f.RowsOf is not null))
            throw new ArgumentException("Rows are passed over by the files' row counts: not beside a filter or tests, numbers across the files, or files that leave rows out by key or tell their rows once opened.", nameof(options));
        if (options.Filter is { } given) options = options with { Filter = FilterShapes.normalize(given) };
        _dataset = dataset;
        _options = options;
        Apache.Arrow.Schema columns = dataset.ColumnsFor(options);
        _made = Made(options, columns);
        _shape = new DatasetShape(dataset.Options, dataset.Partitions, dataset.PartitionField, columns, dataset.Files,
            options.Columns, options.ColumnPaths, options.Filter, options.FilterRows, options.RowIndexColumn, options.ViewTypes,
            PathOf, static (message, inner) => new ParquetFormatException(message, inner), [.. _made.Select(static m => m.Made)], exclusions: true);
        _read = [.. _shape.Read.Zip(dataset.Files, static (read, file) => read && file.Rows is not { RowCount: 0 })];
        _told = dataset.Files.Any(static f => f.RowsOf is not null) ? new RowRanges?[dataset.Files.Count] : null;
        Schema = _shape.Output;
        FiltersExactly = _shape.FiltersExactly;
    }

    /// <summary>The place a file is read at, and the file read at a place: the files in order, or the last one first.</summary>
    private int Place(int file) => _options.FromEnd ? _dataset.Files.Count - 1 - file : file;

    /// <summary>How many units are decoded at once ahead of the consumer.</summary>
    private int UnitsAhead => DatasetLimits.UnitsAhead(_options.MaxDegreeOfParallelism, Remote);

    /// <summary>Whether the files come from a store whose requests wait on the network (not local files or memory).</summary>
    private bool Remote => DatasetLimits.Remote(_dataset.Store);

    /// <inheritdoc cref="DatasetLimits.FilesInFlight"/>
    private int FilesInFlight => DatasetLimits.FilesInFlight(_dataset.Options, Remote, UnitsAhead);

    /// <inheritdoc cref="DatasetLimits.RequestsInFlight"/>
    private int? RequestsInFlight => DatasetLimits.RequestsInFlight(_dataset.Options, Remote);

    /// <summary>A gate for <see cref="RequestsInFlight"/>, null when not bounded.</summary>
    private RequestGate? NewRequestGate() => RequestsInFlight is int requests ? new RequestGate(requests) : null;

    /// <summary>The most requests to the store at once in the last read (0 when not bounded; for tests).</summary>
    internal int PeakRequests { get; private set; }

    /// <summary>The most decodes running at once in the last windowed read (see <see cref="ReadBudget.PeakDecoding"/>; for tests).</summary>
    internal int PeakDecoding { get; private set; }

    /// <summary>The most of those decodes running on helpers at once (see <see cref="ReadBudget.PeakHelperDecoding"/>; for tests).</summary>
    internal int PeakHelperDecoding { get; private set; }

    /// <summary>The most threads at work for the last windowed read at once (see <see cref="WorkBudget.Peak"/>; for tests).</summary>
    internal int PeakThreads { get; private set; }

    /// <summary>The schema of the batches: the row index if asked, the columns read (nullable), the file path if asked.</summary>
    public Apache.Arrow.Schema Schema { get; }

    /// <summary>
    /// Whether, with <see cref="ParquetReadOptions.FilterRows"/>, the batches hold exactly the rows the filter keeps:
    /// when the filter lowers exactly over the dataset's types and its conjuncts over partition columns are decided
    /// exactly (files whose own filtering is not exact are filtered again after their columns convert).
    /// </summary>
    public bool FiltersExactly { get; }

    /// <summary>The files a filter over partition columns leaves (for tests).</summary>
    internal IReadOnlyList<bool> FilesRead => _read;

    /// <summary>
    /// The most uncompressed bytes and units decoded at once ahead of the consumer, and files open at once, in the last
    /// windowed read (for tests).
    /// </summary>
    internal (long Bytes, int Units, int Files) PeakInFlight { get; private set; }

    /// <summary>The files whose rows the dataset filtered after converting them (for tests).</summary>
    internal int FilesFilteredAfter => _filteredAfter;

    private int _filteredAfter;

    /// <summary>
    /// Reads the batches, in file order. With <see cref="ParquetReadOptions.MaxDegreeOfParallelism"/> above 1 the row
    /// groups of several files are decoded side by side on that many threads (and within the in-flight memory of
    /// one reader), ahead of the consumer; with 1, from local files and memory file after file on the calling thread,
    /// from other stores fetched ahead in the same way and decoded on one thread.
    /// </summary>
    /// <exception cref="ParquetFormatException">
    /// A file is damaged, is not a Parquet file, lacks a column read, holds a column of a type that does not convert
    /// to the dataset's, or a value beyond the range of the dataset's type (the message names the file). It surfaces
    /// after the rows of the files before it.
    /// </exception>
    /// <exception cref="FileNotFoundException">A file named does not exist.</exception>
    public IEnumerable<RecordBatch> ReadBatches() => DualMode.Blocking(ReadCoreAsync(useAsync: false, default));

    /// <inheritdoc cref="ReadBatches"/>
    public IAsyncEnumerable<RecordBatch> ReadBatchesAsync(CancellationToken cancellationToken = default) => ReadCoreAsync(useAsync: true, cancellationToken);

    private async IAsyncEnumerable<RecordBatch> ReadCoreAsync(bool useAsync, [EnumeratorCancellation] CancellationToken ct)
    {
        long? remaining = _options.MaxRows;
        if (_options.SkipRows > 0) _start = await StartAsync(useAsync, ct).ConfigureAwait(false);
        using DictionaryUnifier? unifier = _shape.NewUnifier(); // per reading: values numbered as they come
        if (_options.MaxDegreeOfParallelism > 1 || Remote)
        {
            // The files' units through the window, the batches of each in order. Blocking work items only over a store
            // whose reads complete on the calling thread (local files, memory): over a remote one a blocked item would
            // hold a worker of the pool while its request's continuation waits for one.
            bool async = useAsync || Remote;
            var units = new Units(this, async);
            var window = new OrderedUnits<FileSlot, UnitBatches>(units, units.Limits, async, ct, units.Helpers);
            try
            {
                while (remaining != 0 && await window.NextAsync().ConfigureAwait(false) is { } unit)
                {
                    RecordBatch?[] batches = unit.Batches;
                    try
                    {
                        for (int i = 0; i < batches.Length && remaining != 0; i++)
                        {
                            ct.ThrowIfCancellationRequested();
                            RecordBatch batch = batches[i]!;
                            batches[i] = null;
                            yield return _shape.Cut(batch, ref remaining, unifier);
                        }
                    }
                    finally
                    {
                        unit.Dispose(); // the batches not delivered
                    }
                }
            }
            finally
            {
                await window.DisposeAsync().ConfigureAwait(false);
                Ended(units, window);
            }
            yield break;
        }

        // One thread, local files or memory: file after file on the calling thread, the next files opened ahead.
        using var ahead = new Ahead(this, FilesInFlight, NewRequestGate(), useAsync, ct); // the file taken counts among them
        long before = 0;
        for (int place = _start.Place; place < _dataset.Files.Count && remaining != 0; place++)
        {
            int i = Place(place);
            if (!_read[i] && _options.RowIndexColumn is null) continue;
            ParquetFile file = await ahead.TakeAsync(i).ConfigureAwait(false);
            try
            {
                if (_read[i])
                {
                    using FilePlan plan = Plan(file, i, before, remaining);
                    ParquetReader reader = plan.Reader;
                    IAsyncEnumerator<RecordBatch> batches = DualMode.Enumerate(useAsync, reader.ReadBatches, () => reader.ReadBatchesAsync(ct))
                        .GetAsyncEnumerator(ct);
                    await using var batchesDisposal = batches.ConfigureAwait(false);
                    while (remaining != 0 && await NextAsync(batches, i).ConfigureAwait(false) is { } batch)
                    {
                        if (Delivered(batch, plan, i) is { } done) yield return _shape.Cut(done, ref remaining, unifier);
                    }
                }
                before += RowCount(file.Metadata);
            }
            finally
            {
                if (useAsync) await file.DisposeAsync().ConfigureAwait(false);
                else file.Dispose();
            }
        }
    }

    // The place of the first file read, and how many of its rows are passed over, those it would give first (ParquetReadOptions.SkipRows): every read finds the same.
    private (int Place, long Rows) _start;

    private async ValueTask<(int Place, long Rows)> StartAsync(bool useAsync, CancellationToken ct)
    {
        int files = _dataset.Files.Count;
        long left = _options.SkipRows;
        var footers = new ParquetMetadata?[files];
        // One footer first, then more at once: the rows passed over may be a part of the first file's.
        for (int from = 0, window = 1; from < files; from += window, window = Math.Min(2 * window, ParquetDataset.FootersAtOnce))
        {
            int[] places = [.. Enumerable.Range(from, Math.Min(window, files - from))];
            await FootersAsync(footers, [.. places.Select(Place)], useAsync, ct).ConfigureAwait(false);
            foreach (int place in places)
            {
                int file = Place(place);
                if (!_read[file]) continue;
                long rows = RowsRead(file, footers[file]!);
                if (left < rows) return (place, left);
                left -= rows;
            }
        }
        return (files, 0);
    }

    /// <summary>Puts the footers of those of <paramref name="files"/> that are read into <paramref name="footers"/>: kept ones, else read, as many at once as may be.</summary>
    private async ValueTask FootersAsync(ParquetMetadata?[] footers, int[] files, bool useAsync, CancellationToken ct)
    {
        int[] needed = [.. files.Where(i => _read[i] && (footers[i] = _dataset.Footer(i)) is null)];
        if (needed.Length == 0) return;
        await ParquetDataset.ReadFootersAsync(_dataset.Store, [.. _dataset.Files], footers, _dataset.Footers, _dataset.Interner, _dataset.Options.Decryption,
            useAsync, ct, needed, _dataset.Options.FooterCache).ConfigureAwait(false);
    }

    /// <summary>The rows read of a file without a filter: all of them, or those selected with it.</summary>
    private long RowsRead(int file, ParquetMetadata footer)
    {
        long total = RowCount(footer);
        if (_dataset.Files[file].Rows is not { } selected) return total;
        if (selected.End > total)
            throw new ArgumentOutOfRangeException("options", $"{PathOf(file)}: the rows selected reach row {selected.End - 1}; the file has {total} rows.");
        return selected.RowCount;
    }

    /// <summary>A windowed read is over: its threads and opens let go, its peaks kept (for tests).</summary>
    private void Ended(Units units, OrderedUnits<FileSlot, UnitBatches> window)
    {
        units.Dispose();
        PeakInFlight = window.Peak;
        PeakRequests = units.Budget.Requests?.PeakInside ?? 0;
        PeakDecoding = units.Budget.PeakDecoding;
        PeakHelperDecoding = units.Budget.PeakHelperDecoding;
        PeakThreads = units.Budget.Work.Peak;
    }

    /// <summary>Reads the batches as an Arrow stream (each batch disposed when the next is read).</summary>
    public Apache.Arrow.Ipc.IArrowArrayStream ReadArrowStream() => new OwningBatchStream(Schema, ReadBatches());

    /// <summary>
    /// The number of rows <see cref="ReadBatches"/> delivers. Without a filter over the files' columns (one over
    /// partition columns only decides which files are read) it comes from the footers (the row groups' counts, or the
    /// rows <see cref="ParquetDatasetFile.Rows"/> selects), up to <see cref="ParquetReadOptions.MaxRows"/>: no data is
    /// read. Otherwise the rows are read and counted, the filter's columns only.
    /// </summary>
    /// <exception cref="ParquetFormatException">A file is damaged or is not a Parquet file (the message names it).</exception>
    /// <exception cref="FileNotFoundException">A file named does not exist.</exception>
    public long CountRows() => DualMode.Sync(CountRowsAsync(useAsync: false, default));

    /// <inheritdoc cref="CountRows"/>
    public ValueTask<long> CountRowsAsync(CancellationToken cancellationToken = default) => CountRowsAsync(useAsync: true, cancellationToken);

    private async ValueTask<long> CountRowsAsync(bool useAsync, CancellationToken cancellationToken)
    {
        if ((_shape.RowFilter ?? _shape.PositionFilter) is { } filter)
            return await CountReadAsync(filter, useAsync, cancellationToken).ConfigureAwait(false);
        if (_shape.HasExclusions || _dataset.Files.Any(static f => f.RowsOf is not null)) return await CountReadAsync(null, useAsync, cancellationToken).ConfigureAwait(false);
        IReadOnlyList<ParquetDatasetFile> files = _dataset.Files;
        var footers = new ParquetMetadata?[files.Count];
        long rows = 0;
        // Without a limit, every footer at once (FootersAtOnce in flight); with one, in file order a window at a time:
        // a limit reached reads no footer of the files after it.
        int window = _options.MaxRows is null ? Math.Max(1, files.Count) : ParquetDataset.FootersAtOnce;
        for (int start = 0; start < files.Count && !(rows - _options.SkipRows >= _options.MaxRows); start += window)
        {
            int end = Math.Min(files.Count, start + window);
            await FootersAsync(footers, [.. Enumerable.Range(start, end - start)], useAsync, cancellationToken).ConfigureAwait(false);
            for (int i = start; i < end; i++)
            {
                if (_read[i]) rows += RowsRead(i, footers[i]!);
            }
        }
        rows = Math.Max(0, rows - _options.SkipRows);
        return _options.MaxRows is long most ? Math.Min(rows, most) : rows;
    }

    /// <summary>
    /// The rows a read delivers, counted by reading one column the filter reads (late materialization reads no other),
    /// or any column (files leaving rows out by key read their keys too).
    /// </summary>
    private async ValueTask<long> CountReadAsync(ScalarExpr? filter, bool useAsync, CancellationToken cancellationToken)
    {
        string? column = (filter is null ? null : ScalarExprOps.collectColumns(filter).FirstOrDefault(FromFiles))
            ?? _dataset.FileSchema.FieldsList.Select(f => f.Name).FirstOrDefault(FromFiles);
        var reader = new ParquetDatasetReader(_dataset, _options with { Columns = column is null ? null : [column], ColumnPaths = null, RowIndexColumn = null });
        long rows = 0;
        if (useAsync)
        {
            await foreach (RecordBatch batch in reader.ReadBatchesAsync(cancellationToken).ConfigureAwait(false)) rows += Counted(batch);
        }
        else
        {
            foreach (RecordBatch batch in reader.ReadBatches()) rows += Counted(batch);
        }
        return rows;

        bool FromFiles(string name) => _shape.Columns.ContainsKey(name) && !(_dataset.Partitions?.IndexOf(name) >= 0);

        static long Counted(RecordBatch batch)
        {
            using (batch) return batch.Length;
        }
    }

    /// <summary>Nothing is held between reads.</summary>
    public void Dispose() { }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private string PathOf(int file) => _dataset.Files[file].Path;

    // ---- one file -------------------------------------------------------------------------------------------------

    /// <summary>
    /// How a file is read: its reader, and per column of the batches (and per column the dataset's filter reads
    /// after converting) the reader's column it comes from (-1: the file lacks it, nulls) and the conversion.
    /// </summary>
    private sealed class FilePlan(ParquetReader reader, DatasetShape.Converted converted, bool filterAfter, long before) : IDisposable
    {
        public ParquetReader Reader { get; } = reader;

        /// <summary>The rows of the files before it: the reader's numbers start there (the row index's).</summary>
        public long Before { get; } = before;

        /// <summary>How the reader's columns convert: per selected column from files, per column the dataset's filter reads.</summary>
        public DatasetShape.Converted Converted { get; } = converted;

        /// <summary>Whether the dataset filters the file's rows after converting them.</summary>
        public bool FilterAfter { get; } = filterAfter;

        public void Dispose() => Reader.Dispose();
    }

    /// <summary>
    /// A file's batch as the dataset delivers it: converted, numbered (the reader's numbers count from the rows of the
    /// files before it), filtered by the rows' numbers in the file unless its reader read only the rows they keep.
    /// </summary>
    private RecordBatch? Delivered(RecordBatch batch, FilePlan plan, int index) =>
        _shape.Convert(batch, plan.Converted, plan.FilterAfter, index) is { } done ? _shape.Number(done, -plan.Before, 0, plan.FilterAfter) : null;

    /// <summary>
    /// The plan of a file: its rows numbered after <paramref name="before"/> rows, up to <paramref name="remaining"/>;
    /// its reader on the dataset's threads and buffers when <paramref name="shared"/> is given.
    /// </summary>
    private FilePlan Plan(ParquetFile file, int index, long before, long? remaining, ReadBudget? shared = null)
    {
        string path = PathOf(index);
        ShapePlan shape = ShapePlanOf(file, path, index);
        // The rows to read: those selected with the file, and those the conjuncts over the file row index keep.
        RowRanges? rows = _dataset.Files[index].Rows ?? _told?[index];
        bool positionsSelected = false;
        if (_shape.PositionRows(RowCount(file.Metadata), out bool exact) is { } positions)
        {
            rows = rows is null ? positions : rows.Intersect(positions);
            positionsSelected = exact;
        }
        if (_start.Rows > 0 && Place(index) == _start.Place)
        {
            rows ??= RowRanges.All(RowCount(file.Metadata));
            long left = rows.RowCount - _start.Rows;
            rows = _options.FromEnd ? rows.Take(left) : rows.TakeLast(left);
        }
        var (fileFilter, complete) = _shape.FileFilter(index, shape.Missing, shape.Dropped, shape.Has, positionsSelected);

        // Files leaving rows out by key are filtered after converting, their keys read with them.
        bool after = FiltersExactly && _shape.FiltersAfter && !complete || _shape.Excludes(index);
        ParquetReader reader = Open(file, index, before, after ? null : remaining, shape, fileFilter, after, rows, shared);
        if (FiltersExactly && _shape.FiltersAfter && !after && !reader.FiltersExactly)
        {
            // The file's filtering is not exact: read again with what the dataset's filter needs.
            reader.Dispose();
            after = true;
            reader = Open(file, index, before, null, shape, fileFilter, after, rows, shared);
        }
        try
        {
            int variant = after ? 1 : 0;
            DatasetShape.Converted converted = Volatile.Read(ref shape.Converted[variant]) ?? _shape.Conversions(reader.Schema, after, path, index);
            Volatile.Write(ref shape.Converted[variant], converted); // the same for every file of the shape (a file's own plan: its own)
            if (after) Interlocked.Increment(ref _filteredAfter);
            return new FilePlan(reader, converted, after, before);
        }
        catch (ParquetFormatException) when (_options.NarrowDecimals is not null)
        {
            // What a file's column does not convert to is told by the type the dataset has, not by that of a read in 64 bits.
            reader.Dispose();
            using var wide = new ParquetDatasetReader(_dataset, _options with { NarrowDecimals = null });
            wide.Plan(file, index, before, remaining).Dispose();
            throw;
        }
        catch
        {
            reader.Dispose();
            throw;
        }
    }

    /// <summary>
    /// What the files of one schema shape read, and how their columns convert: the same for each of them, so made by the
    /// first one and shared (the file filter, which holds the file's partition values, is the file's own).
    /// </summary>
    private sealed class ShapePlan
    {
        /// <summary>The file's columns as these options read them, by name.</summary>
        public required Dictionary<string, Field> Has { get; init; }

        /// <summary>The columns the row filter reads that the files lack (nulls), and those whose conjuncts are left out.</summary>
        public required HashSet<string> Missing { get; init; }

        public required HashSet<string> Dropped { get; init; }

        /// <summary>The reader's column lists: the columns read, and (second) with the columns the dataset's filter reads.</summary>
        public required (IReadOnlyList<string> Columns, IReadOnlyList<string[]>? Paths)[] Lists { get; init; }

        /// <summary>The tests of rows the files' readers are handed: those over columns the files hold as the dataset gives them.</summary>
        public required IReadOnlyList<IRowTest> Tests { get; init; }

        /// <summary>The conversions of the readers of either list, once a file made them.</summary>
        public readonly DatasetShape.Converted?[] Converted = new DatasetShape.Converted?[2];

        /// <summary>What the readers of either list select from the files' columns, once a file's reader selected it.</summary>
        public readonly ParquetReader.Selection?[] Selections = new ParquetReader.Selection?[2];
    }

    /// <summary>The most shapes planned (files of other shapes plan for themselves).</summary>
    private const int MaxShapePlans = 64;

    private readonly object _plansLock = new();
    private readonly Dictionary<SchemaShape, ShapePlan> _plans = new(ReferenceEqualityComparer.Instance);

    /// <summary>
    /// The plan of the file's shape: made once per shape (errors name the file that made it); the file's own when it
    /// lacks fields its own defaults name.
    /// </summary>
    private ShapePlan ShapePlanOf(ParquetFile file, string path, int index)
    {
        Dictionary<string, Field>? own = null;
        if (_dataset.Files[index].Defaults is not null)
        {
            own = Has(file, path);
            if (_shape.OwnDefaultsApply(index, own)) return MakeShapePlan(own, path, index);
        }
        SchemaShape key = file.Shape;
        lock (_plansLock)
        {
            if (_plans.TryGetValue(key, out ShapePlan? known)) return known;
        }
        ShapePlan made = MakeShapePlan(own ?? Has(file, path), path, index);
        lock (_plansLock)
        {
            if (_plans.TryGetValue(key, out ShapePlan? known)) return known;
            if (_plans.Count < MaxShapePlans) _plans.Add(key, made);
        }
        return made;
    }

    private ShapePlan MakeShapePlan(Dictionary<string, Field> has, string path, int index)
    {
        DatasetShape.FileColumns columns = _shape.ColumnsOf(has, path, index);
        return new ShapePlan { Has = has, Missing = columns.Missing, Dropped = columns.Dropped, Lists = columns.Lists, Tests = [.. _options.RowTests.Where(Answers)] };

        // A file's reader asks a test of its own columns by name: only where each of them is the dataset's column of that name, as it
        // is read. Not a value of the path (a file may hold a column of that name too), a number or a part made here, nor one converted.
        bool Answers(IRowTest test) => test.Columns.Zip(test.Types).All(c => Own(c.First) && _shape.Columns.TryGetValue(c.First, out Field? given)
            && has.TryGetValue(c.First, out Field? held) && ArrowTypes.SameType(held.DataType, given.DataType) && ArrowTypes.SameType(given.DataType, c.Second));

        bool Own(string name) => !(_dataset.Partitions?.IndexOf(name) >= 0) && name != _dataset.Options.FilePathColumn && name != _dataset.Options.FileRowIndexColumn
            && name != _options.RowIndexColumn && !_made.Any(m => m.Field.Name == name);
    }

    /// <summary>The file's columns as these options read them, by name.</summary>
    private Dictionary<string, Field> Has(ParquetFile file, string path)
    {
        try
        {
            Dictionary<string, Field> has = file.Mapping(_options).Schema.FieldsList.ToDictionary(f => f.Name, StringComparer.Ordinal);
            // The VariantFields of the variants the file has: its reader takes them out.
            foreach (var (field, made) in _made)
            {
                if (has.ContainsKey(field.Column)) has[field.Name] = made.Field;
            }
            return has;
        }
        catch (Exception e) when (ParquetDataset.Named(e, path) is { } named)
        {
            throw named;
        }
    }

    /// <summary>The file's reader: the columns read, and with <paramref name="after"/> the columns the dataset's filter reads, whole.</summary>
    private ParquetReader Open(ParquetFile file, int index, long before, long? remaining, ShapePlan shape, ScalarExpr? filter, bool after, RowRanges? rows,
        ReadBudget? shared)
    {
        int variant = after ? 1 : 0;
        var (columns, paths) = shape.Lists[variant];
        List<VariantField>? taken = null;
        if (_made.Length > 0)
        {
            // The VariantFields the file's columns hold: taken out by its reader, not columns it reads.
            taken = [.. _made.Select(static m => m.Field).Where(f => columns.Contains(f.Name))];
            columns = [.. columns.Where(c => !taken.Any(f => f.Name == c))];
        }
        try
        {
            var reader = new ParquetReader(file, _options with
            {
                Columns = columns,
                VariantFields = taken,
                ColumnPaths = paths,
                Rows = rows,
                RowIndexColumn = _shape.NumbersColumn,
                RowIndexOffset = before,
                MaxRows = remaining,
                SkipRows = 0,
                Filter = filter,
                RowTests = shape.Tests,
                // (What converts, or is filtered once it did, takes a column as the dataset has it.)
                KeepDictionaries = after ? null : _options.KeepDictionaries?.Where(c => shape.Has.GetValueOrDefault(c) is { } own && _shape.Columns.TryGetValue(c, out Field? given) && ArrowTypes.SameType(own.DataType, given.DataType)).ToArray(),
            }, shared, Volatile.Read(ref shape.Selections[variant])) { RequestOrder = Place(index) };
            Volatile.Write(ref shape.Selections[variant], reader.ColumnSelection); // the same for every file of the shape
            return reader;
        }
        catch (Exception e) when (ParquetDataset.Named(e, PathOf(index)) is { } named)
        {
            throw named;
        }
        catch (ArgumentException e) when (taken is { Count: > 0 })
        {
            // A variant of the dataset that this file stores otherwise (not as a VARIANT): the file's problem.
            throw ParquetDataset.InFile(PathOf(index), new ParquetFormatException(e.Message, e));
        }
    }

    // ---- files ----------------------------------------------------------------------------------------------------

    // The rows that files opened tell (ParquetDatasetFile.RowsOf), by their places.
    private readonly RowRanges?[]? _told;

    /// <summary>Opens a file (its footer from before when there is one, kept for the next reads when worth it).</summary>
    private async ValueTask<ParquetFile> OpenAsync(int index, bool useAsync, CancellationToken ct)
    {
        ParquetFile file = await ParquetDataset.OpenFileAsync(_dataset.Store, _dataset.Files[index], _dataset.Footer(index), _dataset.Options.Decryption, useAsync, ct, _dataset.Footers, index, _dataset.Interner,
            _dataset.Options.FooterCache).ConfigureAwait(false);
        if (_dataset.Projection is { } projection)
        {
            try
            {
                file.Project(projection.Of(file));
            }
            catch (ParquetFormatException e)
            {
                await file.DisposeAsync().ConfigureAwait(false);
                throw ParquetDataset.InFile(PathOf(index), e);
            }
        }
        if (_dataset.Files[index].RowsOf is { } rows)
        {
            try
            {
                _told![index] = await rows(RowCount(file.Metadata), useAsync, ct).ConfigureAwait(false);
            }
            catch
            {
                await file.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        return file;
    }

    /// <summary>A file's row count as its reader numbers rows (its row groups' counts).</summary>
    internal static long RowCount(ParquetMetadata footer) =>
        footer.Thrift is { } thrift ? thrift.RowGroups.Sum(g => Math.Max(0, g.NumRows)) : footer.RowGroups.Sum(g => Math.Max(0, g.RowCount));

    private async ValueTask<RecordBatch?> NextAsync(IAsyncEnumerator<RecordBatch> batches, int index)
    {
        try
        {
            return await batches.MoveNextAsync().ConfigureAwait(false) ? batches.Current : null;
        }
        catch (Exception e) when (ParquetDataset.Named(e, PathOf(index)) is { } named)
        {
            throw named;
        }
    }

    /// <summary>A file the window reads (its units: its row groups to read), freed once its last unit is taken.</summary>
    private sealed class FileSlot(int index, ParquetFile? file, FilePlan? plan, int units) : UnitGroup(index)
    {
        public FilePlan Plan => plan!;

        public override (int Found, bool Over) Progress => (units, true);

        public override long UnitBytes(int unit) => plan!.Reader.UnitBytes(unit);

        public override long UnitRows(int unit) => plan!.Reader.UnitRows(unit);

        protected override void Free()
        {
            plan?.Dispose();
            file?.Dispose();
        }
    }

    /// <summary>A unit's batches, converted: those the consumer has not taken (still in the array) are freed with it.</summary>
    private sealed class UnitBatches(RecordBatch?[] batches) : IDisposable
    {
        public RecordBatch?[] Batches => batches;

        public void Dispose()
        {
            for (int i = 0; i < batches.Length; i++)
            {
                batches[i]?.Dispose();
                batches[i] = null;
            }
        }
    }

    /// <summary>
    /// The dataset's files for the window (<see cref="OrderedUnits{TGroup, TResult}"/>): opened ahead (in order) and
    /// planned side by side (a file's row numbers follow the earlier files' counts, known from their footers), their
    /// row groups decoded on one scheduler within one reader's budget (the window's bytes), up to
    /// <see cref="UnitsAhead"/> beyond the one the consumer waits for. Planning stops once the row groups planned hold
    /// the rows asked for, when no row is filtered.
    /// </summary>
    private sealed class Units : IUnitSource<FileSlot, UnitBatches>, IDisposable
    {
        private readonly ParquetDatasetReader _owner;
        private readonly long? _maxRows;                     // the rows to plan, when no row is filtered
        private readonly bool _async;
        private Ahead? _ahead;                               // asynchronously: made by the first plan, with the window's token
        private Task<long> _before = Task.FromResult(0L);   // asynchronously: the rows of the files before the next one planned
        private int _nextFile;                               // its place, from that of the first file with rows to give on

        // Blocking: each file's open and the rows up to its end (the files before it and its own) as items any thread
        // that needs them may run, forked as the window asks for the file (in order); a plan takes its file's.
        private readonly WorkGroup _opens = new();
        private readonly CancellationTokenSource _cancel = new();
        private readonly object _lock = new();
        private readonly Dictionary<int, (Work<ParquetFile> Open, Work<long>? Before, Work<long> After)> _planning = [];
        private Work<long>? _after;                          // the rows up to the end of the last file asked for

        public Units(ParquetDatasetReader owner, bool async)
        {
            _owner = owner;
            _async = async;
            _nextFile = owner._start.Place;
            int threads = Math.Max(1, owner._options.MaxDegreeOfParallelism);
            int leaves = Math.Max(1, owner._shape.Leaves);
            Budget = new ReadBudget(threads, owner._options.InFlightBytes, (2 * leaves + 4) * owner.UnitsAhead, owner.NewRequestGate());
            // MaxRows bounds the planning only when no row is filtered or left out by a test (the consumer cuts in any case).
            _maxRows = (!owner._options.FilterRows || owner._options.Filter is null && owner._options.RowTests.Count == 0) && !owner._shape.HasExclusions ? owner._options.MaxRows : null;
            Limits = new OrderedUnitsLimits(owner.UnitsAhead, Budget.Bytes, owner.FilesInFlight, _maxRows, FewUnits: Budget.Threads,
                Grows: owner._options.MayEnd || owner._options.MaxRows is not null && _maxRows is null); // how many row groups hold the rows asked for shows as they are read
            // One budget for the window's items and the columns decoded side by side (each thread counted once).
            if (!async) Helpers = Budget.Work;
        }

        public ReadBudget Budget { get; }

        public OrderedUnitsLimits Limits { get; }

        /// <summary>Blocking: the helpers of the pool running the window's items (plans, units): the read's threads, shared with the column decodes.</summary>
        public WorkBudget? Helpers { get; }

        public bool GroupsLeft => _nextFile < _owner._dataset.Files.Count;

        /// <summary>The next file to plan (read, or counted for row numbers), past those left out; blocking, its open forked.</summary>
        public int? NextGroup()
        {
            ParquetDatasetReader owner = _owner;
            for (; _nextFile < owner._dataset.Files.Count; _nextFile++)
            {
                int index = owner.Place(_nextFile);
                if (!owner._read[index] && owner._options.RowIndexColumn is null) continue;
                _nextFile++;
                if (!_async) Fork(index);
                return index;
            }
            return null;
        }

        /// <summary>
        /// Blocking, in file order (under the window's lock): the file's open, and the rows up to its end, which join the
        /// open and the rows before it — running them here when no one has started them, so a plan never waits for an
        /// item no thread runs (dropped once the read ends, a file before it still opens for its rows when asked).
        /// </summary>
        private void Fork(int index)
        {
            ParquetDatasetReader owner = _owner;
            RequestGate? gate = Budget.Requests;
            CancellationToken token = _cancel.Token;
            Work<ParquetFile> open = _opens.Fork(() => owner.Open(index, gate, token));
            Work<long>? before = _after;
            Work<long> after = _opens.Fork(() => (before is null ? 0 : _opens.Join(before, help: false)) + RowCount(_opens.Join(open, help: false).Metadata));
            lock (_lock) _planning[index] = (open, before, after);
            _after = after;
        }

        /// <summary>
        /// Plans a file: opened ahead (in order), numbered after the files before it. Asynchronously on the thread pool;
        /// blocking on this thread, from the items forked for it.
        /// </summary>
        public ValueTask<FileSlot> Plan(int index, bool async, CancellationToken token)
        {
            if (!async)
            {
                (Work<ParquetFile> Open, Work<long>? Before, Work<long> After) forked;
                lock (_lock) _planning.Remove(index, out forked);
                return PlanAsync(index, Opened(forked.Open), Rows(forked), complete: null, async: false, token);
            }
            _ahead ??= new Ahead(_owner, 0, Budget.Requests, async: true, token); // files open as they are planned (counted by the window)
            ValueTask<ParquetFile> opening = _ahead.TakeAsync(index);
            Task<long> previous = _before;
            var after = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            _before = after.Task;
            // Started without the token: every planning runs and settles the row count the next file awaits (a
            // planning cancelled before it ran would leave the next waiting).
            return new ValueTask<FileSlot>(Task.Run(() => PlanAsync(index, opening, new ValueTask<long>(previous), after, async: true, token).AsTask()));

            ValueTask<ParquetFile> Opened(Work<ParquetFile> open)
            {
                try
                {
                    return ValueTask.FromResult(_opens.Join(open, help: false));
                }
                catch (Exception e)
                {
                    return ValueTask.FromException<ParquetFile>(e);
                }
            }

            // The rows before the file; its own counted too before its plan goes on (which may dispose the file).
            ValueTask<long> Rows((Work<ParquetFile> Open, Work<long>? Before, Work<long> After) forked)
            {
                try
                {
                    long before = forked.Before is null ? 0 : _opens.Join(forked.Before, help: false);
                    _opens.Join(forked.After, help: false);
                    return ValueTask.FromResult(before);
                }
                catch (Exception e)
                {
                    return ValueTask.FromException<long>(e);
                }
            }
        }

        private async ValueTask<FileSlot> PlanAsync(int index, ValueTask<ParquetFile> opening, ValueTask<long> previous, TaskCompletionSource<long>? complete, bool async,
            CancellationToken token)
        {
            ParquetDatasetReader owner = _owner;
            ParquetFile? file = null;
            FilePlan? plan = null;
            try
            {
                file = await opening.ConfigureAwait(false);
                long before = await previous.ConfigureAwait(false);
                complete?.TrySetResult(before + RowCount(file.Metadata));
                token.ThrowIfCancellationRequested();
                if (!owner._read[index])
                {
                    file.Dispose();
                    return new FileSlot(index, null, null, 0);
                }
                plan = owner.Plan(file, index, before, _maxRows, Budget);
                int units;
                try
                {
                    // With a filter, planning may read page indexes and Bloom filters: requests too, a place held
                    // only while it runs (not while waiting for the previous file above, which may wait in turn
                    // for a place).
                    RequestGate? gate = owner._options.Filter is null ? null : Budget.Requests;
                    using RequestGate.Lease lease = gate is null ? default : await gate.EnterAsync(owner.Place(index), async, token).ConfigureAwait(false);
                    units = await plan.Reader.PlanUnitsAsync(async, token).ConfigureAwait(false);
                }
                catch (Exception e) when (ParquetDataset.Named(e, owner.PathOf(index)) is { } named)
                {
                    throw named;
                }
                return new FileSlot(index, file, plan, units);
            }
            catch (Exception e)
            {
                // The files after this one fail with it when their plans run; observed here, as no plan may run.
                if (complete is not null && complete.TrySetException(e)) _ = complete.Task.Exception;
                plan?.Dispose();
                file?.Dispose();
                throw;
            }
        }

        /// <summary>
        /// Every unit decodes its columns side by side, whatever its size: measured at equal cores (4, 8 and 16
        /// threads; row groups of 0.19, 1.5 and 5.9 MiB), small units read 5–12% faster than decoded column after column.
        /// </summary>
        public ValueTask<UnitBatches> Start(FileSlot slot, int unit, bool last, bool async, CancellationToken token)
        {
            ParquetDatasetReader owner = _owner;
            if (!async) return owner.DecodeAsync(slot, unit, useAsync: false, token);
            return new ValueTask<UnitBatches>(Task.Run(() => owner.DecodeAsync(slot, unit, useAsync: true, token).AsTask(), token));
        }

        public UnitBatches Empty(FileSlot slot) => new([]);

        public bool Keeps(UnitBatches result) => false;

        /// <summary>
        /// Once the window is disposed: the opens ahead cancelled (blocking: those no one started never run, the files of
        /// those no plan took closed), the threads and buffers let go.
        /// </summary>
        public void Dispose()
        {
            _ahead?.Dispose();
            _cancel.Cancel();
            List<(Work<ParquetFile> Open, Work<long>? Before, Work<long> After)> left;
            lock (_lock)
            {
                left = [.. _planning.Values];
                _planning.Clear();
            }
            foreach (var forked in left) WorkGroup.Drop(forked.After); // they read their files
            foreach (var forked in left)
            {
                WorkGroup.Drop(forked.Open);
                if (forked.Open is { Ran: true, Failure: null }) forked.Open.Result.Dispose();
            }
            _cancel.Dispose();
            Budget.Dispose();
        }
    }

    /// <summary>Decodes a unit of a file, its columns side by side, and converts its batches (on the window's threads); errors name the file.</summary>
    private async ValueTask<UnitBatches> DecodeAsync(FileSlot slot, int unit, bool useAsync, CancellationToken cancellationToken)
    {
        RecordBatch[] decoded;
        try
        {
            decoded = await slot.Plan.Reader.DecodeUnitAsync(unit, parallel: true, useAsync, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (ParquetDataset.Named(e, PathOf(slot.Index)) is { } named)
        {
            throw named;
        }
        List<RecordBatch> converted = [];
        int b = 0;
        try
        {
            for (; b < decoded.Length; b++)
            {
                RecordBatch batch = decoded[b];
                decoded[b] = null!;
                if (Delivered(batch, slot.Plan, slot.Index) is { } done) converted.Add(done);
            }
            return new UnitBatches([.. converted]);
        }
        catch
        {
            for (; b < decoded.Length; b++) decoded[b]?.Dispose();
            foreach (RecordBatch batch in converted) batch.Dispose();
            throw;
        }
    }

    /// <summary>Blocking: opens a file on this thread, through <paramref name="gate"/> when there is one (by its place).</summary>
    private ParquetFile Open(int index, RequestGate? gate, CancellationToken token)
    {
        using RequestGate.Lease lease = gate?.Enter(Place(index), token) ?? default;
        return DualMode.Sync(OpenAsync(index, useAsync: false, token));
    }

    /// <summary>
    /// Opens the files ahead of the one taken, up to <c>count</c> not taken yet (the files read, and the others when
    /// their row counts are needed), each open a request through <c>gate</c> when there is one (the lower files first);
    /// those not taken are disposed once opened. Taken in order, by one caller at a time. Asynchronously the opens run
    /// on the thread pool; blocking they are work items, which the caller runs itself when it takes one no helper of
    /// the pool has started. Disposing it cancels the opens still running (a store that hangs does not hold them).
    /// </summary>
    private sealed class Ahead(ParquetDatasetReader owner, int count, RequestGate? gate, bool async, CancellationToken cancellationToken) : IDisposable
    {
        private readonly Dictionary<int, Task<ParquetFile>> _started = [];  // asynchronously
        private readonly Dictionary<int, Work<ParquetFile>> _forked = [];   // blocking
        private readonly WorkGroup _opens = new();
        private readonly CancellationTokenSource _cancel = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        private int _next;

        private CancellationToken Token => _cancel.Token;

        private bool Needed(int index) => owner._read[index] || owner._options.RowIndexColumn is not null;

        /// <summary>
        /// The file at <paramref name="index"/> (files are taken in order), the next ones started meanwhile: asynchronously
        /// the open's task; blocking (complete when it returns) the open forked for it, or made here.
        /// </summary>
        public ValueTask<ParquetFile> TakeAsync(int index)
        {
            StartAhead(owner.Place(index));
            if (async) return new ValueTask<ParquetFile>(_started.Remove(index, out Task<ParquetFile>? task) ? task : Start(index, Token));
            return ValueTask.FromResult(_forked.Remove(index, out Work<ParquetFile>? open) ? _opens.Join(open, help: false) : owner.Open(index, gate, Token));
        }

        private void StartAhead(int place)
        {
            int files = owner._dataset.Files.Count;
            _next = Math.Max(_next, place);
            for (; _next < files && _started.Count + _forked.Count < count; _next++)
            {
                int file = owner.Place(_next);
                if (!Needed(file)) continue;
                CancellationToken token = Token;
                if (async) _started[file] = Start(file, token);
                else _forked[file] = _opens.Fork(() => owner.Open(file, gate, token));
            }
        }

        /// <summary>
        /// Opens a file on the thread pool. Through the gate, it queues here, as files are taken (in order), not on the
        /// thread pool, which may start later files first; it then waits there, whatever the token, so that a place
        /// given is given back.
        /// </summary>
        private Task<ParquetFile> Start(int file, CancellationToken token)
        {
            if (gate is null) return Task.Run(() => owner.OpenAsync(file, useAsync: true, token).AsTask(), token);
            ValueTask<RequestGate.Lease> entering = gate.EnterAsync(owner.Place(file), token);
            return Task.Run(async () =>
            {
                using RequestGate.Lease lease = await entering.ConfigureAwait(false);
                return await owner.OpenAsync(file, useAsync: true, token).ConfigureAwait(false);
            }, CancellationToken.None);
        }

        public void Dispose()
        {
            _cancel.Cancel();
            foreach (Work<ParquetFile> open in _forked.Values)
            {
                WorkGroup.Drop(open); // never run when no one started it, else waited for
                if (open is { Ran: true, Failure: null }) open.Result.Dispose();
            }
            _forked.Clear();
            Task<ParquetFile>[] pending = [.. _started.Values];
            foreach (Task<ParquetFile> task in pending)
                task.ContinueWith(static t =>
                {
                    if (t.IsCompletedSuccessfully) t.Result.Dispose();
                    else _ = t.Exception; // observed: a file not read need not open
                }, CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            _started.Clear();
            // Disposed once the opens it cancelled are done with its token (those taken were awaited by their takers).
            CancellationTokenSource cancel = _cancel;
            Task.WhenAll(pending).ContinueWith(_ => cancel.Dispose(), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }
    }
}
