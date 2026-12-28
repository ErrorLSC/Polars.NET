using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Network;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// Reads a dataset's files in order, each as <see cref="OrcReader"/> reads a file, into batches of one schema (a batch
/// per stripe; read on several threads, a stripe of many rows whose row index positions its row groups decodes in
/// slices of whole groups side by side, of 262,144 rows at most, a batch each; batches never span files): the stripes
/// of several files read and decoded side by side ahead of the consumer
/// (<see cref="OrcReadOptions.MaxDegreeOfParallelism"/> threads; -1: one per processor), files opened ahead
/// (<see cref="DatasetOptions.MaxFilesInFlight"/>), requests to a remote store bounded apart
/// (<see cref="DatasetOptions.MaxRequestsInFlight"/>, those of the files read first let in first).
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item><see cref="OrcReadOptions.Columns"/> names the dataset's columns (all of them when null): columns from files
/// and partition columns. Batches hold the columns from files in the dataset's order (a partition column of the same
/// name in its place, holding the path's value), then the other partition columns, then the file path.</item>
/// <item>A file's column is read straight in the dataset's type where its values decode into it (see
/// <see cref="OrcReader"/>: a timestamp's unit, a wider decimal, a BINARY as a fixed-size binary, a LONG as a time of
/// day in microseconds, strings and binaries as views); else it converts to the dataset's type by a lossless widening (integers into wider ones and
/// floats, floats into doubles, strings and binaries into views and the other, decimals of no fewer digits, struct
/// fields matched by name — those the file has beyond the dataset's left out —, the elements of lists and maps); by
/// an approximating conversion only with <see cref="DatasetOptions.AllowLossyCasts"/>; else the read fails naming the
/// file and the column. A column or struct field a file lacks is an error, or nulls with
/// <see cref="DatasetOptions.AllowMissingColumns"/> (always when united by name), or its default
/// (<see cref="DatasetOptions.Defaults"/>, <see cref="DatasetFile.Defaults"/>).</item>
/// <item><see cref="OrcReadOptions.Filter"/>: its conjuncts over partition columns only decide which files are read
/// (exactly, on the files' partition values: the others are not opened); the others leave out the stripes whose
/// statistics show no row passes them, and with <see cref="OrcReadOptions.FilterRows"/> filter the rows of every file
/// read as they are decoded, partition columns replaced by the file's values.</item>
/// <item><see cref="OrcDatasetFile.Rows"/> selects a file's rows by number: stripes holding none of them are not read.</item>
/// <item><see cref="OrcReadOptions.RowIndexColumn"/> numbers the rows across the files, in the order listed, as if they
/// were one (the numbers of each file follow the previous files' rows, those of files left out included: their footers
/// are read): the first column.</item>
/// <item><see cref="OrcReadOptions.MaxRows"/> counts the rows delivered across the files.</item>
/// <item><see cref="DatasetOptions.FileRowIndexColumn"/> numbers each file's rows from 0 (before filters): the last
/// column; conjuncts over it alone select the rows decoded; files left out are not read for it.</item>
/// </list>
/// Errors in a file name it.
/// </remarks>
public sealed class OrcDatasetReader : IDisposable, IAsyncDisposable, IDatasetBatchReader
{
    /// <summary>The stripe bytes in flight per unit ahead (as <see cref="OrcReader.UnitBytes"/> counts a stripe; one larger still starts when taken next).</summary>
    internal const long BytesPerUnitAhead = 16L << 20;

    private readonly OrcDataset _dataset;
    private readonly OrcReadOptions _options;
    private readonly int _parallelism;
    private readonly DatasetShape _shape; // the columns, the filter's split, partition values, defaults and the file path added
    private readonly bool[] _read;        // the files a filter over partition columns leaves
    private readonly bool _indexed;       // a row index is asked: files left out are counted
    private int _filteredAfter;

    internal OrcDatasetReader(OrcDataset dataset, OrcReadOptions options)
    {
        options.Validate();
        DatasetFiles.CheckSkipped(options.SkipRows, options.Filter is not null || options.RowTests.Count > 0, options.RowIndexColumn is not null, dataset.Files);
        DatasetFiles.CheckFromEnd(options.FromEnd, options.SkipRows, options.RowIndexColumn);
        _parallelism = options.MaxDegreeOfParallelism == -1 ? Environment.ProcessorCount : options.MaxDegreeOfParallelism;
        if (options.Filter is { } given) options = options with { Filter = FilterShapes.normalize(given) };
        _dataset = dataset;
        _options = options;
        _indexed = options.RowIndexColumn is not null;
        _shape = new DatasetShape(dataset.Options, dataset.Partitions, dataset.PartitionField, dataset.FileSchema, dataset.Files,
            options.Columns, null, options.Filter, options.FilterRows, options.RowIndexColumn, views: true,
            PathOf, static (message, inner) => new OrcFormatException(message, inner), exclusions: true);
        _read = _shape.Read;
        Schema = _shape.Output;
        FiltersExactly = _shape.FiltersExactly;
    }

    /// <summary>The schema of the batches: the row index if asked, the columns read (nullable), the file path if asked.</summary>
    public Schema Schema { get; }

    /// <summary>
    /// Whether, with <see cref="OrcReadOptions.FilterRows"/>, the batches hold exactly the rows the filter keeps: when the
    /// filter lowers exactly over the dataset's types and its conjuncts over partition columns are decided exactly
    /// (files whose own filtering is not exact are filtered again after their columns convert).
    /// </summary>
    public bool FiltersExactly { get; }

    /// <summary>The files a filter over partition columns leaves (for tests).</summary>
    internal IReadOnlyList<bool> FilesRead => _read;

    /// <summary>The files whose rows the dataset filtered after converting them (for tests).</summary>
    internal int FilesFilteredAfter => Volatile.Read(ref _filteredAfter);

    /// <summary>The stripes read in the last read (for tests).</summary>
    internal int StripesRead => Volatile.Read(ref _stripesRead);

    private int _stripesRead;

    /// <summary>The rows of the last read in row groups the filter's row indexes and Bloom filters ruled out (for tests).</summary>
    internal long RowsInGroupsRuledOut => Interlocked.Read(ref _rowsInGroupsRuledOut);

    private long _rowsInGroupsRuledOut;

    /// <summary>The stripes of the last read whose columns decoded side by side (for tests).</summary>
    internal int StripesSideBySide => Volatile.Read(ref _stripesSideBySide);

    private int _stripesSideBySide;

    /// <summary>The stripes of the last read whose decode from positions failed, read again whole (see <see cref="OrcReader.ReadsAgainWhole"/>; for tests).</summary>
    internal int StripesReadAgain => Volatile.Read(ref _stripesReadAgain);

    private int _stripesReadAgain;

    /// <summary>The stripes of the last read decoded in slices side by side, and the slices (for tests).</summary>
    internal (int Stripes, long Slices) Sliced => (Volatile.Read(ref _stripesSliced), Interlocked.Read(ref _slicesDecoded));

    private int _stripesSliced;
    private long _slicesDecoded;

    /// <summary>The stripes of the last read of slices enough decoded whole, their groups' positions doubtful or not read (for tests).</summary>
    internal int StripesNotSliced => Volatile.Read(ref _stripesNotSliced);

    private int _stripesNotSliced;

    /// <summary>The most decodes running at once in the last read (stripes decoding their columns in turn, or columns side by side; for tests).</summary>
    internal int PeakDecoding { get; private set; }

    /// <summary>The most of those decodes running on helpers of the pool at once in the last read (for tests).</summary>
    internal int PeakHelperDecoding { get; private set; }

    /// <summary>The most threads at work for the last read at once (for tests).</summary>
    internal int PeakThreads { get; private set; }

    /// <summary>The most requests to the store at once in the last read (0 when not bounded; for tests).</summary>
    internal int PeakRequests { get; private set; }

    /// <summary>The most bytes and units read ahead at once, and files open at once, in the last read (for tests).</summary>
    internal (long Bytes, int Units, int Files) PeakInFlight { get; private set; }

    /// <summary>Reads the batches, in file order.</summary>
    /// <exception cref="OrcFormatException">
    /// A file is damaged, is not an ORC file this reader reads, lacks a column read, holds a column of a type that does
    /// not convert to the dataset's, or a value beyond the range of the dataset's type (the message names the file). It
    /// surfaces after the rows of the files before it.
    /// </exception>
    /// <exception cref="FileNotFoundException">A file named does not exist.</exception>
    public IEnumerable<RecordBatch> ReadBatches() => DualMode.Blocking(ReadCoreAsync(useAsync: false, default));

    /// <inheritdoc cref="ReadBatches"/>
    public IAsyncEnumerable<RecordBatch> ReadBatchesAsync(CancellationToken cancellationToken = default) => ReadCoreAsync(useAsync: true, cancellationToken);

    /// <summary>Reads the batches as an Arrow stream (each batch disposed when the next is read).</summary>
    public Apache.Arrow.Ipc.IArrowArrayStream ReadArrowStream() => new OwningBatchStream(Schema, ReadBatches());

    /// <summary>Nothing is held between reads.</summary>
    public void Dispose() { }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private string PathOf(int file) => _dataset.Files[file].Path;

    private bool Remote => DatasetLimits.Remote(_dataset.Store);

    /// <summary>The place a file is read at, and the file read at a place: the files in order, or the last one first.</summary>
    private int Place(int file) => _options.FromEnd ? _dataset.Files.Count - 1 - file : file;

    /// <summary>Whether file <paramref name="index"/> is read: its rows delivered, or (a row index asked) its rows counted.</summary>
    private bool Needed(int index) => _read[index] || _indexed;

    // The first file read, and how many of its rows are passed over (OrcReadOptions.SkipRows): every read finds the same.
    private (int File, long Rows) _start;

    private async ValueTask<(int File, long Rows)> StartAsync(bool useAsync, CancellationToken ct)
    {
        int files = _dataset.Files.Count;
        long left = _options.SkipRows;
        bool async = useAsync || Remote;
        var rows = new long[files];
        // One footer first, then more at once: the rows passed over may be a part of the first file's.
        for (int from = 0, window = 1; from < files; from += window, window = Math.Min(2 * window, OrcDataset.FootersAtOnce))
        {
            int first = from, count = Math.Min(window, files - from);
            await WorkGroup.ForAsync(count, count, async (i, token) => rows[first + i] = _dataset.Files[first + i].Rows?.RowCount
                ?? await OrcDataset.OfFileAsync(_dataset.Store, _dataset.Files[first + i], _dataset.Versions, first + i, static orc => orc.RowCount, async, token).ConfigureAwait(false), async, ct).ConfigureAwait(false);
            for (int i = first; i < first + count; i++)
            {
                if (left < rows[i]) return (i, left);
                left -= rows[i];
            }
        }
        return (files, 0);
    }

    private async IAsyncEnumerable<RecordBatch> ReadCoreAsync(bool useAsync, [EnumeratorCancellation] CancellationToken ct)
    {
        Volatile.Write(ref _stripesRead, 0);
        Interlocked.Exchange(ref _rowsInGroupsRuledOut, 0);
        Volatile.Write(ref _stripesSideBySide, 0);
        Volatile.Write(ref _stripesReadAgain, 0);
        Volatile.Write(ref _stripesSliced, 0);
        Interlocked.Exchange(ref _slicesDecoded, 0);
        Volatile.Write(ref _stripesNotSliced, 0);
        if (_options.SkipRows > 0) _start = await StartAsync(useAsync, ct).ConfigureAwait(false);
        RequestGate? gate = DatasetLimits.RequestsInFlight(_dataset.Options, Remote) is int requests ? new RequestGate(requests) : null;
        int ahead = DatasetLimits.UnitsAhead(_parallelism, Remote);
        var threads = new DecodeThreads(_parallelism);
        // Blocking work items only over a store whose reads complete on the thread that makes them (local files, memory):
        // over a remote one a blocked item would hold a worker of the pool while its request's continuation waits for one.
        // One budget for the window's items and the columns decoded side by side: a thread that reads a stripe holds its
        // slot from the read to the batch, the columns it decodes meanwhile not counted again.
        var window = new OrderedUnits<FileSlot, Output>(new Units(this, gate, threads),
            new OrderedUnitsLimits(ahead, ahead * BytesPerUnitAhead, DatasetLimits.FilesInFlight(_dataset.Options, Remote, ahead), Grows: _options.MayEnd || DatasetLimits.IsFew(_options.MaxRows)),
            async: useAsync || Remote, ct, helpers: threads.Work);
        try
        {
            long? left = _options.MaxRows;
            int file = -1;
            long fileRows = 0; // the rows of the file read
            long before = 0;   // the rows of the files before it (row index)
            while (left != 0 && await window.NextAsync().ConfigureAwait(false) is { } taken)
            {
                try
                {
                    if (taken.File != file)
                    {
                        before += fileRows;
                        (file, fileRows) = (taken.File, taken.FileRows);
                    }
                    if (taken.Failure is { } failure) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
                    for (int k = 0; k < taken.Batches.Count && left != 0; k++)
                    {
                        RecordBatch? batch = taken.Batches[k];
                        taken.Batches[k] = null;
                        if (batch is null) continue;
                        // Numbered by the file's own numbers; across the files, after the rows of the files before.
                        batch = _shape.Number(batch, 0, before, taken.Plan!.FilterAfter);
                        if (batch is null) continue;
                        yield return _shape.Cut(batch, ref left, null);
                    }
                }
                finally
                {
                    taken.Dispose();
                }
            }
        }
        finally
        {
            await window.DisposeAsync().ConfigureAwait(false);
            (PeakInFlight, PeakRequests) = (window.Peak, gate?.PeakInside ?? 0);
            (PeakDecoding, PeakHelperDecoding, PeakThreads) = (threads.PeakDecoding, threads.PeakHelperDecoding, threads.Work.Peak);
        }
    }

    // ---- one file -------------------------------------------------------------------------------------------------

    /// <summary>
    /// How a file is read: its reader (its columns under the dataset's names, the rows it selects, the file filter) and
    /// how the reader's batches become the dataset's; decoding contexts pooled for the threads that decode its stripes.
    /// </summary>
    private sealed class FilePlan(OrcReader reader, DatasetShape.Converted converted, bool filterAfter) : IDisposable
    {
        private readonly ConcurrentBag<OrcDecoding> _decodings = [];

        public OrcReader Reader => reader;

        public DatasetShape.Converted Converted => converted;

        /// <summary>Whether the dataset filters the file's rows after converting them.</summary>
        public bool FilterAfter => filterAfter;

        public OrcDecoding Rent() => _decodings.TryTake(out OrcDecoding? decoding) ? decoding : new OrcDecoding();

        public void Return(OrcDecoding decoding) => _decodings.Add(decoding);

        public void Dispose()
        {
            reader.Dispose();
            while (_decodings.TryTake(out OrcDecoding? decoding)) decoding.Dispose();
        }
    }

    /// <summary>
    /// The plan of file <paramref name="index"/>: the rows it reads (those it selects, <see cref="OrcDatasetFile.Rows"/>,
    /// and those the conjuncts over the file row index keep), its columns read straight in the dataset's types where
    /// their values decode into them.
    /// </summary>
    private FilePlan Plan(OrcFile file, int index)
    {
        string path = PathOf(index);
        Schema named = Renamed(file.Schema, path);
        Dictionary<string, Field> has = new(StringComparer.Ordinal);
        foreach (Field field in named.FieldsList) has.TryAdd(field.Name, field);
        Dictionary<string, IArrowType> types = new(StringComparer.Ordinal);
        foreach (Field field in _dataset.FileSchema.FieldsList)
        {
            if (has.ContainsKey(field.Name)) types[field.Name] = field.DataType;
        }

        RowRanges? keep = _dataset.Files[index].Rows;
        bool positionsSelected = false;
        if (_shape.PositionRows(file.RowCount, out bool exact) is { } positions)
        {
            keep = keep is null ? positions : keep.Intersect(positions);
            positionsSelected = exact;
        }
        // Without a filter the first rows are those wanted: no more are read of it.
        if (_options.Filter is null && _options.RowTests.Count == 0 && !_shape.Excludes(index))
        {
            keep = !_options.FromEnd ? DatasetFiles.Wanted(keep, file.RowCount, index == _start.File ? _start.Rows : 0, _options.MaxRows)
                : _options.MaxRows is { } last ? (keep ?? RowRanges.All(file.RowCount)).TakeLast(last) : keep;
        }
        DatasetShape.FileColumns columns = _shape.ColumnsOf(has, path, index);
        var (fileFilter, complete) = _shape.FileFilter(index, columns.Missing, columns.Dropped, has, positionsSelected);
        // Files leaving rows out by key are filtered after converting, their keys read with them.
        bool after = FiltersExactly && _shape.FiltersAfter && !complete || _shape.Excludes(index);
        OrcReader reader = Open(after);
        if (FiltersExactly && _shape.FiltersAfter && !after && !reader.FiltersExactly)
        {
            // The file's filtering is not exact: decode what the dataset's filter needs, and filter after.
            reader.Dispose();
            after = true;
            reader = Open(after);
        }
        try
        {
            DatasetShape.Converted converted = _shape.Conversions(reader.Schema, after, path, index);
            if (after) Interlocked.Increment(ref _filteredAfter);
            return new FilePlan(reader, converted, after);
        }
        catch
        {
            reader.Dispose();
            throw;
        }

        // A file's reader asks a test of its own columns by name: only where each of them is the dataset's column of that name, as it is read; not a value of the path (a
        // file may hold a column of that name too), a number made here, nor one that is converted.
        bool Answers(IRowTest test) => test.Columns.Zip(test.Types).All(c => has.ContainsKey(c.First) && _dataset.FileSchema.GetFieldIndex(c.First) is >= 0 and var at
            && !(_dataset.PartitionSchema?.GetFieldIndex(c.First) >= 0) && ArrowTypes.SameType(_dataset.FileSchema.FieldsList[at].DataType, c.Second));

        OrcReader Open(bool after)
        {
            IRowTest[] tests = _options.FilterRows ? [.. _options.RowTests.Where(Answers)] : [];
            bool filtering = _options.FilterRows && fileFilter is not null || tests.Length > 0;
            try
            {
                return file.OpenReader(new OrcReadOptions
                {
                    Names = named,
                    Types = types,
                    Columns = [.. columns.Lists[after ? 1 : 0].Columns.Where(has.ContainsKey)],
                    Rows = keep,
                    RowIndexColumn = _shape.NumbersColumn,
                    Filter = fileFilter, // stripes ruled out by their statistics, filtering or not
                    FilterRows = filtering,
                    RowTests = tests,
                    PruneRowGroups = _options.PruneRowGroups,
                    SeekRowGroups = _options.SeekRowGroups,
                    FetchGap = _options.FetchGap,
                    SliceRows = _options.SliceRows,
                    Threads = Math.Max(1, _parallelism / _dataset.Files.Count),
                    KeepGroups = _options.KeepGroups,
                });
            }
            catch (ArgumentException e)
            {
                throw new OrcFormatException($"{path}: {e.Message}", e);
            }
        }
    }

    /// <summary>A file's columns under the dataset's names: matched by id, ignoring case, or as they are.</summary>
    private Schema Renamed(Schema file, string path)
    {
        if (_dataset.Ids is { } ids)
        {
            return ids.Rename(file)
                ?? throw new OrcFormatException($"{path}: the file has no field ids to match the schema's by: give the table's name mapping (OrcDatasetOptions.NameMapping).");
        }
        if (_dataset.Options.CaseInsensitiveNames)
            return ArrowNames.Respell(file, _dataset.FileSchema.FieldsList,
                (level, first, second, target) => new OrcFormatException(DatasetFiles.TwiceMessage(path, level, first, second, target)));
        return file;
    }

    /// <summary>
    /// What a unit (a stripe) gives the consumer: its batches (the dataset's, not yet numbered across the files), the rows
    /// of its file, or its failure (delivered when the consumer reaches it).
    /// </summary>
    private sealed class Output(int file, FilePlan? plan, List<RecordBatch?> batches, long fileRows, Exception? failure = null) : IDisposable
    {
        public int File => file;

        public FilePlan? Plan => plan;

        public List<RecordBatch?> Batches => batches;

        /// <summary>The rows of the file (the numbers of the files after it follow them).</summary>
        public long FileRows => fileRows;

        public Exception? Failure => failure;

        public void Dispose()
        {
            foreach (RecordBatch? batch in batches) batch?.Dispose();
            batches.Clear();
        }
    }

    // ---- the window -----------------------------------------------------------------------------------------------

    /// <summary>
    /// A file the window reads: its source, footer, plan, and the stripes it reads (all known from the footer). A file
    /// only counted (left out while a row index is asked) has no stripe.
    /// </summary>
    private sealed class FileSlot(OrcDatasetReader owner, int index, IRandomAccess? source, OrcFile? file, FilePlan? plan, int[] stripes, long rows)
        : UnitGroup(index)
    {
        public FilePlan? Plan => plan;

        /// <summary>The stripes read, by their numbers in the file.</summary>
        public int[] Stripes => stripes;

        /// <summary>The rows of the file.</summary>
        public long Rows => rows;

        public override (int Found, bool Over) Progress => (stripes.Length, true);

        public override long UnitBytes(int unit) => Math.Max(1, plan!.Reader.UnitBytes(stripes[unit], slices: owner._parallelism > 1));

        public override long UnitRows(int unit) => file!.StripeRows(stripes[unit]);

        protected override void Free()
        {
            plan?.Dispose();
            file?.Dispose();
            if (source is not null)
            {
                owner._dataset.Versions.Note(Index, source); // the version read (a store learns it reading)
                DatasetFiles.Close(source);
            }
        }
    }

    /// <summary>
    /// The dataset's files for the window: opened and planned on the thread pool, their stripes read and decoded there
    /// (within the read's <paramref name="threads"/>); requests (opens, stripe reads) go through one gate, the lower
    /// files first.
    /// </summary>
    private sealed class Units(OrcDatasetReader owner, RequestGate? gate, DecodeThreads threads) : IUnitSource<FileSlot, Output>
    {
        private int _nextFile = owner._start.File; // its place

        public bool GroupsLeft
        {
            get
            {
                while (_nextFile < owner._dataset.Files.Count && !owner.Needed(owner.Place(_nextFile))) _nextFile++;
                return _nextFile < owner._dataset.Files.Count;
            }
        }

        /// <summary>The next file to read, past those a filter over partition columns leaves out.</summary>
        public int? NextGroup()
        {
            for (; _nextFile < owner._dataset.Files.Count; _nextFile++)
            {
                if (owner.Needed(owner.Place(_nextFile))) return owner.Place(_nextFile++);
            }
            return null;
        }

        public ValueTask<FileSlot> Plan(int index, bool async, CancellationToken token)
        {
            // Blocking, the open's place is asked for as it runs; asynchronously here, in file order (the gate lets
            // waiting requests in by order).
            if (!async) return OpenAsync(index, gate?.EnterAsync(owner.Place(index), async: false, token) ?? default, async: false, token);
            ValueTask<RequestGate.Lease> entering = gate is null ? default : gate.EnterAsync(owner.Place(index), token);
            return new ValueTask<FileSlot>(Task.Run(() => OpenAsync(index, entering, async: true, token).AsTask(), CancellationToken.None));
        }

        private async ValueTask<FileSlot> OpenAsync(int index, ValueTask<RequestGate.Lease> entering, bool async, CancellationToken token)
        {
            IRandomAccess? source = null;
            OrcFile? file = null;
            try
            {
                OrcDatasetFile listed = owner._dataset.Files[index];
                using (RequestGate.Lease lease = await entering.ConfigureAwait(false))
                {
                    source = await DatasetFiles.OpenAsync(owner._dataset.Store, listed, owner._dataset.Versions, index, token).ConfigureAwait(false);
                    file = await OrcDataset.Named(listed.Path, OrcFile.OpenAsync(source, async, token)).ConfigureAwait(false);
                }
                if (!owner._read[index])
                {
                    // Only counted, for the row index.
                    long rows = file.RowCount;
                    file.Dispose();
                    owner._dataset.Versions.Note(index, source);
                    await DatasetFiles.CloseAsync(source, async).ConfigureAwait(false);
                    return new FileSlot(owner, index, null, null, null, [], rows);
                }
                FilePlan plan = owner.Plan(file, index);
                try
                {
                    using RequestGate.Lease lease = owner._options.Filter is null || gate is null ? default : await gate.EnterAsync(owner.Place(index), async, token).ConfigureAwait(false);
                    await OrcDataset.Named(listed.Path, plan.Reader.PruneAsync(async, token)).ConfigureAwait(false);
                }
                catch
                {
                    plan.Dispose();
                    throw;
                }
                int[] stripes = [.. Enumerable.Range(0, file.StripeCount).Where(plan.Reader.Reads)];
                if (owner._options.FromEnd) stripes.AsSpan().Reverse();
                return new FileSlot(owner, index, source, file, plan, stripes, file.RowCount);
            }
            catch
            {
                file?.Dispose();
                if (source is not null) await DatasetFiles.CloseAsync(source, async).ConfigureAwait(false);
                throw;
            }
        }

        public ValueTask<Output> Start(FileSlot slot, int unit, bool last, bool async, CancellationToken token) =>
            async ? new ValueTask<Output>(Task.Run(() => ReadAsync(slot, unit, async: true, token).AsTask(), token))
                : ValueTask.FromResult(DualMode.Sync(ReadAsync(slot, unit, async: false, token)));

        public Output Empty(FileSlot slot) => new(slot.Index, slot.Plan, [], slot.Rows);

        public bool Keeps(Output output) => false;

        /// <summary>Reads and decodes a stripe into the dataset's batches; its errors name the file (and come as the unit's failure).</summary>
        private async ValueTask<Output> ReadAsync(FileSlot slot, int unit, bool async, CancellationToken token)
        {
            FilePlan plan = slot.Plan!;
            string path = owner.PathOf(slot.Index);
            List<RecordBatch?> batches = [];
            OrcDecoding? decoding = null;
            RecordBatch?[]? sliced = null;
            try
            {
                // Each request of the stripe holds a place of the gate while it runs (its parts side by side). With threads
                // to share, a stripe of many rows decodes in slices side by side (its row index read with its streams).
                bool parallel = threads.Threads > 1;
                // The order of its decodes in the read's queue: the unit's (file, stripe read), the consumer's next first.
                long order = (long)owner.Place(slot.Index) << 32 | (uint)unit;
                OrcStripe stripe = await OrcDataset.Named(path, plan.Reader.FetchStripeAsync(slot.Stripes[unit], async, token, gate: gate, order: owner.Place(slot.Index), slices: parallel))
                    .ConfigureAwait(false);
                Interlocked.Increment(ref owner._stripesRead);
                if (stripe.Groups is { } groups) Interlocked.Add(ref owner._rowsInGroupsRuledOut, stripe.Rows - groups.RowCount);
                if (stripe.NotSliced) Interlocked.Increment(ref owner._stripesNotSliced);
                RecordBatch? delivered = null;
                decoding = plan.Rent();
                // With threads to share, every stripe's columns side by side, stripes side by side too. Measured (stripes of
                // 0.09 to 64 MB, 4 to 16 threads, the cores used equal): never slower than one column after another, 3–17%
                // faster on 8 and 16 threads, 2–3.5 times on a file of fewer stripes than threads. Stripes of many rows in
                // slices, against whole (ORC Java's 1.4 million rows a stripe, as Iceberg reads them): 4 threads 0.61, 8
                // threads 0.73, 16 threads 0.85, one thread 1.00; a dataset of three such files 0.67 and 0.90; stripes of
                // 625,000 small rows on 16 threads 1.05.
                bool again = false;
                using (stripe)
                {
                    try
                    {
                        if (parallel && plan.Reader.Slices(stripe) is { } slices)
                        {
                            sliced = plan.Reader.DeliverSlices(stripe, slices, decoding, threads, order, ref owner._stripesSideBySide);
                            Interlocked.Increment(ref owner._stripesSliced);
                            Interlocked.Add(ref owner._slicesDecoded, slices.Length);
                        }
                        else delivered = plan.Reader.Deliver(stripe, long.MaxValue, decoding, threads, parallel, order, ref owner._stripesSideBySide);
                    }
                    catch (Exception e) when (OrcReader.ReadsAgainWhole(stripe, e))
                    {
                        // Its bytes read from positions fell short: the stripe read again whole, decoded front to back.
                        decoding.Dispose(); // its scratch may be half written
                        decoding = plan.Rent();
                        (delivered, again) = (null, true);
                    }
                }
                if (again)
                {
                    Interlocked.Increment(ref owner._stripesReadAgain);
                    stripe = await OrcDataset.Named(path, plan.Reader.FetchStripeAsync(slot.Stripes[unit], async, token, fromPositions: false, gate, owner.Place(slot.Index))).ConfigureAwait(false);
                    using (stripe) delivered = plan.Reader.Deliver(stripe, long.MaxValue, decoding, threads, parallel, order, ref owner._stripesSideBySide);
                }
                plan.Return(decoding);
                decoding = null;
                // Converted once decoded (a conversion's failure is not the decode's: never read again).
                if (sliced is not null)
                {
                    for (int i = 0; i < sliced.Length; i++)
                    {
                        RecordBatch? slice = sliced[i];
                        sliced[i] = null;
                        if (slice is not null && owner._shape.Convert(slice, plan.Converted, plan.FilterAfter, slot.Index) is { } converted) batches.Add(converted);
                    }
                }
                else if (delivered is not null && owner._shape.Convert(delivered, plan.Converted, plan.FilterAfter, slot.Index) is { } converted) batches.Add(converted);
                if (owner._options.FromEnd)
                {
                    batches.Reverse();
                    for (int i = 0; i < batches.Count; i++)
                    {
                        RecordBatch lying = batches[i]!;
                        batches[i] = null;
                        batches[i] = DatasetFiles.Turned(lying, owner._options.MaxRows);
                    }
                }
                return new Output(slot.Index, plan, batches, slot.Rows);
            }
            catch (Exception e)
            {
                decoding?.Dispose(); // its scratch may be half written
                if (sliced is not null) foreach (RecordBatch? slice in sliced) slice?.Dispose();
                foreach (RecordBatch? batch in batches) batch?.Dispose();
                Exception named = e is OrcFormatException f ? OrcDataset.InFile(path, f) : e;
                return new Output(slot.Index, plan, [], slot.Rows, named);
            }
        }
    }
}
