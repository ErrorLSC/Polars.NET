using System.Runtime.CompilerServices;
using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Json.Reading;

namespace Kaminari.Seseragi.Files.Json;

/// <summary>
/// Reads a dataset's files in order, each as <see cref="JsonReader"/> reads a file with the options given, into batches
/// of one schema (batches never span files): the files' chunks (a chunk of lines or array elements, a small file whole)
/// decoded side by side ahead of the consumer, files opened ahead (<see cref="DatasetOptions.MaxFilesInFlight"/>),
/// requests to a remote store bounded apart (<see cref="DatasetOptions.MaxRequestsInFlight"/>, those of the files read
/// first let in first). A compressed file (or a stream-like source) is read in order, its chunks found as it is read.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item>The dataset's options decide the layout and the columns: the read options' <see cref="JsonReadOptions.Schema"/>
/// and <see cref="JsonReadOptions.SchemaOverrides"/> must be null; their <see cref="JsonReadOptions.Format"/>,
/// <see cref="JsonReadOptions.InferSchemaLength"/> and <see cref="JsonReadOptions.ViewTypes"/> are not used.</item>
/// <item><see cref="JsonReadOptions.Columns"/> names the dataset's columns (all of them when null): columns from files
/// and partition columns. Batches hold the columns from files in the dataset's order (a partition column of the same
/// name in its place, holding the path's value), then the other partition columns, then the file path.</item>
/// <item><see cref="JsonReadOptions.Filter"/>: its conjuncts over partition columns only decide which files are read
/// (exactly, on the files' partition values: the others are not opened); with <see cref="JsonReadOptions.FilterRows"/> the
/// others filter the rows of every file read as they are decoded, partition columns replaced by the file's values.</item>
/// <item><see cref="JsonReadOptions.RowIndexColumn"/> numbers the rows across the files, in the order listed, as if they
/// were one (the numbers of each file follow the previous files' records, those of files left out included: their
/// records are read and counted, so a syntax error in them fails the read): the first column.</item>
/// <item><see cref="JsonReadOptions.MaxRows"/> counts the rows delivered across the files.</item>
/// <item><see cref="DatasetOptions.FileRowIndexColumn"/> numbers each file's rows from 0 (before filters): the last
/// column; conjuncts over it alone filter the rows delivered; files left out are not read for it.</item>
/// </list>
/// Errors in a file name it, and the line (and array index) in it.
/// </remarks>
public sealed class JsonDatasetReader : IDisposable, IAsyncDisposable, IDatasetBatchReader
{
    private readonly JsonDataset _dataset;
    private readonly JsonReadOptions _options;
    private readonly DatasetShape _shape; // the columns, the filter's split, partition values and the file path added
    private readonly bool[] _read;        // the files a filter over partition columns leaves
    private readonly bool _document;
    private readonly bool _indexed;       // a row index is asked: files left out are counted
    private int _filteredAfter;

    internal JsonDatasetReader(JsonDataset dataset, JsonReadOptions options)
    {
        if (options.Schema is not null || options.SchemaOverrides is not null)
            throw new ArgumentException("The dataset's options decide the columns: give the read options no schema (nor schema overrides).", nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDegreeOfParallelism);
        if (options.MaxRows is < 0) throw new ArgumentOutOfRangeException(nameof(options), "MaxRows cannot be negative.");
        DatasetFiles.CheckFromEnd(options.FromEnd, 0, options.RowIndexColumn ?? dataset.Options.FileRowIndexColumn);
        if (options.FromEnd && dataset.Options.Format == JsonFormat.Document) throw new ArgumentException("A JSON document is read from its start: lines alone are found from the end.", nameof(options));
        if (dataset.Options.IgnoreErrors) options = options with { IgnoreErrors = true };
        if (options.Filter is { } given) options = options with { Filter = FilterShapes.normalize(given) };
        _dataset = dataset;
        _options = options;
        _document = dataset.Options.Format == JsonFormat.Document;
        _indexed = options.RowIndexColumn is not null;
        _shape = new DatasetShape(dataset.Options, dataset.Partitions, dataset.PartitionField, dataset.FileSchema, dataset.Files,
            options.Columns, null, options.Filter, options.FilterRows, options.RowIndexColumn, views: true,
            PathOf, static (message, inner) => new JsonFormatException(message, inner));
        _read = _shape.Read;
        Schema = _shape.Output;
        FiltersExactly = _shape.FiltersExactly;
    }

    /// <summary>The schema of the batches: the columns read (nullable), the file path if asked.</summary>
    public Schema Schema { get; }

    /// <summary>
    /// Whether, with <see cref="JsonReadOptions.FilterRows"/>, the batches hold exactly the rows the filter keeps: when the
    /// filter lowers exactly over the dataset's types and its conjuncts over partition columns are decided exactly
    /// (files whose own filtering is not exact are filtered again once their partition values are added).
    /// </summary>
    public bool FiltersExactly { get; }

    /// <summary>The files a filter over partition columns leaves (for tests).</summary>
    internal IReadOnlyList<bool> FilesRead => _read;

    /// <summary>The files whose rows the dataset filtered after decoding them (for tests).</summary>
    internal int FilesFilteredAfter => Volatile.Read(ref _filteredAfter);

    /// <summary>The file plans made (tests: files of the same filter share one).</summary>
    internal int PlansMade => Volatile.Read(ref _plansMade);

    private int _plansMade;

    /// <summary>The most requests to the store at once in the last read (0 when not bounded; for tests).</summary>
    internal int PeakRequests { get; private set; }

    /// <summary>The most bytes and chunks read ahead at once, and files open at once, in the last read (for tests).</summary>
    internal (long Bytes, int Units, int Files) PeakInFlight { get; private set; }

    /// <summary>Reads the batches, in file order.</summary>
    /// <exception cref="JsonFormatException">A file is not JSON of the layout read (the message names it and the line).</exception>
    /// <exception cref="JsonValueException">A value its column's type cannot hold (the message names the file and the line).</exception>
    /// <exception cref="FileNotFoundException">A file named does not exist.</exception>
    public IEnumerable<RecordBatch> ReadBatches() => DualMode.Blocking(ReadCoreAsync(useAsync: false, default));

    /// <inheritdoc cref="ReadBatches"/>
    public IAsyncEnumerable<RecordBatch> ReadBatchesAsync(CancellationToken cancellationToken = default) => ReadCoreAsync(useAsync: true, cancellationToken);

    /// <summary>Nothing is held between reads.</summary>
    public void Dispose() { }

    /// <inheritdoc/>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private string PathOf(int file) => _dataset.Files[file].Path;

    private bool Remote => DatasetLimits.Remote(_dataset.Store);

    /// <summary>The place a file is read at, and the file read at a place: the files in order, or the last one first.</summary>
    private int Place(int file) => _options.FromEnd ? _dataset.Files.Count - 1 - file : file;

    private async IAsyncEnumerable<RecordBatch> ReadCoreAsync(bool useAsync, [EnumeratorCancellation] CancellationToken ct)
    {
        RequestGate? gate = DatasetLimits.RequestsInFlight(_dataset.Options, Remote) is int requests ? new RequestGate(requests) : null;
        int ahead = DatasetLimits.UnitsAhead(_options.MaxDegreeOfParallelism, Remote);
        long bytes = 2L * ahead * _options.UnitBytes;
        // Blocking work items only over a store whose reads complete on the thread that makes them (local files, memory):
        // over a remote one a blocked item would hold a worker of the pool while its request's continuation waits for one.
        var window = new OrderedUnits<FileSlot, Output>(new Units(this, gate),
            new OrderedUnitsLimits(ahead, bytes, DatasetLimits.FilesInFlight(_dataset.Options, Remote, ahead), Grows: _options.MayEnd || DatasetLimits.IsFew(_options.MaxRows)), async: useAsync || Remote, ct);
        try
        {
            long? left = _options.MaxRows;
            int file = -1;
            long lines = 0, records = 0; // in the file read, before the unit taken
            long before = 0;             // the records of the files before it (row index)
            while (left != 0 && await window.NextAsync().ConfigureAwait(false) is { } taken)
            {
                try
                {
                    if (taken.File != file)
                    {
                        before += records;
                        (file, lines, records) = (taken.File, 0, 0);
                    }
                    if (taken.Unit is not { } unit) continue;
                    if (unit.Error is { } error)
                    {
                        // (From the end, which line it is the ones before it are read to tell.)
                        if (_options.FromEnd) throw InFile(file, await PlacedAsync(taken, error, useAsync, ct).ConfigureAwait(false));
                        // Past the rows still wanted the error is never met (as one file reads it): the unit read again up to
                        // them. A file only counted delivers no rows: its error stands.
                        if (left is long wanted && taken.Plan!.Filter is null && !taken.Plan.CountOnly && taken.Bytes is { } again)
                        {
                            unit = taken.Redo(Decode(taken.Plan, again, wanted));
                            if (unit.Error is { } still) throw InFile(file, still.At(lines, records));
                        }
                        else throw InFile(file, error.At(lines, records));
                    }
                    for (int k = 0; k < unit.Batches.Count && left != 0; k++)
                    {
                        RecordBatch? batch = unit.Batches[k];
                        unit.Batches[k] = null;
                        if (batch is null) continue;
                        if (taken.Raw) batch = _shape.Convert(batch, taken.Plan!.Converted, taken.Plan.FilterAfter, file);
                        if (batch is null) continue;
                        // Numbered from the unit's first record: the file's records before it, and the files' before those.
                        batch = _shape.Number(batch, records, before + records, taken.Plan!.FilterAfter);
                        if (batch is null) continue;
                        yield return _shape.Cut(batch, ref left, null);
                    }
                    lines += unit.Lines;
                    records += unit.Rows;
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
        }
    }

    /// <summary>
    /// The error of a unit read from the end, at its line in the file: the records before it are looked at, without their columns, to count
    /// the lines. One of those that is no record is the file's first error, and the one given.
    /// </summary>
    private async ValueTask<Exception> PlacedAsync(Output failed, UnitError error, bool useAsync, CancellationToken ct)
    {
        long lines = 0;
        for (int unit = 0; unit < failed.Index; unit++)
        {
            if (await failed.Input!.GetAsync(unit, useAsync, ct).ConfigureAwait(false) is not { } bytes) break;
            using (bytes)
            using (JsonUnit counted = Decode(Volatile.Read(ref _counting) ?? Counting(PathOf(failed.File)), bytes, long.MaxValue))
            {
                if (counted.Error is { } first) return first.At(lines);
                lines += counted.Lines;
            }
        }
        return error.At(lines);
    }

    // ---- one file -------------------------------------------------------------------------------------------------

    /// <summary>
    /// How a file is decoded: the columns (and those the dataset's filter reads after decoding), its row filter (its
    /// partition values in place), and how its batches become the dataset's.
    /// </summary>
    /// <remarks>A file only counted (<see cref="CountOnly"/>: left out by a filter over partition columns while a row index
    /// is asked) has its records decoded without columns, their number taken, nothing delivered.</remarks>
    private sealed record FilePlan(JsonDecodeSettings Settings, RowFilter? Filter, DatasetShape.Converted Converted, bool FilterAfter, bool CountOnly = false);

    /// <summary>The plan of the files only counted, made once.</summary>
    private FilePlan? _counting;

    /// <summary>The file columns (every file holds the dataset's: a field a record lacks is null), made once.</summary>
    private FileColumnsOfAll? _fileColumns;

    private sealed record FileColumnsOfAll(Dictionary<string, Field> Has, DatasetShape.FileColumns Columns);

    /// <summary>The plan made last, for the files after it with the same filter (planning a file is the same work for each).</summary>
    private SharedPlan? _shared;
    private readonly object _planning = new();

    private sealed record SharedPlan(ScalarExpr? Filter, bool Complete, FilePlan Plan);

    /// <summary>
    /// The plan of file <paramref name="index"/>: the plan of the files before it when its filter (the dataset's, with
    /// the file's partition values) is the same, else made for it.
    /// </summary>
    private FilePlan Plan(int index)
    {
        string path = PathOf(index);
        if (!_read[index]) return Volatile.Read(ref _counting) ?? Counting(path);
        if (Volatile.Read(ref _fileColumns) is not { } fileColumns) Volatile.Write(ref _fileColumns, fileColumns = Columns());
        var (has, columns) = fileColumns;
        var (fileFilter, complete) = _shape.FileFilter(index, columns.Missing, columns.Dropped, has);
        if (Shared() is { } shared) return shared;
        // Made under a lock: files planned side by side wait for the plan they share rather than make it again.
        lock (_planning)
        {
            return Shared() ?? Make();
        }

        // The plan made last, when this file's filter is its filter.
        FilePlan? Shared()
        {
            if (Volatile.Read(ref _shared) is not { } shared || shared.Complete != complete || !Equals(shared.Filter, fileFilter)) return null;
            if (shared.Plan.FilterAfter) Interlocked.Increment(ref _filteredAfter);
            return shared.Plan;
        }

        FilePlan Make()
        {
            bool after = FiltersExactly && _shape.FiltersAfter && !complete;
            var plan = Prepare(columns, fileFilter, after, path);
            if (FiltersExactly && _shape.FiltersAfter && !after && !plan.Exact)
            {
                // The file's filtering is not exact: decode what the dataset's filter needs, and filter after.
                after = true;
                plan = Prepare(columns, fileFilter, after, path);
            }
            if (after) Interlocked.Increment(ref _filteredAfter);
            Schema decoded = plan.Settings.Indexed ?? plan.Filter?.Selected ?? plan.Settings.Schema;
            var made = new FilePlan(plan.Settings, plan.Filter, _shape.Conversions(decoded, after, path, index: 0), after); // JSON files take no defaults: one plan
            Interlocked.Increment(ref _plansMade);
            Volatile.Write(ref _shared, new SharedPlan(fileFilter, complete, made));
            return made;
        }

        FileColumnsOfAll Columns()
        {
            Dictionary<string, Field> has = new(StringComparer.Ordinal);
            foreach (Field field in _dataset.FileSchema.FieldsList) has.TryAdd(field.Name, field);
            return new(has, _shape.ColumnsOf(has, path, index: 0));
        }
    }

    /// <summary>The plan of records decoded without columns (their syntax checked), counted.</summary>
    private FilePlan Counting(string path)
    {
        var (settings, _, _) = Prepare(new DatasetShape.FileColumns([], [], [([], null), ([], null)]), null, false, path, rowIndex: false);
        var made = new FilePlan(settings, null, new DatasetShape.Converted([], []), false, CountOnly: true);
        Interlocked.CompareExchange(ref _counting, made, null);
        return _counting!;
    }

    private (JsonDecodeSettings Settings, RowFilter? Filter, bool Exact) Prepare(DatasetShape.FileColumns columns, ScalarExpr? filter, bool after, string path,
        bool rowIndex = true)
    {
        // A document's fields the inference did not see are errors, as in one file.
        bool strict = _document && _dataset.Inferred && !_options.IgnoreErrors;
        try
        {
            return JsonReader.Prepare(_dataset.FileSchema, columns.Lists[after ? 1 : 0].Columns, _options.FilterRows ? filter : null,
                _options with { RowIndexColumn = rowIndex ? _shape.NumbersColumn : null, KeysIgnoreCase = _options.KeysIgnoreCase || _dataset.Options.CaseInsensitiveNames }, strict);
        }
        catch (Exception e) when (JsonDataset.Named(path, e) is { } named)
        {
            throw named;
        }
    }

    /// <summary>Whether file <paramref name="index"/> is read: its rows delivered, or (a row index asked) its records counted.</summary>
    private bool Needed(int index) => _read[index] || _indexed;

    /// <summary>A unit's records decoded (up to <paramref name="rows"/>) and filtered by the file's filter.</summary>
    private JsonUnit Decode(FilePlan plan, TextUnitBytes bytes, long rows) => JsonReader.Decode(bytes, plan.Settings, plan.Filter, _document, rows);

    /// <summary>A unit's error placed in its file.</summary>
    private Exception InFile(int file, Exception e) => JsonDataset.Named(PathOf(file), e) ?? e;

    /// <summary>
    /// What a unit gives the consumer: its decoded records (<see cref="Unit"/>; the batches already the dataset's unless
    /// <see cref="Raw"/>), or nothing for a file with no unit. A unit that failed keeps its bytes and its file for the
    /// consumer to decode it again up to the rows still wanted.
    /// </summary>
    private sealed class Output(FileSlot? slot, int file, FilePlan? plan, JsonUnit? unit, TextUnitBytes? bytes, int index, bool raw) : IDisposable
    {

        public int File => file;

        public FilePlan? Plan => plan;

        public JsonUnit? Unit { get; private set; } = unit;

        /// <summary>The unit's place in its file, and the file's input, kept when the unit failed (null otherwise).</summary>
        public int Index => index;

        public TextUnits? Input => slot?.Input;

        /// <summary>The unit's bytes, kept when it failed (null otherwise).</summary>
        public TextUnitBytes? Bytes => bytes;

        /// <summary>Whether the batches are still the file's (a unit decoded again by the consumer).</summary>
        public bool Raw { get; private set; } = raw;

        /// <summary>The unit decoded again (by the consumer): its batches converted as they are delivered.</summary>
        public JsonUnit Redo(JsonUnit again)
        {
            Unit?.Dispose();
            Unit = again;
            Raw = true;
            return again;
        }

        public void Dispose()
        {
            Unit?.Dispose();
            if (bytes is not null)
            {
                bytes.Dispose();
                slot!.Input.Release(index);
                slot.Release();
            }
        }
    }

    // ---- the window -----------------------------------------------------------------------------------------------

    /// <summary>
    /// A file the window reads: its source and input, and its plan. Units known up front (lines cut into blocks) or found
    /// as the file is read (a stream, a compressed file, a document cut as it is scanned), their bytes kept until decoded.
    /// </summary>
    private sealed class FileSlot(JsonDatasetReader owner, int index, IRandomAccess source, TextUnits input, FilePlan plan, RequestGate? gate) : UnitGroup(index)
    {
        private readonly object _lock = new();
        private readonly Dictionary<int, TextUnitBytes> _found = [];
        private int _foundCount;
        private bool _over;
        private Exception? _failure;

        public TextUnits Input => input;

        public FilePlan Plan => plan;

        /// <summary>The place in the file of a unit read: in order, or (all known) the last one first.</summary>
        public int PlaceOf(int unit) => owner._options.FromEnd ? input.Count - 1 - unit : unit;

        public override (int Found, bool Over) Progress
        {
            get
            {
                if (input.Count >= 0) return (input.Count, true);
                lock (_lock) return (_foundCount, _over);
            }
        }

        public override Exception? Failure
        {
            get
            {
                lock (_lock) return _failure;
            }
        }

        public override long UnitBytes(int unit)
        {
            lock (_lock) return _found.TryGetValue(unit, out TextUnitBytes? bytes) ? Math.Max(1, bytes.Memory.Length) : owner._options.UnitBytes;
        }

        /// <summary>
        /// Finds units up to <paramref name="units"/>: their bytes read (several asked at once, so that a document is cut
        /// in parallel), kept for decoding; the end of the file ends the group.
        /// </summary>
        public override ValueTask FindAsync(int units, bool async, CancellationToken cancellationToken)
        {
            int from;
            lock (_lock) from = _foundCount;
            if (!async)
            {
                Find(from, units, gate?.Enter(owner.Place(Index), cancellationToken) ?? default, cancellationToken);
                return ValueTask.CompletedTask;
            }
            ValueTask<RequestGate.Lease> entering = gate is null ? default : gate.EnterAsync(owner.Place(Index), cancellationToken); // in order, under the window's lock
            return new ValueTask(Task.Run(async () =>
            {
                try
                {
                    using RequestGate.Lease lease = await entering.ConfigureAwait(false);
                    Task<TextUnitBytes?>[] reads = [.. Enumerable.Range(from, Math.Max(1, units - from))
                        .Select(k => Task.Run(async () => await input.GetAsync(k, useAsync: true, cancellationToken).ConfigureAwait(false), CancellationToken.None))];
                    for (int r = 0; r < reads.Length; r++)
                    {
                        TextUnitBytes? bytes;
                        try
                        {
                            bytes = await reads[r].ConfigureAwait(false);
                        }
                        catch
                        {
                            for (int rest = r + 1; rest < reads.Length; rest++) Drop(reads[rest]);
                            throw;
                        }
                        Found(from + r, bytes);
                    }
                }
                catch (Exception e)
                {
                    Failed(e);
                }
            }, CancellationToken.None));

            static void Drop(Task<TextUnitBytes?> read) =>
                read.ContinueWith(static t => { if (t.IsCompletedSuccessfully) t.Result?.Dispose(); }, TaskScheduler.Default);
        }

        /// <summary>
        /// Blocking <see cref="FindAsync"/>: the reads are work of a group of their own, run by helpers of the pool and by
        /// this thread, which takes them in order (running one itself when no helper has started it).
        /// </summary>
        private void Find(int from, int units, RequestGate.Lease lease, CancellationToken cancellationToken)
        {
            using (lease)
            {
                var group = new WorkGroup();
                Work<TextUnitBytes?>[] reads = [.. Enumerable.Range(from, Math.Max(1, units - from))
                    .Select(k => group.Fork(() => DualMode.Sync(input.GetAsync(k, useAsync: false, cancellationToken))))];
                for (int r = 0; r < reads.Length; r++)
                {
                    TextUnitBytes? bytes;
                    try
                    {
                        bytes = group.Join(reads[r], help: false);
                    }
                    catch (Exception e)
                    {
                        for (int rest = r + 1; rest < reads.Length; rest++)
                        {
                            WorkGroup.Drop(reads[rest]);
                            if (reads[rest] is { Ran: true, Failure: null } read) read.Result?.Dispose();
                        }
                        Failed(e);
                        return;
                    }
                    Found(from + r, bytes);
                }
            }
        }

        /// <summary>Unit <paramref name="unit"/>'s bytes found (null: the file ended).</summary>
        private void Found(int unit, TextUnitBytes? bytes)
        {
            lock (_lock)
            {
                if (bytes is null || _over)
                {
                    bytes?.Dispose();
                    _over = true;
                    return;
                }
                _found[unit] = bytes;
                _foundCount = unit + 1;
            }
        }

        /// <summary>The finding of units failed: the group ends with the error, which names the file.</summary>
        private void Failed(Exception e)
        {
            lock (_lock)
            {
                _failure = owner.InFile(Index, e);
                _over = true;
            }
        }

        /// <summary>The bytes of a unit found (handed over: taken once).</summary>
        public TextUnitBytes? Take(int unit)
        {
            lock (_lock) return _found.Remove(unit, out TextUnitBytes? bytes) ? bytes : null;
        }

        protected override void Free()
        {
            lock (_lock)
            {
                foreach (TextUnitBytes bytes in _found.Values) bytes.Dispose();
                _found.Clear();
            }
            input.Dispose();
            owner._dataset.Versions.Note(Index, source); // the version read (a store learns it reading)
            DatasetFiles.Close(source);
        }
    }

    /// <summary>
    /// The dataset's files for the window: opened and planned on the thread pool, their units read and decoded there;
    /// requests (opens, reads) go through one gate, the lower files first.
    /// </summary>
    private sealed class Units(JsonDatasetReader owner, RequestGate? gate) : IUnitSource<FileSlot, Output>
    {
        private int _nextFile; // its place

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
            TextUnits? input = null;
            try
            {
                JsonDatasetFile file = owner._dataset.Files[index];
                FilePlan plan = owner.Plan(index);
                using (RequestGate.Lease lease = await entering.ConfigureAwait(false))
                {
                    source = await DatasetFiles.OpenAsync(owner._dataset.Store, file, owner._dataset.Versions, index, token).ConfigureAwait(false);
                    input = await JsonReader.InputAsync(source, owner._dataset.Options.Format, owner._options.MemoryMap == JsonMemoryMap.Auto,
                        owner._options.UnitBytes, owner._options.MaxDegreeOfParallelism, async, token).ConfigureAwait(false);
                }
                if (owner._options.FromEnd && input.Count < 0) throw new NotSupportedException("A compressed file is read from its start: lines are not found from its end.");
                return new FileSlot(owner, index, source, input, plan, gate);
            }
            catch (Exception e)
            {
                input?.Dispose();
                if (source is not null) await DatasetFiles.CloseAsync(source, async).ConfigureAwait(false);
                if (owner.InFile(index, e) is var named && !ReferenceEquals(named, e)) throw named;
                throw;
            }
        }

        public ValueTask<Output> Start(FileSlot slot, int unit, bool last, bool async, CancellationToken token) =>
            async ? new ValueTask<Output>(Task.Run(() => ReadAsync(slot, unit, async: true, token).AsTask(), token)) : ReadAsync(slot, unit, async: false, token);

        public Output Empty(FileSlot slot) => new(null, slot.Index, slot.Plan, null, null, -1, raw: false);

        /// <summary>A unit that failed keeps its file: the consumer may decode it again (see <see cref="Output.Redo"/>).</summary>
        public bool Keeps(Output output) => output.Bytes is not null;

        /// <summary>Reads (unless found already) and decodes a unit, its batches made the dataset's; errors name the file.</summary>
        private async ValueTask<Output> ReadAsync(FileSlot slot, int unit, bool async, CancellationToken token)
        {
            unit = slot.PlaceOf(unit);
            TextUnitBytes? bytes = slot.Take(unit);
            if (bytes is null)
            {
                using RequestGate.Lease lease = gate is null ? default : await gate.EnterAsync(owner.Place(slot.Index), async, token).ConfigureAwait(false);
                try
                {
                    bytes = await slot.Input.GetAsync(unit, async, token).ConfigureAwait(false);
                }
                catch (Exception e) when (owner.InFile(slot.Index, e) is var named && !ReferenceEquals(named, e))
                {
                    throw named;
                }
            }
            if (bytes is null) return new Output(null, slot.Index, slot.Plan, null, null, -1, raw: false);
            FilePlan plan = slot.Plan;
            JsonUnit decoded = owner.Decode(plan, bytes, long.MaxValue);
            if (decoded.Error is not null) return new Output(slot, slot.Index, plan, decoded, bytes, unit, raw: false); // kept: decoded again if wanted
            bytes.Dispose();
            slot.Input.Release(unit);
            if (plan.CountOnly)
            {
                decoded.Dispose(); // only the records' number is wanted
                return new Output(null, slot.Index, plan, decoded, null, unit, raw: false);
            }
            try
            {
                for (int k = 0; k < decoded.Batches.Count; k++)
                {
                    RecordBatch batch = decoded.Batches[k]!;
                    decoded.Batches[k] = null;
                    RecordBatch? converted = owner._shape.Convert(batch, plan.Converted, plan.FilterAfter, slot.Index);
                    decoded.Batches[k] = converted is not null && owner._options.FromEnd ? DatasetFiles.Turned(converted, owner._options.MaxRows) : converted;
                }
                if (owner._options.FromEnd) decoded.Batches.Reverse();
            }
            catch
            {
                decoded.Dispose();
                throw;
            }
            return new Output(null, slot.Index, plan, decoded, null, unit, raw: false);
        }
    }
}
