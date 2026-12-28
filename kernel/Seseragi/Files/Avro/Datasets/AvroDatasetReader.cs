using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Network;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>
/// Reads a dataset's files in order, each as <see cref="AvroReader"/> reads a file, into batches of one schema (batches
/// never span files): the files' blocks, in units of whole blocks found as each file is read front to back, decompressed
/// and decoded side by side ahead of the consumer (<see cref="AvroReadOptions.MaxDegreeOfParallelism"/> threads; -1: one
/// per processor), files opened ahead (<see cref="DatasetOptions.MaxFilesInFlight"/>), requests to a remote store
/// bounded apart (<see cref="DatasetOptions.MaxRequestsInFlight"/>, those of the files read first let in first).
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item>The dataset's options decide the columns and how files match them: the read options'
/// <see cref="AvroReadOptions.ReaderSchema"/> must be null; their <see cref="AvroReadOptions.FieldMatching"/>,
/// <see cref="AvroReadOptions.Cache"/> and <see cref="AvroReadOptions.LeaveOpen"/> are not used.</item>
/// <item><see cref="AvroReadOptions.Columns"/> (or <see cref="AvroReadOptions.ColumnIndices"/>, positions in
/// <see cref="AvroDataset.Schema"/>) names the dataset's columns (all of them when null): columns from files and partition
/// columns. Batches hold the columns from files in the dataset's order (a partition column of the same name in its
/// place, holding the path's value), then the other partition columns, then the file path.</item>
/// <item>A file's column converts to the dataset's type: as it is when the types agree (nullability aside); else by a
/// lossless widening (as Avro promotes: int into long, float and double; float into double; strings and bytes into the
/// other; decimals of no fewer digits; struct fields matched by name — those the file has beyond the dataset's left
/// out —, the elements of lists and maps); by an approximating conversion only with
/// <see cref="DatasetOptions.AllowLossyCasts"/>; else the read fails naming the file and the column. A column or struct
/// field a file lacks is an error, or nulls with <see cref="DatasetOptions.AllowMissingColumns"/> (always when united
/// by name), or its default (<see cref="DatasetOptions.Defaults"/>, <see cref="DatasetFile.Defaults"/>).</item>
/// <item><see cref="AvroReadOptions.Filter"/>: its conjuncts over partition columns only decide which files are read
/// (exactly, on the files' partition values: the others are not opened); with <see cref="AvroReadOptions.FilterRows"/>
/// the others filter the rows of every file read as they are decoded, partition columns replaced by the file's values
/// (Avro has no statistics: without it they do nothing).</item>
/// <item><see cref="AvroDatasetFile.Rows"/> selects a file's rows by number: the others are passed over without being
/// decoded, blocks holding none of them are not decompressed.</item>
/// <item><see cref="AvroReadOptions.RowIndexColumn"/> numbers the rows across the files, in the order listed, as if they
/// were one (the numbers of each file follow the previous files' records, those of files left out included: their
/// blocks are read and counted): the first column.</item>
/// <item><see cref="AvroReadOptions.MaxRows"/> counts the rows delivered across the files.</item>
/// <item><see cref="DatasetOptions.FileRowIndexColumn"/> numbers each file's rows from 0 (before filters): the last
/// column; conjuncts over it alone select the rows decoded; files left out are not read for it.</item>
/// </list>
/// Errors in a file name it.
/// </remarks>
public sealed class AvroDatasetReader : IDisposable, IAsyncDisposable, IDatasetBatchReader
{
    private readonly AvroDataset _dataset;
    private readonly AvroReadOptions _options;
    private readonly int _parallelism;
    private readonly DatasetShape _shape; // the columns, the filter's split, partition values, defaults and the file path added
    private readonly bool[] _read;        // the files a filter over partition columns leaves
    private readonly bool _indexed;       // a row index is asked: files left out are counted
    private int _filteredAfter;

    internal AvroDatasetReader(AvroDataset dataset, AvroReadOptions options)
    {
        if (options.ReaderSchema is not null)
            throw new ArgumentException("The dataset's options decide the columns: give the read options no reader schema.", nameof(options));
        if (options.Columns is not null && options.ColumnIndices is not null)
            throw new ArgumentException("Specify Columns or ColumnIndices, not both.", nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        if (options.MaxRows is < 0) throw new ArgumentOutOfRangeException(nameof(options), "MaxRows cannot be negative.");
        DatasetFiles.CheckSkipped(options.SkipRows, options.Filter is not null, options.RowIndexColumn is not null, dataset.Files);
        if (options.SkipRows > 0 && dataset.Files.Any(static f => f.Rows is not null)) throw new ArgumentException("Rows are not passed over of files of which some rows are selected.", nameof(options));
        _parallelism = options.MaxDegreeOfParallelism switch
        {
            -1 => Environment.ProcessorCount,
            >= 1 and var n => n,
            _ => throw new ArgumentOutOfRangeException(nameof(options), "MaxDegreeOfParallelism must be positive or -1."),
        };
        IReadOnlyList<string>? columns = options.Columns;
        if (options.ColumnIndices is { } indices)
        {
            columns = [.. indices.Select(i => (uint)i < (uint)dataset.Schema.FieldsList.Count
                ? dataset.Schema.FieldsList[i].Name
                : throw new ArgumentOutOfRangeException(nameof(options), $"Column index {i} is out of range ({dataset.Schema.FieldsList.Count} columns)."))];
        }
        if (options.Filter is { } given) options = options with { Filter = FilterShapes.normalize(given) };
        _dataset = dataset;
        _options = options;
        _indexed = options.RowIndexColumn is not null;
        _shape = new DatasetShape(dataset.Options, dataset.Partitions, dataset.PartitionField, dataset.FileSchema, dataset.Files,
            columns, null, options.Filter, options.FilterRows, options.RowIndexColumn, views: true,
            PathOf, static (message, inner) => new AvroFormatException(message, inner), exclusions: true);
        _read = _shape.Read;
        Schema = _shape.Output;
        FiltersExactly = _shape.FiltersExactly;
    }

    /// <summary>The schema of the batches: the row index if asked, the columns read (nullable), the file path if asked.</summary>
    public Schema Schema { get; }

    /// <summary>
    /// Whether, with <see cref="AvroReadOptions.FilterRows"/>, the batches hold exactly the rows the filter keeps: when the
    /// filter lowers exactly over the dataset's types and its conjuncts over partition columns are decided exactly
    /// (files whose own filtering is not exact are filtered again after their columns convert).
    /// </summary>
    public bool FiltersExactly { get; }

    /// <summary>The files a filter over partition columns leaves (for tests).</summary>
    internal IReadOnlyList<bool> FilesRead => _read;

    /// <summary>The files whose rows the dataset filtered after converting them (for tests).</summary>
    internal int FilesFilteredAfter => Volatile.Read(ref _filteredAfter);

    /// <summary>The most requests to the store at once in the last read (0 when not bounded; for tests).</summary>
    internal int PeakRequests { get; private set; }

    /// <summary>The most bytes and units read ahead at once, and files open at once, in the last read (for tests).</summary>
    internal (long Bytes, int Units, int Files) PeakInFlight { get; private set; }

    /// <summary>Reads the batches, in file order.</summary>
    /// <exception cref="AvroFormatException">
    /// A file is damaged, is not an Avro object container file, lacks a column read, holds a column of a type that does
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

    /// <summary>Whether file <paramref name="index"/> is read: its rows delivered, or (a row index asked) its records counted.</summary>
    private bool Needed(int index) => _read[index] || _indexed;

    // The first file read, and how many of its rows are passed over (AvroReadOptions.SkipRows): every read finds the same.
    private (int File, long Rows) _start;

    private async ValueTask<(int File, long Rows)> StartAsync(bool useAsync, CancellationToken ct)
    {
        long left = _options.SkipRows;
        for (int i = 0; i < _dataset.Files.Count; i++)
        {
            IRandomAccess source = await DatasetFiles.OpenAsync(_dataset.Store, _dataset.Files[i], _dataset.Versions, i, ct).ConfigureAwait(false);
            try
            {
                AvroFileHead head = await AvroDataset.Named(PathOf(i), AvroFileHead.ReadAsync(source, useAsync, ct)).ConfigureAwait(false);
                var units = new AvroBlockUnits(source, head, _options.UnitBytes);
                left = await AvroDataset.Named(PathOf(i), units.PassAsync(left, long.MaxValue, useAsync, ct)).ConfigureAwait(false);
                _dataset.Versions.Note(i, source);
                if (!units.Over) return (i, units.Rows + left);
            }
            finally
            {
                await DatasetFiles.CloseAsync(source, useAsync).ConfigureAwait(false);
            }
        }
        return (_dataset.Files.Count, 0);
    }

    private async IAsyncEnumerable<RecordBatch> ReadCoreAsync(bool useAsync, [EnumeratorCancellation] CancellationToken ct)
    {
        if (_options.SkipRows > 0) _start = await StartAsync(useAsync, ct).ConfigureAwait(false);
        RequestGate? gate = DatasetLimits.RequestsInFlight(_dataset.Options, Remote) is int requests ? new RequestGate(requests) : null;
        int ahead = DatasetLimits.UnitsAhead(_parallelism, Remote);
        long bytes = 2L * ahead * _options.UnitBytes;
        // Blocking work items only over a store whose reads complete on the thread that makes them (local files, memory):
        // over a remote one a blocked item would hold a worker of the pool while its request's continuation waits for one.
        var window = new OrderedUnits<FileSlot, Output>(new Units(this, gate),
            new OrderedUnitsLimits(ahead, bytes, DatasetLimits.FilesInFlight(_dataset.Options, Remote, ahead), Grows: _options.MayEnd || DatasetLimits.IsFew(_options.MaxRows)), async: useAsync || Remote, ct);
        try
        {
            long? left = _options.MaxRows;
            int file = -1;
            long fileRows = 0; // the records of the file read, as far as its units taken tell
            long before = 0;   // the records of the files before it (row index)
            while (left != 0 && await window.NextAsync().ConfigureAwait(false) is { } taken)
            {
                try
                {
                    if (taken.File != file)
                    {
                        before += fileRows;
                        (file, fileRows) = (taken.File, 0);
                    }
                    fileRows = Math.Max(fileRows, taken.RowsThrough);
                    if (taken.Failure is { } failure) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
                    for (int k = 0; k < taken.Batches.Count && left != 0; k++)
                    {
                        RecordBatch? batch = taken.Batches[k];
                        taken.Batches[k] = null;
                        if (batch is null) continue;
                        // Numbered by the file's own numbers; across the files, after the records of the files before.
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
            foreach (FilePlan plan in _plans.Values) plan.Dispose();
            _plans.Clear();
        }
    }

    // ---- one file -------------------------------------------------------------------------------------------------

    /// <summary>
    /// How the files of one shape are decoded: what is decoded of them (their columns under the dataset's names, and the
    /// columns their row filter reads), the row filter (the file's partition values in place), the batches a file
    /// reader delivers and how they become the dataset's; decoding contexts pooled for the threads.
    /// </summary>
    private sealed class FilePlan(PreparedRead prepared, string codec, RowFilter? filter, Schema delivered, DatasetShape.Converted converted, bool filterAfter,
        bool numbered) : IDisposable
    {
        private readonly ConcurrentBag<AvroBlockDecoder> _decoders = [];

        public RowFilter? Filter => filter;

        /// <summary>The batches as the file's reader delivers them: the rows' numbers first when numbered, then the columns.</summary>
        public Schema Delivered => delivered;

        public DatasetShape.Converted Converted => converted;

        /// <summary>Whether the dataset filters the file's rows after converting them.</summary>
        public bool FilterAfter => filterAfter;

        public bool Numbered => numbered;

        /// <summary>Whether the rows are only counted: nothing is read of them, neither delivered nor by a filter.</summary>
        public bool Counts { get; } = !numbered && !filterAfter && filter is null && prepared.Schema.FieldsList.Count == 0;

        public AvroBlockDecoder Rent() => _decoders.TryTake(out AvroBlockDecoder? decoder) ? decoder : new AvroBlockDecoder(prepared, codec);

        public void Return(AvroBlockDecoder decoder) => _decoders.Add(decoder);

        public void Dispose()
        {
            while (_decoders.TryTake(out AvroBlockDecoder? decoder)) decoder.Dispose();
        }
    }

    /// <summary>
    /// A plan's key: the file's writer schema (its bytes) and codec, its filter, whether that is complete, whether the
    /// file leaves rows out by key (then filtered after converting, its keys read).
    /// </summary>
    private sealed class PlanKey(byte[] schema, string codec, ScalarExpr? filter, bool complete, bool excludes) : IEquatable<PlanKey>
    {
        private readonly int _hash = HashCode.Combine(XxHash3.HashToUInt64(schema), codec, filter, complete, excludes);

        public bool Equals(PlanKey? other) => other is not null && _hash == other._hash && codec == other.Codec && complete == other.Complete
            && excludes == other.Excludes && Equals(filter, other.Filter) && schema.AsSpan().SequenceEqual(other.Schema);

        private bool Excludes => excludes;

        private byte[] Schema => schema;

        private string Codec => codec;

        private ScalarExpr? Filter => filter;

        private bool Complete => complete;

        public override bool Equals(object? obj) => Equals(obj as PlanKey);

        public override int GetHashCode() => _hash;
    }

    /// <summary>The most plans kept (files of other shapes plan for themselves).</summary>
    private const int MaxPlans = 64;

    private readonly ConcurrentDictionary<PlanKey, FilePlan> _plans = new();

    /// <summary>
    /// The plan of file <paramref name="index"/> and the rows it reads: those it selects (<see cref="AvroDatasetFile.Rows"/>)
    /// and those the conjuncts over the file row index keep. Files of one shape and one filter share a plan; a file with
    /// defaults of its own for fields it lacks has its own.
    /// </summary>
    private (FilePlan Plan, RowRanges? Keep, bool Own) Plan(AvroFileHead head, int index)
    {
        string path = PathOf(index);
        AvroSchema writer = AvroDataset.WriterSchema(head, _dataset.Options.Cache, path);
        Schema file = Renamed(AvroDataset.ArrowOf(writer), path);
        Dictionary<string, Field> has = new(StringComparer.Ordinal);
        foreach (Field field in file.FieldsList) has.TryAdd(field.Name, field);

        RowRanges? keep = _dataset.Files[index].Rows;
        bool positionsSelected = false;
        // A file's rows are not counted up front: the conjuncts' ranges reach as far as rows may go.
        if (_shape.PositionRows(long.MaxValue, out bool exact) is { } positions)
        {
            keep = keep is null ? positions : keep.Intersect(positions);
            positionsSelected = exact;
        }
        // Without a filter the first rows are those wanted: no more are read of it.
        if (_options.Filter is null && !_shape.Excludes(index)) keep = DatasetFiles.Wanted(keep, long.MaxValue, index == _start.File ? _start.Rows : 0, _options.MaxRows);
        DatasetShape.FileColumns columns = _shape.ColumnsOf(has, path, index);
        var (fileFilter, complete) = _shape.FileFilter(index, columns.Missing, columns.Dropped, has, positionsSelected);
        bool own = _dataset.Files[index].Defaults is not null && _shape.OwnDefaultsApply(index, has);
        var key = new PlanKey(head.SchemaBytes, head.Codec ?? "null", fileFilter, complete, _shape.Excludes(index));
        if (!own && _plans.TryGetValue(key, out FilePlan? known))
        {
            if (known.FilterAfter) Interlocked.Increment(ref _filteredAfter);
            return (known, keep, false);
        }
        FilePlan made = Make();
        if (own) return (made, keep, true);
        if (_plans.Count < MaxPlans && _plans.TryAdd(key, made)) return (made, keep, false);
        return (made, keep, true); // another thread made the shared one first, or too many shapes: this one is the file's own

        FilePlan Make()
        {
            // Files leaving rows out by key are filtered after converting, their keys read with them.
            bool after = FiltersExactly && _shape.FiltersAfter && !complete || _shape.Excludes(index);
            var (filter, filterExact) = Filter(after);
            if (FiltersExactly && _shape.FiltersAfter && !after && !filterExact)
            {
                after = true; // the file's filtering is not exact: decode what the dataset's filter needs, and filter after
                (filter, _) = Filter(after);
            }
            if (after) Interlocked.Increment(ref _filteredAfter);
            Schema chosen = Chosen(after);
            IReadOnlyList<string> decoded = filter is null ? [.. chosen.FieldsList.Select(f => f.Name)] : [.. filter.Decoded.FieldsList.Select(f => f.Name)];
            PreparedRead prepared;
            try
            {
                prepared = AvroReader.PrepareRenamed(writer, _ => file, decoded);
            }
            catch (Exception e) when (e is ArgumentException or AvroResolutionException)
            {
                throw new AvroFormatException($"{path}: {e.Message}", e);
            }
            Schema columnsOut = filter?.Selected ?? prepared.Schema;
            bool numbered = _shape.NumbersColumn is not null;
            Schema delivered = numbered ? new Schema([new Field(_shape.NumbersColumn, Int64Type.Default, nullable: false), .. columnsOut.FieldsList], null) : columnsOut;
            return new FilePlan(prepared, head.Codec ?? "null", filter, delivered, _shape.Conversions(delivered, after, path, index), after, numbered);

            (RowFilter? Filter, bool Exact) Filter(bool after) => _options.FilterRows && fileFilter is { } given ? FilterOver(after, given) : (null, true);

            // The file's columns the dataset selects (with the filter's when the dataset filters after converting).
            Schema Chosen(bool after)
            {
                IReadOnlyList<string> selected = columns.Lists[after ? 1 : 0].Columns;
                return new([.. file.FieldsList.Where(f => selected.Contains(f.Name))], null);
            }

            (RowFilter? Filter, bool Exact) FilterOver(bool after, ScalarExpr given)
            {
                try
                {
                    RowFilter made = RowFilter.Create(file, Chosen(after), given, out bool exact);
                    return (made, exact);
                }
                catch (ArgumentException e)
                {
                    throw new AvroFormatException($"{path}: {e.Message}", e);
                }
            }
        }
    }

    /// <summary>A file's columns under the dataset's names: matched by id, ignoring case, or as they are.</summary>
    private Schema Renamed(Schema file, string path)
    {
        if (_dataset.Ids is { } ids)
        {
            return ids.Rename(file)
                ?? throw new AvroFormatException($"{path}: the file has no field ids to match the schema's by: give the table's name mapping (AvroDatasetOptions.NameMapping).");
        }
        if (_dataset.Options.CaseInsensitiveNames)
            return ArrowNames.Respell(file, _dataset.FileSchema.FieldsList,
                (level, first, second, target) => new AvroFormatException(DatasetFiles.TwiceMessage(path, level, first, second, target)));
        return file;
    }

    /// <summary>
    /// What a unit gives the consumer: its batches (the dataset's, not yet numbered across the files), the records of
    /// its file up to its end, or its failure (delivered when the consumer reaches it). A file with no unit gives none.
    /// </summary>
    private sealed class Output(int file, FilePlan? plan, List<RecordBatch?> batches, long rowsThrough, Exception? failure = null) : IDisposable
    {
        public int File => file;

        public FilePlan? Plan => plan;

        public List<RecordBatch?> Batches => batches;

        /// <summary>The records of the file before the unit's end (the file's rows, for a file only counted).</summary>
        public long RowsThrough => rowsThrough;

        public Exception? Failure => failure;

        public void Dispose()
        {
            foreach (RecordBatch? batch in batches) batch?.Dispose();
            batches.Clear();
        }
    }

    // ---- the window -----------------------------------------------------------------------------------------------

    /// <summary>
    /// A file the window reads: its source, header, plan and the rows it keeps; its units found as it is read, front to
    /// back, their bytes kept until decoded. A file only counted (left out while a row index is asked) has no unit.
    /// </summary>
    private sealed class FileSlot(AvroDatasetReader owner, int index, IRandomAccess? source, AvroBlockUnits? units, FilePlan? plan, bool ownPlan,
        RowRanges? keep, long counted, RequestGate? gate) : UnitGroup(index)
    {
        private readonly object _lock = new();
        private readonly Dictionary<int, AvroUnit> _found = [];
        private int _foundCount;
        private bool _over = units is null;
        private Exception? _failure;

        public FilePlan? Plan => plan;

        public RowRanges? Keep => keep;

        /// <summary>The records of a file only counted.</summary>
        public long Counted => counted;

        public override (int Found, bool Over) Progress
        {
            get
            {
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
            lock (_lock) return _found.TryGetValue(unit, out AvroUnit? found) ? Math.Max(1, found.Length) : owner._options.UnitBytes;
        }

        /// <summary>Finds units up to <paramref name="units"/> (read front to back: one after the other), kept for decoding.</summary>
        public override ValueTask FindAsync(int units, bool async, CancellationToken cancellationToken)
        {
            if (!async) return FindAsync(units, gate?.EnterAsync(Index, async: false, cancellationToken) ?? default, async: false, cancellationToken);
            ValueTask<RequestGate.Lease> entering = gate is null ? default : gate.EnterAsync(Index, cancellationToken); // in order, under the window's lock
            return new ValueTask(Task.Run(() => FindAsync(units, entering, async: true, cancellationToken).AsTask(), CancellationToken.None));
        }

        private async ValueTask FindAsync(int wanted, ValueTask<RequestGate.Lease> entering, bool async, CancellationToken cancellationToken)
        {
            try
            {
                using RequestGate.Lease lease = await entering.ConfigureAwait(false);
                while (true)
                {
                    lock (_lock)
                    {
                        // (Behind the last row kept nothing is read; where rows are numbered across the files, the file's are counted to its end.)
                        if (!_over && keep is not null && !owner._indexed && units!.Rows >= keep.End) _over = true;
                        if (_over || _foundCount >= wanted) return;
                    }
                    AvroUnit? unit = await AvroDataset.Named(owner.PathOf(Index), plan!.Counts && units!.Hops ? units.NextCountAsync(async, cancellationToken) : units!.NextAsync(async, cancellationToken)).ConfigureAwait(false);
                    lock (_lock)
                    {
                        if (unit is null) _over = true;
                        else _found[_foundCount++] = unit;
                    }
                }
            }
            catch (Exception e)
            {
                lock (_lock)
                {
                    _failure = e;
                    _over = true;
                }
            }
        }

        /// <summary>The bytes of a unit found (handed over: taken once).</summary>
        public AvroUnit? Take(int unit)
        {
            lock (_lock) return _found.Remove(unit, out AvroUnit? found) ? found : null;
        }

        protected override void Free()
        {
            lock (_lock)
            {
                foreach (AvroUnit unit in _found.Values) unit.Dispose();
                _found.Clear();
            }
            if (ownPlan) plan?.Dispose();
            if (source is not null)
            {
                owner._dataset.Versions.Note(Index, source); // the version read (a store learns it reading)
                DatasetFiles.Close(source);
            }
        }
    }

    /// <summary>
    /// The dataset's files for the window: opened and planned on the thread pool, their units decoded there; requests
    /// (opens, reads) go through one gate, the lower files first.
    /// </summary>
    private sealed class Units(AvroDatasetReader owner, RequestGate? gate) : IUnitSource<FileSlot, Output>
    {
        private int _nextFile = owner._start.File;

        public bool GroupsLeft
        {
            get
            {
                while (_nextFile < owner._dataset.Files.Count && !owner.Needed(_nextFile)) _nextFile++;
                return _nextFile < owner._dataset.Files.Count;
            }
        }

        /// <summary>The next file to read, past those a filter over partition columns leaves out.</summary>
        public int? NextGroup()
        {
            for (; _nextFile < owner._dataset.Files.Count; _nextFile++)
            {
                if (owner.Needed(_nextFile)) return _nextFile++;
            }
            return null;
        }

        public ValueTask<FileSlot> Plan(int index, bool async, CancellationToken token)
        {
            // Blocking, the open's place is asked for as it runs; asynchronously here, in file order (the gate lets
            // waiting requests in by order).
            if (!async) return OpenAsync(index, gate?.EnterAsync(index, async: false, token) ?? default, async: false, token);
            ValueTask<RequestGate.Lease> entering = gate is null ? default : gate.EnterAsync(index, token);
            return new ValueTask<FileSlot>(Task.Run(() => OpenAsync(index, entering, async: true, token).AsTask(), CancellationToken.None));
        }

        private async ValueTask<FileSlot> OpenAsync(int index, ValueTask<RequestGate.Lease> entering, bool async, CancellationToken token)
        {
            IRandomAccess? source = null;
            try
            {
                AvroDatasetFile file = owner._dataset.Files[index];
                AvroFileHead head;
                using (RequestGate.Lease lease = await entering.ConfigureAwait(false))
                {
                    source = await DatasetFiles.OpenAsync(owner._dataset.Store, file, owner._dataset.Versions, index, token).ConfigureAwait(false);
                    head = await AvroDataset.Named(file.Path, AvroFileHead.ReadAsync(source, async, token)).ConfigureAwait(false);
                }
                var units = new AvroBlockUnits(source, head, owner._options.UnitBytes);
                if (!owner._read[index])
                {
                    // Only counted, for the row index.
                    long rows;
                    using (RequestGate.Lease lease = gate is null ? default : await gate.EnterAsync(index, async, token).ConfigureAwait(false))
                        rows = await AvroDataset.Named(file.Path, units.CountAsync(async, token)).ConfigureAwait(false);
                    owner._dataset.Versions.Note(index, source);
                    await DatasetFiles.CloseAsync(source, async).ConfigureAwait(false);
                    return new FileSlot(owner, index, null, null, null, false, null, rows, gate);
                }
                var (plan, keep, own) = owner.Plan(head, index);
                try
                {
                    // The blocks before the first row kept.
                    if (keep is [var (first, _), ..] && first > 0 && units.Hops) await AvroDataset.Named(file.Path, units.PassAsync(first, long.MaxValue, async, token)).ConfigureAwait(false);
                }
                catch
                {
                    if (own) plan.Dispose();
                    throw;
                }
                return new FileSlot(owner, index, source, units, plan, own, keep, 0, gate);
            }
            catch
            {
                if (source is not null) await DatasetFiles.CloseAsync(source, async).ConfigureAwait(false);
                throw;
            }
        }

        public ValueTask<Output> Start(FileSlot slot, int unit, bool last, bool async, CancellationToken token) =>
            async ? new ValueTask<Output>(Task.Run(() => Read(slot, unit), token)) : ValueTask.FromResult(Read(slot, unit));

        public Output Empty(FileSlot slot) => new(slot.Index, slot.Plan, [], slot.Counted);

        public bool Keeps(Output output) => false;

        // The batches of a unit whose rows are only counted: they have their lengths, and the columns that are the file's own.
        private void Count(FileSlot slot, AvroUnit unit, List<RecordBatch?> batches)
        {
            FilePlan plan = slot.Plan!;
            for (long left = slot.Keep?.CountWithin(unit.FirstRow, unit.Rows) ?? unit.Rows; left > 0; left -= Math.Min(left, MostCounted))
            {
                batches.Add(owner._shape.Convert(new RecordBatch(plan.Delivered, [], (int)Math.Min(left, MostCounted)), plan.Converted, filterAfter: false, slot.Index));
            }
        }

        /// <summary>The most rows of a batch of rows only counted.</summary>
        private const int MostCounted = 1 << 20;

        /// <summary>Decodes a unit found into the dataset's batches; its errors name the file (and come as the unit's failure).</summary>
        private Output Read(FileSlot slot, int index)
        {
            AvroUnit? unit = slot.Take(index);
            if (unit is null) return new Output(slot.Index, slot.Plan, [], 0);
            FilePlan plan = slot.Plan!;
            List<RecordBatch?> batches = [];
            long through = unit.FirstRow + unit.Rows;
            AvroBlockDecoder decoder = plan.Rent();
            List<(RecordBatch Batch, IArrowArray? Numbers)> decoded = [];
            int next = 0; // the decoded batches before it are handed on (delivered, converted, or let go by them)
            try
            {
                if (plan.Counts && unit.Length == 0) Count(slot, unit, batches);
                else decoded = AvroUnitDecoding.Decode(unit, decoder, slot.Keep, plan.Numbered, owner._options.BatchSize);
                for (; next < decoded.Count; next++)
                {
                    var (raw, numbers) = decoded[next];
                    RecordBatch? delivered = AvroUnitDecoding.Deliver(raw, numbers, plan.Filter, plan.Delivered);
                    if (delivered is not null) batches.Add(owner._shape.Convert(delivered, plan.Converted, plan.FilterAfter, slot.Index));
                }
                plan.Return(decoder);
                return new Output(slot.Index, plan, batches, through);
            }
            catch (Exception e)
            {
                decoder.Dispose(); // its builders may hold a partial row
                foreach (RecordBatch? batch in batches) batch?.Dispose();
                // The decoded batches not handed on yet (the one that failed was its handlers').
                for (int k = next + 1; k < decoded.Count; k++)
                {
                    decoded[k].Batch.Dispose();
                    decoded[k].Numbers?.Dispose();
                }
                Exception named = e is AvroFormatException f ? AvroDataset.InFile(owner.PathOf(slot.Index), f) : e;
                return new Output(slot.Index, plan, [], through, named);
            }
            finally
            {
                unit.Dispose();
            }
        }
    }
}
