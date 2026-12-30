using Kaminari.Sazanami.Data.Generated;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.IO.Writing;
using Kaminari.Seseragi.Files.Parquet.Encryption;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Thrift;
using Kaminari.Seseragi.Files.Parquet.Writing;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// Writes Arrow record batches as a Parquet file: flat and nested columns (structs, lists of every layout, maps,
/// run-end encoded and dictionary-encoded nested values; not unions), each row group
/// buffered in memory until it is full (<see cref="ParquetWriteOptions.RowGroupRows"/>, <see cref="ParquetWriteOptions.RowGroupBytes"/>)
/// and then written column chunk by column chunk; the footer on <see cref="Complete"/>. Values Parquet cannot hold
/// exactly are refused with <see cref="NotSupportedException"/>, never changed; types it cannot say (time zone
/// names, durations, seconds, dictionaries, large and view types) come back through the stored Arrow schema.
/// </summary>
public sealed class ParquetWriter : IAsyncDisposable, IDisposable
{
    private static ReadOnlySpan<byte> Magic => ParquetMagic.Plain;
    private readonly Stream _stream;
    private readonly ParquetWriteOptions _options;
    private readonly bool _leaveOpen;
    private readonly BatchOwnership _ownership;
    private readonly SchemaElement[] _elements;
    private readonly ColumnPlan[] _plans;
    private ColumnWriter[] _columns;   // the open row group's column writers (with the caller owning the batches)
    private Shredder?[] _shredders;
    // The order the columns start in when they write side by side (the caller owning the batches): the slowest first,
    // by their time a row measured in the runs before (halved at each run, the new run's added), so the column that
    // takes longest does not start last when the threads are fewer than the columns (a tail every run, a thread at work
    // alone). Index order until measured. The order changes no byte: each column writes its own pages.
    private readonly int[] _startOrder;
    private readonly double[] _ticksPerRow;
    private readonly long[] _runTicks; // a run's ticks by column, each written by the thread that ran it
    // The shredders CheckBatch validates nested columns with when row groups are encoded side by side: those of the
    // sets may be encoding meanwhile, and a validation walk shares a shredder's state (made on first need).
    private Shredder?[]? _validators;
    private readonly FooterBuilder _footer = new(); // the row groups laid out, as the footer and page indexes will hold them
    private readonly List<(int Chunk, NativeBufferWriter Bitset)> _bloomFilters = []; // native, freed once written
    private readonly KeyValue[]? _keyValues;
    private readonly FileEncryptor? _encryptor; // Parquet modular encryption: this file's id, keys and AAD
    private readonly string[] _paths;          // the leaves' dot-separated paths (an encrypted file names its columns by them)
    private int _groupsStarted;                // row groups flushed or opened: the next one's ordinal (an encrypted column's pages are sealed for it)
    private readonly WorkBudget _budget;
    private readonly PageSettings[] _columnSettings;
    // The last row group's bytes, written while the next one is encoded: asynchronously (an asynchronous caller), or by
    // a helper of the pool or else whoever waits for them (a blocking caller); with the row groups being sealed, as work
    // of _behind, so a blocking caller never waits for a worker of the pool to be free.
    private Task _writing = Task.CompletedTask;
    private Work? _written;
    private readonly WorkGroup _behind = new();
    private readonly Queue<(Work<FinishedChunk[]> Sealing, long Rows, long Bound)> _sealed = new(); // finished on _behind, laid out in order

    // With the writer owning the batches and more than one thread, row groups are encoded side by side, each by a set
    // of column writers of its own, from the batches themselves; laid out and written in order. With the caller owning
    // them and more than one thread, a full row group's set is sealed instead: finished (its last pages compressed, its
    // dictionary page, indexes) by a task while the next row group fills another set; laid out in order the same way.
    private readonly ConcurrentStack<(ColumnWriter[] Columns, Shredder?[] Shredders)> _spares = new();
    private readonly Queue<(OpenGroup Group, long Rows, long Bytes)> _encoding = new();
    // A row group is encoded by work items (a helper of the pool within the budget, else whoever waits for it, blocking
    // or asynchronous): a lane per column, each encoding its column's segments in order (EncodeLane). Null: the row
    // groups are not encoded side by side.
    private readonly WorkGroup? _lanes;
    private long _encodingBytes; // the logical Arrow bytes of the row groups being encoded
    private long _laidOutLogicalBytes, _laidOutChunkBytes; // of the row groups encoded from batches and laid out: their compression ratio
    private OpenGroup? _openGroup;             // the open row group, being encoded as its rows come (the writer owning the batches)
    private long _backlog;                     // the logical bytes of the rows handed to encoders and not encoded yet
    private long _lastGroupBytes;              // the logical bytes of the last row group closed (the next one's guess)
    private readonly SemaphoreSlim _progress = new(0); // released by encoders as rows are encoded (the backlog went down)
    private long _openBytes;                   // their batches' logical Arrow bytes
    private long _rowGroupRows, _totalRows;
    private bool _started, _completed, _faulted, _aborted, _disposed;
    private ParquetFooter? _footerHeld; // once completed: the footer, its bytes in native memory (until taken or disposed)
    private FloatingBounds?[]? _exact; // the exact bounds of the FLOAT and DOUBLE leaves so far, by column (see ParquetFooter.Exact)
    private byte[]? _footerBytes;       // once disposed with the footer neither taken nor parsed: its Thrift bytes
    private bool _footerTaken;
    private ParquetMetadata? _metadata;
    private readonly SortingKeys? _sorting;       // the order every row group declares
    private readonly OrderCheck? _orderCheck;     // checks the rows follow it (VerifySortingColumns)
    private readonly RowEdges? _edges;            // the first and the last row's keys, where the whole file is in that order and may tell them

    private ParquetWriter(Stream stream, WritePlan plan, bool leaveOpen, BatchOwnership ownership)
    {
        BatchWriters.Check(ownership);
        _leaveOpen = leaveOpen;
        _ownership = ownership;
        ParquetWriteOptions options = plan.Options;
        _stream = stream;
        _options = options;
        Schema = plan.Schema;
        _budget = plan.Budget;
        _elements = plan.Elements;
        _plans = plan.Columns;
        _columnSettings = plan.Settings;
        _keyValues = plan.KeyValues;
        _sorting = plan.Sorting;
        if (_sorting is not null && options.VerifySortingColumns) _orderCheck = new OrderCheck(_sorting.Order);
        _paths = [.. _plans.Select(p => string.Join('.', p.Path))];
        if (options.Encryption is { } encryption)
        {
            _encryptor = FileEncryptor.Create(encryption, _paths);
            _footer.EnableEncryption();
        }
        // (A key column of an encrypted file tells no value outside of its own pages.)
        if (_sorting is not null && options.SortsTheFile && _encryptor is null) _edges = RowEdges.Of(_sorting, Schema);
        (_columns, _shredders) = NewColumns();
        _startOrder = [.. Enumerable.Range(0, _plans.Length)];
        _ticksPerRow = new double[_plans.Length];
        _runTicks = new long[_plans.Length];
        if (ownership == BatchOwnership.Writer && options.MaxDegreeOfParallelism > 1)
        {
            _lanes = new WorkGroup(_budget);
            _spares.Push((_columns, _shredders));
        }
    }

    /// <summary>
    /// What a writer derives from its schema and options before the first row (validated as <see cref="ParquetWriter.Create(System.IO.Stream, Apache.Arrow.Schema, ParquetWriteOptions, bool, BatchOwnership)"/>
    /// validates them): one plan serves every file a sink writes with that schema and options, which share their
    /// <see cref="ParquetWriteOptions.SharedBudget"/>.
    /// </summary>
    internal sealed class WritePlan
    {
        private WritePlan(Apache.Arrow.Schema schema, ParquetWriteOptions options)
        {
            options.Validate();
            if (options.TimestampUnit == TimeUnit.Second)
                throw new ArgumentException("Parquet stores no timestamps in seconds: TimestampUnit must be milliseconds, microseconds or nanoseconds.", nameof(options));
            if (options.TimeOfDayUnit is TimeUnit.Second or TimeUnit.Millisecond)
                throw new ArgumentException("TimeOfDayUnit is the unit of 64-bit times of day: microseconds or nanoseconds.", nameof(options));
            if (schema.FieldsList.Count == 0) throw new ArgumentException("A Parquet file needs at least one column.", nameof(schema));
            Schema = schema;
            Options = options;
            var (elements, plans) = WriteSchema.Plan(schema, options);
            var settings = new PageSettings(options.Compression.ParquetCodec, options.Compression.ParquetLevel, options.DataPageVersion,
                options.DataPageBytes, options.DataPageRows, options.Dictionary, options.DictionaryPageBytes, options.Statistics,
                options.StatisticsTruncateLength, options.WriteChecksums, options.PageIndex, options.SizeStatistics,
                Budget: Budget = options.SharedBudget ?? new WorkBudget(options.MaxDegreeOfParallelism))
            {
                // With more than one thread, data pages are compressed by whichever thread of the budget is free first
                // (tests: by none of the pool's helpers, or each by its column's writer at once).
                Pages = Budget.Max <= 1 || options.PageTiming == ParquetPageTiming.AtOnce ? null
                    : new WorkGroup(options.PageTiming == ParquetPageTiming.AtDrain ? new WorkBudget(0) : Budget),
                Jobs = options.PageJobs ?? PageJobPool.Shared,
            };
            Elements = [new SchemaElement { Name = "schema", NumChildren = schema.FieldsList.Count }, .. elements];
            Columns = plans;
            Sorting = SortingKeys.Of(schema, Elements, options);
            ParquetColumnOptions?[] columns = ColumnSettings.Resolve(plans, options.Columns);
            Settings = [.. columns.Select(column => column is not null
                ? settings with { Dictionary = column.Dictionary ?? options.Dictionary, Encoding = column.Encoding, Bloom = column.BloomFilter }
                : settings)];
            List<KeyValue> keyValues = [];
            if (options.StoreArrowSchema)
                keyValues.Add(new KeyValue(Parquet.Schema.ArrowMapping.ArrowSchemaKey, Convert.ToBase64String(ArrowSchemaMessage(StoredSchema(schema, options.MapColumns)))));
            if (options.Metadata is { } metadata) keyValues.AddRange(metadata.Where(static kv => kv.Key != FileOrderMark.Key).Select(kv => new KeyValue(kv.Key, kv.Value)));
            KeyValues = keyValues.Count > 0 ? [.. keyValues] : null;
        }

        /// <summary>The plan of files of <paramref name="schema"/> written with <paramref name="options"/>.</summary>
        public static WritePlan Create(Apache.Arrow.Schema schema, ParquetWriteOptions options)
        {
            ArgumentNullException.ThrowIfNull(schema);
            ArgumentNullException.ThrowIfNull(options);
            return new(schema, options);
        }

        public Apache.Arrow.Schema Schema { get; }
        public ParquetWriteOptions Options { get; }
        /// <summary>The options' shared budget, or the plan's own (one file at a time then).</summary>
        public WorkBudget Budget { get; }
        /// <summary>The Parquet schema, its root first.</summary>
        public SchemaElement[] Elements { get; }
        public ColumnPlan[] Columns { get; }
        /// <summary>The page settings of each leaf column.</summary>
        public PageSettings[] Settings { get; }
        public KeyValue[]? KeyValues { get; }
        /// <summary>The sort order every row group declares; null for none.</summary>
        public SortingKeys? Sorting { get; }
    }

    /// <summary>A set of column writers (and the shredders of nested columns): one row group being encoded.</summary>
    private (ColumnWriter[] Columns, Shredder?[] Shredders) NewColumns()
    {
        ColumnWriter[] columns = [.. _plans.Select((p, c) => p.Leaf.CreateWriter(_columnSettings[c]))];
        if (_encryptor is { } encryptor)
        {
            for (int c = 0; c < columns.Length; c++)
            {
                if (encryptor.Encrypts(_paths[c])) columns[c].UseEncryption(encryptor, _paths[c], c);
            }
        }
        lock (_allColumns) _allColumns.AddRange(columns);
        return (columns, NewShredders());
    }

    /// <summary>A shredder for each nested column (null for the others), freed with the writer.</summary>
    private Shredder?[] NewShredders()
    {
        Shredder?[] shredders = [.. _plans.Select(p => p.Steps is null ? null : new Shredder(p.Steps))];
        lock (_allColumns)
        {
            foreach (Shredder? shredder in shredders)
            {
                if (shredder is not null) _allColumns.Add(shredder);
            }
        }
        return shredders;
    }

    /// <summary>Every column writer and shredder made (their native buffers are freed when the writer is disposed).</summary>
    private readonly List<IDisposable> _allColumns = [];

    /// <summary>Frees the column writers' and shredders' native buffers, once nothing encodes or writes any more.</summary>
    private void FreeColumns()
    {
        lock (_allColumns)
        {
            foreach (IDisposable column in _allColumns) column.Dispose();
            _allColumns.Clear();
        }
        FreeBloomFilters();
        _footer.Dispose();
        _orderCheck?.Dispose();
        _edges?.Dispose();
    }

    /// <summary>Frees the bitsets of the Bloom filters taken from the chunks laid out (written, or the file given up).</summary>
    private void FreeBloomFilters()
    {
        foreach (var (_, bitset) in _bloomFilters) bitset.Dispose();
        _bloomFilters.Clear();
    }

    /// <summary>The Arrow schema the batches must have.</summary>
    public Apache.Arrow.Schema Schema { get; }

    /// <summary>
    /// The bytes of the file so far (the row groups closed, and the footer once completed; with more than one thread,
    /// the last few row groups closed by <see cref="Write(RecordBatch)"/> may still be on their way to the stream until
    /// later ones close, <see cref="EndRowGroup"/> is called or the file completes).
    /// </summary>
    public long BytesWritten { get; private set; }

    /// <summary>
    /// About how many bytes the row groups not in <see cref="BytesWritten"/> yet will take: the open one (its pages so
    /// far, the open ones as plainly encoded) and, with more than one thread, those closed and still being finished
    /// (exactly: waits for them). With <see cref="BatchOwnership.Writer"/> and more than one thread,
    /// also those still being encoded: exactly once encoded, else (and the open one) their batches' logical Arrow bytes scaled by
    /// the ratio the row groups laid out so far compressed to (unscaled before the first). So BytesWritten +
    /// PendingBytes is what the file would take now, which a caller splitting files by size can go by.
    /// </summary>
    public long PendingBytes
    {
        get
        {
            if (_lanes is null)
            {
                long sealedBytes = 0;
                foreach (var (sealing, _, _) in _sealed) sealedBytes += _behind.Join(sealing).Sum(c => c.CompressedSize);
                return sealedBytes + _columns.Sum(c => c.BufferedBytes);
            }
            double ratio = _laidOutLogicalBytes > 0 ? (double)_laidOutChunkBytes / _laidOutLogicalBytes : 1;
            double pending = _openBytes * ratio;
            foreach (var (group, _, bytes) in _encoding)
            {
                Task<FinishedChunk[]> encoding = group.Encoding;
                pending += encoding.IsCompletedSuccessfully ? encoding.Result.Sum(c => c.CompressedSize) : bytes * ratio;
            }
            return (long)pending;
        }
    }

    /// <summary>
    /// At least what the row groups not in <see cref="BytesWritten"/> yet take, with the caller owning the batches,
    /// known without waiting for pages being compressed (those count at their largest compressed size): for holding
    /// many writers' buffered bytes under a budget.
    /// </summary>
    internal long PendingBytesBound
    {
        get
        {
            long bytes = 0;
            foreach (ColumnWriter column in _columns) bytes += column.BufferedBytesBound;
            foreach (var (sealing, _, bound) in _sealed)
            {
                if (!sealing.IsDone || sealing.Failure is not null)
                {
                    bytes += bound;
                    continue;
                }
                foreach (FinishedChunk chunk in sealing.Result) bytes += chunk.CompressedSize;
            }
            return bytes;
        }
    }

    /// <summary>The native bytes the open row group's column writers keep as scratch (see <see cref="TrimScratch"/>).</summary>
    internal long ScratchBytes
    {
        get
        {
            long bytes = 0;
            foreach (ColumnWriter column in _columns) bytes += column.ScratchBytes;
            return bytes;
        }
    }

    /// <summary>
    /// Returns the column writers' scratch memory to the pool, between row groups (after <see cref="EndRowGroup"/>):
    /// for a writer that stays open long with little to write (one per partition), at the cost of growing it again.
    /// </summary>
    /// <exception cref="InvalidOperationException">A row group is open.</exception>
    internal void TrimScratch()
    {
        if (_rowGroupRows != 0) throw new InvalidOperationException("A row group is open.");
        foreach (ColumnWriter column in _columns) column.Trim();
    }

    /// <summary>
    /// The rows of a batch the columns take at once, in parallel; the row group's size is checked after each segment
    /// (segments depend on the rows alone, never on the threads, so neither do the file's bytes).
    /// </summary>
    private const int SegmentRows = 16_384;

    /// <summary>Whether the open row group reached RowGroupBytes: decided on the pages' exact sizes, waited for only near the limit.</summary>
    private bool RowGroupFull()
    {
        // Loops, not LINQ: called after every write (a sink's partitions write a few rows at a time).
        long bound = 0, buffered = 0;
        foreach (ColumnWriter column in _columns) bound += column.BufferedBytesBound;
        if (bound < _options.RowGroupBytes) return false;
        foreach (ColumnWriter column in _columns) buffered += column.BufferedBytes;
        return buffered >= _options.RowGroupBytes;
    }

    /// <summary>
    /// Runs <paramref name="work"/> for every column, in parallel when the budget allows and the work is worth it; the
    /// first column's exception (in column order, as one thread would meet it) is rethrown.
    /// </summary>
    private void ForEachColumn(Action<int> work, bool parallel)
    {
        if (!Serial(parallel))
        {
            ForEachColumnSideBySide(work);
            return;
        }
        using WorkBudget.Holding held = _budget.Hold();
        for (int c = 0; c < _columns.Length; c++) work(c);
    }

    /// <summary>Whether work on every column runs on this thread (not worth it in parallel, or no budget for it).</summary>
    private bool Serial(bool parallel) => !parallel || _budget.Max == 1 || _columns.Length == 1;

    /// <summary>
    /// <see cref="ForEachColumn"/>'s parallel half, a method of its own: its closure is allocated only when it runs (the
    /// compiler allocates a method's closure on entry).
    /// </summary>
    private void ForEachColumnSideBySide(Action<int> work)
    {
        var errors = new Exception?[_columns.Length];
        WorkGroup.For(0, _columns.Length, _budget.Max, c =>
        {
            // Held, not entered: a thread of the budget waiting for a page helps with others uncounted again.
            using WorkBudget.Holding held = _budget.Hold();
            try
            {
                work(c);
            }
            catch (Exception e)
            {
                errors[c] = e;
            }
        });
        if (errors.FirstOrDefault(e => e is not null) is { } first) ExceptionDispatchInfo.Throw(first);
    }

    /// <summary>The footer written, once the file is complete.</summary>
    /// <exception cref="InvalidOperationException">The file is not complete yet.</exception>
    public ParquetMetadata Metadata => _metadata ??= _footerHeld is { } held ? held.Metadata
        : _footerBytes is { } footer ? ParquetMetadata.FromThrift(FileMetaData.Parse(footer))
        : _footerTaken ? throw new InvalidOperationException("The footer of the Parquet file was handed over.")
        : throw new InvalidOperationException("The Parquet file is not complete yet: its footer is written by Complete.");

    /// <summary>
    /// Hands the footer over once the file is complete: its Thrift bytes in native memory, the taker's to dispose (a
    /// sink reads its files' statistics from them without parsing).
    /// </summary>
    internal ParquetFooter TakeFooter()
    {
        ParquetFooter footer = _footerHeld ?? throw new InvalidOperationException("The Parquet file is not complete, or its footer was handed over.");
        _footerHeld = null;
        _footerTaken = true;
        return footer;
    }

    /// <summary>Creates a writer over a stream. Nothing is written before the first row group closes (or the file completes).</summary>
    /// <param name="stream">The stream written to.</param>
    /// <param name="schema">The columns of the batches.</param>
    /// <param name="options">How the file is written; null: as the options are by default.</param>
    /// <param name="leaveOpen">Whether the stream stays open once the writer is disposed.</param>
    /// <param name="ownership">
    /// Who owns the batches, a choice of speed or memory. <see cref="BatchOwnership.Caller"/>: each batch is encoded before
    /// Write returns, its columns side by side; the least memory. <see cref="BatchOwnership.Writer"/>, on more than one
    /// thread: row groups are encoded side by side, straight from the batches handed over: faster where a batch's columns
    /// alone keep few threads busy (measured up to twice as fast), for some hundreds of MiB more.
    /// </param>
    public static ParquetWriter Create(Stream stream, Apache.Arrow.Schema schema, ParquetWriteOptions? options = null, bool leaveOpen = false,
        BatchOwnership ownership = BatchOwnership.Caller)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(schema);
        if (!stream.CanWrite) throw new ArgumentException("The stream is not writable.", nameof(stream));
        return new(stream, WritePlan.Create(schema, options ?? new()), leaveOpen, ownership);
    }

    /// <summary>
    /// Creates a writer into a buffer writer: an array or native buffer writer, a pipe (flushed once a mebibyte is written and on completion, so writing waits while its reader is behind; never completed here). Nothing is written before the first row group closes (or the
    /// file completes).
    /// </summary>
    /// <param name="output">The output written to.</param>
    /// <param name="schema">The columns of the batches.</param>
    /// <param name="options">How the file is written; null: as the options are by default.</param>
    /// <param name="ownership">
    /// Who owns the batches, a choice of speed or memory. <see cref="BatchOwnership.Caller"/>: each batch is encoded before
    /// Write returns, its columns side by side; the least memory. <see cref="BatchOwnership.Writer"/>, on more than one
    /// thread: row groups are encoded side by side, straight from the batches handed over: faster where a batch's columns
    /// alone keep few threads busy (measured up to twice as fast), for some hundreds of MiB more.
    /// </param>
    public static ParquetWriter Create(IBufferWriter<byte> output, Apache.Arrow.Schema schema, ParquetWriteOptions? options = null,
        BatchOwnership ownership = BatchOwnership.Caller) =>
        Create(BufferWriterStream.Over(output), schema, options, ownership: ownership);

    /// <summary>
    /// Creates a writer over a stream from a plan made beforehand (<see cref="WritePlan.Create"/>): the files a sink
    /// writes side by side share one. The stream stays open.
    /// </summary>
    internal static ParquetWriter Create(Stream stream, WritePlan plan, BatchOwnership ownership)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(plan);
        if (!stream.CanWrite) throw new ArgumentException("The stream is not writable.", nameof(stream));
        return new(stream, plan, leaveOpen: true, ownership);
    }

    /// <summary>Creates (or overwrites) a file.</summary>
    /// <param name="path">The file.</param>
    /// <param name="schema">The columns of the batches.</param>
    /// <param name="options">How the file is written; null: as the options are by default.</param>
    /// <param name="ownership">
    /// Who owns the batches, a choice of speed or memory. <see cref="BatchOwnership.Caller"/>: each batch is encoded before
    /// Write returns, its columns side by side; the least memory. <see cref="BatchOwnership.Writer"/>, on more than one
    /// thread: row groups are encoded side by side, straight from the batches handed over: faster where a batch's columns
    /// alone keep few threads busy (measured up to twice as fast), for some hundreds of MiB more.
    /// </param>
    public static ParquetWriter Create(string path, Apache.Arrow.Schema schema, ParquetWriteOptions? options = null,
        BatchOwnership ownership = BatchOwnership.Caller)
    {
        ArgumentNullException.ThrowIfNull(schema);
        var stream = OverwrittenFile.Open(path);
        try
        {
            return new(stream, WritePlan.Create(schema, options ?? new()), leaveOpen: false, ownership);
        }
        catch
        {
            stream.Dispose();
            throw;
        }
    }

    /// <summary>Writes all batches to a stream and completes the file. If writing fails, the stream holds a file without its footer.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static void Write(Stream stream, Apache.Arrow.Schema schema, IEnumerable<RecordBatch> batches, ParquetWriteOptions? options = null)
    {
        using var writer = Create(stream, schema, options, leaveOpen: true);
        writer.WriteAll(batches);
    }

    /// <summary>Writes all batches to a file and completes it. If writing fails, the partial file is deleted.</summary>
    /// <remarks>The batches stay the caller's: release what a reader reads as it is written with <see cref="RecordBatchSequences.DisposeEach(IEnumerable{RecordBatch})"/>.</remarks>
    public static void Write(string path, Apache.Arrow.Schema schema, IEnumerable<RecordBatch> batches, ParquetWriteOptions? options = null)
    {
        var writer = Create(path, schema, options);
        try
        {
            writer.WriteAll(batches);
        }
        catch
        {
            writer.Dispose();
            File.Delete(path);
            throw;
        }
        writer.Dispose();
    }

    /// <inheritdoc cref="Write(Stream, Apache.Arrow.Schema, IEnumerable{RecordBatch}, ParquetWriteOptions?)"/>
    public static async Task WriteAsync(Stream stream, Apache.Arrow.Schema schema, IAsyncEnumerable<RecordBatch> batches,
        ParquetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        var writer = Create(stream, schema, options, leaveOpen: true);
        await using var writerDisposal = writer.ConfigureAwait(false);
        await writer.WriteAllAsync(batches, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc cref="Write(string, Apache.Arrow.Schema, IEnumerable{RecordBatch}, ParquetWriteOptions?)"/>
    public static async Task WriteAsync(string path, Apache.Arrow.Schema schema, IAsyncEnumerable<RecordBatch> batches,
        ParquetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        var writer = Create(path, schema, options);
        try
        {
            await writer.WriteAllAsync(batches, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await writer.DisposeAsync().ConfigureAwait(false);
            File.Delete(path);
            throw;
        }
        await writer.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Writes rows of <typeparamref name="T"/> to a file and completes it (<see cref="ParquetWriter{T}"/>). If writing
    /// fails, the partial file is deleted.
    /// </summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IEnumerable<T> rows,
        ParquetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = ParquetWriter<T>.Create(path, options);
        try
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        catch
        {
            writer.Abort();
            writer.Dispose();
            File.Delete(path);
            throw;
        }
        writer.Dispose();
    }

    /// <summary>
    /// Writes rows of <typeparamref name="T"/> to a stream and completes the file (<see cref="ParquetWriter{T}"/>). If
    /// writing fails, the stream holds a file without its footer.
    /// </summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Stream stream, IEnumerable<T> rows,
        ParquetWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        using var writer = ParquetWriter<T>.Create(stream, options, leaveOpen: true);
        try
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        catch
        {
            writer.Abort();
            throw;
        }
    }

    /// <inheritdoc cref="WriteRows{T}(string, IEnumerable{T}, ParquetWriteOptions?)"/>
    public static async Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, IAsyncEnumerable<T> rows,
        ParquetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = ParquetWriter<T>.Create(path, options);
        try
        {
            await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
            await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            writer.Abort();
            await writer.DisposeAsync().ConfigureAwait(false);
            File.Delete(path);
            throw;
        }
        await writer.DisposeAsync().ConfigureAwait(false);
    }

    /// <inheritdoc cref="WriteRows{T}(Stream, IEnumerable{T}, ParquetWriteOptions?)"/>
    public static async Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Stream stream, IAsyncEnumerable<T> rows,
        ParquetWriteOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var writer = ParquetWriter<T>.Create(stream, options, leaveOpen: true);
        await using var writerDisposal = writer.ConfigureAwait(false);
        try
        {
            await writer.WriteRowsAsync(rows, cancellationToken).ConfigureAwait(false);
            await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            writer.Abort();
            throw;
        }
    }

    /// <summary>Writes all batches to a buffer writer and completes the file. If writing fails, the output holds a file without its footer.</summary>
    public static void Write(IBufferWriter<byte> output, Apache.Arrow.Schema schema, IEnumerable<RecordBatch> batches, ParquetWriteOptions? options = null) =>
        Write(BufferWriterStream.Over(output), schema, batches, options);

    /// <inheritdoc cref="Write(IBufferWriter{byte}, Apache.Arrow.Schema, IEnumerable{RecordBatch}, ParquetWriteOptions?)"/>
    public static Task WriteAsync(IBufferWriter<byte> output, Apache.Arrow.Schema schema, IAsyncEnumerable<RecordBatch> batches,
        ParquetWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        WriteAsync(BufferWriterStream.Over(output), schema, batches, options, cancellationToken);

    /// <summary>
    /// Writes rows of <typeparamref name="T"/> to a buffer writer and completes the file (<see cref="ParquetWriter{T}"/>).
    /// If writing fails, the output holds a file without its footer.
    /// </summary>
    public static void WriteRows<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IBufferWriter<byte> output, IEnumerable<T> rows,
        ParquetWriteOptions? options = null) =>
        WriteRows(BufferWriterStream.Over(output), rows, options);

    /// <inheritdoc cref="WriteRows{T}(IBufferWriter{byte}, IEnumerable{T}, ParquetWriteOptions?)"/>
    public static Task WriteRowsAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IBufferWriter<byte> output, IAsyncEnumerable<T> rows,
        ParquetWriteOptions? options = null, CancellationToken cancellationToken = default) =>
        WriteRowsAsync(BufferWriterStream.Over(output), rows, options, cancellationToken);

    private void WriteAll(IEnumerable<RecordBatch> batches)
    {
        try
        {
            foreach (RecordBatch batch in batches) Write(batch);
        }
        catch
        {
            Abort();
            throw;
        }
        Complete();
    }

    private async Task WriteAllAsync(IAsyncEnumerable<RecordBatch> batches, CancellationToken ct)
    {
        try
        {
            await foreach (RecordBatch batch in batches.WithCancellation(ct).ConfigureAwait(false))
                await WriteAsync(batch, ct).ConfigureAwait(false);
        }
        catch
        {
            Abort();
            throw;
        }
        await CompleteAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Adds a batch's rows. By default the batch is not kept: it may be disposed once this returns. With
    /// <see cref="BatchOwnership.Writer"/> the writer takes it (in every case, also when this fails) and disposes
    /// it once its rows are encoded, perhaps after this returns.
    /// </summary>
    public void Write(RecordBatch batch) => DualMode.Sync(WriteCoreAsync(batch, false, default));

    /// <summary>
    /// Writes rows <paramref name="start"/> .. +<paramref name="count"/> of a batch, as <see cref="Write(RecordBatch)"/>
    /// writes a slice of it, without slicing (a slice is an array object per column: a sink cutting batches into runs
    /// of many partitions made them by the hundred thousand). The caller owns the batch.
    /// </summary>
    internal void Write(RecordBatch batch, int start, int count)
    {
        ArgumentNullException.ThrowIfNull(batch);
        if (_ownership != BatchOwnership.Caller)
            throw new InvalidOperationException("Rows of a batch are written only when the caller owns the batches.");
        ArgumentOutOfRangeException.ThrowIfNegative(start);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(count, batch.Length - start);
        DualMode.Sync(WriteNowAsync(batch, start, count, false, default));
    }

    /// <inheritdoc cref="Write(RecordBatch)"/>
    public ValueTask WriteAsync(RecordBatch batch, CancellationToken cancellationToken = default) => WriteCoreAsync(batch, true, cancellationToken);

    /// <summary>
    /// Closes the open row group now (nothing happens when it holds no rows); its bytes, and those of the row groups
    /// before it, are written to the stream before this returns (a failure to write them surfaces here).
    /// </summary>
    public void EndRowGroup() => DualMode.Sync(EndRowGroupCoreAsync(false, default));

    /// <inheritdoc cref="EndRowGroup"/>
    public ValueTask EndRowGroupAsync(CancellationToken cancellationToken = default) => EndRowGroupCoreAsync(true, cancellationToken);

    /// <summary>Writes the last row group and the footer, and flushes the stream.</summary>
    public void Complete() => DualMode.Sync(CompleteCoreAsync(false, default));

    /// <inheritdoc cref="Complete"/>
    public ValueTask CompleteAsync(CancellationToken cancellationToken = default) => CompleteCoreAsync(true, cancellationToken);

    /// <summary>
    /// Gives the file up: <see cref="Dispose"/> then frees the writer without completing it (no last row group, no
    /// footer: the stream keeps what was written so far, and is closed unless it was to stay open).
    /// For a failure outside the writer, which it cannot see:
    /// <c>try { …; writer.Complete(); } catch { writer.Abort(); throw; }</c>. Writing or completing afterwards throws.
    /// Does no I/O and waits for nothing; repeating it, or calling it on a completed or disposed writer, does nothing.
    /// </summary>
    public void Abort()
    {
        if (!_completed && !_disposed) _aborted = true;
    }

    /// <summary>Whether rows can still be written (not completed, aborted, failed or disposed).</summary>
    internal bool IsWritable => !_completed && !_aborted && !_faulted && !_disposed;

    /// <summary>Whether the writer owns the batches given to it (<see cref="BatchOwnership.Writer"/>).</summary>
    internal bool Owns => _ownership == BatchOwnership.Writer;

    private void CheckWritable()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_completed) throw new InvalidOperationException("The Parquet writer has been completed.");
        if (_aborted) throw new InvalidOperationException("The Parquet writer was aborted; the file cannot be completed.");
        if (_faulted) throw new InvalidOperationException("The Parquet writer failed earlier; the file cannot be completed.");
    }

    private async ValueTask WriteCoreAsync(RecordBatch batch, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(batch);
        if (_ownership == BatchOwnership.Caller)
        {
            ct.ThrowIfCancellationRequested();
            await WriteNowAsync(batch, 0, batch.Length, useAsync, ct).ConfigureAwait(false);
            return;
        }
        var taken = new Taken(batch);
        try
        {
            ct.ThrowIfCancellationRequested(); // the batch taken all the same (let go below)
            // On one thread encoded at once, row groups cut as on several (by the rows' logical bytes).
            if (_lanes is null) await WriteNowAsync(batch, 0, batch.Length, useAsync, ct, logical: true).ConfigureAwait(false);
            else await WriteTakenAsync(taken, useAsync, ct).ConfigureAwait(false);
        }
        finally
        {
            taken.Done(); // this call's hold on it
        }
    }

    /// <summary>
    /// Encodes rows <paramref name="start"/> .. +<paramref name="count"/> of a batch before returning, segment by
    /// segment, the columns side by side: each column its segments of a run in turn (<see cref="RunRows"/>), the row
    /// group checked after the run. A row group is full by its encoded pages' bytes, checked after every segment as
    /// far as they might reach <see cref="ParquetWriteOptions.RowGroupBytes"/>, or with <paramref name="logical"/> (a
    /// batch the writer owns, on one thread) by its rows' logical Arrow bytes, counted as <see cref="WriteTakenAsync"/>
    /// counts them: the file is the same whatever the threads.
    /// </summary>
    private async ValueTask WriteNowAsync(RecordBatch batch, int start, int count, bool useAsync, CancellationToken ct, bool logical = false)
    {
        CheckWritable();
        CheckBatch(batch, start, count);
        _edges?.Add(batch, start, count);
        try
        {
            CheckRun? checking = null;
            try
            {
                checking = BeginCheck(batch, start, count, null); // awaited before this returns: the batch is the caller's after that
                long bytes = logical ? ArrowSizes.LogicalBytes(batch) : 0;
                int offset = start, end = start + count;
                Probe? probe = null;
                while (offset < end)
                {
                    int left = (int)Math.Min(end - offset, _options.RowGroupRows - _rowGroupRows), take = Math.Min(left, SegmentRows);
                    bool parallel = !Serial((long)take * _columns.Length >= 4096);
                    if (parallel && !logical) take = RunRows(batch, offset, left);
                    if (GrowthProbe is not null && !logical) probe ??= new Probe(this, offset);
                    WriteColumns(batch, offset, take, parallel);
                    _rowGroupRows += take;
                    offset += take;
                    probe?.Check(batch, offset);
                    if (logical) _openBytes += bytes * take / batch.Length;
                    if (_rowGroupRows >= _options.RowGroupRows || (logical ? _openBytes >= _options.RowGroupBytes : RowGroupFull()))
                    {
                        await FlushRowGroupAsync(useAsync, ct).ConfigureAwait(false);
                        probe = null;
                    }
                }
            }
            finally
            {
                await EndCheckAsync(checking, batch, start, count, useAsync).ConfigureAwait(false);
            }
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    /// <summary>
    /// Adds rows of a batch to every column's writer: side by side when the rows are many (<paramref name="parallel"/>,
    /// a run of segments, each column's in turn); a few rows (a sink's partitions write some at a time, a segment at
    /// most) on this thread without a closure or delegate.
    /// </summary>
    private void WriteColumns(RecordBatch batch, int at, int take, bool parallel)
    {
        if (parallel)
        {
            WriteColumnsSideBySide(batch, at, take);
            return;
        }
        using WorkBudget.Holding held = _budget.Hold();
        for (int c = 0; c < _columns.Length; c++) WriteColumn(_columns[c], _shredders[c], batch.Column(_plans[c].Field), at, take);
    }

    /// <summary>
    /// <see cref="WriteColumns"/>'s parallel half, apart (its closures are allocated only here): each column writes the
    /// run's segments in turn, a call each (pages are cut as one thread cuts them), the columns started slowest first
    /// (<see cref="_startOrder"/>, ordered again after the run); after a failure a column writes no more, and the first
    /// failure in segment, then column order (what one thread would meet first) is rethrown.
    /// </summary>
    private void WriteColumnsSideBySide(RecordBatch batch, int at, int take)
    {
        if (take > SegmentRows) RunsSideBySide++;
        var failures = new (int Segment, Exception Error)?[_columns.Length];
        WorkGroup.For(0, _columns.Length, _budget.Max, i =>
        {
            int c = _startOrder[i];
            using WorkBudget.Holding held = _budget.Hold();
            IArrowArray array = batch.Column(_plans[c].Field);
            int segment = 0;
            long started = Stopwatch.GetTimestamp();
            try
            {
                for (int from = at, end = at + take; from < end; from += SegmentRows, segment++)
                    WriteColumn(_columns[c], _shredders[c], array, from, Math.Min(SegmentRows, end - from));
            }
            catch (Exception e)
            {
                failures[c] = (segment, e);
            }
            long ticks = Stopwatch.GetTimestamp() - started;
            _runTicks[c] = ColumnRan is { } ran ? ran(i, c, ticks) : ticks;
        });
        (int Segment, Exception Error)? first = null;
        foreach (var failure in failures)
        {
            if (failure is { } f && (first is not { } seen || f.Segment < seen.Segment)) first = f;
        }
        if (first is { } met) ExceptionDispatchInfo.Throw(met.Error);
        for (int c = 0; c < _ticksPerRow.Length; c++)
        {
            double perRow = (double)_runTicks[c] / take;
            _ticksPerRow[c] = _ticksPerRow[c] == 0 ? perRow : (_ticksPerRow[c] + perRow) / 2;
        }
        _startOrder.AsSpan().Sort(new SlowestFirst(_ticksPerRow));
    }

    /// <summary>Orders columns by their time a row, the slowest first; the same times by column.</summary>
    private readonly struct SlowestFirst(double[] ticksPerRow) : IComparer<int>
    {
        public int Compare(int a, int b) => ticksPerRow[b].CompareTo(ticksPerRow[a]) is var order and not 0 ? order : a.CompareTo(b);
    }

    /// <summary>
    /// For tests: called after each column's part of a side-by-side write with its place in the start order, the column
    /// and the ticks it took; returns the ticks to count (a test sets the columns' times).
    /// </summary>
    internal Func<int, int, long, long>? ColumnRan { get; set; }

    /// <summary>The order the columns start in when they next write side by side (for tests).</summary>
    internal int[] StartOrder => [.. _startOrder];

    /// <summary>The runs of more than one segment written side by side (for tests: the path ran).</summary>
    internal int RunsSideBySide { get; private set; }

    /// <summary>The data pages queued to be compressed in the plan's page group (for tests: the group is used).</summary>
    internal int PagesQueued => _columnSettings[0].Pages?.Forked ?? 0;

    /// <summary>
    /// The rows from <paramref name="offset"/> (at most <paramref name="rows"/>, whole segments but the last) the
    /// columns encode side by side before the row group is checked: one segment, and the next ones while the row
    /// group's bytes cannot reach <see cref="ParquetWriteOptions.RowGroupBytes"/> at the end of any segment of the run
    /// but its last (its chunks' bound now, with what the rows may add: <see cref="ColumnWriter.GrowthBound"/>). So a
    /// row group that fills up ends where one thread, checking after every segment, ends it.
    /// </summary>
    private int RunRows(RecordBatch batch, int offset, int rows)
    {
        int run = Math.Min(rows, SegmentRows);
        if (run == rows) return run;
        long room = _options.RowGroupBytes;
        foreach (ColumnWriter column in _columns) room -= column.BufferedBytesBound;
        _runSums ??= new long[4 * _columns.Length];
        StartMeasure(_runSums);
        for (int measured = 0; run < rows; run += Math.Min(SegmentRows, rows - run))
        {
            long growth = 0;
            for (int c = 0; c < _columns.Length && growth >= 0; c++)
            {
                Span<long> sum = _runSums.AsSpan(4 * c, 4);
                growth = Measure(c, batch, offset + measured, run - measured, sum) ? growth + _columns[c].GrowthBound(sum[0], sum[1], sum[2], sum[3]) : -1;
            }
            measured = run;
            if (growth < 0 || growth >= room) break;
        }
        return run;
    }

    private long[]? _runSums;        // RunRows' measure of the rows so far: rows, values, levels, plain bytes by column
    private ColumnGrowth[]? _growth; // by column: its rows measured

    /// <summary>Starts a measure of every column's rows (rows, values, levels and plain bytes by column) from its open page.</summary>
    private void StartMeasure(Span<long> sums)
    {
        for (int c = 0; c < _columns.Length; c++)
        {
            var (rows, values, levels, plain) = _columns[c].OpenPageSize;
            sums[4 * c] = rows;
            sums[4 * c + 1] = values;
            sums[4 * c + 2] = levels;
            sums[4 * c + 3] = plain;
        }
    }

    /// <summary>Adds rows <paramref name="at"/> .. +<paramref name="take"/> of column <paramref name="c"/> to its measure (false: its rows are not measured).</summary>
    private bool Measure(int c, RecordBatch batch, int at, int take, Span<long> sum)
    {
        _growth ??= [.. _plans.Select((plan, k) => new ColumnGrowth(plan.Steps, _columns[k].PlainWidth))];
        if (!_growth[c].Measure(batch.Column(_plans[c].Field), at, take, out long values, out long levels, out long plain)) return false;
        sum[0] += take;
        sum[1] += values;
        sum[2] += levels;
        sum[3] += plain;
        return true;
    }

    /// <summary>
    /// For tests: called after every segment written (a run of the batch's rows since the row group or the batch
    /// started), for every column measured, with its chunk's bytes as <see cref="RunRows"/> bounds them and as they
    /// are (column, bound, bytes): the bound must hold for each (the row group's is their sum).
    /// </summary>
    internal Action<int, long, long>? GrowthProbe { get; set; }

    /// <summary><see cref="GrowthProbe"/>'s measure from a row of a batch on (the chunks' bounds and open pages there, the rows since).</summary>
    private sealed class Probe
    {
        private readonly ParquetWriter _writer;
        private readonly long[] _bounds;
        private readonly long[] _sums;
        private readonly bool[] _measured;
        private int _to;

        public Probe(ParquetWriter writer, int from)
        {
            _writer = writer;
            _bounds = [.. writer._columns.Select(static column => column.BufferedBytesBound)];
            _sums = new long[4 * writer._columns.Length];
            writer.StartMeasure(_sums);
            _measured = [.. writer._columns.Select(static _ => true)];
            _to = from;
        }

        public void Check(RecordBatch batch, int to)
        {
            for (int c = 0; c < _writer._columns.Length; c++)
            {
                Span<long> sum = _sums.AsSpan(4 * c, 4);
                if (!_measured[c] || !(_measured[c] = _writer.Measure(c, batch, _to, to - _to, sum))) continue;
                ColumnWriter column = _writer._columns[c];
                _writer.GrowthProbe!(c, _bounds[c] + column.GrowthBound(sum[0], sum[1], sum[2], sum[3]), column.BufferedBytes);
            }
            _to = to;
        }
    }

    /// <summary>Adds rows of a column to its writer; nested columns are shredded in steps, keeping the level buffers small.</summary>
    private static void WriteColumn(ColumnWriter column, Shredder? shredder, IArrowArray array, int at, int take)
    {
        if (shredder is null)
        {
            column.Write(array, at, take);
            return;
        }
        for (int step = 0; step < take; step += 1024)
        {
            int n = Math.Min(1024, take - step);
            shredder.Shred(array, at + step, n);
            column.Write(shredder.Def, shredder.Rep, shredder.Leaf, shredder.Indices, shredder.First);
        }
    }

    /// <summary>A batch the writer owns: disposed once nothing reads it (the Write call, and each row group encoding some of its rows).</summary>
    private sealed class Taken(RecordBatch batch)
    {
        private int _readers = 1;

        public RecordBatch Batch => batch;

        public void Read() => Interlocked.Increment(ref _readers);

        public void Done()
        {
            if (Interlocked.Decrement(ref _readers) == 0) batch.Dispose();
        }
    }

    /// <summary>
    /// Rows of a batch in a row group (cut as <see cref="WriteNowAsync"/> cuts them: the file's bytes are the same), and
    /// their share of the batch's logical Arrow bytes.
    /// </summary>
    private readonly record struct Segment(Taken Batch, int Offset, int Rows, long Bytes);

    /// <summary>
    /// The open row group: its set of column writers, encoding its segments as they come (a lane per column,
    /// <see cref="EncodeLane"/>), each segment's batch let go once every column has encoded it.
    /// </summary>
    private sealed class OpenGroup((ColumnWriter[] Columns, Shredder?[] Shredders) set, int ordinal)
    {
        public (ColumnWriter[] Columns, Shredder?[] Shredders) Set { get; } = set;

        /// <summary>The row group's ordinal in the file: row groups are laid out in the order they open.</summary>
        public int Ordinal { get; } = ordinal;

        /// <summary>The group's chunks once its last lane ends, or its failure.</summary>
        public Task<FinishedChunk[]> Encoding => Finished.Task;

        /// <summary>Set when the file is given up: the segments still to come are let go, not encoded.</summary>
        public volatile bool Abandoned;

        public readonly List<QueuedSegment> Queued = []; // under lock (this): the segments handed over, in order
        public bool Closed;                               // under lock (this)
        public readonly Lane[] Lanes = [.. Enumerable.Range(0, set.Columns.Length).Select(_ => new Lane())];
        public int LanesLeft = set.Columns.Length;        // the lanes not finished yet
        public readonly FinishedChunk[] Chunks = new FinishedChunk[set.Columns.Length];
        public (long Segment, int Column, Exception Error)? Failure; // under lock (this): the first in segment, then column order
        public readonly TaskCompletionSource<FinishedChunk[]> Finished = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Hands a segment to the group's encoder.</summary>
        public void Add(Segment segment, ParquetWriter writer)
        {
            lock (this) Queued.Add(new QueuedSegment(segment, Lanes.Length));
            writer.LanesBehind(this);
        }

        /// <summary>No more segments come: the encoder finishes the group once they are encoded.</summary>
        public void Close(ParquetWriter writer)
        {
            lock (this) Closed = true;
            writer.LanesBehind(this);
        }

        /// <summary>Whether a lane has a segment to encode or its column to finish.</summary>
        public bool HasWork(Lane lane)
        {
            lock (this) return !lane.Done && (lane.Next < Queued.Count || Closed);
        }
    }

    /// <summary>A segment handed to a row group's lanes: its batch let go once every column has encoded it.</summary>
    private sealed class QueuedSegment(Segment segment, int columns)
    {
        public readonly Segment Segment = segment;
        public int Remaining = columns;
    }

    /// <summary>A column's lane of a row group: encoded by whoever holds <see cref="Lock"/>.</summary>
    private sealed class Lane
    {
        public readonly object Lock = new();
        public int Next;            // under the group's lock: the next segment to encode
        public bool Done;           // under the group's lock: its column finished (or given up)
        public int Wanted, Queued;  // an item asked for, an item queued
    }

    /// <summary>The row groups encoded at once at most, the open one included (each holding its column writers' pages).</summary>
    internal int MaxRowGroupsInFlight => Math.Max(2, _options.MaxDegreeOfParallelism / 2);

    /// <summary>
    /// The row groups sealed and not laid out yet, at most, with the caller owning the batches (each holding its
    /// compressed pages and a set of column writers; finishing one takes far less than filling the next).
    /// </summary>
    internal const int MaxSealedRowGroups = 1;

    /// <summary>The most row groups that were being encoded at once (for tests).</summary>
    internal int PeakRowGroupsInFlight { get; private set; }

    /// <summary>The most logical bytes handed to encoders and not encoded yet at once (for tests).</summary>
    internal long PeakBacklogBytes { get; private set; }

    /// <summary>The asynchronous waits on lanes that did not complete at once: woken by a lane, not polled (for tests).</summary>
    internal int AsyncLaneWaits { get; private set; }

    /// <summary>
    /// Adds a batch the writer owns to the open row group, segment by segment: each goes to the group's encoder at once
    /// (once the rows waiting for encoders stay within <see cref="ParquetWriteOptions.InFlightBytes"/>); a row group full
    /// (by rows, or by its rows' logical Arrow bytes: known before encoding) is closed, the next one opens.
    /// </summary>
    private async ValueTask WriteTakenAsync(Taken taken, bool useAsync, CancellationToken ct)
    {
        RecordBatch batch = taken.Batch;
        CheckWritable();
        CheckBatch(batch, 0, batch.Length);
        _edges?.Add(batch, 0, batch.Length);
        try
        {
            CheckRun? checking = null;
            try
            {
                checking = BeginCheck(batch, 0, batch.Length, taken); // beside the encoders, which take the segments as they come
                long bytes = ArrowSizes.LogicalBytes(batch);
                int offset = 0;
                while (offset < batch.Length)
                {
                    int take = (int)Math.Min(batch.Length - offset, Math.Min(_options.RowGroupRows - _rowGroupRows, SegmentRows));
                    long share = bytes * take / batch.Length;
                    OpenGroup group = _openGroup ?? await OpenRowGroupAsync(useAsync, ct).ConfigureAwait(false);
                    // The rows waiting for encoders held within their bytes (one segment at least goes).
                    while (Volatile.Read(ref _backlog) > 0 && Volatile.Read(ref _backlog) + share > _options.InFlightBytes)
                    {
                        // The encoders at work release it; the lanes are driven by their waiters too, asynchronous
                        // ones included (a pump of theirs may find no thread of the budget). No lane with work is left
                        // without a thread once HelpEncode finds none to run, and no segment comes while this call
                        // waits: a wait with no timeout wakes.
                        if (HelpEncode()) continue;
                        if (useAsync)
                        {
                            Task progress = _progress.WaitAsync(ct);
                            if (!progress.IsCompleted) AsyncLaneWaits++;
                            await progress.ConfigureAwait(false);
                        }
                        else _progress.Wait(5, ct);
                    }
                    taken.Read();
                    PeakBacklogBytes = Math.Max(PeakBacklogBytes, Interlocked.Add(ref _backlog, share));
                    group.Add(new Segment(taken, offset, take, share), this);
                    _rowGroupRows += take;
                    _openBytes += share;
                    offset += take;
                    if (_rowGroupRows >= _options.RowGroupRows || _openBytes >= _options.RowGroupBytes) CloseRowGroup();
                }
            }
            finally
            {
                await EndCheckAsync(checking, batch, 0, batch.Length, useAsync).ConfigureAwait(false);
            }
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    /// <summary>A batch's order check run beside its encoding: whoever claims it checks.</summary>
    private sealed class CheckRun
    {
        private int _claimed;

        public Task Task { get; set; } = Task.CompletedTask;

        public bool Claim() => Interlocked.Exchange(ref _claimed, 1) == 0;
    }

    /// <summary>
    /// With <see cref="ParquetWriteOptions.VerifySortingColumns"/>: many rows and more than one thread, the order is
    /// checked beside the encoding, on a thread of its own (checking a column costs less than encoding it, so the check
    /// ends first; helpers of its own would compete with the encoders: measured slower) — the run to end with
    /// <see cref="EndCheckAsync"/>; else here and now (null). A batch the writer took (<paramref name="taken"/>) is held
    /// while it is checked.
    /// </summary>
    private CheckRun? BeginCheck(RecordBatch batch, int start, int count, Taken? taken)
    {
        if (_orderCheck is null) return null;
        if (_budget.Max == 1 || count < 2 * ArrowOrder.SegmentRows)
        {
            CheckOrder(batch, start, count);
            return null;
        }
        taken?.Read();
        var run = new CheckRun();
        run.Task = Task.Factory.StartNew(() =>
        {
            try
            {
                if (run.Claim()) CheckOrder(batch, start, count);
            }
            finally
            {
                taken?.Done();
            }
        }, CancellationToken.None, TaskCreationOptions.DenyChildAttach, _options.CheckScheduler ?? TaskScheduler.Default);
        return run;
    }

    /// <summary>
    /// Ends a check begun beside the encoding: this thread checks when no pool thread has started it (no wait on a task
    /// still queued), else waits for it; its failure (rows out of order) first, the rows' encoding given up with the file.
    /// </summary>
    private async ValueTask EndCheckAsync(CheckRun? run, RecordBatch batch, int start, int count, bool useAsync)
    {
        if (run is null) return;
        if (run.Claim())
        {
            CheckOrder(batch, start, count);
            return;
        }
        if (useAsync) await run.Task.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        else run.Task.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
        if (run.Task.IsFaulted) ExceptionDispatchInfo.Throw(run.Task.Exception!.InnerException!);
    }

    /// <summary>
    /// Opens a row group, once fewer than <see cref="MaxRowGroupsInFlight"/> are encoded with it (the oldest are laid out
    /// and written meanwhile): a set of column writers and its encoder, started.
    /// </summary>
    private async ValueTask<OpenGroup> OpenRowGroupAsync(bool useAsync, CancellationToken ct)
    {
        // As many as their state allows: the row groups closed and still encoding, with the one opening (taken to be as
        // large as the last), within InFlightBytes of their rows' logical bytes, two at least. Measured: without this
        // bound eight row groups encoded at once (memory up, 10M rows of eight columns 505 → 655 ms).
        while (_encoding.Count + 1 > MaxRowGroupsInFlight || _encoding.Count > 1 && _encodingBytes + _lastGroupBytes > _options.InFlightBytes)
            await WriteEncodedAsync(useAsync, ct).ConfigureAwait(false);
        var group = new OpenGroup(_spares.TryPop(out var spare) ? spare : NewColumns(), _groupsStarted++);
        Fills(group.Set.Columns, group.Ordinal);
        _openGroup = group;
        PeakRowGroupsInFlight = Math.Max(PeakRowGroupsInFlight, _encoding.Count + 1);
        return group;
    }

    /// <summary>Closes the open row group: no more rows come to its encoder, which finishes it; laid out in order later.</summary>
    private void CloseRowGroup()
    {
        if (_openGroup is not { } group) return;
        group.Close(this);
        _encoding.Enqueue((group, _rowGroupRows, _openBytes));
        _encodingBytes += _openBytes;
        _lastGroupBytes = _openBytes;
        _openGroup = null;
        _rowGroupRows = 0;
        _openBytes = 0;
    }

    // A row group's segments handed over: an item of _lanes queued for each lane, unless one is queued already (one
    // running looks once more before it ends). A helper of the pool runs it when the budget has a thread, else whoever
    // waits.
    private void LanesBehind(OpenGroup group)
    {
        for (int c = 0; c < group.Lanes.Length; c++)
        {
            Lane lane = group.Lanes[c];
            Interlocked.Exchange(ref lane.Wanted, 1);
            if (Interlocked.CompareExchange(ref lane.Queued, 1, 0) != 0) continue;
            int column = c;
            _lanes!.Fork(() =>
            {
                Volatile.Write(ref lane.Queued, 0);
                Interlocked.Exchange(ref lane.Wanted, 1);
                while (Volatile.Read(ref lane.Wanted) == 1 && Monitor.TryEnter(lane.Lock))
                {
                    try
                    {
                        Volatile.Write(ref lane.Wanted, 0);
                        EncodeLane(group, column);
                    }
                    finally
                    {
                        Monitor.Exit(lane.Lock);
                    }
                    Interlocked.MemoryBarrier();
                }
            });
        }
    }

    // By the holder of the lane's lock: the column's segments queued, encoded in order (a column depends only on its own
    // segments before: no lane waits for another), then, once the group is closed, the column finished. A segment's
    // batch is let go once every column has encoded it. After a failure the segments after it are let go unencoded;
    // the first failure in segment, then column order fails the group.
    private void EncodeLane(OpenGroup group, int c)
    {
        Lane lane = group.Lanes[c];
        while (true)
        {
            QueuedSegment segment;
            long index;
            lock (group)
            {
                if (lane.Done) return;
                if (lane.Next < group.Queued.Count)
                {
                    index = lane.Next++;
                    segment = group.Queued[(int)index];
                }
                else if (group.Closed)
                {
                    lane.Done = true;
                    break;
                }
                else return;
            }
            try
            {
                bool skip;
                lock (group) skip = group.Abandoned || group.Failure is { } failed && failed.Segment < index;
                if (!skip)
                {
                    Segment rows = segment.Segment;
                    WriteColumn(group.Set.Columns[c], group.Set.Shredders[c], rows.Batch.Batch.Column(_plans[c].Field), rows.Offset, rows.Rows);
                }
            }
            catch (Exception e)
            {
                Fail(group, index, c, e);
            }
            if (Interlocked.Decrement(ref segment.Remaining) == 0)
            {
                try
                {
                    segment.Segment.Batch.Done();
                }
                catch (Exception e)
                {
                    Fail(group, index, c, e); // nothing thrown here: the lane goes on, its waiters are woken
                }
                Interlocked.Add(ref _backlog, -segment.Segment.Bytes);
                if (_progress.CurrentCount == 0) _progress.Release(); // a waiter rechecks the backlog (a spare release is harmless)
            }
        }
        bool finish;
        lock (group) finish = group.Failure is null && !group.Abandoned;
        if (finish)
        {
            try
            {
                group.Chunks[c] = group.Set.Columns[c].Finish();
            }
            catch (Exception e)
            {
                Fail(group, long.MaxValue, c, e);
            }
        }
        if (Interlocked.Decrement(ref group.LanesLeft) == 0) HandOver(group);

        static void Fail(OpenGroup group, long segment, int column, Exception e)
        {
            lock (group)
                if (group.Failure is not { } first || segment < first.Segment || segment == first.Segment && column < first.Column)
                    group.Failure = (segment, column, e);
        }
    }

    // The last lane's end: the group's chunks handed over (its column writers kept for another), or its failure. Never
    // throws: whatever fails here fails the group, so that its waiters always wake.
    private void HandOver(OpenGroup group)
    {
        (long, int, Exception Error)? failure;
        lock (group) failure = group.Failure;
        try
        {
            if (failure is null && !group.Abandoned)
            {
                foreach (ColumnWriter column in group.Set.Columns) column.Reset();
                _spares.Push(group.Set);
                group.Finished.SetResult(group.Chunks);
                return;
            }
        }
        catch (Exception e)
        {
            failure ??= (long.MaxValue, 0, e);
        }
        try
        {
            foreach (FinishedChunk chunk in group.Chunks)
            {
                if (chunk.Pages is not null) chunk.Release(); // chunks finished before the failure
            }
        }
        finally
        {
            if (failure is { } f)
            {
                group.Finished.TrySetException(f.Error);
                _ = group.Finished.Task.Exception; // observed: a writer given up may never look
            }
            else group.Finished.TrySetResult([]);
        }
    }

    // The group's lanes with work and no one at them, run here, counted within the budget (false: none).
    private bool HelpLanes(OpenGroup group)
    {
        bool ran = false;
        for (int c = 0; c < group.Lanes.Length; c++)
        {
            Lane lane = group.Lanes[c];
            if (!group.HasWork(lane) || !Monitor.TryEnter(lane.Lock)) continue;
            try
            {
                using WorkBudget.Holding held = _budget.Hold();
                EncodeLane(group, c);
                ran = true;
            }
            finally
            {
                Monitor.Exit(lane.Lock);
            }
        }
        return ran;
    }

    // A blocking call's wait for a row group's chunks: its lanes run here unless someone is at them, else waited for
    // (those are running).
    private FinishedChunk[] WaitEncoded(OpenGroup group)
    {
        Task<FinishedChunk[]> encoding = group.Encoding;
        while (!encoding.IsCompleted)
        {
            if (!HelpLanes(group)) ((IAsyncResult)encoding).AsyncWaitHandle.WaitOne(5); // set by the last lane
        }
        return encoding.GetAwaiter().GetResult();
    }

    // An asynchronous call's wait for a row group's chunks: its lanes run here as WaitEncoded runs them (a pump of
    // theirs may have found no thread of the budget: no one else would), then awaited, with no timeout: every lane with
    // work is at work by then, and no segment comes while this call waits.
    private async ValueTask<FinishedChunk[]> EncodedAsync(OpenGroup group)
    {
        Task<FinishedChunk[]> encoding = group.Encoding;
        while (!encoding.IsCompleted)
        {
            if (!HelpLanes(group)) break; // every lane with work is at work: no segment comes while this call waits
        }
        if (!encoding.IsCompleted) AsyncLaneWaits++;
        return await encoding.ConfigureAwait(false);
    }

    // A call waiting for the backlog to go down: the lanes of the oldest row groups with work and no one at them, run
    // here (false: every one is at work, or none has work).
    private bool HelpEncode()
    {
        foreach (var (group, _, _) in _encoding)
            if (HelpLanes(group)) return true;
        return _openGroup is { } open && HelpLanes(open);
    }

    /// <summary>Lays out and writes the oldest row group being encoded, once it is (its failure surfaces here).</summary>
    private async ValueTask WriteEncodedAsync(bool useAsync, CancellationToken ct)
    {
        FinishedChunk[] finished;
        long rows;
        if (_lanes is null)
        {
            // A sealed row group: finished by a helper, or here when none has started it.
            (Work<FinishedChunk[]> sealing, rows, _) = _sealed.Dequeue();
            finished = useAsync ? await _behind.JoinAsync(sealing).ConfigureAwait(false) : _behind.Join(sealing);
        }
        else
        {
            (OpenGroup group, rows, long bytes) = _encoding.Dequeue();
            _encodingBytes -= bytes;
            finished = useAsync ? await EncodedAsync(group).ConfigureAwait(false) : WaitEncoded(group);
            _laidOutLogicalBytes += bytes;
            _laidOutChunkBytes += finished.Sum(c => c.CompressedSize);
        }
        await LayOutAsync(finished, rows, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>The row groups closed and not laid out yet: being encoded, or sealed.</summary>
    private int RowGroupsInFlight => _lanes is null ? _sealed.Count : _encoding.Count;

    /// <summary>Closes the open row group and lays out every row group encoded or being encoded.</summary>
    private async ValueTask EndOpenRowGroupAsync(bool useAsync, CancellationToken ct)
    {
        if (_lanes is null) await FlushRowGroupAsync(useAsync, ct).ConfigureAwait(false);
        else CloseRowGroup();
        while (RowGroupsInFlight > 0) await WriteEncodedAsync(useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The last row group's bytes written: by a helper, by this thread when none has started (a blocking caller's write),
    /// or asynchronously; its failure thrown.
    /// </summary>
    private async ValueTask WrittenAsync(bool useAsync)
    {
        if (_written is { } written)
        {
            if (useAsync) await _behind.JoinAsync(written).ConfigureAwait(false);
            else _behind.Join(written);
        }
        await _writing.ConfigureAwait(false);
    }

    /// <summary>
    /// Lets go of the rows not written (a writer given up): the open row group's batches, the row groups being encoded
    /// or sealed (asynchronously awaited: no thread blocks on work another runs).
    /// </summary>
    private async ValueTask AbandonAsync(bool useAsync)
    {
        if (_openGroup is { } open)
        {
            // Its encoder lets the rows still to come go unencoded, and ends.
            open.Abandoned = true;
            open.Close(this);
            _encoding.Enqueue((open, 0, 0));
            _openGroup = null;
        }
        while (_encoding.TryDequeue(out var pending))
        {
            try
            {
                FinishedChunk[] chunks = useAsync ? await EncodedAsync(pending.Group).ConfigureAwait(false) : WaitEncoded(pending.Group);
                foreach (FinishedChunk chunk in chunks) chunk.Release();
            }
            catch (Exception)
            {
                // Its failure no longer matters: the file is given up.
            }
        }
        while (_sealed.TryDequeue(out var sealing))
        {
            // Finished all the same (here when no helper has started it): its column writers go back to the spares.
            try
            {
                FinishedChunk[] chunks = useAsync ? await _behind.JoinAsync(sealing.Sealing).ConfigureAwait(false) : _behind.Join(sealing.Sealing);
                foreach (FinishedChunk chunk in chunks) chunk.Release();
            }
            catch (Exception)
            {
                // Its failure no longer matters: the file is given up.
            }
        }
    }

    /// <summary>
    /// With <see cref="ParquetWriteOptions.VerifySortingColumns"/>, rows <paramref name="start"/> .. +<paramref name="count"/>
    /// follow the declared order after the rows before them (the caller fails the file when they do not).
    /// </summary>
    /// <exception cref="InvalidDataException">A row sorts before the one above it.</exception>
    /// <param name="batch">The batch.</param>
    /// <param name="start">Its first row to check.</param>
    /// <param name="count">The rows to check.</param>
    private void CheckOrder(RecordBatch batch, int start, int count)
    {
        if (_orderCheck is not { } check) return;
        SortingKeys sorting = _sorting!;
        long before = _totalRowsChecked;
        OrderColumn[] keys = _orderKeys ??= new OrderColumn[sorting.Columns.Length]; // one array for every call (a sink calls with a few rows at a time)
        for (int k = 0; k < keys.Length; k++) keys[k] = new OrderColumn(batch.Column(sorting.Columns[k].Column), sorting.Columns[k].Fields);
        if (!check.Check(keys, start, count, out OrderBreak broken))
        {
            SortKey key = sorting.Order[broken.Key];
            string order = $"{(key.Descending ? "descending" : "ascending")}, nulls {(key.NullsFirst ? "first" : "last")}";
            string tied = broken.Key == 0 ? "" : $" (the keys before it tie: {string.Join(", ", sorting.Names[..broken.Key].Select(n => $"'{n}'"))})";
            throw new InvalidDataException($"Row {before + broken.Row} sorts before the row above it by '{sorting.Names[broken.Key]}'{tied}: {broken.Value} after "
                                           + $"{broken.Previous}, while ParquetWriteOptions.SortingColumns declares '{sorting.Names[broken.Key]}' {order}. "
                                           + "Sort the rows first, or leave the key out of SortingColumns; the file was given up.");
        }
    }

    private OrderColumn[]? _orderKeys;

    /// <summary>The rows checked before the order check's last start (an explicit row group end): rows count from the file's first.</summary>
    private long _totalRowsChecked;

    private bool[]? _variants; // per top-level field: whether it holds a variant (at any depth)

    /// <summary>
    /// The batch fits the writer schema, and rows <paramref name="start"/> .. +<paramref name="count"/> its nullability
    /// and, in variant columns, the Variant shredding specification (<see cref="VariantColumns.CheckRows"/>).
    /// </summary>
    private void CheckBatch(RecordBatch batch, int start, int count)
    {
        int fields = Schema.FieldsList.Count;
        if (batch.ColumnCount != fields)
            throw new ArgumentException($"The batch has {batch.ColumnCount} columns; the writer schema has {fields}.", nameof(batch));
        for (int f = 0; f < fields; f++)
        {
            Field field = Schema.FieldsList[f];
            IArrowArray column = batch.Column(f);
            if (column.Length != batch.Length)
                throw new ArgumentException($"Column {f} ('{field.Name}') has {column.Length} rows; the batch has {batch.Length}.", nameof(batch));
            if (!ReferenceEquals(batch.Schema, Schema) && !ArrowTypes.SameType(field.DataType, column.Data.DataType))
                throw new ArgumentException($"Column {f} ('{field.Name}') is {column.Data.DataType.Name} in the batch but {field.DataType.Name} in the writer schema.", nameof(batch));
            if (Mismatch(field.DataType, column.Data, field.Name) is { } where)
                throw new ArgumentException($"The arrays of column {f} ('{field.Name}') do not have the types its type declares: {where}.", nameof(batch));
        }
        _variants ??= [.. Schema.FieldsList.Select(VariantColumns.Contains)];
        for (int f = 0; f < fields; f++)
        {
            if (!_variants[f] || count == 0) continue;
            IArrowArray column = batch.Column(f);
            IArrowArray rows = start == 0 && count == column.Length ? column : ArrowArrayFactory.Slice(column, start, count); // a view: not disposed
            try
            {
                VariantColumns.CheckRows(rows, Schema.FieldsList[f], Schema.FieldsList[f].Name);
            }
            catch (ArgumentException e)
            {
                throw new ArgumentException(e.Message, nameof(batch), e);
            }
        }
        // Side by side, the open set's shredders may be encoding a row group on another thread: validated with others.
        Shredder?[] validators = _lanes is null ? _shredders : _validators ??= NewShredders();
        for (int c = 0; c < _columns.Length; c++)
        {
            IArrowArray column = batch.Column(_plans[c].Field);
            if (validators[c] is { } shredder)
            {
                try
                {
                    shredder.Validate(column);
                }
                catch (ArgumentException e)
                {
                    throw new ArgumentException(e.Message, nameof(batch), e);
                }
            }
            else if (_plans[c].Leaf.Element.Repetition == FieldRepetition.Required && ArrowValues.NullCount(column) > 0)
            {
                for (int i = start; i < start + count; i++)
                {
                    if (ArrowValues.IsNull(column, i))
                        throw new ArgumentException($"Column '{_plans[c].Path[0]}' is not nullable but row {i} of the batch is null.", nameof(batch));
                }
            }
        }
    }

    /// <summary>
    /// Where the arrays under a nested array do not have the types its type declares (Apache.Arrow builds such arrays
    /// without a check), or null.
    /// </summary>
    private static string? Mismatch(IArrowType declared, ArrayData data, string where)
    {
        if (!ArrowTypes.SameType(declared, data.DataType)) return $"'{where}' is {data.DataType.Name}, not {declared.Name}";
        return declared switch
        {
            StructType st when data.Children.Length != st.Fields.Count => $"'{where}' has {data.Children.Length} child arrays for {st.Fields.Count} fields",
            StructType st => FieldsMismatch(st, data, where),
            ListType or LargeListType or FixedSizeListType or ListViewType or LargeListViewType when data.Children.Length != 1 => $"'{where}' has no item array",
            ListType l => Mismatch(l.ValueDataType, data.Children[0], where + "[]"),
            LargeListType l => Mismatch(l.ValueDataType, data.Children[0], where + "[]"),
            FixedSizeListType l => Mismatch(l.ValueDataType, data.Children[0], where + "[]"),
            ListViewType l => Mismatch(l.ValueDataType, data.Children[0], where + "[]"),
            LargeListViewType l => Mismatch(l.ValueDataType, data.Children[0], where + "[]"),
            MapType when data.Children.Length != 1 => $"'{where}' has no entries array",
            MapType m => Mismatch(m.KeyValueType, data.Children[0], where),
            RunEndEncodedType when data.Children.Length != 2 => $"'{where}' has no run ends and values arrays",
            RunEndEncodedType r => Mismatch(r.RunEndsDataType, data.Children[0], where + ".run_ends") ?? Mismatch(r.ValuesDataType, data.Children[1], where + ".values"),
            DictionaryType when data.Dictionary is null => $"'{where}' has no dictionary",
            DictionaryType d => Mismatch(d.ValueType, data.Dictionary, where + ".dictionary"),
            _ => null,
        };
    }

    /// <summary>
    /// The first mismatch among a struct's fields (a loop of its own: a lambda in <see cref="Mismatch"/> would make it
    /// allocate a closure on every call, every type).
    /// </summary>
    private static string? FieldsMismatch(StructType type, ArrayData data, string where)
    {
        for (int k = 0; k < type.Fields.Count; k++)
        {
            Field field = type.Fields[k];
            if (Mismatch(field.DataType, data.Children[k], $"{where}.{field.Name}") is { } mismatch) return mismatch;
        }
        return null;
    }

    private async ValueTask EndRowGroupCoreAsync(bool useAsync, CancellationToken ct)
    {
        CheckWritable();
        ct.ThrowIfCancellationRequested();
        if (_orderCheck is { } check)
        {
            // The declaration orders rows within a row group: the next one starts over.
            _totalRowsChecked += check.Rows;
            check.Restart();
        }
        try
        {
            await EndOpenRowGroupAsync(useAsync, ct).ConfigureAwait(false);
            await WrittenAsync(useAsync).ConfigureAwait(false); // written behind only when Write closes the group
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    private async ValueTask FlushRowGroupAsync(bool useAsync, CancellationToken ct)
    {
        if (_rowGroupRows == 0) return;
        long rows = _rowGroupRows;
        _groupsStarted++; // the row group flushed; the set filled next fills the next one
        _openBytes = 0; // the rows' logical bytes, counted when the writer owns the batches
        // Writers sharing a budget (one per partition, many open) do not seal: a second set of column writers each would
        // double what they hold.
        if (_budget.Max > 1 && _options.SharedBudget is null)
        {
            // Sealed: its column writers finish it on a task (the oldest sealed laid out first when too many are),
            // the next row group fills a spare set.
            while (_sealed.Count >= MaxSealedRowGroups) await WriteEncodedAsync(useAsync, ct).ConfigureAwait(false);
            var set = (_columns, _shredders);
            (_columns, _shredders) = _spares.TryPop(out var spare) ? spare : NewColumns();
            Fills(_columns, _groupsStarted);
            _rowGroupRows = 0;
            // Its bytes as far as known without waiting (the pages in flight at their largest), for PendingBytesBound.
            _sealed.Enqueue((_behind.Fork(() => Finish(set, spare: true)), rows, set._columns.Sum(c => c.BufferedBytesBound)));
            PeakRowGroupsInFlight = Math.Max(PeakRowGroupsInFlight, _sealed.Count);
            return;
        }
        FinishedChunk[] finished = Finish((_columns, _shredders), spare: false);
        Fills(_columns, _groupsStarted);
        _rowGroupRows = 0;
        await LayOutAsync(finished, rows, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Finishes every chunk of a set of column writers (last pages, dictionary pages, statistics, indexes) in parallel
    /// and readies the set for another row group (a sealed set goes back to the spares); on a failure the chunks
    /// finished are let go and the set is not used again.
    /// </summary>
    private FinishedChunk[] Finish((ColumnWriter[] Columns, Shredder?[] Shredders) set, bool spare)
    {
        var finished = new FinishedChunk[set.Columns.Length];
        try
        {
            ForEachColumn(c => finished[c] = set.Columns[c].Finish(), parallel: true);
            foreach (ColumnWriter column in set.Columns) column.Reset();
        }
        catch
        {
            foreach (FinishedChunk chunk in finished)
            {
                if (chunk.Pages is not null) chunk.Release();
            }
            throw;
        }
        if (spare) _spares.Push(set);
        return finished;
    }

    /// <summary>
    /// Lays a row group's finished chunks out after the row groups before it (in column order) and writes them: after
    /// the previous row group's bytes, by a task when threads are allowed. The chunks are released once written.
    /// </summary>
    private async ValueTask LayOutAsync(FinishedChunk[] finished, long rows, bool useAsync, CancellationToken ct)
    {
        // The chunks are this method's from here: until their bytes go to the write (which releases their pages), a
        // failure releases them (the Bloom filters the writer took already are freed with the writer's).
        int held = 0;
        long groupStart = 0, uncompressed = 0, compressed = 0;
        try
        {
            await StartAsync(useAsync, ct).ConfigureAwait(false);
            groupStart = BytesWritten;
            int ordinal = _footer.GroupCount;
            for (int c = 0; c < finished.Length; c++)
            {
                FinishedChunk chunk = finished[c];
                long start = BytesWritten;
                using ColumnEncryptor? encryptor = _encryptor?.ForChunk(_paths[c], ordinal, c);
                // Sealed in the order the row groups were flushed or opened, which is the order they are laid out in.
                if (encryptor is not null && chunk.SealedGroup != ordinal)
                    throw new InvalidOperationException($"An encrypted chunk sealed for row group {chunk.SealedGroup} was laid out as row group {ordinal}.");
                long size = chunk.CompressedSize;
                BytesWritten += size;
                SchemaElement element = _plans[c].Leaf.Element;
                var meta = new ColumnMetaData
                {
                    Type = element.Type!.Value,
                    Encodings = chunk.Encodings,
                    PathInSchema = _plans[c].Path,
                    Codec = _options.Compression.ParquetCodec,
                    NumValues = chunk.Values,
                    TotalUncompressedSize = chunk.UncompressedSize,
                    TotalCompressedSize = size,
                    DataPageOffset = start + chunk.DictionaryPage.Length,
                    DictionaryPageOffset = chunk.DictionaryPage.IsEmpty ? null : start,
                    Statistics = chunk.Statistics,
                    EncodingStats = chunk.EncodingStats,
                    SizeStatistics = chunk.SizeStatistics,
                    GeospatialStatistics = chunk.Geospatial,
                };
                int placed = _footer.AddChunk(start, meta, chunk, meta.DataPageOffset,
                    encryptor, _encryptor?.CryptoMetaData(_paths[c], _plans[c].Path), _encryptor?.SeparatesMetadata(_paths[c]) ?? false,
                    _encryptor?.PlaintextFooter ?? false);
                if (chunk.BloomFilter is { } bitset) _bloomFilters.Add((placed, bitset));
                held = c + 1;
                if (chunk.Exact is { } exact)
                {
                    _exact ??= new FloatingBounds?[finished.Length];
                    _exact[c] = _exact[c] is { } now ? now.Union(exact) : exact;
                }
                uncompressed += chunk.UncompressedSize;
                compressed += size;
            }
            await WrittenAsync(useAsync).ConfigureAwait(false); // one row group on its way at most
        }
        catch
        {
            for (int c = 0; c < finished.Length; c++)
            {
                finished[c].ReleasePages();
                if (c >= held) finished[c].BloomFilter?.Dispose();
            }
            throw;
        }
        if (_budget.Max == 1)
        {
            try
            {
                await WritePiecesAsync(finished, useAsync, ct).ConfigureAwait(false);
            }
            finally
            {
                foreach (FinishedChunk chunk in finished) chunk.ReleasePages(); // the Bloom filters are the writer's now
            }
        }
        else if (useAsync)
        {
            _written = null;
            // Not cancelled by this call's token: the call returns before its row group is written, which belongs to
            // the file from now on (a token cancelled later would leave the file without it).
            _writing = Task.Run(async () =>
            {
                try
                {
                    await WritePiecesAsync(finished, useAsync: true, CancellationToken.None).ConfigureAwait(false);
                }
                finally
                {
                    foreach (FinishedChunk chunk in finished) chunk.ReleasePages();
                }
            }, CancellationToken.None);
        }
        else
        {
            // Written blocking, by a helper or by whoever waits for it first (WrittenAsync).
            _writing = Task.CompletedTask;
            _written = _behind.Fork(() =>
            {
                try
                {
                    WritePiecesAsync(finished, useAsync: false, ct).GetAwaiter().GetResult(); // done when it returns: no await waits
                }
                finally
                {
                    foreach (FinishedChunk chunk in finished) chunk.ReleasePages();
                }
            });
        }
        _footer.AddGroup(uncompressed, rows, groupStart, compressed);
        _totalRows += rows;
    }

    /// <summary>
    /// Tells a set of column writers the ordinal of the row group they fill next: an encrypted column seals its pages
    /// for it as they are compressed (row groups are laid out in the order they are flushed or opened).
    /// </summary>
    private static void Fills(ColumnWriter[] columns, int ordinal)
    {
        foreach (ColumnWriter column in columns) column.RowGroup = ordinal;
    }

    /// <summary>
    /// Writes the Bloom filters after the row groups (each a header and its bitset, as pyarrow places them: together,
    /// so that a reader fetches them at once) and points the column chunks at them.
    /// </summary>
    private async ValueTask WriteBloomFiltersAsync(bool useAsync, CancellationToken ct)
    {
        var thrift = new ThriftCompactWriter();
        foreach (var (chunk, bitset) in _bloomFilters)
        {
            thrift.Clear();
            // Members by field id: algorithm BLOCK = 1, hash XXHASH = 1, compression UNCOMPRESSED = 1.
            new BloomFilterHeader(bitset.WrittenCount, 1, 1, 1).Write(thrift);
            int column = chunk % _columns.Length;
            ColumnEncryptor? encryptor = _encryptor?.ForChunk(_paths[column], chunk / _columns.Length, column);
            if (encryptor is not null)
            {
                // An encrypted chunk's filter: the header and the bitset, each a module (the bitset's in native memory).
                byte[] header;
                int bitsLength = encryptor.ModuleLength(ParquetModule.BloomFilterBitset, bitset.WrittenCount);
                var bits = new NativeByteBuffer(bitsLength, pooled: true);
                try
                {
                    using (encryptor)
                    {
                        header = encryptor.Encrypt(ParquetModule.BloomFilterHeader, -1, thrift.WrittenSpan);
                        encryptor.Encrypt(ParquetModule.BloomFilterBitset, -1, bitset.WrittenSpan, bits.Span[..bitsLength]);
                    }
                    _footer.PlaceBloomFilter(chunk, BytesWritten, header.Length + bitsLength);
                    await WriteBytesAsync(header, useAsync, ct).ConfigureAwait(false);
                    await WriteBytesAsync(bits.Memory[..bitsLength], useAsync, ct).ConfigureAwait(false);
                }
                finally
                {
                    bits.Release();
                }
                continue;
            }
            _footer.PlaceBloomFilter(chunk, BytesWritten, thrift.WrittenSpan.Length + bitset.WrittenCount);
            await WriteBytesAsync(thrift.WrittenMemory, useAsync, ct).ConfigureAwait(false); // written before the next Clear
            await WriteBytesAsync(bitset.WrittenMemory, useAsync, ct).ConfigureAwait(false);
        }
        FreeBloomFilters();
    }

    /// <summary>
    /// Writes the page indexes after the row groups (every column index, then every offset index, as parquet-mr and
    /// Arrow place them) and points the column chunks at them.
    /// </summary>
    private async ValueTask WritePageIndexesAsync(bool useAsync, CancellationToken ct)
    {
        await WriteBytesAsync(_footer.PlaceColumnIndexes(BytesWritten), useAsync, ct).ConfigureAwait(false);
        await WriteBytesAsync(_footer.PlaceOffsetIndexes(BytesWritten), useAsync, ct).ConfigureAwait(false);
    }

    private async ValueTask StartAsync(bool useAsync, CancellationToken ct)
    {
        if (_started) return;
        _started = true;
        // An encrypted footer: PARE at both ends.
        await WriteBytesAsync(_encryptor is { PlaintextFooter: false } ? ParquetMagic.Encrypted.ToArray() : Magic.ToArray(), useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes the chunks' pages (laid out beforehand: <see cref="BytesWritten"/> already counts them), small ones gathered
    /// into one write, large ones as they are.
    /// </summary>
    private async Task WritePiecesAsync(FinishedChunk[] chunks, bool useAsync, CancellationToken ct)
    {
        const int Gather = 1 << 16;
        var staging = new NativeByteBuffer(Gather, pooled: true);
        try
        {
            int staged = 0;
            // The chunks in order, each its dictionary page, then its data pages (a piece each: header and body).
            foreach (FinishedChunk chunk in chunks)
            {
                for (int p = -1; p < chunk.Pages.Length; p++)
                {
                    ReadOnlyMemory<byte> piece = p < 0 ? chunk.DictionaryPage : chunk.Pages[p].Stored;
                    if (staged + piece.Length > Gather && staged > 0)
                    {
                        await RawWriteAsync(staging.Memory[..staged], useAsync, ct).ConfigureAwait(false);
                        staged = 0;
                    }
                    if (piece.Length >= Gather) await RawWriteAsync(piece, useAsync, ct).ConfigureAwait(false);
                    else
                    {
                        piece.Span.CopyTo(staging.Span[staged..]);
                        staged += piece.Length;
                    }
                }
            }
            if (staged > 0) await RawWriteAsync(staging.Memory[..staged], useAsync, ct).ConfigureAwait(false);
        }
        finally
        {
            staging.Release();
        }
    }

    private async ValueTask WriteBytesAsync(ReadOnlyMemory<byte> bytes, bool useAsync, CancellationToken ct)
    {
        await RawWriteAsync(bytes, useAsync, ct).ConfigureAwait(false);
        BytesWritten += bytes.Length;
    }

    private async ValueTask RawWriteAsync(ReadOnlyMemory<byte> bytes, bool useAsync, CancellationToken ct)
    {
        if (bytes.IsEmpty) return;
        if (useAsync) await _stream.WriteAsync(bytes, ct).ConfigureAwait(false);
        else _stream.Write(bytes.Span);
    }

    private async ValueTask CompleteCoreAsync(bool useAsync, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_completed) return;
        if (_aborted) throw new InvalidOperationException("The Parquet writer was aborted; the file cannot be completed.");
        if (_faulted) throw new InvalidOperationException("The Parquet writer failed earlier; the file cannot be completed.");
        ct.ThrowIfCancellationRequested();
        try
        {
            await EndOpenRowGroupAsync(useAsync, ct).ConfigureAwait(false);
            await StartAsync(useAsync, ct).ConfigureAwait(false);
            await WrittenAsync(useAsync).ConfigureAwait(false);
            await WriteBloomFiltersAsync(useAsync, ct).ConfigureAwait(false);
            await WritePageIndexesAsync(useAsync, ct).ConfigureAwait(false);
            // The footer's bytes go to native memory (the scratch is copied out before any await).
            ThriftCompactWriter thrift = ThriftCompactWriter.ThreadScratch();
            FileEncryptor? encryptor = _encryptor;
            _footer.WriteFooter(thrift, _elements, _totalRows, _columns.Length, _sorting is not null && _options.SortsTheFile && _totalRows > 0 ? [.. _keyValues ?? [], FileOrderMark.Of(_totalRows, _edges)] : _keyValues, CreatedBy, _sorting?.Thrift,
                encryptor is { PlaintextFooter: true } ? encryptor.Algorithm : null,
                encryptor is null ? null : (g, c) => encryptor.ForChunk(_paths[c], g, c));
            // An encrypted file's plaintext footer is signed (PAR1), an encrypted one follows its crypto metadata (PARE).
            ParquetFooter footer = encryptor is null
                ? ParquetFooter.Of(thrift.WrittenSpan)
                : ParquetFooter.Encrypted(thrift.WrittenSpan, encryptor.StoredFooterLength(thrift.WrittenSpan.Length), encryptor.WriteStoredFooter,
                    encryptor.PlaintextFooter ? ParquetMagic.Plain : ParquetMagic.Encrypted);
            footer.Exact = _exact;
            try
            {
                await WriteBytesAsync(footer.FileTail, useAsync, ct).ConfigureAwait(false);
                if (useAsync) await _stream.FlushAsync(ct).ConfigureAwait(false);
                else _stream.Flush();
            }
            catch
            {
                footer.Dispose();
                throw;
            }
            _completed = true;
            _footerHeld = footer; // parsed when Metadata is first asked for
            _footer.Dispose();
        }
        catch
        {
            _faulted = true;
            throw;
        }
    }

    /// <summary>The writer's name in <c>created_by</c>.</summary>
    internal const string Application = "seseragi";

    /// <summary>The writer's name and version, as readers parse it (<c>app version x.y.z</c>).</summary>
    private static readonly string CreatedBy = $"{Application} version {typeof(ParquetWriter).Assembly.GetName().Version?.ToString(3) ?? "0.0.0"}";

    /// <summary>
    /// The Arrow schema stored with the file: the columns written as MAP groups (<see cref="ParquetWriteOptions.MapColumns"/>,
    /// lists of key / value structs) as Arrow maps, so the stored schema says what the file holds.
    /// </summary>
    private static Apache.Arrow.Schema StoredSchema(Apache.Arrow.Schema schema, IReadOnlySet<string>? maps)
    {
        if (maps is null || maps.Count == 0) return schema;
        return new Apache.Arrow.Schema([.. schema.FieldsList.Select(f => Restored(f, f.Name))], schema.Metadata);

        Field Restored(Field field, string path) => new(field.Name, Type(field.DataType, path), field.IsNullable, field.Metadata);

        IArrowType Type(IArrowType type, string path) => type switch
        {
            ListType or LargeListType when maps.Contains(path) && Entries(type) is { } entries => new MapType(
                new Field("key", Type(entries.Fields[0].DataType, path + ".key"), false, entries.Fields[0].Metadata),
                new Field("value", Type(entries.Fields[1].DataType, path + ".value"), entries.Fields[1].IsNullable, entries.Fields[1].Metadata)),
            ListType l => new ListType(Restored(l.ValueField, path + "[]")),
            LargeListType l => new LargeListType(Restored(l.ValueField, path + "[]")),
            StructType st => new StructType([.. st.Fields.Select(c => Restored(c, $"{path}.{c.Name}"))]),
            MapType m => new MapType(Restored(m.KeyField, path + ".key"), Restored(m.ValueField, path + ".value"), m.KeySorted),
            _ => type,
        };

        static StructType? Entries(IArrowType type) => type switch
        {
            ListType { ValueDataType: StructType { Fields.Count: 2 } entries } => entries,
            LargeListType { ValueDataType: StructType { Fields.Count: 2 } entries } => entries,
            _ => null,
        };
    }

    /// <summary>The Arrow IPC schema message, as Arrow writers store it in <c>ARROW:schema</c>.</summary>
    private static byte[] ArrowSchemaMessage(Apache.Arrow.Schema schema) => Kaminari.Sazanami.Arrow.Ipc.IpcSchemaMessage.Write(schema);

    /// <summary>
    /// Lets the row group still on its way to the stream finish (its failure was or will be reported elsewhere):
    /// awaited by an asynchronous dispose; a blocking one runs it when no helper has started it, else waits.
    /// </summary>
    private async ValueTask WaitForWritesAsync(bool useAsync)
    {
        if (_written is { } written)
        {
            if (!useAsync) _behind.Wait(written); // its failure kept: reported where it was awaited
            else
            {
                try
                {
                    await _behind.JoinAsync(written).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Reported where it was awaited (or the file is being given up anyway).
                }
            }
        }
        // A failed write faulted the writer where it was awaited (or the file is being given up anyway). Blocking here
        // only when writes were asynchronous and the dispose is not.
        if (useAsync) await _writing.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        else _writing.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult();
    }

    /// <summary>What disposing does after completing (or giving up) the file: the rows and writes in flight let go, the memory freed.</summary>
    private async ValueTask LetGoAsync(bool useAsync)
    {
        ReleaseFooter();
        await AbandonAsync(useAsync).ConfigureAwait(false);
        await WaitForWritesAsync(useAsync).ConfigureAwait(false);
        FreeColumns();
    }

    /// <summary>
    /// Completes the file unless writing failed or the writer was aborted (<see cref="Abort"/>; then the stream keeps
    /// what was written, without a footer), and closes the stream unless asked not to.
    /// </summary>
    public void Dispose()
    {
        if (_disposed) return;
        try
        {
            if (!_completed && !_faulted && !_aborted) Complete();
        }
        finally
        {
            _disposed = true;
            DualMode.Sync(LetGoAsync(useAsync: false));
            if (!_leaveOpen) _stream.Dispose();
        }
    }

    /// <summary>
    /// Frees the footer's native bytes on dispose unless handed over; the metadata stays available (parsed already,
    /// or its bytes kept on the managed heap to parse when asked for).
    /// </summary>
    private void ReleaseFooter()
    {
        if (_footerHeld is not { } footer) return;
        if (_metadata is null) _footerBytes = footer.Thrift.ToArray();
        footer.Dispose();
        _footerHeld = null;
    }

    /// <inheritdoc cref="Dispose"/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        try
        {
            if (!_completed && !_faulted && !_aborted) await CompleteAsync().ConfigureAwait(false);
        }
        finally
        {
            _disposed = true;
            await LetGoAsync(useAsync: true).ConfigureAwait(false);
            if (!_leaveOpen) await _stream.DisposeAsync().ConfigureAwait(false);
        }
    }
}
