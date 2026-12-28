using Kaminari.Sazanami.Data.Generated;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Text;
using Apache.Arrow;
using Array = System.Array;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>Options for <see cref="AvroReader"/>.</summary>
public sealed record AvroReadOptions
{
    /// <summary>Default number of rows per record batch.</summary>
    public const int DefaultBatchSize = 65_536;

    /// <summary>Rows per record batch (the last batch may be shorter). Batches do not follow Avro block bounds.</summary>
    public int BatchSize { get; init; } = DefaultBatchSize;

    /// <summary>Top-level columns to read, by name. Other columns are skipped without being decoded.
    /// Columns come back in file order. Cannot be combined with <see cref="ColumnIndices"/>.</summary>
    public IReadOnlyList<string>? Columns { get; init; }

    /// <summary>Top-level columns to read, by zero-based position. Columns come back in file order.</summary>
    public IReadOnlyList<int>? ColumnIndices { get; init; }

    /// <summary>
    /// Read the data as this schema instead of the writer's (Avro schema resolution): the batches have the reader
    /// schema's Arrow type; writer-only fields are skipped, reader fields the writer lacks take their default (an
    /// error without one), numbers promote (lossy promotions are checked per value), decimals may widen. Records are
    /// matched by <see cref="FieldMatching"/>, never by record name. <see cref="Columns"/> and
    /// <see cref="ColumnIndices"/> then select reader fields. Mismatches raise <see cref="AvroResolutionException"/>.
    /// </summary>
    public AvroSchema? ReaderSchema { get; init; }

    /// <summary>How reader fields find writer fields when <see cref="ReaderSchema"/> is set: by name (default) or by
    /// Iceberg field id.</summary>
    public AvroFieldMatching FieldMatching { get; init; } = AvroFieldMatching.ByName;

    /// <summary>A cache shared by readers of many files with the same schema (small files such as Iceberg manifests):
    /// opening skips parsing and resolving a schema seen before. See <see cref="AvroReadCache"/>.</summary>
    public AvroReadCache? Cache { get; init; }

    /// <summary>Stop after this many rows.</summary>
    public long? MaxRows { get; init; }

    /// <summary>Whether whoever reads may stop long before the end, no one knows when: a dataset begins with one run of blocks and reads ahead by more as they are taken, as it does for a small <see cref="MaxRows"/>.</summary>
    internal bool MayEnd { get; init; }

    /// <summary>
    /// A row filter in the query compiler's IR, evaluated with <see cref="FilterRows"/> (Avro data has no statistics to
    /// skip blocks by, so without it the filter does nothing). Columns are the top-level names, struct fields are reached
    /// with <c>StructFieldByName</c>; the semantics are the IR's (Kleene logic, NaN greater than every number).
    /// </summary>
    public Kaminari.Samidare.IR.ScalarExpr? Filter { get; init; }

    /// <summary>
    /// Whether only the rows where <see cref="Filter"/> is true are delivered (off by default): the columns the filter
    /// reads are decoded with the selected ones, and the rows it rules out left out. Comparisons of columns with literals
    /// or with each other, arithmetic, casts between numbers and IN lists are evaluated here; conjuncts the reader cannot
    /// evaluate are left out, so the rows delivered may still include some the filter drops (a dataset reader's
    /// <c>FiltersExactly</c> tells).
    /// </summary>
    public bool FilterRows { get; init; }

    /// <summary>
    /// The name of an Int64 column put first in the batches, numbering each row from 0 in the order of the data (before
    /// any filter: a row keeps its number); null adds none. A dataset numbers rows across its files.
    /// </summary>
    public string? RowIndexColumn { get; init; }

    /// <summary>
    /// The rows a dataset's read passes over, those it would give first, before <see cref="MaxRows"/> are counted: found by the blocks' headers, the blocks before them neither decompressed nor decoded.
    /// Not beside a filter, a row index across the files, or files that leave rows out by key.
    /// </summary>
    internal long SkipRows { get; init; }

    /// <summary>The bytes of a dataset reader's units of whole blocks (a larger block is a unit of its own); small for tests.</summary>
    internal int UnitBytes { get; init; } = 1 << 20;

    /// <summary>Leave the stream open when the reader is disposed.</summary>
    public bool LeaveOpen { get; init; }

    /// <summary>
    /// How many blocks may be decompressed and decoded at once. 1 (the default) decodes on the reading thread and
    /// every batch but the last has exactly <see cref="BatchSize"/> rows. Above 1 (or -1 for one per processor), the
    /// file is read ahead in runs of whole blocks, decoded side by side and returned in file order: a read begun blocking
    /// reads ahead on a thread of the reader's own (not one of the thread pool) and decodes each run as a work item, by a
    /// helper of the pool when one is free, else on the reading thread when it reaches the run; a read begun
    /// asynchronously reads ahead and decodes on the thread pool. A batch then holds at most <see cref="BatchSize"/>
    /// rows, since batches end where such a run of blocks ends. A file with a single block gains nothing.
    /// </summary>
    public int MaxDegreeOfParallelism { get; init; } = 1;

    /// <summary>The threads <see cref="MaxDegreeOfParallelism"/> stands for (-1: one per processor).</summary>
    internal int Threads => MaxDegreeOfParallelism == -1 ? Environment.ProcessorCount : MaxDegreeOfParallelism;

    /// <summary>What a typed reader asks of its plan over <paramref name="columns"/>: the columns asked for
    /// (<see cref="ColumnIndices"/> as their names), the filter and the rows.</summary>
    /// <exception cref="ArgumentOutOfRangeException">A column index beyond <paramref name="columns"/>.</exception>
    internal TypedRequest TypedRequest(Schema columns) => new(ColumnIndices is { } indices
        ? [.. indices.Select(i => (uint)i < (uint)columns.FieldsList.Count
            ? columns.FieldsList[i].Name
            : throw new ArgumentOutOfRangeException(nameof(ColumnIndices), $"Column index {i} is out of range ({columns.FieldsList.Count} columns)."))]
        : Columns, false, Filter, MaxRows, "Avro");

    /// <summary>The options a typed reader reads its batches with: <paramref name="columns"/> by name, and the plan's rows and filter.</summary>
    internal AvroReadOptions Typed<T>(TypedPlan<T> plan, IReadOnlyList<string>? columns)
    {
        AvroReadOptions chosen = this with { Columns = columns, ColumnIndices = null, MaxRows = plan.MaxRows };
        return plan.FilterRows ? chosen with { Filter = plan.Filter, FilterRows = true } : chosen;
    }
}

/// <summary>
/// Streams an Avro object container file as Arrow record batches. Blocks are read one at a time into native
/// buffers, decompressed, and decoded straight into native-memory Arrow buffers that the returned batches own
/// (dispose each batch to free its memory promptly). Projected-away columns are skipped without decoding.
/// </summary>
public sealed class AvroReader : IAsyncDisposable, IDisposable
{
    private const int SyncSize = AvroContainer.SyncSize;

    private readonly Stream _stream;
    private readonly bool _leaveOpen;
    private AvroReadOptions _options; // a typed reader's are chosen once the header tells the file's columns
    private readonly Func<Schema, AvroReadOptions>? _choose;
    private byte[] _sync = [];
    private bool _disposed;

    // Buffered input in native memory. A block (raw) always sits contiguously in _io while it is being decoded.
    private readonly NativeByteBuffer _io; // made last in the constructor: a refusal leaves nothing to release
    private int _ioStart;
    private int _ioEnd;
    private bool _eof;

    private AvroCodec _codec = NullCodec.Instance;

    // Current block: data in _blockData[_blockPos.._blockEnd], decode position, records left.
    private NativeByteBuffer? _blockData;
    private int _blockPos;
    private int _blockEnd;
    private long _blockRecords;
    private bool _finished;
    private long _rowsEmitted;

    private AvroBlockDecoder? _main; // the sequential path's
    private PreparedRead? _prepared;
    private bool _started;

    // Reading ahead (more than one thread): the producer (a thread of the reader's own for a read begun blocking, a task
    // for one begun asynchronously) reads the stream in units of whole blocks and starts each unit's decoding (an item of
    // _decodes, or a task); the units queue in order for the consumer, which decodes one itself when no helper has
    // started it.
    private readonly int _parallelism;
    private bool _producing;
    // Made when the read-ahead starts: a reader that never reads ahead (one thread, small files) makes none of them.
    private TaskCompletionSource _produced = null!; // the producer has ended
    private CancellationTokenSource? _cancel;
    private WorkGroup _decodes = null!;
    private object _aheadLock = null!;
    private Queue<Ahead> _queue = null!;
    private SemaphoreSlim _queued = null!; // a unit queued (the producer's end and its failure included)
    private SemaphoreSlim _taken = null!;  // a unit taken: room for the producer
    private bool _producerEnded, _releaseOnEnd;      // under _aheadLock
    private ConcurrentBag<AvroBlockDecoder> _workers = null!; // decoding contexts the units' decodes reuse
    private Queue<RecordBatch> _ready = null!; // the batches of the unit taken last, not delivered yet
    private bool _aheadOver;                            // the consumer met the producer's end
    private (long Count, int Size)? _pendingBlock;      // a block read for the next unit (its bytes still buffered)

    private AvroReader(Stream stream, AvroReadOptions options, Func<Schema, AvroReadOptions>? choose = null)
    {
        _stream = stream;
        _options = options;
        _choose = choose;
        _leaveOpen = options.LeaveOpen;
        if (options.BatchSize <= 0) throw new ArgumentOutOfRangeException(nameof(options), "BatchSize must be positive.");
        if (options.MaxRows < 0) throw new ArgumentOutOfRangeException(nameof(options), "MaxRows must not be negative.");
        if (options.Columns is not null && options.ColumnIndices is not null)
            throw new ArgumentException("Specify Columns or ColumnIndices, not both.", nameof(options));
        _parallelism = options.MaxDegreeOfParallelism switch
        {
            -1 => Environment.ProcessorCount,
            >= 1 and var n => n,
            _ => throw new ArgumentOutOfRangeException(nameof(options), "MaxDegreeOfParallelism must be positive or -1."),
        };
        _io = new(64 * 1024);
    }

    /// <summary>The Arrow schema of the batches (after projection): the row index first when asked, then the columns read.</summary>
    public Schema Schema { get; private set; } = null!;

    /// <summary>
    /// Whether the batches hold exactly the rows <see cref="AvroReadOptions.Filter"/> keeps: with
    /// <see cref="AvroReadOptions.FilterRows"/>, when there is no filter or every conjunct of it is evaluated here. False
    /// without <see cref="AvroReadOptions.FilterRows"/> (rows are not filtered).
    /// </summary>
    public bool FiltersExactly { get; private set; }

    // Rows filtered and numbered as they are delivered (see Deliver): the filter, the rows decoded and delivered so far.
    private RowFilter? _filter;
    private bool _delivering;
    private long _decodedRows, _deliveredRows;
    private long? _decodeLimit; // the rows decoded at most (none when rows are filtered: the limit counts rows delivered)

    /// <summary>The writer schema stored in the file, as JSON.</summary>
    public string WriterSchemaJson => field ??= Encoding.UTF8.GetString(_schemaBytes);

    private byte[] _schemaBytes = [];

    /// <summary>The block codec name (<c>null</c>, <c>deflate</c>, <c>snappy</c> or <c>zstandard</c>).</summary>
    public string Codec => _codec.Name;

    /// <summary>The file metadata, including <c>avro.schema</c> and <c>avro.codec</c>.</summary>
    public IReadOnlyDictionary<string, byte[]> Metadata { get; private set; } = FrozenDictionary<string, byte[]>.Empty;

    /// <summary>The writer schema stored in the file, parsed. Ids (<c>field-id</c>, <c>element-id</c>,
    /// <c>key-id</c>, <c>value-id</c>) also appear in <see cref="Schema"/> as
    /// <see cref="Kaminari.Sazanami.Arrow.TypeSystem.ArrowFieldIds.MetadataKey"/> field metadata.</summary>
    public AvroSchema WriterSchema { get; private set; } = null!;

    /// <summary>Opens an Avro file and reads its header.</summary>
    public static Task<AvroReader> OpenAsync(string path, AvroReadOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenAsync(OpenFile(path), (options ?? new()) with { LeaveOpen = false }, cancellationToken);

    /// <summary>Opens an Avro stream and reads its header.</summary>
    public static Task<AvroReader> OpenAsync(Stream stream, AvroReadOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenCoreAsync(stream, options ?? new(), null, true, cancellationToken).AsTask();

    /// <summary>
    /// Opens an Avro stream and reads its header; with <paramref name="choose"/>, the options read with are what it makes
    /// of the file's columns (all of them, as the options' reader schema resolves them): a typed reader's columns and filter.
    /// </summary>
    internal static async ValueTask<AvroReader> OpenCoreAsync(Stream stream, AvroReadOptions options, Func<Schema, AvroReadOptions>? choose, bool useAsync,
        CancellationToken ct)
    {
        AvroReader reader;
        try
        {
            reader = new AvroReader(stream, options, choose);
        }
        catch
        {
            if (!options.LeaveOpen) stream.Dispose(); // options refused: the stream (a file opened for a path) is not kept
            throw;
        }
        try
        {
            await reader.ReadHeaderAsync(useAsync, ct).ConfigureAwait(false);
            return reader;
        }
        catch
        {
            if (useAsync) await reader.DisposeAsync().ConfigureAwait(false);
            else reader.Dispose();
            throw;
        }
    }

    /// <summary>The file of <paramref name="path"/>, opened for reading (internal: typed readers open it too).</summary>
    internal static Stream OpenPath(string path) => OpenFile(path);

    /// <summary>Reads the records of the file at <paramref name="path"/> as rows of <typeparamref name="T"/> (see <see cref="AvroReader{T}"/>).</summary>
    /// <inheritdoc cref="AvroReader{T}.Open(string, Expression{Func{T, bool}}?, AvroReadOptions?)" path="/exception"/>
    public static List<T> ReadList<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, Expression<Func<T, bool>>? where = null,
        AvroReadOptions? options = null)
    {
        using AvroReader<T> reader = AvroReader<T>.Open(path, where, options);
        return reader.ReadList();
    }

    /// <summary>Reads the records of a stream (from its position) as rows of <typeparamref name="T"/>; the stream is disposed after unless <see cref="AvroReadOptions.LeaveOpen"/>.</summary>
    /// <inheritdoc cref="AvroReader{T}.Open(string, Expression{Func{T, bool}}?, AvroReadOptions?)" path="/exception"/>
    public static List<T> ReadList<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Stream stream, Expression<Func<T, bool>>? where = null,
        AvroReadOptions? options = null)
    {
        using AvroReader<T> reader = AvroReader<T>.Open(stream, where, options);
        return reader.ReadList();
    }

    /// <inheritdoc cref="ReadList{T}(string, Expression{Func{T, bool}}?, AvroReadOptions?)"/>
    public static async Task<List<T>> ReadListAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        Expression<Func<T, bool>>? where = null, AvroReadOptions? options = null, CancellationToken cancellationToken = default)
    {
        AvroReader<T> reader = await AvroReader<T>.OpenAsync(path, where, options, cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        return await reader.ReadListAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Opens an Avro file and reads its header synchronously.</summary>
    public static AvroReader Open(string path, AvroReadOptions? options = null) =>
        Open(OpenFile(path), (options ?? new()) with { LeaveOpen = false });

    /// <summary>Opens an Avro file held in memory and reads its header, read in place (not copied): the memory must stay as it is until the reader is disposed.</summary>
    public static AvroReader Open(ReadOnlyMemory<byte> bytes, AvroReadOptions? options = null) =>
        Open(new RandomAccessStream(new MemoryRandomAccess(bytes), 0), (options ?? new()) with { LeaveOpen = false });

    /// <summary>Opens an Avro stream and reads its header synchronously.</summary>
    public static AvroReader Open(Stream stream, AvroReadOptions? options = null) =>
        DualMode.Sync(OpenCoreAsync(stream, options ?? new(), null, false, default));

    private static FileStream OpenFile(string path) =>
        new(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1, FileOptions.Asynchronous | FileOptions.SequentialScan);

    /// <summary>Reads the remaining rows as record batches. The reader can be enumerated once.</summary>
    public IAsyncEnumerable<RecordBatch> ReadBatchesAsync(CancellationToken cancellationToken = default)
    {
        BeginRead();
        return ReadCoreAsync(true, cancellationToken);
    }

    /// <summary>Reads the remaining rows as record batches synchronously. The reader can be enumerated once.</summary>
    public IEnumerable<RecordBatch> ReadBatches()
    {
        BeginRead();
        return DualMode.Blocking(ReadCoreAsync(false, default));
    }

    private async IAsyncEnumerable<RecordBatch> ReadCoreAsync(bool useAsync, [EnumeratorCancellation] CancellationToken ct)
    {
        while (await NextBatchAsync(useAsync, ct).ConfigureAwait(false) is { } batch)
        {
            if (Deliver(batch, out bool over) is { } delivered) yield return delivered;
            if (over) yield break;
        }
    }

    /// <summary>
    /// A decoded batch as delivered: numbered (the row index: rows in the order of the data, before the filter), the
    /// rows the filter keeps, cut to the rows still wanted (<paramref name="over"/> once none is); as it is when neither
    /// a filter nor a row index is asked. Null when no row is left.
    /// </summary>
    private RecordBatch? Deliver(RecordBatch batch, out bool over)
    {
        over = false;
        if (!_delivering) return batch;
        long start = _decodedRows;
        _decodedRows += batch.Length;
        IArrowArray? numbers = _options.RowIndexColumn is null ? null : RowNumbers.Range(start, batch.Length);
        RecordBatch? delivered = AvroUnitDecoding.Deliver(batch, numbers, _filter, Schema);
        if (delivered is null) return null;
        if (_options.MaxRows is long max)
        {
            long left = max - _deliveredRows;
            if (delivered.Length >= left)
            {
                over = true;
                delivered = ArrowBatches.Head(delivered, (int)left); // the slices own the batch's memory from now on
            }
        }
        _deliveredRows += delivered.Length;
        return delivered.Length > 0 ? delivered : Disposed(delivered);

        static RecordBatch? Disposed(RecordBatch batch)
        {
            batch.Dispose();
            return null;
        }
    }

    private void BeginRead()
    {
        if (_started) throw new InvalidOperationException("An AvroReader can be enumerated only once.");
        _started = true;
    }

    // ---------------------------------------------------------------- header

    private async ValueTask ReadHeaderAsync(bool useAsync, CancellationToken ct)
    {
        // The header parsed from what is buffered, more read until it is whole.
        AvroFileHead head;
        while (true)
        {
            if (AvroFileHead.Parse(_io.Span[_ioStart.._ioEnd]) is { } parsed)
            {
                head = parsed;
                break;
            }
            if (!await EnsureAsync(_ioEnd - _ioStart + 1, useAsync, ct).ConfigureAwait(false))
                throw _ioEnd - _ioStart < AvroContainer.Magic.Length
                    ? AvroFileHead.NotAvro()
                    : AvroFileHead.EndsInHeader();
        }
        _ioStart += (int)head.DataStart;
        _sync = head.Sync;
        Metadata = head.Metadata;
        byte[] schemaBytes = head.SchemaBytes;
        _schemaBytes = schemaBytes;
        _codec = AvroCodec.ForName(head.Codec);
        var options = _options;
        if (_choose is not null)
        {
            // Every column (resolved by the reader schema when there is one), then the options it makes of them.
            AvroReadOptions all = options with { Columns = null, ColumnIndices = null, Filter = null, FilterRows = false };
            PreparedRead whole = all.Cache is { } wholeCache
                ? wholeCache.GetOrAdd(schemaBytes, all, () => Prepare(AvroContainer.ParseSchema(schemaBytes), all))
                : Prepare(AvroContainer.ParseSchema(schemaBytes), all);
            _options = options = _choose(whole.Schema);
        }
        PreparedRead prepared = options.Cache is { } cache
            ? cache.GetOrAdd(schemaBytes, options, () => Prepare(AvroContainer.ParseSchema(schemaBytes), options))
            : Prepare(AvroContainer.ParseSchema(schemaBytes), options);
        // With a row filter: the columns it reads decoded too (then left out of the batches delivered).
        _decodeLimit = options.MaxRows;
        RowFilter? filter = null;
        bool exact = options.FilterRows;
        if (options.FilterRows && options.Filter is { } given)
        {
            AvroSchema top = options.ReaderSchema ?? prepared.WriterSchema;
            var full = new Schema([.. AvroReadSchema.TopLevelFields(top).Select(f => AvroReadSchema.ToField(f.Name, f.Schema, f.FieldId))], null);
            try
            {
                filter = RowFilter.Create(full, prepared.Schema, Kaminari.Samidare.IR.FilterShapes.normalize(given), out exact);
            }
            catch (ArgumentException e)
            {
                throw new ArgumentException($"The row filter: {e.Message}", nameof(options), e);
            }
            if (filter.Decoded.FieldsList.Count != prepared.Schema.FieldsList.Count)
            {
                AvroReadOptions decoding = options with { Columns = [.. filter.Decoded.FieldsList.Select(f => f.Name)], ColumnIndices = null };
                prepared = options.Cache is { } again
                    ? again.GetOrAdd(schemaBytes, decoding, () => Prepare(prepared.WriterSchema, decoding))
                    : Prepare(prepared.WriterSchema, decoding);
            }
            _decodeLimit = null; // the limit counts the rows the filter keeps
        }
        WriterSchema = prepared.WriterSchema;
        _prepared = prepared;
        _main = new AvroBlockDecoder(prepared, _codec.Name);
        _filter = filter;
        FiltersExactly = exact;
        _delivering = filter is not null || options.RowIndexColumn is not null;
        Schema columns = filter?.Selected ?? prepared.Schema;
        Schema = options.RowIndexColumn is { } index
            ? new Schema([new Field(index, Int64Type.Default, nullable: false), .. columns.FieldsList], null)
            : columns;
    }

    /// <summary>
    /// What a dataset reads of a file: its top-level fields under the names <paramref name="rename"/> gives their Arrow
    /// fields (the dataset's, matched by id or ignoring case: decoding goes by position, so names are free), those of
    /// <paramref name="columns"/> decoded (the others skipped), no reader schema.
    /// </summary>
    /// <exception cref="ArgumentException">A column the file does not have.</exception>
    internal static PreparedRead PrepareRenamed(AvroSchema writerSchema, Func<Schema, Schema>? rename, IReadOnlyList<string> columns)
    {
        var fields = AvroReadSchema.TopLevelFields(writerSchema);
        var all = new Schema([.. fields.Select(f => AvroReadSchema.ToField(f.Name, f.Schema, f.FieldId))], null);
        Schema renamed = rename?.Invoke(all) ?? all;
        var selected = new bool[fields.Count];
        foreach (string name in columns)
        {
            int index = renamed.GetFieldIndex(name, StringComparer.Ordinal);
            if (index < 0) throw new ArgumentException($"The Avro file has no column named '{name}'.");
            selected[index] = true;
        }
        List<Field> arrowFields = [.. renamed.FieldsList.Where((_, i) => selected[i])];
        IReadOnlyList<(string Name, AvroSchema Schema, int? FieldId)> named = [.. fields.Select((f, i) => (renamed.FieldsList[i].Name, f.Schema, f.FieldId))];
        return new PreparedRead(writerSchema, new Schema(arrowFields, null), named, selected, null);
    }

    /// <summary>What a writer schema and the options make of a file (projection, Arrow schema, resolution plan):
    /// immutable, so an <see cref="AvroReadCache"/> can share it between readers of files with the same schema.</summary>
    private static PreparedRead Prepare(AvroSchema writerSchema, AvroReadOptions options)
    {
        var readerSchema = options.ReaderSchema;
        var fields = AvroReadSchema.TopLevelFields(readerSchema ?? writerSchema);
        var selected = new bool[fields.Count];
        if (options.Columns is { } names)
        {
            foreach (var name in names)
            {
                int index = -1;
                for (int i = 0; i < fields.Count; i++)
                    if (fields[i].Name == name) { index = i; break; }
                if (index < 0) throw new ArgumentException($"The Avro file has no column named '{name}'.");
                selected[index] = true;
            }
        }
        else if (options.ColumnIndices is { } indices)
        {
            foreach (int index in indices)
            {
                if ((uint)index >= (uint)fields.Count)
                    throw new ArgumentOutOfRangeException(nameof(AvroReadOptions.ColumnIndices), $"Column index {index} is out of range ({fields.Count} columns).");
                selected[index] = true;
            }
        }
        else
        {
            Array.Fill(selected, true);
        }

        List<Field> arrowFields = [];
        for (int i = 0; i < fields.Count; i++)
            if (selected[i]) arrowFields.Add(AvroReadSchema.ToField(fields[i].Name, fields[i].Schema, fields[i].FieldId));
        ResolvedNode? plan = readerSchema switch
        {
            null => null,
            AvroRecordSchema record => AvroResolver.ResolveTop(writerSchema,
                [.. record.Fields.Where((_, i) => selected[i])], options.FieldMatching),
            _ when selected[0] => AvroResolver.ResolveValue(writerSchema, readerSchema, options.FieldMatching),
            _ => new SkipRowNode(writerSchema),
        };
        return new PreparedRead(writerSchema, new Schema(arrowFields, null), fields, selected, plan);
    }

    // ---------------------------------------------------------------- batches

    private ValueTask<RecordBatch?> NextBatchAsync(bool useAsync, CancellationToken ct) =>
        _parallelism > 1 ? NextBatchAheadAsync(useAsync, ct) : NextBatchSequentialAsync(useAsync, ct);

    private async ValueTask<RecordBatch?> NextBatchSequentialAsync(bool useAsync, CancellationToken ct)
    {
        var main = _main!;
        long limit = _decodeLimit ?? long.MaxValue;
        long target = Math.Min(_options.BatchSize, limit - _rowsEmitted);
        if (_finished || target <= 0) return null;

        long rows = 0;
        while (rows < target)
        {
            if (_blockRecords == 0)
            {
                if (!await LoadBlockAsync(useAsync, ct).ConfigureAwait(false))
                {
                    _finished = true;
                    break;
                }
                continue;
            }
            long n = Math.Min(_blockRecords, target - rows);
            DecodeRows(n);
            rows += n;
        }

        if (rows == 0) return null;
        _rowsEmitted += rows;
        return main.Export();
    }

    private void DecodeRows(long n)
    {
        var r = new AvroSpanReader(_blockData!.Span[_blockPos.._blockEnd]);
        _main!.Decode(ref r, n);
        _blockPos += r.Position;
        _blockRecords -= n;
        if (_blockRecords == 0 && _blockPos != _blockEnd) throw AvroContainer.BytesLeft(_blockEnd - _blockPos);
    }

    /// <summary>Reads the next block holding records into memory (decompressed). False at the end of the file.</summary>
    private async ValueTask<bool> LoadBlockAsync(bool useAsync, CancellationToken ct)
    {
        while (await NextBlockAsync(useAsync, ct).ConfigureAwait(false) is (long count, int size))
        {
            var main = _main!;
            int length = main.Decompress(_io.Span.Slice(_ioStart, size)).Length;
            // Uncompressed, the block is decoded where it is buffered (it stays there until the next read).
            (_blockData, _blockPos, _blockEnd) = _codec is NullCodec ? (_io, _ioStart, _ioStart + size) : (main.Decompressed, 0, length);
            _ioStart += size + SyncSize;
            _blockRecords = count;
            if (count > 0) return true;
        }
        return false;
    }

    /// <summary>
    /// The next block's header read: its records and bytes, the bytes and the sync marker after them buffered at
    /// <c>_io[_ioStart..]</c> (the marker checked, not consumed). Null at the end of the file.
    /// </summary>
    private async ValueTask<(long Count, int Size)?> NextBlockAsync(bool useAsync, CancellationToken ct)
    {
        if (!await EnsureAsync(1, useAsync, ct).ConfigureAwait(false)) return null;
        long count = await ReadLongAsync(useAsync, ct).ConfigureAwait(false);
        long size = await ReadLongAsync(useAsync, ct).ConfigureAwait(false);
        AvroContainer.CheckBlock(count, size, 0);
        if (!await EnsureAsync((int)size + SyncSize, useAsync, ct).ConfigureAwait(false)) throw AvroSpanReader.Truncated();
        if (!_io.Span.Slice(_ioStart + (int)size, SyncSize).SequenceEqual(_sync)) throw AvroContainer.SyncMismatch();
        return (count, (int)size);
    }

    // ---------------------------------------------------------------- reading ahead

    /// <summary>
    /// A unit read ahead: its decoding (a work item, read ahead for blocking reads; a task of the pool, read ahead for
    /// asynchronous ones) and the unit it decodes (freed by whoever drops the item unstarted). Or the producer's failure,
    /// or its end (no decoding).
    /// </summary>
    private sealed record Ahead(Work<List<RecordBatch>>? Decoding, Task<List<RecordBatch>>? Pending, AvroUnit? Unit, Exception? Failure)
    {
        public bool IsBatch => Decoding is not null || Pending is not null;
    }

    /// <summary>The next batch of the units the producer read and the decodes made (starting it on the first call); null at the end.</summary>
    private async ValueTask<RecordBatch?> NextBatchAheadAsync(bool useAsync, CancellationToken ct)
    {
        if (!_producing) StartAhead(useAsync);
        while (true)
        {
            if (_ready.TryDequeue(out RecordBatch? ready)) return ready;
            if (_aheadOver) return null;
            if (useAsync) await _queued.WaitAsync(ct).ConfigureAwait(false);
            else _queued.Wait(ct);
            Ahead next;
            lock (_aheadLock) next = _queue.Dequeue();
            _taken.Release(); // room for the producer
            if (!next.IsBatch)
            {
                _aheadOver = true;
                if (next.Failure is { } failure) ExceptionDispatchInfo.Throw(failure);
                return null;
            }
            List<RecordBatch> batches;
            if (next.Pending is { } pending) batches = useAsync ? await pending.ConfigureAwait(false) : pending.GetAwaiter().GetResult(); // read ahead asynchronously
            else if (useAsync) batches = await _decodes.JoinAsync(next.Decoding!).ConfigureAwait(false);
            else batches = _decodes.Join(next.Decoding!, help: false); // decoded here when no helper has started it
            foreach (RecordBatch batch in batches) _ready.Enqueue(batch);
        }
    }

    /// <summary>Done once the producer has ended and, after a dispose that left it blocked in a read, freed what it held (tests).</summary>
    internal Task Produced => _produced.Task;

    /// <summary>The units read ahead and not taken yet (tests).</summary>
    internal int AheadQueued
    {
        get
        {
            lock (_aheadLock) return _queue.Count(a => a.IsBatch);
        }
    }

    /// <summary>Starts the producer: on a thread of the reader's own for a blocking first read, else as a task.</summary>
    private void StartAhead(bool useAsync)
    {
        _producing = true;
        (_produced, _decodes, _aheadLock, _queue, _queued, _taken, _workers, _ready) =
            (new(TaskCreationOptions.RunContinuationsAsynchronously), new(), new(), [], new(0), new(0), [], new());
        _cancel = new CancellationTokenSource();
        CancellationToken token = _cancel.Token;
        if (useAsync)
        {
            _ = Task.Run(() => ProduceAsync(useAsync: true, token));
            return;
        }
        _ = DedicatedThreads.Run(() => DualMode.Sync(ProduceAsync(useAsync: false, token))); // its end is _produced
    }

    /// <summary>
    /// Reads the stream ahead in units of whole blocks (up to <see cref="AvroReadOptions.BatchSize"/> records, a larger
    /// block alone), each unit's decoding started and queued in order (up to the threads' number of them). A failure is
    /// queued after the units before it, for the consumer to meet in its place; the end is queued last.
    /// </summary>
    private async ValueTask ProduceAsync(bool useAsync, CancellationToken ct)
    {
        long limit = _decodeLimit ?? long.MaxValue;
        long scheduled = 0; // the records of the units queued: the number of the next unit's first
        Exception? failure = null;
        try
        {
            while (scheduled < limit)
            {
                ct.ThrowIfCancellationRequested(); // stopped: no further block read from a stream left open
                await RoomAsync(useAsync, ct).ConfigureAwait(false);
                if (await ReadUnitAsync(scheduled, limit - scheduled, useAsync, ct).ConfigureAwait(false) is not { } unit) break;
                long first = scheduled;
                scheduled += unit.Rows;
                // Past the row limit, the unit's records beyond it are passed over (its blocks after it not decompressed).
                RowRanges? keep = scheduled > limit ? RowRanges.Of([(first, limit - first)]) : null;
                List<RecordBatch> Decode() => DecodeUnit(unit, keep);
                Queue(useAsync ? new Ahead(null, Task.Run(Decode), null, null) : new Ahead(_decodes.Fork(Decode), null, unit, null));
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Disposed.
        }
        catch (Exception e)
        {
            failure = e;
        }
        Queue(new Ahead(null, null, null, failure)); // the end (with the failure, if one ended it)
        bool release;
        lock (_aheadLock)
        {
            _producerEnded = true;
            release = _releaseOnEnd;
        }
        try
        {
            if (release) ReleaseAhead(); // the reader was disposed while a read blocked
        }
        catch (Exception)
        {
            // Nobody is left to report it to (on the reader's own thread it would end the process).
        }
        _produced.TrySetResult();
    }

    /// <summary>
    /// The next run of whole blocks holding records, copied out of the input: blocks gathered until <paramref name="want"/>
    /// records are in, or until the next block would take the run past <see cref="AvroReadOptions.BatchSize"/> (a larger
    /// block makes a run of its own). Null at the end of the file.
    /// </summary>
    private async ValueTask<AvroUnit?> ReadUnitAsync(long firstRow, long want, bool useAsync, CancellationToken ct)
    {
        NativeByteBuffer? bytes = null;
        List<AvroBlock> blocks = [];
        int length = 0;
        long rows = 0;
        try
        {
            while (rows < Math.Min(_options.BatchSize, want))
            {
                (long Count, int Size)? header = _pendingBlock ?? await NextBlockAsync(useAsync, ct).ConfigureAwait(false);
                _pendingBlock = null;
                if (header is not (long count, int size)) break;
                if (count == 0)
                {
                    _ioStart += size + SyncSize;
                    continue;
                }
                if (blocks.Count > 0 && rows + count > _options.BatchSize)
                {
                    _pendingBlock = header; // its bytes stay buffered for the next unit
                    break;
                }
                if (length > Array.MaxLength - size) throw new AvroFormatException("A run of Avro blocks exceeds 2 GB.");
                bytes ??= new NativeByteBuffer(Math.Max(size, 1), pooled: true);
                bytes.EnsureCapacity((long)length + size); // keeps the blocks copied
                _io.Span.Slice(_ioStart, size).CopyTo(bytes.Span[length..]);
                blocks.Add(new AvroBlock(length, size, count));
                length += size;
                rows += count;
                _ioStart += size + SyncSize;
            }
            return blocks.Count == 0 ? null : new AvroUnit(bytes!, length, [.. blocks], firstRow);
        }
        catch
        {
            bytes?.Release();
            throw;
        }
    }

    /// <summary>A unit decoded into batches of at most <see cref="AvroReadOptions.BatchSize"/> rows (the unit freed after).</summary>
    private List<RecordBatch> DecodeUnit(AvroUnit unit, RowRanges? keep)
    {
        AvroBlockDecoder decoder = _workers.TryTake(out AvroBlockDecoder? idle) ? idle : new AvroBlockDecoder(_prepared!, _codec.Name);
        try
        {
            List<(RecordBatch Batch, IArrowArray? Numbers)> decoded = AvroUnitDecoding.Decode(unit, decoder, keep, numbered: false, _options.BatchSize);
            _workers.Add(decoder);
            return [.. decoded.Select(d => d.Batch)];
        }
        catch
        {
            decoder.Dispose(); // its builders may hold a partial row
            throw;
        }
        finally
        {
            unit.Dispose();
        }
    }

    /// <summary>Waits until a unit may be read ahead (the consumer signals each unit it takes).</summary>
    private async ValueTask RoomAsync(bool useAsync, CancellationToken ct)
    {
        while (true)
        {
            lock (_aheadLock)
            {
                if (_queue.Count < _parallelism) return;
            }
            if (useAsync) await _taken.WaitAsync(ct).ConfigureAwait(false);
            else _taken.Wait(ct);
        }
    }

    private void Queue(Ahead ahead)
    {
        lock (_aheadLock) _queue.Enqueue(ahead);
        _queued.Release();
    }

    /// <summary>A unit nobody will take: its decoding dropped (waited for when a helper runs it), what it holds freed.</summary>
    private static void Drop(Ahead ahead)
    {
        if (ahead.Pending is { } pending)
        {
            ((Task)pending).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing).GetAwaiter().GetResult(); // the task always runs
            if (pending.IsCompletedSuccessfully) Dispose(pending.Result);
            return;
        }
        if (ahead.Decoding is not { } decoding) return;
        WorkGroup.Drop(decoding);
        if (!decoding.Ran) ahead.Unit!.Dispose();
        else if (decoding.Failure is null) Dispose(decoding.Result);

        static void Dispose(List<RecordBatch> batches)
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }

    /// <summary>How long disposing waits for the producer to end once cancelled (it ends at once unless a read blocks).</summary>
    private static readonly TimeSpan StopWait = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Stops reading ahead and releases the buffers: cancels the producer (closing the stream first when the reader owns
    /// it) and waits for it up to <see cref="StopWait"/>: a stream may block in a read that ignores cancellation until
    /// more data comes, and is then left to it; once it ends, the units it queued are freed with the buffers.
    /// </summary>
    private async ValueTask StopAheadAsync(bool useAsync)
    {
        _cancel!.Cancel();
        if (!_leaveOpen)
        {
            if (useAsync) await _stream.DisposeAsync().ConfigureAwait(false);
            else _stream.Dispose();
        }
        // A producer not blocked in a read ends at once: wait for it, so that a caller reusing its stream (left open)
        // finds no read of ours in progress. One blocked in a read is left to finish, and releases what it holds then.
        if (useAsync) await Task.WhenAny(_produced.Task, Task.Delay(StopWait)).ConfigureAwait(false);
        else _produced.Task.Wait(StopWait);
        lock (_aheadLock)
        {
            if (!_producerEnded)
            {
                _releaseOnEnd = true;
                return;
            }
        }
        ReleaseAhead();
    }

    /// <summary>Frees the units queued, the batches not delivered, the decoding contexts and the buffers, once the producer has ended.</summary>
    private void ReleaseAhead()
    {
        Ahead[] left;
        lock (_aheadLock)
        {
            left = [.. _queue];
            _queue.Clear();
        }
        foreach (Ahead ahead in left) Drop(ahead);
        while (_ready.TryDequeue(out RecordBatch? batch)) batch.Dispose();
        while (_workers.TryTake(out AvroBlockDecoder? worker)) worker.Dispose();
        ReleaseBuffers();
        _cancel!.Dispose();
        _queued.Dispose();
        _taken.Dispose();
    }

    // ---------------------------------------------------------------- buffered input

    /// <summary>Makes at least <paramref name="n"/> bytes available at <c>_io[_ioStart..]</c>.
    /// False when the stream ends first (for n == 1 with no bytes buffered that is a clean end of file).</summary>
    private async ValueTask<bool> EnsureAsync(int n, bool useAsync, CancellationToken ct)
    {
        while (_ioEnd - _ioStart < n)
        {
            if (_eof) return false;
            if (_io.Capacity - _ioStart < n)
            {
                // Compact (and grow) so that n bytes fit after _ioStart. Blocks only move between decodes.
                int buffered = _ioEnd - _ioStart;
                _io.Span.Slice(_ioStart, buffered).CopyTo(_io.Span);
                _ioStart = 0;
                _ioEnd = buffered;
                _io.EnsureCapacity(n);
            }
            // Read in chunks of at most 1 MiB beyond what is needed, so a small request does not fill a huge buffer.
            int room = Math.Min(_io.Capacity - _ioEnd, Math.Max(n - (_ioEnd - _ioStart), 1 << 20));
            int read = useAsync
                ? await _stream.ReadAsync(_io.Memory.Slice(_ioEnd, room), ct).ConfigureAwait(false)
                : _stream.Read(_io.Span.Slice(_ioEnd, room));
            if (read == 0)
            {
                _eof = true;
                return _ioEnd - _ioStart >= n;
            }
            _ioEnd += read;
        }
        return true;
    }

    private async ValueTask<long> ReadLongAsync(bool useAsync, CancellationToken ct)
    {
        // A varint is at most 10 bytes; near the end of the file fewer may be available.
        if (!await EnsureAsync(Varint.MaxLength, useAsync, ct).ConfigureAwait(false) && _ioEnd == _ioStart) throw AvroSpanReader.Truncated();
        var r = new AvroSpanReader(_io.Span[_ioStart.._ioEnd]);
        long value = r.ReadLong();
        _ioStart += r.Position;
        return value;
    }

    // ---------------------------------------------------------------- disposal

    private void ReleaseBuffers()
    {
        _main?.Dispose();
        _main = null;
        _io.Release();
        _blockData = null;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        if (_producing) DualMode.Sync(StopAheadAsync(useAsync: false));
        else ReleaseBuffers();
        if (!_leaveOpen) _stream.Dispose();
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        if (_producing) await StopAheadAsync(useAsync: true).ConfigureAwait(false);
        else ReleaseBuffers();
        if (!_leaveOpen) await _stream.DisposeAsync().ConfigureAwait(false);
    }
}
