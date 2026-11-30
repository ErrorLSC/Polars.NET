using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text;
using Apache.Arrow;
using Array = System.Array;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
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

    /// <summary>The bytes of a dataset reader's units of whole blocks (a larger block is a unit of its own); small for tests.</summary>
    internal int UnitBytes { get; init; } = 1 << 20;

    /// <summary>Leave the stream open when the reader is disposed.</summary>
    public bool LeaveOpen { get; init; }

    /// <summary>
    /// How many blocks may be decompressed and decoded at once. 1 (the default) decodes on the reading thread and
    /// every batch but the last has exactly <see cref="BatchSize"/> rows. Above 1 (or -1 for one per processor),
    /// runs of whole blocks are decoded on the thread pool and returned in file order; a batch then holds at most
    /// <see cref="BatchSize"/> rows, since batches end where such a run of blocks ends. A file with a single block
    /// gains nothing.
    /// </summary>
    public int MaxDegreeOfParallelism { get; init; } = 1;

    /// <summary>The threads <see cref="MaxDegreeOfParallelism"/> stands for (-1: one per processor).</summary>
    internal int Threads => MaxDegreeOfParallelism == -1 ? Environment.ProcessorCount : MaxDegreeOfParallelism;
}

/// <summary>
/// Streams an Avro object container file as Arrow record batches. Blocks are read one at a time into native
/// buffers, decompressed, and decoded straight into native-memory Arrow buffers that the returned batches own
/// (dispose each batch to free its memory promptly). Projected-away columns are skipped without decoding.
/// </summary>
public sealed class AvroReader : IAsyncDisposable, IDisposable
{
    private static ReadOnlySpan<byte> Magic => "Obj\u0001"u8;
    private const int SyncSize = 16;

    private readonly Stream _stream;
    private readonly bool _leaveOpen;
    private AvroReadOptions _options; // a typed reader's are chosen once the header tells the file's columns
    private readonly Func<Schema, AvroReadOptions>? _choose;
    private readonly byte[] _sync = new byte[SyncSize];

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

    private AvroBlockDecoder? _main; // the sequential path's (and the header's projection, which parallel workers copy)
    private PreparedRead? _prepared;
    private bool _started;

    // Parallel decoding (MaxDegreeOfParallelism > 1).
    private readonly int _parallelism;
    private readonly ConcurrentBag<AvroBlockDecoder> _workers = [];
    private readonly Queue<Task<List<RecordBatch>>> _inflight = new();
    private readonly Queue<RecordBatch> _ready = new();
    private RawBlock? _pendingBlock;
    private long _rowsScheduled;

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
    public string WriterSchemaJson => _writerSchemaJson ??= Encoding.UTF8.GetString(_schemaBytes);

    private byte[] _schemaBytes = [];
    private string? _writerSchemaJson;

    /// <summary>The block codec name (<c>null</c>, <c>deflate</c>, <c>snappy</c> or <c>zstandard</c>).</summary>
    public string Codec => _codec.Name;

    /// <summary>The file metadata, including <c>avro.schema</c> and <c>avro.codec</c>.</summary>
    public IReadOnlyDictionary<string, byte[]> Metadata { get; private set; } = new Dictionary<string, byte[]>();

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
    public static List<T> ReadList<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, Expression<Func<T, bool>>? where = null,
        AvroReadOptions? options = null)
    {
        using AvroReader<T> reader = AvroReader<T>.Open(path, where, options);
        return reader.ReadList();
    }

    /// <summary>Reads the records of a stream (from its position) as rows of <typeparamref name="T"/>; the stream is disposed after unless <see cref="AvroReadOptions.LeaveOpen"/>.</summary>
    /// <inheritdoc cref="AvroReader{T}.Open(string, Expression{Func{T, bool}}?, AvroReadOptions?)" path="/exception"/>
    public static List<T> ReadList<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Stream stream, Expression<Func<T, bool>>? where = null,
        AvroReadOptions? options = null)
    {
        using AvroReader<T> reader = AvroReader<T>.Open(stream, where, options);
        return reader.ReadList();
    }

    /// <inheritdoc cref="ReadList{T}(string, Expression{Func{T, bool}}?, AvroReadOptions?)"/>
    public static async Task<List<T>> ReadListAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        Expression<Func<T, bool>>? where = null, AvroReadOptions? options = null, CancellationToken cancellationToken = default)
    {
        await using AvroReader<T> reader = await AvroReader<T>.OpenAsync(path, where, options, cancellationToken).ConfigureAwait(false);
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
        OpenCoreAsync(stream, options ?? new(), null, false, default).AsTask().GetAwaiter().GetResult();

    private static FileStream OpenFile(string path) =>
        new(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1, FileOptions.Asynchronous | FileOptions.SequentialScan);

    /// <summary>Reads the remaining rows as record batches. The reader can be enumerated once.</summary>
    public async IAsyncEnumerable<RecordBatch> ReadBatchesAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        BeginRead();
        while (true)
        {
            var batch = await NextBatchAsync(true, cancellationToken).ConfigureAwait(false);
            if (batch is null) yield break;
            if (Deliver(batch, out bool over) is { } delivered) yield return delivered;
            if (over) yield break;
        }
    }

    /// <summary>Reads the remaining rows as record batches synchronously. The reader can be enumerated once.</summary>
    public IEnumerable<RecordBatch> ReadBatches()
    {
        BeginRead();
        return Iterate();

        IEnumerable<RecordBatch> Iterate()
        {
            while (NextBatchAsync(false, default).AsTask().GetAwaiter().GetResult() is { } batch)
            {
                if (Deliver(batch, out bool over) is { } delivered) yield return delivered;
                if (over) yield break;
            }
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
                if (delivered.Length > left) delivered = RowFilter.First(delivered, (int)left);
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
        if (!await EnsureAsync(Magic.Length, useAsync, ct).ConfigureAwait(false) || !_io.Span.Slice(_ioStart, Magic.Length).SequenceEqual(Magic))
            throw new AvroFormatException("Not an Avro object container file (bad magic bytes).");
        _ioStart += Magic.Length;

        var metadata = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        while (true)
        {
            long count = await ReadLongAsync(useAsync, ct).ConfigureAwait(false);
            if (count == 0) break;
            if (count < 0)
            {
                count = -count;
                await ReadLongAsync(useAsync, ct).ConfigureAwait(false); // block byte size
            }
            for (long i = 0; i < count; i++)
            {
                string key = Encoding.UTF8.GetString(await ReadBytesAsync(useAsync, ct).ConfigureAwait(false));
                metadata[key] = await ReadBytesAsync(useAsync, ct).ConfigureAwait(false);
            }
        }
        if (!await EnsureAsync(SyncSize, useAsync, ct).ConfigureAwait(false)) throw AvroSpanReader.Truncated();
        _io.Span.Slice(_ioStart, SyncSize).CopyTo(_sync);
        _ioStart += SyncSize;

        Metadata = metadata;
        if (!metadata.TryGetValue("avro.schema", out var schemaBytes))
            throw new AvroFormatException("The Avro file header has no avro.schema.");
        _schemaBytes = schemaBytes;
        _codec = AvroCodec.ForName(metadata.TryGetValue("avro.codec", out var codec) ? Encoding.UTF8.GetString(codec) : null);
        var options = _options;
        if (_choose is not null)
        {
            // Every column (resolved by the reader schema when there is one), then the options it makes of them.
            AvroReadOptions all = options with { Columns = null, ColumnIndices = null, Filter = null, FilterRows = false };
            PreparedRead whole = all.Cache is { } wholeCache
                ? wholeCache.GetOrAdd(schemaBytes, all, () => Prepare(ParseWriterSchema(schemaBytes), all))
                : Prepare(ParseWriterSchema(schemaBytes), all);
            _options = options = _choose(whole.Schema);
        }
        PreparedRead prepared = options.Cache is { } cache
            ? cache.GetOrAdd(schemaBytes, options, () => Prepare(ParseWriterSchema(schemaBytes), options))
            : Prepare(ParseWriterSchema(schemaBytes), options);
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

    private static AvroSchema ParseWriterSchema(byte[] schemaBytes)
    {
        try
        {
            return AvroSchema.Parse(schemaBytes);
        }
        catch (System.Text.Json.JsonException e)
        {
            throw new AvroFormatException("The avro.schema in the file header is not valid JSON.", e);
        }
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
        _parallelism > 1 ? NextBatchParallelAsync(useAsync, ct) : NextBatchSequentialAsync(useAsync, ct);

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
        if (_blockRecords == 0 && _blockPos != _blockEnd)
            throw new AvroFormatException($"An Avro block has {_blockEnd - _blockPos} bytes left after its last record.");
    }

    /// <summary>Reads the next block into memory (decompressed). False at the end of the file.</summary>
    private async ValueTask<bool> LoadBlockAsync(bool useAsync, CancellationToken ct)
    {
        while (true)
        {
            if (!await EnsureAsync(1, useAsync, ct).ConfigureAwait(false)) return false;
            long count = await ReadLongAsync(useAsync, ct).ConfigureAwait(false);
            long size = await ReadLongAsync(useAsync, ct).ConfigureAwait(false);
            if (count < 0) throw new AvroFormatException($"Negative Avro block record count {count}.");
            if (size < 0 || size > Array.MaxLength - SyncSize) throw new AvroFormatException($"Invalid Avro block size {size}.");
            if (!await EnsureAsync((int)size + SyncSize, useAsync, ct).ConfigureAwait(false)) throw AvroSpanReader.Truncated();

            var raw = _io.Span.Slice(_ioStart, (int)size);
            if (!_io.Span.Slice(_ioStart + (int)size, SyncSize).SequenceEqual(_sync))
                throw new AvroFormatException("Avro sync marker mismatch: the file is corrupt.");

            if (_codec is NullCodec)
            {
                _blockData = _io;
                _blockPos = _ioStart;
                _blockEnd = _ioStart + (int)size;
            }
            else
            {
                var main = _main!;
                int length = main.Codec.Decompress(raw, main.Decompressed);
                _blockData = main.Decompressed;
                _blockPos = 0;
                _blockEnd = length;
            }
            _ioStart += (int)size + SyncSize;
            _blockRecords = count;
            if (count > 0) return true;
        }
    }

    // ---------------------------------------------------------------- parallel decoding

    /// <summary>A block's raw (still compressed) bytes, copied out of the input buffer.</summary>
    private sealed record RawBlock(long Count, NativeByteBuffer Data, int Length);

    /// <summary>Consecutive blocks decoded together; at most <see cref="RowCap"/> rows are kept (row limit).</summary>
    private sealed record Chunk(List<RawBlock> Blocks, long RowCap);

    private async ValueTask<RecordBatch?> NextBatchParallelAsync(bool useAsync, CancellationToken ct)
    {
        long limit = _decodeLimit ?? long.MaxValue;
        while (true)
        {
            if (_ready.TryDequeue(out var ready))
            {
                _rowsEmitted += ready.Length;
                return ready;
            }
            while (_inflight.Count < _parallelism && !_finished && _rowsScheduled < limit)
            {
                var chunk = await ReadChunkAsync(_options.BatchSize, limit - _rowsScheduled, useAsync, ct).ConfigureAwait(false);
                if (chunk is null)
                {
                    _finished = true;
                    break;
                }
                _rowsScheduled += chunk.RowCap;
                _inflight.Enqueue(Task.Run(() => DecodeChunk(chunk)));
            }
            if (!_inflight.TryDequeue(out var next)) return null;
            var batches = useAsync ? await next.ConfigureAwait(false) : next.GetAwaiter().GetResult();
            foreach (var b in batches) _ready.Enqueue(b);
        }
    }

    /// <summary>Gathers whole blocks until the next one would push the run past <paramref name="batchRows"/>
    /// (a single larger block forms a run of its own and is split into several batches when decoded).</summary>
    private async ValueTask<Chunk?> ReadChunkAsync(long batchRows, long rowsLeft, bool useAsync, CancellationToken ct)
    {
        List<RawBlock> blocks = [];
        long rows = 0;
        while (rows < Math.Min(batchRows, rowsLeft))
        {
            var block = _pendingBlock ?? await ReadRawBlockAsync(useAsync, ct).ConfigureAwait(false);
            _pendingBlock = null;
            if (block is null) break;
            if (blocks.Count > 0 && rows + block.Count > batchRows)
            {
                _pendingBlock = block;
                break;
            }
            blocks.Add(block);
            rows += block.Count;
        }
        return blocks.Count == 0 ? null : new Chunk(blocks, Math.Min(rows, rowsLeft));
    }

    /// <summary>Reads the next non-empty block's raw bytes. Null at the end of the file.</summary>
    private async ValueTask<RawBlock?> ReadRawBlockAsync(bool useAsync, CancellationToken ct)
    {
        while (true)
        {
            if (!await EnsureAsync(1, useAsync, ct).ConfigureAwait(false)) return null;
            long count = await ReadLongAsync(useAsync, ct).ConfigureAwait(false);
            long size = await ReadLongAsync(useAsync, ct).ConfigureAwait(false);
            if (count < 0) throw new AvroFormatException($"Negative Avro block record count {count}.");
            if (size < 0 || size > Array.MaxLength - SyncSize) throw new AvroFormatException($"Invalid Avro block size {size}.");
            if (!await EnsureAsync((int)size + SyncSize, useAsync, ct).ConfigureAwait(false)) throw AvroSpanReader.Truncated();
            if (!_io.Span.Slice(_ioStart + (int)size, SyncSize).SequenceEqual(_sync))
                throw new AvroFormatException("Avro sync marker mismatch: the file is corrupt.");
            RawBlock? block = null;
            if (count > 0)
            {
                var data = new NativeByteBuffer((int)Math.Max(size, 1));
                _io.Span.Slice(_ioStart, (int)size).CopyTo(data.Span);
                block = new RawBlock(count, data, (int)size);
            }
            _ioStart += (int)size + SyncSize;
            if (block is not null) return block;
        }
    }

    /// <summary>Decodes a chunk on a pool thread into batches of at most BatchSize rows.</summary>
    private List<RecordBatch> DecodeChunk(Chunk chunk)
    {
        if (!_workers.TryTake(out var worker)) worker = new AvroBlockDecoder(_prepared!, _codec.Name);
        List<RecordBatch> output = [];
        try
        {
            long remaining = chunk.RowCap;
            foreach (var block in chunk.Blocks)
            {
                if (remaining == 0) break;
                ReadOnlySpan<byte> data = worker.Decompress(block.Data.Span[..block.Length]);
                long take = Math.Min(block.Count, remaining);
                DecodeBlock(worker, data, take, take == block.Count, output);
                remaining -= take;
            }
            if (worker.Length > 0) output.Add(worker.Export());
            _workers.Add(worker);
            return output;
        }
        catch
        {
            foreach (var b in output) b.Dispose();
            worker.Dispose(); // its builders may hold a partial row
            throw;
        }
        finally
        {
            foreach (var block in chunk.Blocks) block.Data.Release();
        }
    }

    private void DecodeBlock(AvroBlockDecoder worker, ReadOnlySpan<byte> data, long rows, bool wholeBlock, List<RecordBatch> output)
    {
        var r = new AvroSpanReader(data);
        for (long left = rows; left > 0;)
        {
            long n = Math.Min(left, _options.BatchSize - worker.Length);
            worker.Decode(ref r, n);
            left -= n;
            if (worker.Length == _options.BatchSize) output.Add(worker.Export());
        }
        if (wholeBlock && !r.IsAtEnd)
            throw new AvroFormatException($"An Avro block has {r.Remaining} bytes left after its last record.");
    }

    /// <summary>Waits for chunks still being decoded and frees everything they and the queues hold.</summary>
    private async ValueTask DrainParallelAsync(bool useAsync)
    {
        while (_inflight.TryDequeue(out var task))
        {
            try
            {
                var batches = useAsync ? await task.ConfigureAwait(false) : task.GetAwaiter().GetResult();
                foreach (var b in batches) b.Dispose();
            }
            catch
            {
                // The error was either already reported to the reader's consumer or is moot now that it is disposed.
            }
        }
        while (_ready.TryDequeue(out var b)) b.Dispose();
        _pendingBlock?.Data.Release();
        _pendingBlock = null;
        while (_workers.TryTake(out var w)) w.Dispose();
    }

    // ---------------------------------------------------------------- buffered input

    /// <summary>Makes at least <paramref name="n"/> bytes available at <c>_io[_ioStart..]</c>.
    /// False when the stream ends first with no bytes buffered (for n == 1 that is a clean end of file).</summary>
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
            int room = (int)Math.Min(_io.Capacity - _ioEnd, Math.Max(n - (_ioEnd - _ioStart), 1 << 20));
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
        if (!await EnsureAsync(10, useAsync, ct).ConfigureAwait(false) && _ioEnd == _ioStart) throw AvroSpanReader.Truncated();
        var r = new AvroSpanReader(_io.Span[_ioStart.._ioEnd]);
        long value = r.ReadLong();
        _ioStart += r.Position;
        return value;
    }

    private async ValueTask<byte[]> ReadBytesAsync(bool useAsync, CancellationToken ct)
    {
        long length = await ReadLongAsync(useAsync, ct).ConfigureAwait(false);
        if (length < 0 || length > Array.MaxLength) throw new AvroFormatException($"Invalid Avro bytes length {length}.");
        if (!await EnsureAsync((int)length, useAsync, ct).ConfigureAwait(false)) throw AvroSpanReader.Truncated();
        var bytes = _io.Span.Slice(_ioStart, (int)length).ToArray();
        _ioStart += (int)length;
        return bytes;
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
        DrainParallelAsync(false).AsTask().GetAwaiter().GetResult();
        ReleaseBuffers();
        if (!_leaveOpen) _stream.Dispose();
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await DrainParallelAsync(true).ConfigureAwait(false); // in-flight chunks finish on the pool; do not block a thread on them
        ReleaseBuffers();
        if (!_leaveOpen) await _stream.DisposeAsync().ConfigureAwait(false);
    }
}
