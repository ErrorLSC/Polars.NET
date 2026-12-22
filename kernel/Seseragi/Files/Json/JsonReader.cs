using Kaminari.Sazanami.Data.Generated;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Json.Reading;

namespace Kaminari.Seseragi.Files.Json;

/// <summary>
/// Reads JSON as Apache Arrow record batches in native memory: newline-delimited JSON (one object per line, as dataframe
/// engines' NDJSON readers read it) or one document (an array of objects, or a single object; see
/// <see cref="JsonReadOptions.Format"/>). The input is cut into chunks of whole lines or array elements, decoded on
/// several threads and handed over in order; a local file is read through a memory mapping, a store's object by ranged
/// reads, a stream in order (gzip, zlib and zstd input is decompressed on the way). Columns are given
/// (<see cref="JsonReadOptions.Schema"/>) or inferred from the first records; the input is checked to be UTF-8 and
/// JSON of the layout read.
/// </summary>
public sealed class JsonReader : IDisposable, IAsyncDisposable
{
    private readonly TextUnits _input;
    private readonly IDisposable? _owned;
    private readonly JsonReadOptions _options;
    private readonly JsonDecodeSettings _settings;
    private readonly RowFilter? _filter;
    private bool _read, _disposed;

    private JsonReader(TextUnits input, IDisposable? owned, JsonReadOptions options, JsonDecodeSettings settings, RowFilter? filter, bool exact)
    {
        _input = input;
        _owned = owned;
        _options = options;
        _settings = settings;
        _filter = filter;
        FiltersExactly = exact;
    }

    /// <summary>The columns read (after <see cref="JsonReadOptions.Columns"/>), the row index first when asked.</summary>
    public Schema Schema => _settings.Indexed ?? _filter?.Selected ?? _settings.Schema;

    /// <summary>
    /// Whether the rows delivered are exactly those <see cref="JsonReadOptions.Filter"/> keeps: true without a filter
    /// (or without <see cref="JsonReadOptions.FilterRows"/>, when every row is delivered as asked), false when a
    /// conjunct of it cannot be evaluated by the reader (the rows then include some the filter drops).
    /// </summary>
    public bool FiltersExactly { get; }

    /// <summary>Opens a file.</summary>
    public static JsonReader Open(string path, JsonReadOptions? options = null) =>
        DualMode.Sync(OpenPathAsync(path, options ?? new JsonReadOptions(), useAsync: false, default));

    /// <inheritdoc cref="Open(string, JsonReadOptions?)"/>
    public static Task<JsonReader> OpenAsync(string path, JsonReadOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenPathAsync(path, options ?? new JsonReadOptions(), useAsync: true, cancellationToken).AsTask();

    /// <summary>Opens a stream (read from its position; left open with <see cref="JsonReadOptions.LeaveOpen"/>).</summary>
    public static JsonReader Open(Stream stream, JsonReadOptions? options = null) =>
        DualMode.Sync(OpenStreamAsync(stream, options ?? new JsonReadOptions(), useAsync: false, default));

    /// <inheritdoc cref="Open(Stream, JsonReadOptions?)"/>
    public static Task<JsonReader> OpenAsync(Stream stream, JsonReadOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenStreamAsync(stream, options ?? new JsonReadOptions(), useAsync: true, cancellationToken).AsTask();

    /// <summary>Opens data read at offsets (an object in a store, memory); the caller keeps it open while reading.</summary>
    public static JsonReader Open(IRandomAccess source, JsonReadOptions? options = null) =>
        DualMode.Sync(OpenSourceAsync(source, null, options ?? new JsonReadOptions(), mappable: false, useAsync: false, default));

    /// <inheritdoc cref="Open(IRandomAccess, JsonReadOptions?)"/>
    public static Task<JsonReader> OpenAsync(IRandomAccess source, JsonReadOptions? options = null, CancellationToken cancellationToken = default) =>
        OpenSourceAsync(source, null, options ?? new JsonReadOptions(), mappable: false, useAsync: true, cancellationToken).AsTask();

    /// <summary>Opens bytes in memory (UTF-8), read in place: the caller keeps them unchanged while reading.</summary>
    public static JsonReader Open(ReadOnlyMemory<byte> bytes, JsonReadOptions? options = null) =>
        DualMode.Sync(OpenSourceAsync(new MemoryRandomAccess(bytes), null, options ?? new JsonReadOptions(), mappable: false, useAsync: false, default));

    /// <summary>
    /// Opens JSON text (a string): it is encoded to UTF-8 once (long text in pieces side by side, on the threads the
    /// options allow), into native memory the reader keeps. Unpaired surrogates are refused (<see cref="JsonFormatException"/>).
    /// </summary>
    public static JsonReader Parse(ReadOnlySpan<char> json, JsonReadOptions? options = null)
    {
        options ??= new JsonReadOptions();
        if (!Utf16Utf8.TryToUtf8(json, options.MaxDegreeOfParallelism, out var buffer, out int length, out int invalid))
            throw new JsonFormatException($"The text holds an unpaired surrogate at character {invalid}.");
        // The reader owns the bytes from here (released with it, or when opening fails).
        var source = new MemoryRandomAccess(buffer.Memory[..length]);
        return DualMode.Sync(OpenSourceAsync(source, buffer, options, mappable: false, useAsync: false, default));
    }

    /// <summary>Reads the records of the file at <paramref name="path"/> as rows of <typeparamref name="T"/> (see <see cref="JsonReader{T}"/>).</summary>
    /// <inheritdoc cref="JsonReader{T}.Open(string, Expression{Func{T, bool}}?, JsonReadOptions?)" path="/exception"/>
    public static List<T> ReadList<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, Expression<Func<T, bool>>? where = null,
        JsonReadOptions? options = null)
    {
        using JsonReader<T> reader = JsonReader<T>.Open(path, where, options);
        return reader.ReadList();
    }

    /// <inheritdoc cref="ReadList{T}(string, Expression{Func{T, bool}}?, JsonReadOptions?)"/>
    public static async Task<List<T>> ReadListAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path,
        Expression<Func<T, bool>>? where = null, JsonReadOptions? options = null, CancellationToken cancellationToken = default)
    {
        JsonReader<T> reader = await JsonReader<T>.OpenAsync(path, where, options, cancellationToken).ConfigureAwait(false);
        await using var readerDisposal = reader.ConfigureAwait(false);
        return await reader.ReadListAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads JSON text as rows of <typeparamref name="T"/> (see <see cref="JsonReader{T}"/>; named apart from
    /// <see cref="ReadList{T}(string, Expression{Func{T, bool}}?, JsonReadOptions?)"/>, which takes a path).
    /// </summary>
    /// <inheritdoc cref="JsonReader{T}.Open(string, Expression{Func{T, bool}}?, JsonReadOptions?)" path="/exception"/>
    public static List<T> ParseList<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(ReadOnlySpan<char> json,
        Expression<Func<T, bool>>? where = null, JsonReadOptions? options = null)
    {
        using JsonReader<T> reader = JsonReader<T>.Parse(json, where, options);
        return reader.ReadList();
    }

    private static ValueTask<JsonReader> OpenPathAsync(string path, JsonReadOptions options, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(path);
        var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1,
            useAsync ? FileOptions.RandomAccess | FileOptions.Asynchronous : FileOptions.RandomAccess);
        RandomAccessSource source;
        try { source = new RandomAccessSource(stream, leaveOpen: false, null, mappable: options.MemoryMap == JsonMemoryMap.Auto); }
        catch
        {
            stream.Dispose();
            throw;
        }
        return OpenSourceAsync(source, source, options, mappable: true, useAsync, ct);
    }

    private static async ValueTask<JsonReader> OpenStreamAsync(Stream stream, JsonReadOptions options, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(stream);
        if (stream.CanSeek)
        {
            var source = new RandomAccessSource(stream, options.LeaveOpen, null);
            return await OpenSourceAsync(source, source, options, mappable: false, useAsync, ct).ConfigureAwait(false);
        }
        // A stream read in order: its first bytes tell whether it is compressed.
        byte[] head;
        try
        {
            head = await StreamInput.HeadAsync(stream, useAsync, ct).ConfigureAwait(false);
        }
        catch when (!options.LeaveOpen)
        {
            await stream.DisposeAsync().ConfigureAwait(false);
            throw;
        }
        var prefixed = new PrefixedStream(head, stream, options.LeaveOpen);
        Stream data = StreamInput.Decompressed(prefixed, head, out _);
        TextUnits input = options.Format == JsonFormat.Document
            ? JsonDocumentInput.Of(data, leaveOpen: false, options.UnitBytes)
            : new StreamInput(data, leaveOpen: false, options.UnitBytes, JsonLinesCut.Instance);
        return await CreateAsync(input, null, options, useAsync, ct).ConfigureAwait(false);
    }

    private static async ValueTask<JsonReader> OpenSourceAsync(IRandomAccess source, IDisposable? owned, JsonReadOptions options, bool mappable,
        bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(source);
        TextUnits input;
        try
        {
            input = await InputAsync(source, options.Format, mappable && options.MemoryMap == JsonMemoryMap.Auto, options.UnitBytes,
                options.MaxDegreeOfParallelism, useAsync, ct).ConfigureAwait(false);
        }
        catch
        {
            owned?.Dispose();
            throw;
        }
        return await CreateAsync(input, owned, options, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The input of <paramref name="source"/> (which the caller keeps open while it is read): gzip, zlib and zstd found by
    /// the first bytes and read in order; else lines cut into blocks, a document scanned (in parallel, by
    /// <paramref name="threads"/>); a local file mapped when <paramref name="map"/> says so.
    /// </summary>
    internal static async ValueTask<TextUnits> InputAsync(IRandomAccess source, JsonFormat format, bool map, int unitBytes, int threads,
        bool useAsync, CancellationToken ct)
    {
        byte[] head = await StreamInput.HeadAsync(new RandomAccessStream(source, 0), useAsync, ct).ConfigureAwait(false);
        Stream decompressed = StreamInput.Decompressed(new RandomAccessStream(source, 0), head, out bool compressed);
        return (compressed, format) switch
        {
            (true, JsonFormat.Document) => JsonDocumentInput.Of(decompressed, leaveOpen: false, unitBytes),
            (true, _) => new StreamInput(decompressed, leaveOpen: false, unitBytes, JsonLinesCut.Instance),
            (false, JsonFormat.Document) => JsonDocumentInput.Of(source, null, map, unitBytes, threads),
            _ => new BlockInput(source, null, map, unitBytes, JsonLinesCut.Instance),
        };
    }

    private static async ValueTask<JsonReader> CreateAsync(TextUnits input, IDisposable? owned, JsonReadOptions options, bool useAsync, CancellationToken ct)
    {
        try
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDegreeOfParallelism);
            if (options.InferSchemaLength is <= 0) throw new ArgumentOutOfRangeException(nameof(options), "InferSchemaLength is at least 1 (null infers from the whole input).");
            if (options.MaxRows is < 0) throw new ArgumentOutOfRangeException(nameof(options), "MaxRows cannot be negative.");
            if (options.Schema is not null && options.SchemaOverrides is not null)
                throw new ArgumentException("Give either a schema or schema overrides, not both.", nameof(options));
            if (!Enum.IsDefined(options.Format)) throw new ArgumentOutOfRangeException(nameof(options), $"Unknown JSON format {options.Format}.");
            Schema schema = options.Schema ?? await InferAsync(input, options, useAsync, ct).ConfigureAwait(false);
            if (options.SchemaOverrides is { } overrides) schema = Override(schema, overrides);
            // A document's fields the inference did not see are errors (lines pass them over, as NDJSON readers do).
            bool strict = options.Format == JsonFormat.Document && options.Schema is null && !options.IgnoreErrors;
            var (settings, filter, exact) = Prepare(schema, options.Columns, options.FilterRows ? options.Filter : null, options, strict);
            return new JsonReader(input, owned, options, settings, filter, exact);
        }
        catch
        {
            input.Dispose();
            owned?.Dispose();
            throw;
        }
    }

    /// <summary>
    /// What decoding the columns <paramref name="columns"/> of <paramref name="full"/> takes (all when null), and the row
    /// filter of <paramref name="filter"/> (null: none) with whether it is exact; the columns the filter reads are decoded
    /// too, the others passed over (strictly: only those, see <see cref="JsonDecodeSettings"/>). Fails when a column's
    /// type has no decoder.
    /// </summary>
    internal static (JsonDecodeSettings Settings, RowFilter? Filter, bool Exact) Prepare(Schema full, IReadOnlyList<string>? columns, ScalarExpr? filter,
        JsonReadOptions options, bool strict)
    {
        Schema schema = full;
        List<string> passedOver = [];
        if (columns is not null) schema = Project(full, columns, passedOver);
        RowFilter? rows = null;
        bool exact = true;
        if (filter is not null)
        {
            rows = RowFilter.Create(full, schema, filter, out exact);
            schema = rows.Decoded;
            passedOver = [.. full.FieldsList.Where(f => schema.GetFieldIndex(f.Name) < 0).Select(f => f.Name)];
        }
        var settings = new JsonDecodeSettings(schema, options.BatchSize, options.IgnoreErrors, strict, passedOver, options.KeysIgnoreCase)
        {
            Indexed = Indexed(rows?.Selected ?? schema, options.RowIndexColumn),
        };
        Validate(settings);
        return (settings, rows, exact);
    }

    // The batches' schema with the row index column first (null without one).
    private static Schema? Indexed(Schema delivered, string? rowIndex)
    {
        if (rowIndex is null) return null;
        if (rowIndex.Length == 0) throw new ArgumentException("The row index column needs a name.", "options");
        if (delivered.GetFieldIndex(rowIndex) >= 0)
            throw new ArgumentException($"The row index column '{rowIndex}' has the name of another column read.", "options");
        return new Schema([new Field(rowIndex, Int64Type.Default, nullable: false), .. delivered.FieldsList], delivered.Metadata);
    }

    // The columns of the first records (all of them without a length), as if every record were taken in in input order (as
    // dataframe engines fold record types: the fields' order depends on it).
    // A document without elements (or of empty objects only) has no columns.
    private static async ValueTask<Schema> InferAsync(TextUnits input, JsonReadOptions options, bool useAsync, CancellationToken ct)
    {
        using var root = new JsonShape("");
        bool document = options.Format == JsonFormat.Document;
        await ObserveAsync(root, input, document, options.InferSchemaLength, options.MaxDegreeOfParallelism, options.UnitBytes,
            useAsync, aheadAsync: useAsync, ct).ConfigureAwait(false);
        if (root.Records == 0 && !document) throw new JsonFormatException("The input holds no records to infer the columns from (give a schema).");
        return new Schema(root.Columns(options.ViewTypes), null);
    }

    /// <summary>
    /// Takes the first <paramref name="records"/> records of <paramref name="input"/> (all when null) into
    /// <paramref name="root"/>, as in input order; errors name the line (and the array index) in the input. Units after the
    /// first are taken in apart, side by side, and merged in order when they bring no new field (merging them then changes
    /// no field's place); a unit that brings one, holds a failure or the sample's end is walked in order.
    /// </summary>
    /// <remarks>
    /// <paramref name="threads"/> units of about <paramref name="unitBytes"/> are taken in at once at most.
    /// <paramref name="aheadAsync"/>: whether those side by side are awaited, as <paramref name="useAsync"/> says, or always
    /// for a source whose reads wait on the network (blocking work items only over reads that complete where they are made).
    /// </remarks>
    internal static async ValueTask ObserveAsync(JsonShape root, TextUnits input, bool document, int? records, int threads, int unitBytes, bool useAsync,
        bool aheadAsync, CancellationToken ct)
    {
        long before = root.Records, lines = 0, limit = records is int count ? before + count : long.MaxValue;
        long densest = 0; // the most records a unit held
        int first = 0, refused = 0; // the unit of the window's item 0; the units in a row that brought new fields
        OrderedWindow<JsonSample>? ahead = null;
        try
        {
            for (int i = 0; root.Records < limit && (input.Count < 0 || i < input.Count); i++)
            {
                long taken = root.Records;
                if (Ahead(i) is { } window)
                {
                    using JsonSample sample = aheadAsync ? await window.TakeAsync(i - first).ConfigureAwait(false) : window.Take(i - first);
                    if (sample.End) break;
                    if (sample.Shape is { } shape && shape.Records <= limit - taken)
                    {
                        if (root.Covers(shape))
                        {
                            root.Merge(shape);
                            lines += sample.Lines;
                            densest = Math.Max(densest, shape.Records);
                            refused = 0;
                            continue;
                        }
                        refused++;
                    }
                }
                using TextUnitBytes? bytes = await input.GetAsync(i, useAsync, ct).ConfigureAwait(false);
                if (bytes is null) break;
                var (unitLines, error) = JsonDecode.Observe(root, bytes, document, limit);
                if (error is not null) throw error.At(lines, taken - before);
                lines += unitLines;
                densest = Math.Max(densest, root.Records - taken);
            }
        }
        finally
        {
            if (ahead is not null) await ahead.DisposeAsync().ConfigureAwait(false);
        }

        // The window unit i is taken from, the units after it started as far as the sample surely reaches (none past it: a
        // stream is not read for them); null: the unit is walked in order (the first ones, a sample about to end, one
        // thread, or records whose fields keep changing: each unit would be walked twice).
        OrderedWindow<JsonSample>? Ahead(int i)
        {
            long left = limit - root.Records;
            if (threads < 2 || refused >= RefusedInARow || densest == 0 || left < densest) return null;
            if (ahead is null)
            {
                first = i;
                ahead = new OrderedWindow<JsonSample>(0, (item, token) => SampleAsync(first + item, token), threads, _ => unitBytes, 2L * threads * unitBytes, aheadAsync, ct);
            }
            // Units walked in order since the last one taken: the window is behind for good.
            else if (ahead.Next != i - first) return null;
            long end = i + Math.Min(left / densest, 2L * threads);
            ahead.Grow((int)(input.Count < 0 ? end : Math.Min(end, input.Count)) - first);
            return ahead;
        }

        // A stream's read is not cancelled with the window: the units after the sample are still to be read from it.
        async ValueTask<JsonSample> SampleAsync(int index, CancellationToken token)
        {
            using TextUnitBytes? unit = await input.GetAsync(index, aheadAsync, input.ReadOnce ? ct : token).ConfigureAwait(false);
            return JsonSample.Of(unit, document, root.Apart());
        }
    }

    // The units in a row that bring new fields after which the inference goes on in order.
    private const int RefusedInARow = 8;

    /// <summary>The inferred <paramref name="schema"/> with the columns <paramref name="overrides"/> names typed so (each must be one of them).</summary>
    internal static Schema Override(Schema schema, IReadOnlyDictionary<string, IArrowType> overrides)
    {
        var unknown = overrides.Keys.Where(k => schema.GetFieldIndex(k) < 0).ToList();
        if (unknown.Count > 0) throw new ArgumentException($"The inferred columns have none named {string.Join(", ", unknown)}.", nameof(overrides));
        return new Schema([.. schema.FieldsList.Select(f => overrides.TryGetValue(f.Name, out IArrowType? t) ? new Field(f.Name, t, true) : f)], schema.Metadata);
    }

    // The columns named, in schema order; the others are passed over.
    private static Schema Project(Schema schema, IReadOnlyList<string> columns, List<string> passedOver)
    {
        var unknown = columns.Where(c => schema.GetFieldIndex(c) < 0).ToList();
        if (unknown.Count > 0) throw new ArgumentException($"There are no columns named {string.Join(", ", unknown)}.", nameof(columns));
        var wanted = columns.ToHashSet();
        passedOver.AddRange(schema.FieldsList.Where(f => !wanted.Contains(f.Name)).Select(f => f.Name));
        return new Schema([.. schema.FieldsList.Where(f => wanted.Contains(f.Name))], schema.Metadata);
    }

    // Every column's type has a decoder (fails with NotSupportedException otherwise).
    private static void Validate(JsonDecodeSettings settings)
    {
        using var scratch = new JsonScratch();
        using NativeStructBuilder? builder = settings.Builder();
        using StructColumn? root = settings.Root(builder, scratch);
    }

    /// <summary>The records as record batches (each the caller's to dispose); a stream is read once.</summary>
    public IEnumerable<RecordBatch> ReadBatches()
    {
        Begin();
        return DualMode.Blocking(ReadCoreAsync(useAsync: false, default));
    }

    /// <inheritdoc cref="ReadBatches"/>
    public IAsyncEnumerable<RecordBatch> ReadBatchesAsync(CancellationToken cancellationToken = default)
    {
        Begin();
        return ReadCoreAsync(useAsync: true, cancellationToken);
    }

    // The units taken in order (blocking: decoded here when no helper has started one), their batches delivered.
    private async IAsyncEnumerable<RecordBatch> ReadCoreAsync(bool useAsync, [EnumeratorCancellation] CancellationToken ct)
    {
        long max = _options.MaxRows ?? long.MaxValue, rows = 0, records = 0, lines = 0;
        OrderedWindow<JsonUnit> window = Window(useAsync, ct); // asynchronously: the units ahead awaited, not waited for
        await using var windowDisposal = window.ConfigureAwait(false);
        for (int i = 0; rows < max && Has(window, i); i++)
        {
            JsonUnit unit = useAsync ? await window.TakeAsync(i).ConfigureAwait(false) : window.Take(i);
            try
            {
                // A failure past the rows asked is not the reader's (the unit decoded up to MaxRows of its own, not of
                // the whole input): the unit is decoded again up to them.
                if (unit.Error is not null && _filter is null && rows + unit.Rows >= max)
                {
                    unit.Dispose();
                    unit = await DecodeAsync(i, max - rows, useAsync, ct).ConfigureAwait(false);
                }
                if (unit.Error is { } error) throw error.At(lines, records);
                if (unit.End) yield break;
                if (_filter is null && rows + unit.Rows > max)
                {
                    unit.Dispose();
                    unit = await DecodeAsync(i, max - rows, useAsync, ct).ConfigureAwait(false);
                    if (unit.Error is { } again) throw again.At(lines, records);
                }
                for (int k = 0; k < unit.Batches.Count && rows < max; k++)
                {
                    RecordBatch batch = unit.Batches[k]!;
                    unit.Batches[k] = null;
                    if (_settings.Indexed is not null) RowNumbers.Shift(batch.Column(0), records);
                    // Filtered rows are counted as they are delivered: the last batch is cut to the limit.
                    if (rows + batch.Length > max) batch = ArrowBatches.Head(batch, (int)(max - rows));
                    rows += batch.Length;
                    yield return batch;
                }
                lines += unit.Lines;
                records += unit.Rows;
            }
            finally
            {
                unit.Dispose();
                _input.Release(i);
            }
        }
    }

    private void Begin()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_input.ReadOnce && _read) throw new InvalidOperationException("A stream is read once.");
        _read = true;
    }

    // Units decoded ahead of the reader, as many as the threads, within a budget of input bytes.
    private OrderedWindow<JsonUnit> Window(bool async, CancellationToken ct)
    {
        int threads = _options.MaxDegreeOfParallelism;
        long max = _options.MaxRows ?? long.MaxValue;
        int unit = _options.UnitBytes;
        // A filter decides the rows delivered after decoding: every record of a unit is decoded.
        if (_filter is not null) max = long.MaxValue;
        return new OrderedWindow<JsonUnit>(Math.Max(0, _input.Count), (i, token) => new ValueTask<JsonUnit>(DecodeAsync(i, max, useAsync: false, token)), threads,
            _ => unit, 2L * threads * unit, async, ct, opened: _options.MaxRows is null);
    }

    // Whether unit i may exist: below the count, or (a stream) found as it is read, the window grown to it.
    private bool Has(OrderedWindow<JsonUnit> window, int i)
    {
        if (_input.Count >= 0) return i < _input.Count;
        window.Grow(i + 2 * _options.MaxDegreeOfParallelism);
        return true;
    }

    private async Task<JsonUnit> DecodeAsync(int index, long maxRows, bool useAsync, CancellationToken ct)
    {
        using TextUnitBytes? bytes = await _input.GetAsync(index, useAsync, ct).ConfigureAwait(false);
        return bytes is null ? JsonUnit.EndOfInput : Decode(bytes, _settings, _filter, _options.Format == JsonFormat.Document, maxRows);
    }

    /// <summary>
    /// A unit's records decoded (up to <paramref name="maxRows"/>), filtered, and numbered from the unit's first record
    /// when a row index is asked (<see cref="JsonDecodeSettings.Indexed"/>: the numbers are shifted by the records before
    /// the unit as it is delivered).
    /// </summary>
    internal static JsonUnit Decode(TextUnitBytes bytes, JsonDecodeSettings settings, RowFilter? filter, bool document, long maxRows)
    {
        JsonUnit unit = document ? JsonDecode.DecodeDocument(bytes, settings, maxRows) : JsonDecode.Decode(bytes.Memory.Span, bytes.FileStart, settings, maxRows);
        if (unit.Error is null && (filter is not null || settings.Indexed is not null)) Deliverable(unit, filter, settings.Indexed);
        return unit;
    }

    // A unit's batches filtered and numbered (on the thread that decoded it); batches left without rows are dropped.
    private static void Deliverable(JsonUnit unit, RowFilter? rowFilter, Schema? indexed)
    {
        try
        {
            int kept = 0;
            long first = 0; // the unit's records before the batch
            for (int k = 0; k < unit.Batches.Count; k++)
            {
                RecordBatch batch = unit.Batches[k]!;
                unit.Batches[k] = null;
                int length = batch.Length;
                ulong[]? mask = null;
                RecordBatch? output = rowFilter is null ? batch : rowFilter.Apply(batch, out mask);
                if (output is not null && indexed is not null) output = Numbered(output, indexed, first, mask);
                first += length;
                if (output is not null) unit.Batches[kept++] = output;
            }
            unit.Batches.RemoveRange(kept, unit.Batches.Count - kept);
        }
        catch
        {
            unit.Dispose();
            throw;
        }

        // The batch with its rows' numbers first: from the batch's first record, the rows a filter kept.
        static RecordBatch Numbered(RecordBatch batch, Schema indexed, long first, ulong[]? kept)
        {
            IArrowArray numbers;
            try
            {
                numbers = kept is null ? RowNumbers.Range(first, batch.Length) : RowNumbers.Selected(first, kept, batch.Length);
            }
            catch
            {
                batch.Dispose();
                throw;
            }
            return new RecordBatch(indexed, [numbers, .. batch.Arrays], batch.Length);
        }
    }

    /// <summary>Releases the input (and closes a file or stream the reader owns).</summary>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _input.Dispose();
        _owned?.Dispose();
    }

    /// <inheritdoc cref="Dispose"/>
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}
