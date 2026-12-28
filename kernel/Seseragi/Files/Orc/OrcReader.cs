using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Network;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// Reads an ORC file's stripes as Arrow record batches in native memory, a batch per stripe (the rows a filter keeps).
/// </summary>
/// <remarks>
/// Columns map as pyarrow reads them: BOOLEAN, BYTE, SHORT, INT, LONG, FLOAT and DOUBLE to their Arrow types; STRING,
/// VARCHAR and CHAR to strings as stored (CHAR's padding kept); BINARY to binaries; DATE to Date32; TIMESTAMP to
/// zone-less nanoseconds holding the writer's wall clock (its zone's rules from the system's time zone database),
/// TIMESTAMP_INSTANT to nanoseconds in UTC (values beyond the nanosecond range, before 1677 or after 2262, are refused:
/// a dataset whose schema declares microseconds reads them); DECIMAL to Decimal128 of its precision and scale (values
/// brought to the scale exactly, else refused; Hive 0.11's decimals without a precision as decimal(38, 6)); LIST, MAP
/// (keys never null) and STRUCT to their Arrow types; UNION to a struct of its tag and a field per member, only the
/// chosen member set; a struct without fields reads as nulls (Arrow has no struct without fields). A file whose root
/// type is not a struct has one column, <c>value</c>; selecting no column gives batches of rows without columns. Encrypted columns (ORC
/// column encryption) are refused: this reader holds no keys, and the masked copy the file keeps for readers without
/// one is not the data; leave them out of <see cref="OrcReadOptions.Columns"/> to read the others.
/// </remarks>
public sealed partial class OrcReader : IDisposable
{
    private readonly OrcFile _file;
    private readonly OrcReadOptions _options;
    private readonly Schema _batch;
    private readonly OrcColumn[] _columns;
    private readonly bool[] _needed;
    private readonly RowFilter? _filter;
    private readonly OrcStripePruning? _pruning;
    private bool[]? _ruledOut; // the stripes the filter's statistics rule out (once pruned)
    private readonly bool[]? _indexed; // by ORC column, those whose row indexes rule on a stripe's row groups (null: none do)
    private readonly bool[]? _bloomed; // by ORC column, those whose Bloom filters do (none when the file's are not taken)
    private readonly bool _blooms; // whether the file's Bloom filters are taken
    private long _groupsPruned, _groupsNotSelected;
    private int _stripesSkippedByGroups, _stripesSeeked, _stripesNotSeekable, _stripesReadAgain;
    private readonly int[] _neededColumns; // the ORC columns decoded (their streams read)
    private readonly RootColumn? _root;
    private readonly long[] _starts; // per stripe, the number of its first row in the file
    private readonly bool _fullChunks; // whether the file's writer fills every chunk of a stream but its last (OrcSeekIndex.FillsChunks)
    private OrcDecoding _decoding = new();
    private bool _disposed;

    internal OrcReader(OrcFile file, OrcReadOptions options)
    {
        options.Validate();
        _file = file;
        _options = options;
        OrcSchema schema = file.OrcSchema;
        Schema named = options.Names ?? schema.Schema;
        if (named.FieldsList.Count != schema.Schema.FieldsList.Count)
            throw new ArgumentException($"The names given hold {named.FieldsList.Count} columns, the ORC file {schema.Schema.FieldsList.Count}.", nameof(options));
        List<Field> fields = [];
        List<int> columns = [];
        for (int i = 0; i < named.FieldsList.Count; i++)
        {
            Field field = named.FieldsList[i];
            if (options.Types?.TryGetValue(field.Name, out IArrowType? type) == true)
                field = new Field(field.Name, DecodedAs(schema, schema.Columns[i], field.DataType, type), field.IsNullable, field.Metadata);
            fields.Add(field);
            columns.Add(schema.Columns[i]);
        }
        // The filter rules stripes out by their statistics (with FilterRows or not), over the file's columns as decoded.
        if (options.Filter is { } given) _pruning = OrcStripePruning.Create(file, [.. fields.Select((f, i) => (named.FieldsList[i], f, columns[i]))], given);
        // Row groups by the row index (and Bloom filters) of the filter's columns, when the file has one.
        if ((_pruning is not null || options.KeepGroups is not null) && options.PruneRowGroups && file.RowIndexStride > 0)
        {
            _indexed = new bool[schema.Types.Length];
            _bloomed = new bool[schema.Types.Length];
            if (_pruning is not null)
            {
                foreach (int c in _pruning.Columns) _indexed[c] = true;
                _blooms = OrcStripePruning.TrustsBlooms(file.Footer.Writer, file.Footer.SoftwareVersion);
                if (_blooms) foreach (int c in _pruning.BloomColumns) _bloomed[c] = true;
            }
        }
        _fullChunks = OrcSeekIndex.FillsChunks(file.Footer.Writer, file.Footer.SoftwareVersion);
        _starts = new long[file.StripeCount];
        for (int s = 1; s < _starts.Length; s++) _starts[s] = _starts[s - 1] + file.StripeRows(s - 1);
        var full = new Schema(fields, null);
        Schema selected = options.Columns is null ? full : Select(full, options.Columns);
        string? rowIndex = options.RowIndexColumn;
        if (rowIndex is not null && full.GetFieldIndex(rowIndex) >= 0)
            throw new ArgumentException($"The row index column '{rowIndex}' has the name of a column of the file.", nameof(options));
        // The batches decoded: the row index first, then the columns read (the filter's too), which the filter narrows to the selected ones.
        Schema withIndex = rowIndex is null ? full : Prepend(rowIndex, full), selectedWithIndex = rowIndex is null ? selected : Prepend(rowIndex, selected);
        if (options.Filter is { } filter && options.FilterRows)
        {
            _filter = RowFilter.Create(withIndex, selectedWithIndex, filter, out bool exact);
            FiltersExactly = exact;
            _batch = _filter.Decoded;
            if (rowIndex is not null && _batch.GetFieldIndex(rowIndex) != 0) throw new InvalidOperationException("The row index column must come first.");
        }
        else
        {
            FiltersExactly = options.Filter is null;
            _batch = selectedWithIndex;
        }
        Schema = _filter?.Selected ?? _batch;
        if (options.FilterRows) _batch = Staged(_batch, withIndex);
        // The decoders of the decoded columns, and the column ids their subtrees span.
        _needed = new bool[schema.Types.Length];
        List<OrcColumn> decoders = [];
        foreach (Field field in _batch.FieldsList.Skip(rowIndex is null ? 0 : 1))
        {
            int index = fields.FindIndex(f => ReferenceEquals(f, field));
            int column = columns[index];
            int end = schema.SubtreeEnd(column);
            CheckEncryption(file.Footer, schema, field.Name, column, end);
            for (int c = column; c < end; c++) _needed[c] = true;
            decoders.Add(OrcColumn.Create(schema, column, field.Name, field.DataType));
        }
        _columns = [.. decoders];
        if (schema.Types[0].Kind == OrcTypeKind.Struct)
        {
            _root = new RootColumn();
            _needed[0] = true;
        }
        _neededColumns = [.. Enumerable.Range(0, _needed.Length).Where(c => _needed[c])];
    }

    /// <summary>The schema of the batches: the row index first (when asked), then the selected columns in file order.</summary>
    public Schema Schema { get; }

    /// <summary>Whether the rows delivered are exactly those the filter keeps (true without a filter).</summary>
    public bool FiltersExactly { get; }

    /// <summary>Reads the batches in order (a stripe each, the empty ones left out).</summary>
    /// <exception cref="OrcFormatException">A stripe is damaged, or holds a value its Arrow type cannot hold exactly.</exception>
    public IEnumerable<RecordBatch> ReadBatches() => DualMode.Blocking(ReadBatchesCoreAsync(useAsync: false, default));

    /// <inheritdoc cref="ReadBatches"/>
    public IAsyncEnumerable<RecordBatch> ReadBatchesAsync(CancellationToken cancellationToken = default) => ReadBatchesCoreAsync(useAsync: true, cancellationToken);

    private async IAsyncEnumerable<RecordBatch> ReadBatchesCoreAsync(bool useAsync, [EnumeratorCancellation] CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        await PruneAsync(useAsync, ct).ConfigureAwait(false);
        long max = _options.MaxRows ?? long.MaxValue, delivered = 0;
        for (int s = 0; s < _file.StripeCount && delivered < max; s++)
        {
            RecordBatch? kept = await ReadStripeAsync(s, max - delivered, useAsync, ct).ConfigureAwait(false);
            if (kept is null) continue;
            if (kept.Length > max - delivered) kept = ArrowBatches.Head(kept, (int)(max - delivered));
            delivered += kept.Length;
            yield return kept;
        }
    }

    /// <summary>Whether stripe <paramref name="index"/> holds rows to read (rows at all, some of them selected).</summary>
    internal bool Reads(int index) => _file.StripeRows(index) > 0 && (_options.Rows is not { } rows || rows.Bounds(_starts[index], _file.StripeRows(index)).End > 0)
        && _ruledOut?[index] != true;

    /// <summary>The stripes the filter's statistics ruled out (for tests).</summary>
    internal int StripesPruned { get; private set; }

    /// <summary>The row groups the filter's row indexes and Bloom filters ruled out in the stripes read so far (for tests).</summary>
    internal long GroupsPruned => Interlocked.Read(ref _groupsPruned);

    /// <summary>The row groups holding none of the rows <see cref="OrcReadOptions.Rows"/> selects, left out of the stripes read so far (for tests).</summary>
    internal long GroupsNotSelected => Interlocked.Read(ref _groupsNotSelected);

    /// <summary>The stripes read so far whose every row group was ruled out: their data not read (for tests).</summary>
    internal int StripesSkippedByGroups => Volatile.Read(ref _stripesSkippedByGroups);

    /// <summary>The stripes read so far as runs of the row groups left, from their positions (for tests).</summary>
    internal int StripesSeeked => Volatile.Read(ref _stripesSeeked);

    /// <summary>The stripes read so far whose decode from positions failed, read again whole (see <see cref="ReadsAgainWhole"/>; for tests).</summary>
    internal int StripesReadAgain => Volatile.Read(ref _stripesReadAgain);

    /// <summary>The runs of groups that began in a chunk decompressed for the run before (for tests).</summary>
    internal long ChunksReused => Interlocked.Read(ref _chunksReused);

    private long _chunksReused;

    /// <summary>The stripes with row groups ruled out read front to back instead, their positions doubtful (for tests).</summary>
    internal int StripesNotSeekable => Volatile.Read(ref _stripesNotSeekable);

    /// <summary>
    /// The row groups of a slice at most (see <see cref="OrcReadOptions.SliceRows"/>). A stripe filtered in stages has a slice for each of the read's threads, shared
    /// among the file's stripes, where these are not too small: its threads wait for each other between the stages, and the tests of its rows are a slice's work each. Smaller ones cost more than they share out: a chunk that
    /// two slices reach into is decompressed for both. Measured (TPC-H's tables in stripes of 64 MB, 16 threads): the tables of one stripe up to a third faster, those of three as fast.
    /// </summary>
    private long SliceGroups(long stripeRows) =>
        Math.Max(1, (_stages is null ? _options.SliceRows : Math.Min(_options.SliceRows, Math.Max(FewestSliceRows, stripeRows / Math.Max(1, _options.Threads / Math.Max(1, _file.StripeCount))))) / _file.RowIndexStride);

    private const long FewestSliceRows = 65_536;

    /// <summary>
    /// Rules out, once, the stripes whose statistics show that no row passes the filter: by the file's statistics
    /// first (all of them when the file holds none), then, when more than one stripe is left to read, by each stripe's
    /// (read from the file's metadata, cached by the file). Statistics a stripe lacks keep it. Gives the stripes ruled out.
    /// </summary>
    internal async ValueTask<int> PruneAsync(bool useAsync, CancellationToken ct)
    {
        if (_pruning is null || _ruledOut is not null) return StripesPruned;
        var ruledOut = new bool[_file.StripeCount];
        if (!_pruning.MightMatch(_file.FileStatistics, _file.RowCount)) ruledOut.AsSpan().Fill(true);
        else if (Enumerable.Range(0, _file.StripeCount).Count(Reads) > 1)
        {
            OrcColumnStatistics[][] stripes = await _file.ReadStripeStatisticsAsync(useAsync, ct).ConfigureAwait(false);
            if (stripes.Length == _file.StripeCount)
            {
                for (int s = 0; s < stripes.Length; s++)
                    ruledOut[s] = Reads(s) && !_pruning.MightMatch(stripes[s], _file.StripeRows(s));
            }
        }
        StripesPruned = ruledOut.Count(r => r);
        _ruledOut = ruledOut;
        return StripesPruned;
    }

    /// <summary>
    /// The rows of stripe <paramref name="index"/> the reader delivers (those selected and kept by the filter); null when
    /// none. Without a filter, rows are decoded only as far as <paramref name="wanted"/> rows delivered need. A stripe
    /// whose decode from positions fails is read again whole (<see cref="ReadsAgainWhole"/>), with a decoding made anew.
    /// </summary>
    internal async ValueTask<RecordBatch?> ReadStripeAsync(int index, long wanted, bool useAsync, CancellationToken ct)
    {
        if (!Reads(index)) return null;
        int sideBySide = 0;
        using (OrcStripe stripe = await FetchStripeAsync(index, useAsync, ct).ConfigureAwait(false))
        {
            try
            {
                return Deliver(stripe, wanted, _decoding, threads: null, parallel: false, order: 0, ref sideBySide);
            }
            catch (Exception e) when (ReadsAgainWhole(stripe, e))
            {
                _decoding.Dispose(); // its scratch may be half written
                _decoding = new OrcDecoding();
            }
        }
        using OrcStripe whole = await FetchStripeAsync(index, useAsync, ct, fromPositions: false).ConfigureAwait(false);
        return Deliver(whole, wanted, _decoding, threads: null, parallel: false, order: 0, ref sideBySide);
    }

    /// <summary>
    /// Whether <paramref name="failure"/>, decoding <paramref name="stripe"/>, calls for reading it again whole and
    /// decoding it front to back (<see cref="FetchStripeAsync"/> not from positions): a stripe decoded from its groups'
    /// positions (as runs of groups, or in slices), whose bytes decompressed for a run or slice may fall short of its
    /// values (a writer leaving chunks short of a block, positions that mislead); its failure read whole is the stripe's.
    /// </summary>
    internal static bool ReadsAgainWhole(OrcStripe stripe, Exception failure) =>
        stripe.Seek is not null && failure is OrcFormatException or InvalidDataException or InvalidOperationException;

    /// <summary>
    /// Reads the bytes of stripe <paramref name="index"/> that the columns decoded need (the I/O of a stripe): with a
    /// row index to rule on its row groups, first the index streams of the filter's columns (and the row indexes of
    /// the columns decoded), then the data only when a group is left: where groups are ruled out, only the bytes of the
    /// runs of groups left (decoded from their positions), else the streams whole (the stripe delivering the groups left).
    /// With <paramref name="slices"/> (the caller decodes a stripe of several slices in slices side by side: see
    /// <see cref="Slices"/>), a stripe of several decoded whole has its groups' positions too: the row indexes of the
    /// columns decoded read with their streams (in the same reads), else with the filter's; doubtful, it is decoded
    /// whole (<see cref="OrcStripe.NotSliced"/>). Each request holds a place of <paramref name="gate"/> (by
    /// <paramref name="order"/>) while it runs.
    /// </summary>
    internal async ValueTask<OrcStripe> FetchStripeAsync(int index, bool useAsync, CancellationToken ct, bool fromPositions = true, RequestGate? gate = null, long order = 0,
        bool slices = false)
    {
        OrcStripeFooter footer = await _file.ReadStripeFooterAsync(index, useAsync, ct, gate, order).ConfigureAwait(false);
        if (!fromPositions) Interlocked.Increment(ref _stripesReadAgain);
        bool sliceable = slices && fromPositions && Sliceable(index); // (a stripe read again whole never in slices)
        // Read in stages the groups' positions are wanted too: those without a row kept are passed over by them.
        bool slicing = sliceable || _stages is not null && fromPositions && _options.SeekRowGroups && _file.RowIndexStride > 0 && _file.StripeRows(index) > _file.RowIndexStride;
        RowRanges? selectedGroups = fromPositions ? SelectedGroups(index) : null;
        var (groups, seek, asRuns) = _indexed is null && selectedGroups is null ? (null, null, false)
            : await KeptGroupsAsync(index, footer, selectedGroups, fromPositions, slicing, useAsync, ct, gate, order).ConfigureAwait(false);
        if (seek is not null)
        {
            (int, OrcStreamKind, long, long)[] pieces;
            OrcRun[]? runs;
            try
            {
                runs = asRuns ? Runs(index, groups!) : null;
                pieces = runs is not null ? Pieces(index, footer, seek, runs) : slicing ? Whole(index, footer, []) : [];
            }
            catch
            {
                seek.Dispose();
                throw;
            }
            if (runs is not null)
            {
                Interlocked.Increment(ref _stripesSeeked);
                return await _file.ReadPiecesAsync(index, footer, pieces, groups, seek, runs, useAsync, ct, _options.FetchGap, gate, order).ConfigureAwait(false);
            }
            if (slicing) return await _file.ReadPiecesAsync(index, footer, pieces, groups, seek, null, useAsync, ct, _options.FetchGap, gate, order).ConfigureAwait(false);
            seek.Dispose();
        }
        else if (slicing && groups is not { IsEmpty: true })
        {
            OrcStripe? read = null;
            try
            {
                if (_indexed is null
                    && OrcStripe.IndexPieces(index, _file.Footer.Stripes[index], footer, _needed.Length, c => _needed[c], static _ => false) is { } indexes)
                {
                    read = await _file.ReadPiecesAsync(index, footer, Whole(index, footer, indexes), groups, null, null, useAsync, ct, _options.FetchGap, gate, order)
                        .ConfigureAwait(false);
                    if (OrcSeekIndex.Read(read, _neededColumns, Groups(_file.StripeRows(index)), _file.OrcSchema.Types, _fullChunks, out _) is { } positions)
                        read.Position(positions);
                    else read.NotSliced = sliceable;
                    return read;
                }
            }
            catch
            {
                read?.Dispose();
                throw;
            }
        }
        var range = groups is { IsEmpty: true } ? null : OrcStripe.Range(index, _file.Footer.Stripes[index], footer, _needed.Length, c => _needed[c]);
        OrcStripe whole = await _file.ReadStreamsAsync(index, footer, range, groups, useAsync, ct, gate, order).ConfigureAwait(false);
        whole.NotSliced = sliceable && groups is not { IsEmpty: true };
        return whole;

        // The pieces of index streams first, then the data streams of the columns decoded, whole.
        (int, OrcStreamKind, long, long)[] Whole(int index, OrcStripeFooter footer, (int Column, OrcStreamKind Kind, long From, long To)[] first)
        {
            List<(int, OrcStreamKind, long, long)> pieces = [.. first];
            HashSet<(int, OrcStreamKind)> seen = [];
            foreach (var (stream, _) in OrcStripe.Streams(index, _file.Footer.Stripes[index], footer, _needed.Length))
            {
                var (column, kind, length) = (stream.Column, stream.Kind, (long)stream.Length);
                if (length > 0 && _needed[column] && OrcStripe.IsData(kind) && seen.Add((column, kind)))
                    pieces.Add((column, kind, 0, length));
            }
            return [.. pieces];
        }

        // The runs of row groups stripe index decodes: the groups holding the rows it delivers (those
        // selected in kept), consecutive ones together, the last cut at the last row; null when that
        // is the stripe from its start (decoded front to back).
        OrcRun[]? Runs(int index, RowRanges kept)
        {
            long stride = _file.RowIndexStride, stripeRows = _file.StripeRows(index);
            RowRanges selected = _options.Rows?.Slice(_starts[index], stripeRows).Intersect(kept) ?? kept;
            if (selected.IsEmpty) return null;
            List<OrcRun> runs = [];
            foreach (var (start, count) in selected)
            {
                long first = start / stride, last = (start + count - 1) / stride, end = Math.Min((last + 1) * stride, stripeRows);
                if (runs.Count > 0 && first * stride <= runs[^1].End) runs[^1] = runs[^1] with { End = Math.Max(runs[^1].End, end) };
                else runs.Add(new OrcRun((int)first, first * stride, end, -1));
            }
            runs[^1] = runs[^1] with { End = selected.End };
            if (runs is [{ Group: 0 }]) return null;
            int groups = Groups(stripeRows);
            for (int r = 0; r < runs.Count; r++)
            {
                int next = (int)((runs[r].End - 1) / stride) + 1;
                runs[r] = runs[r] with { Next = next < groups ? next : -1 };
            }
            return [.. runs];
        }

        // The bytes of stripe index's streams that runs decode: per positioned stream and run,
        // from the chunk holding the run's start to where the run's values end (OrcSeekIndex.End: the next group's start,
        // or the run of values holding its first value; compressed, in whole chunks), or the stream's end after its last
        // group; streams not positioned (a dictionary's) whole.
        (int, OrcStreamKind, long, long)[] Pieces(int index, OrcStripeFooter footer, OrcSeekIndex seek, OrcRun[] runs)
        {
            long stride = _file.RowIndexStride;
            int block = _file.CompressionBlockSize;
            List<(int Column, OrcStreamKind Kind, long From, long To)> pieces = [];
            HashSet<(int, OrcStreamKind)> seen = [];
            foreach (var (stream, _) in OrcStripe.Streams(index, _file.Footer.Stripes[index], footer, _needed.Length))
            {
                var (column, kind, length) = (stream.Column, stream.Kind, (long)stream.Length);
                if (length == 0 || !_needed[column] || !OrcStripe.IsData(kind) || !seen.Add((column, kind))) continue;
                if (!seek.Positions(column, kind))
                {
                    pieces.Add((column, kind, 0, length));
                    continue;
                }
                int first = pieces.Count;
                foreach (OrcRun run in runs)
                {
                    int last = (int)((run.End - 1) / stride);
                    long from = seek.Position(column, kind, run.Group).Chunk;
                    long to = last + 1 >= seek.Groups ? length : seek.End(column, kind, last + 1, length, block);
                    if (pieces.Count > first && from <= pieces[^1].To) pieces[^1] = pieces[^1] with { To = Math.Max(pieces[^1].To, to) };
                    else pieces.Add((column, kind, from, to));
                }
            }
            return [.. pieces];
        }
    }

    /// <summary>
    /// The row groups of stripe <paramref name="index"/> holding rows <see cref="OrcReadOptions.Rows"/> selects (whole
    /// groups, the stripe's rows numbered from 0) when it leaves a whole group out, to be decoded as runs of those groups
    /// from their positions (a dataset's selection of a file's rows, an Iceberg file's deletion vector); null when every
    /// group holds a row selected, when they are the groups from the stripe's first on, or when groups are not read
    /// from their positions.
    /// </summary>
    private RowRanges? SelectedGroups(int index)
    {
        long stride = _file.RowIndexStride, stripeRows = _file.StripeRows(index);
        if (_options.Rows is not { } rows || !_options.SeekRowGroups || stride <= 0 || stripeRows <= stride) return null;
        RowRanges selected = rows.Blocks(_starts[index], stripeRows, stride);
        // Groups from the stripe's first on: decoded front to back up to the last row selected, as without this.
        return selected.Count > 1 || selected.Count == 1 && selected[0].Start > 0 ? selected : null;
    }

    /// <summary>
    /// The rows of stripe <paramref name="index"/> in the row groups its row indexes and Bloom filters do not rule out
    /// (see <see cref="OrcStripePruning.KeptGroups"/>; null: every row), and, when groups are ruled out of a stripe of
    /// several (AsRuns: decoded as runs of the groups left), or it is to decode in slices
    /// (<paramref name="slicing"/>), the positions of the groups in the streams of the columns decoded (null when
    /// doubtful: see <see cref="OrcSeekIndex.Read"/>). Not read when they cannot tell more than the stripe's statistics
    /// did (a single group, no Bloom filter), or lie outside the stripe's index.
    /// </summary>
    private async ValueTask<(RowRanges? Kept, OrcSeekIndex? Seek, bool AsRuns)> KeptGroupsAsync(int index, OrcStripeFooter footer, RowRanges? selectedGroups,
        bool fromPositions, bool slicing, bool useAsync, CancellationToken ct, RequestGate? gate, long order)
    {
        bool[]? indexed = _indexed, bloomed = _bloomed;
        bool[] needed = _needed;
        OrcStripeInfo info = _file.Footer.Stripes[index];
        long stride = _file.RowIndexStride;
        bool blooms = bloomed is not null
            && footer.Streams.Any(s => s.Kind == OrcStreamKind.BloomFilterUtf8 && s.Length > 0 && (uint)s.Column < (uint)bloomed.Length && bloomed[s.Column]);
        if ((long)info.Rows <= stride && !blooms) return (null, null, false);
        // Of several groups, the row indexes of the columns decoded come with the filter's (in the same reads).
        bool several = (long)info.Rows > stride;
        if (OrcStripe.IndexPieces(index, info, footer, needed.Length, c => indexed?[c] == true || several && needed[c], c => bloomed?[c] == true) is not { Length: > 0 } pieces)
            return (null, null, false);
        using OrcStripe read = await _file.ReadPiecesAsync(index, footer, pieces, null, null, null, useAsync, ct, _options.FetchGap, gate, order).ConfigureAwait(false);
        int groups = Groups((long)info.Rows);
        int ruledOut = 0;
        RowRanges? kept = _options.KeepGroups is { } keep && indexed is not null ? Chosen(keep(index, groups), stride, (long)info.Rows, out ruledOut)
            : _pruning?.KeptGroups(read, stride, _blooms, needed.Length, out ruledOut);
        if (!fromPositions) return (kept, null, false); // read again whole: counted the first time
        if (ruledOut > 0) Interlocked.Add(ref _groupsPruned, ruledOut);
        // The groups holding none of the rows selected are left out too.
        if (selectedGroups is not null)
        {
            Interlocked.Add(ref _groupsNotSelected, groups - GroupCount(selectedGroups, stride));
            kept = kept?.Intersect(selectedGroups) ?? selectedGroups;
        }
        if (kept is { IsEmpty: true }) Interlocked.Increment(ref _stripesSkippedByGroups);
        bool asRuns = (ruledOut > 0 || selectedGroups is not null) && kept is not null && _options.SeekRowGroups;
        if (!several || kept is { IsEmpty: true } || !asRuns && !slicing) return (kept, null, false);
        OrcSeekIndex? seek = OrcSeekIndex.Read(read, _neededColumns, groups, _file.OrcSchema.Types, _fullChunks, out _);
        if (seek is null && asRuns) Interlocked.Increment(ref _stripesNotSeekable);
        return (kept, seek, asRuns);

        static int GroupCount(RowRanges groups, long stride)
        {
            int n = 0;
            foreach (var (start, count) in groups) n += (int)((start + count - 1) / stride - start / stride + 1);
            return n;
        }

        // The rows of the groups keep keeps (tests), the others counted in ruledOut.
        static RowRanges Chosen(bool[] keep, long stride, long rows, out int ruledOut)
        {
            List<(long, long)> kept = [];
            ruledOut = 0;
            for (int g = 0; g < keep.Length; g++)
            {
                if (keep[g]) kept.Add((g * stride, Math.Min(stride, rows - g * stride)));
                else ruledOut++;
            }
            return RowRanges.Of([.. kept]);
        }
    }

    /// <summary>
    /// The rows of a stripe read the reader delivers (see <see cref="ReadStripeAsync"/>; the decoding of a stripe): its
    /// decode counted among the read's <paramref name="threads"/> (none: not counted), its columns side by side when
    /// <paramref name="parallel"/> (decodes of <paramref name="threads"/>' group; counted in <paramref name="sideBySide"/>
    /// when they are, more than one column decoded).
    /// </summary>
    internal RecordBatch? Deliver(OrcStripe stripe, long wanted, OrcDecoding decoding, DecodeThreads? threads, bool parallel, long order, ref int sideBySide)
    {
        long first = _starts[stripe.Index], stripeRows = _file.StripeRows(stripe.Index);
        if (_stages is not null)
        {
            long end = Math.Min(_options.Rows?.Bounds(first, stripeRows).End ?? stripeRows, stripe.Groups?.End ?? stripeRows);
            return end == 0 ? null : DeliverStaged(stripe, [stripe.Runs ?? [new OrcRun(0, 0, end, -1)]], decoding, threads, parallel, order, ref sideBySide)[0];
        }
        // Rows selected (by OrcReadOptions.Rows, in the groups left) and not cut by the rows still wanted: decoded up to
        // where they end, then kept by a mask made from the file's selection, neither copied.
        if (stripeRows > 0 && (_options.Rows is not null || stripe.Groups is not null)
            && (_filter is not null || wanted >= stripeRows || wanted >= (_options.Rows?.CountWithin(first, stripeRows) ?? stripeRows)))
        {
            long end = Math.Min(_options.Rows?.Bounds(first, stripeRows).End ?? stripeRows, stripe.Groups?.End ?? stripeRows);
            if (end == 0) return null;
            OrcRun[] read = stripe.Runs ?? [new OrcRun(0, 0, end, -1)];
            long decoded = 0;
            foreach (OrcRun run in read) decoded += run.Rows;
            RecordBatch whole = Decode(stripe, decoding, read, (int)decoded, first, threads, parallel, order, ref sideBySide);
            if (stripe.ChunksReused > 0) Interlocked.Add(ref _chunksReused, stripe.ChunksReused);
            return Kept(whole, stripe, read, decoded);
        }
        RowRanges? selected = Selected(stripe);
        if (stripeRows == 0 || selected is { IsEmpty: true }) return null;
        if (_filter is null && selected is not null) selected = selected.Take(wanted);
        // Decoded up to the last row selected (the runs of groups holding them, read from their positions); without a
        // filter, no further than the rows still wanted.
        OrcRun[] runs = stripe.Runs ?? [new OrcRun(0, 0, selected?.End ?? (_filter is null ? Math.Min(stripeRows, wanted) : stripeRows), -1)];
        long rows = 0;
        foreach (OrcRun run in runs) rows += run.Rows;
        RecordBatch batch = Decode(stripe, decoding, runs, (int)rows, first, threads, parallel, order, ref sideBySide);
        if (stripe.ChunksReused > 0) Interlocked.Add(ref _chunksReused, stripe.ChunksReused);
        return Kept(batch, selected, runs, rows);
    }

    /// <summary>The rows of a stripe read that are selected (by <see cref="OrcReadOptions.Rows"/>, in the row groups the filter's row index leaves); null: all.</summary>
    private RowRanges? Selected(OrcStripe stripe)
    {
        RowRanges? selected = _options.Rows?.Slice(_starts[stripe.Index], _file.StripeRows(stripe.Index));
        return stripe.Groups is { } groups ? selected?.Intersect(groups) ?? groups : selected;
    }

    /// <summary>
    /// The rows the reader delivers of <paramref name="batch"/>, decoded from <paramref name="runs"/> of
    /// <paramref name="stripe"/> (<paramref name="rows"/> of them): those the file's selection and the stripe's groups
    /// both hold (see <see cref="SelectedBits"/>), kept by the filter; null when none.
    /// </summary>
    private RecordBatch? Kept(RecordBatch batch, OrcStripe stripe, ReadOnlySpan<OrcRun> runs, long rows)
    {
        int words = Masks.Words((int)rows);
        using var scratch = new NativeArray<ulong>(Math.Max(1, (stripe.Groups is null ? 1 : 2) * words));
        Span<ulong> mask = scratch.Span[..words];
        int count = SelectedBits(stripe, runs, mask, stripe.Groups is null ? default : scratch.Span.Slice(words, words));
        if (count == 0)
        {
            batch.Dispose();
            return null;
        }
        if (count == rows) return _filter is null ? batch : _filter.Apply(batch);
        return _filter is null ? RowFilter.Keep(batch, mask, count) : _filter.Apply(batch, mask, count);
    }

    /// <summary>
    /// The rows of <paramref name="runs"/> decoded from <paramref name="stripe"/> (bits of <paramref name="mask"/>, run
    /// after run; the mask cleared first) that <see cref="OrcReadOptions.Rows"/> selects (null: all) and the stripe's
    /// groups hold (null: all; <paramref name="scratch"/> as long as the mask for them), read from both without copying
    /// either; returns how many.
    /// </summary>
    private int SelectedBits(OrcStripe stripe, ReadOnlySpan<OrcRun> runs, Span<ulong> mask, Span<ulong> scratch)
    {
        long first = _starts[stripe.Index];
        mask.Clear();
        int at = 0;
        foreach (OrcRun run in runs)
        {
            if (_options.Rows is { } rows) rows.ToMask(first + run.Start, run.Rows, mask, at);
            else Masks.SetRange(mask, at, run.Rows);
            at += run.Rows;
        }
        if (stripe.Groups is { } groups)
        {
            scratch.Clear();
            at = 0;
            foreach (OrcRun run in runs)
            {
                groups.ToMask(run.Start, run.Rows, scratch, at);
                at += run.Rows;
            }
            Masks.And(mask, scratch);
        }
        return Masks.Count(mask);
    }

    /// <summary>
    /// The rows the reader delivers of <paramref name="batch"/>, decoded from <paramref name="runs"/> (<paramref name="rows"/>
    /// of them): those <paramref name="selected"/> (null: all) kept by the filter; null when none.
    /// </summary>
    private RecordBatch? Kept(RecordBatch batch, RowRanges? selected, ReadOnlySpan<OrcRun> runs, long rows)
    {
        if (selected is null) return _filter is null ? batch : _filter.Apply(batch);
        // The rows selected, where they lie among the runs' rows (the mask in native memory: a bit per row decoded).
        using var words = new NativeArray<ulong>(Masks.Words((int)rows));
        Span<ulong> mask = words.Span[..Masks.Words((int)rows)];
        mask.Clear();
        int r = 0;
        long before = 0;
        foreach (var (start, count) in selected)
        {
            for (long at = start, end = start + count; at < end;)
            {
                while (runs[r].End <= at) before += runs[r++].Rows;
                long until = Math.Min(end, runs[r].End);
                Masks.SetRange(mask, (int)(before + at - runs[r].Start), (int)(until - at));
                at = until;
            }
        }
        return _filter is null ? RowFilter.Keep(batch, mask, (int)selected.RowCount) : _filter.Apply(batch, mask, (int)selected.RowCount);
    }

    /// <summary>
    /// The rows of <paramref name="runs"/> of a stripe (<paramref name="rows"/> of them), of the decoded columns (and
    /// the row index, numbering the stripe's from <paramref name="first"/>).
    /// </summary>
    private RecordBatch Decode(OrcStripe stripe, OrcDecoding decoding, OrcRun[] runs, int rows, long first, DecodeThreads? threads, bool parallel, long order, ref int sideBySide)
    {
        decoding.Begin(stripe);
        string? index = _options.RowIndexColumn;
        Schema schema = _batch;
        // No column at all (none selected, or a root without fields): batches of rows without columns.
        if (schema.FieldsList.Count == 0)
        {
            CheckRoot(decoding, runs);
            return new RecordBatch(schema, [], rows);
        }
        var root = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        try
        {
            int at = 0;
            if (index is not null)
            {
                Span<long> numbers = ((NativeFixedWidthBuilder<long>)root.Children[0]).AppendSlots(rows);
                int i = 0;
                foreach (OrcRun run in runs)
                {
                    long start = first + _options.RowIndexOffset + run.Start;
                    for (int k = 0; k < run.Rows; k++) numbers[i++] = start + k;
                }
                at = 1;
            }
            CheckRoot(decoding, runs);
            // This thread works for the read while it decodes (a slot held already when it runs the stripe for the read's window).
            using WorkBudget.Holding holding = threads?.Work.Hold() ?? default;
            if (parallel && threads is not null && _columns.Length > 1)
            {
                Interlocked.Increment(ref sideBySide);
                DecodeSideBySide(decoding, runs, root, at, threads, order);
            }
            else
            {
                threads?.DecodeStarts();
                try
                {
                    for (int c = 0; c < _columns.Length; c++) ReadRuns(_columns[c], decoding.For(c), runs, root.Children[at + c]);
                }
                finally
                {
                    threads?.DecodeEnds();
                }
            }
            root.EndStructs(rows);
            return root.ExportBatch(schema);
        }
        finally
        {
            root.Dispose();
        }
    }

    /// <summary>
    /// The columns as decodes of the read's group, each into its own builder with its own decoding: run by helpers of
    /// the pool while the read's threads allow and by this thread (counted once, in its slot), which does the group's
    /// oldest decodes until its own are done (so nothing waits for a worker of the pool to be free). Every column is done before a failure is
    /// rethrown (the builders are then let go), the first column's of several, whatever the order they ran in.
    /// </summary>
    private void DecodeSideBySide(OrcDecoding decoding, OrcRun[] runs, NativeStructBuilder root, int at, DecodeThreads threads, long order)
    {
        var work = new Work[_columns.Length];
        for (int c = 0; c < work.Length; c++)
        {
            OrcColumn column = _columns[c];
            OrcDecoding own = decoding.For(c);
            NativeColumnBuilder builder = root.Children[at + c];
            work[c] = threads.Decodes.Fork(() =>
            {
                threads.DecodeStarts();
                try
                {
                    ReadRuns(column, own, runs, builder);
                }
                finally
                {
                    threads.DecodeEnds();
                }
            }, order);
        }
        foreach (Work column in work) threads.Decodes.Drain(column); // the oldest stripes' columns first
        if (System.Array.Find(work, static w => w.Failure is not null) is { } failed) ExceptionDispatchInfo.Throw(failed.Failure!);
    }

    /// <summary>
    /// The bytes of stripe <paramref name="index"/> a dataset's window counts while it reads the stripe ahead: a stripe
    /// read in slices (with <paramref name="slices"/>, of several slices; a filter that rules no group out keeps it in
    /// slices) counts whole, else its index, footer and the share of its data the columns decoded take (by the bytes
    /// of their data streams in the file's statistics; whole when the writer stored none). A stripe in slices keeps the
    /// read's threads at work by itself: measured, more of them ahead only slowed the read (more data at work at once);
    /// one decoded whole keeps no more threads at work than it has columns, and its whole bytes left threads idle when
    /// a few columns were read (stripes of ORC Java decoded whole, 3 columns, 4 to 16 threads: 0.55 to 0.83 the time).
    /// </summary>
    internal long UnitBytes(int index, bool slices)
    {
        long whole = _file.StripeBytes(index);
        double share = DecodedShare;
        if (share >= 1 || slices && Sliceable(index)) return whole;
        OrcStripeInfo info = _file.Footer.Stripes[index];
        return (long)(info.IndexLength + info.FooterLength) + (long)Math.Ceiling(info.DataLength * share);
    }

    /// <summary>The share of the file's data bytes in the streams of the columns decoded (1 when its statistics hold none).</summary>
    private double DecodedShare
    {
        get
        {
            if (field >= 0) return field;
            OrcColumnStatistics[] statistics = _file.FileStatistics;
            ulong all = 0, decoded = 0;
            for (int c = 0; c < statistics.Length; c++)
            {
                ulong bytes = statistics[c]?.BytesOnDisk ?? 0;
                all += bytes;
                if (c < _needed.Length && _needed[c]) decoded += bytes;
            }
            return field = all == 0 ? 1 : (double)decoded / all;
        }
    } = -1; // known once at least 0

    /// <summary>
    /// Whether stripe <paramref name="index"/> (the groups of the rows it selects, <see cref="OrcReadOptions.Rows"/>) is of
    /// two slices or more (<see cref="OrcReadOptions.SliceRows"/>).
    /// </summary>
    private bool Sliceable(int index)
    {
        if (_options.SliceRows <= 0 || _file.RowIndexStride <= 0 || _columns.Length == 0) return false;
        long stripeRows = _file.StripeRows(index);
        var (from, to) = _options.Rows is { } rows ? GroupsHolding(rows.Bounds(_starts[index], stripeRows)) : (0, Groups(stripeRows));
        return to - from >= 2 * SliceGroups(stripeRows);
    }

    /// <summary>The row groups of <paramref name="rows"/> rows.</summary>
    private int Groups(long rows) => (int)((rows + _file.RowIndexStride - 1) / _file.RowIndexStride);

    /// <summary>The groups from the one holding the first row <paramref name="selected"/> (null: all) to the one after its last.</summary>
    private (int From, int To) GroupsHolding(RowRanges? selected, long stripeRows) => selected is null
        ? (0, Groups(stripeRows))
        : GroupsHolding(selected.IsEmpty ? (0, 0) : (selected[0].Start, selected.End));

    /// <summary>The groups from the one holding row <paramref name="bounds"/>.First to the one holding the row before its End (none when it is 0).</summary>
    private (int From, int To) GroupsHolding((long First, long End) bounds) =>
        bounds.End == 0 ? (0, 0) : ((int)(bounds.First / _file.RowIndexStride), Groups(bounds.End));

    /// <summary>
    /// The slices <paramref name="stripe"/> decodes in, side by side (null: whole): a stripe read with its groups'
    /// positions (see <see cref="FetchStripeAsync"/>), the groups holding its rows selected (from the first to the last)
    /// cut into runs of whole groups, as many as slices of <see cref="OrcReadOptions.SliceRows"/> at most take, of rows
    /// as even as groups allow; the last cut at the last row selected. A stripe read as runs of groups (groups ruled
    /// out, or holding no row selected) is sliced the same way run by run, of two slices or more in all.
    /// </summary>
    internal OrcRun[]? Slices(OrcStripe stripe)
    {
        if (stripe.Seek is null || _columns.Length == 0 || _options.SliceRows <= 0) return null;
        if (stripe.Runs is { } runs) return RunSlices(runs, SliceGroups(stripe.Rows));
        long stride = _file.RowIndexStride, stripeRows = _file.StripeRows(stripe.Index), per = SliceGroups(stripeRows);
        // Where the rows selected begin and end: without groups left out, from the file's selection, not copied.
        int from, to;
        long end;
        if (stripe.Groups is null && _options.Rows is { } rows)
        {
            (long First, long End) bounds = rows.Bounds(_starts[stripe.Index], stripeRows);
            (from, to) = GroupsHolding(bounds);
            end = bounds.End;
        }
        else
        {
            RowRanges? selected = Selected(stripe);
            (from, to) = GroupsHolding(selected, stripeRows);
            end = selected?.End ?? stripeRows;
        }
        int groups = to - from, all = Groups(stripeRows);
        if (groups < 2 * per) return null;
        int k = (int)((groups + per - 1) / per);
        var slices = new OrcRun[k];
        for (int i = 0; i < k; i++)
        {
            int g0 = from + (int)((long)i * groups / k), g1 = from + (int)((long)(i + 1) * groups / k);
            slices[i] = new OrcRun(g0, g0 * stride, Math.Min(g1 * stride, end), g1 < all ? g1 : -1);
        }
        return slices;
    }

    /// <summary>The slices of a stripe read as <paramref name="runs"/>: each run cut as <see cref="Slices"/> cuts a stripe's groups (null: fewer than two in all).</summary>
    private OrcRun[]? RunSlices(OrcRun[] runs, long per)
    {
        if (_options.SliceRows <= 0) return null;
        long stride = _file.RowIndexStride;
        List<OrcRun> slices = [];
        foreach (OrcRun run in runs)
        {
            int groups = (int)((run.End - 1) / stride) - run.Group + 1, k = (int)((groups + per - 1) / per);
            for (int i = 0; i < k; i++)
            {
                int g0 = run.Group + (int)((long)i * groups / k), g1 = run.Group + (int)((long)(i + 1) * groups / k);
                slices.Add(i == k - 1 ? new OrcRun(g0, g0 * stride, run.End, run.Next) : new OrcRun(g0, g0 * stride, g1 * stride, g1));
            }
        }
        return slices.Count < 2 ? null : [.. slices];
    }

    /// <summary>
    /// The rows of <paramref name="stripe"/> the reader delivers, decoded in <paramref name="slices"/> (see
    /// <see cref="Slices"/>) side by side, a batch each (null: none of its rows delivered): every slice of each column
    /// a decode of the read's group (counted in <paramref name="sideBySide"/>), with a decoding of its own seeked to the
    /// slice's first group, the heaviest columns' first (their streams' bytes). The stripe's dictionaries are loaded
    /// first, a decode each, and the slices of the columns reading them come last: the threads decode the others'
    /// meanwhile, instead of waiting for the loads (measured, a dictionary of 500,000 entries read as views on 4
    /// threads: 1.21 times as slow as whole when its slices came first). Run as
    /// <see cref="DecodeSideBySide"/> runs a stripe's columns: every decode is done before a failure is rethrown (the
    /// first slice's, its first column's).
    /// </summary>
    internal RecordBatch?[] DeliverSlices(OrcStripe stripe, OrcRun[] slices, OrcDecoding decoding, DecodeThreads threads, long order, ref int sideBySide)
    {
        if (_stages is not null) return DeliverStaged(stripe, [.. slices.Select(static s => (OrcRun[])[s])], decoding, threads, parallel: true, order, ref sideBySide);
        long first = _starts[stripe.Index];
        decoding.Begin(stripe);
        Schema schema = _batch;
        int n = _columns.Length, at = _options.RowIndexColumn is null ? 0 : 1, k = slices.Length;
        var roots = new NativeStructBuilder?[k];
        var work = new Work?[k * n];
        var batches = new RecordBatch?[k];
        try
        {
            for (int i = 0; i < k; i++)
            {
                NativeStructBuilder root = roots[i] = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
                if (at == 0) continue;
                Span<long> numbers = ((NativeFixedWidthBuilder<long>)root.Children[0]).AppendSlots(slices[i].Rows);
                long start = first + _options.RowIndexOffset + slices[i].Start;
                for (int r = 0; r < numbers.Length; r++) numbers[r] = start + r;
            }
            CheckRoot(decoding, stripe.Runs is null ? [new OrcRun(0, 0, slices[^1].End, -1)] : slices);
            // This thread works for the read while it decodes (as Decode's).
            using (WorkBudget.Holding holding = threads.Work.Hold())
            {
                Interlocked.Increment(ref sideBySide);
                List<Work> forked = new(k * n + n);
                try
                {
                    bool[] dictionaries = [.. _columns.Select(c => c.HasDictionary(stripe))];
                    for (int c = 0; c < n; c++)
                    {
                        if (!dictionaries[c]) continue;
                        OrcColumn column = _columns[c];
                        OrcDecoding own = decoding.For(k * n + c); // (a decoding no slice uses)
                        forked.Add(threads.Decodes.Fork(() =>
                        {
                            threads.DecodeStarts();
                            try
                            {
                                column.LoadDictionaries(own);
                            }
                            finally
                            {
                                threads.DecodeEnds();
                            }
                        }, order));
                    }
                    int[] heaviest = Heaviest(stripe);
                    foreach (int c in (int[])[.. heaviest.Where(c => !dictionaries[c]), .. heaviest.Where(c => dictionaries[c])])
                    {
                        OrcColumn column = _columns[c];
                        for (int i = 0; i < k; i++)
                        {
                            OrcDecoding own = decoding.For(i * n + c);
                            own.Seek(slices[i]);
                            int rows = slices[i].Rows;
                            NativeColumnBuilder builder = roots[i]!.Children[at + c];
                            Work item = threads.Decodes.Fork(() =>
                            {
                                threads.DecodeStarts();
                                try
                                {
                                    column.Read(own, rows, default, builder);
                                }
                                finally
                                {
                                    threads.DecodeEnds();
                                }
                            }, order);
                            work[i * n + c] = item;
                            forked.Add(item);
                        }
                    }
                }
                finally
                {
                    // Every decode forked is done before its builders and decodings are let go (the oldest first).
                    foreach (Work item in forked) threads.Decodes.Drain(item);
                }
            }
            if (System.Array.Find(work, static w => w?.Failure is not null) is { } failed) ExceptionDispatchInfo.Throw(failed.Failure!);
            if (_options.Rows is null && stripe.Groups is null && _filter is null)
            {
                for (int i = 0; i < k; i++) batches[i] = Finish(i);
                return batches;
            }
            // Rows to select or filter: each slice's batch cut as its own work item, side by side (cut one after another on
            // this thread, a stripe's selection waited for every thread: 3.5 times as slow as reading every row, a
            // deletion vector of every tenth row on 16 threads).
            var cuts = new Work?[k];
            using (WorkBudget.Holding holding = threads.Work.Hold())
            {
                List<Work> forked = new(k);
                try
                {
                    for (int i = 0; i < k; i++)
                    {
                        int slice = i;
                        forked.Add(cuts[i] = threads.Decodes.Fork(() =>
                        {
                            threads.DecodeStarts();
                            try
                            {
                                batches[slice] = Finish(slice);
                            }
                            finally
                            {
                                threads.DecodeEnds();
                            }
                        }, order));
                    }
                }
                finally
                {
                    foreach (Work item in forked) threads.Decodes.Drain(item);
                }
            }
            if (System.Array.Find(cuts, static w => w?.Failure is not null) is { } cut) ExceptionDispatchInfo.Throw(cut.Failure!);
            return batches;

            // Slice i's batch: the rows it decoded that are selected and kept by the filter.
            RecordBatch? Finish(int i)
            {
                int rows = slices[i].Rows;
                roots[i]!.EndStructs(rows);
                RecordBatch batch = roots[i]!.ExportBatch(schema);
                // The slice's rows selected, a mask made from the file's selection here (each slice's own, side by side).
                return Kept(batch, stripe, [slices[i]], rows);
            }
        }
        catch
        {
            foreach (RecordBatch? batch in batches) batch?.Dispose();
            throw;
        }
        finally
        {
            foreach (NativeStructBuilder? root in roots) root?.Dispose();
        }
    }

    /// <summary>The places of the decoded columns, the heaviest first (the bytes of their subtrees' data streams in the stripe).</summary>
    private int[] Heaviest(OrcStripe stripe)
    {
        var bytes = new long[_needed.Length];
        foreach (OrcStreamInfo stream in stripe.Footer.Streams)
        {
            if ((uint)stream.Column < (uint)bytes.Length && OrcStripe.IsData(stream.Kind))
                bytes[stream.Column] += (long)stream.Length;
        }
        var weight = new long[_columns.Length];
        for (int c = 0; c < weight.Length; c++)
        {
            for (int id = _columns[c].Column, end = _file.OrcSchema.SubtreeEnd(id); id < end; id++) weight[c] += bytes[id];
        }
        return [.. Enumerable.Range(0, weight.Length).OrderByDescending(c => weight[c])];
    }

    /// <summary>A column's rows of <paramref name="runs"/>, each run from its positions when the stripe is read as runs.</summary>
    private static void ReadRuns(OrcColumn column, OrcDecoding decoding, OrcRun[] runs, NativeColumnBuilder builder)
    {
        bool seeking = decoding.Stripe.Runs is not null;
        for (int i = 0; i < runs.Length; i++)
        {
            if (seeking) decoding.Seek(runs[i]);
            column.Read(decoding, runs[i].Rows, default, builder);
        }
    }

    /// <summary>Checks the root struct of <paramref name="runs"/> has no nulls.</summary>
    private void CheckRoot(OrcDecoding decoding, OrcRun[] runs)
    {
        if (_root is null) return;
        bool seeking = decoding.Stripe.Runs is not null;
        for (int i = 0; i < runs.Length; i++)
        {
            if (seeking) decoding.Seek(runs[i]);
            _root.Check(decoding, runs[i].Rows);
        }
    }

    private static Schema Prepend(string name, Schema schema) => new([new Field(name, Int64Type.Default, nullable: false), .. schema.FieldsList], schema.Metadata);

    private static Schema Select(Schema full, IReadOnlyList<string> names)
    {
        foreach (string name in names)
        {
            if (full.GetFieldIndex(name) < 0)
                throw new ArgumentException($"The ORC file has no column '{name}' (its columns: {string.Join(", ", full.FieldsList.Select(f => f.Name))}).", nameof(names));
        }
        HashSet<string> wanted = [.. names];
        return new Schema([.. full.FieldsList.Where(f => wanted.Contains(f.Name))], full.Metadata);
    }

    /// <summary>
    /// The type column <paramref name="column"/> (of type <paramref name="own"/>) is decoded as, asked for
    /// <paramref name="wanted"/>: where its values decode straight into that (see <see cref="OrcReadOptions.Types"/>),
    /// gone through struct fields (by name), list items and map entries; else its own.
    /// </summary>
    private static IArrowType DecodedAs(OrcSchema schema, int column, IArrowType own, IArrowType wanted)
    {
        OrcType orc = schema.Types[column];
        return (orc.Kind, own, wanted) switch
        {
            (OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant, TimestampType o, TimestampType w) when string.IsNullOrEmpty(o.Timezone) == string.IsNullOrEmpty(w.Timezone) =>
                new TimestampType(w.Unit, string.IsNullOrEmpty(o.Timezone) ? null : w.Timezone),
            (OrcTypeKind.Decimal, Decimal128Type o, Decimal128Type w) when orc.Precision is null or 0 || w.Scale >= o.Scale && w.Precision - w.Scale >= o.Precision - o.Scale => w,
            (OrcTypeKind.Binary, BinaryType, FixedSizeBinaryType w) when ArrowTypes.IsFixedBinary(w) => w, // (no decimal)
            (OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char, StringType, StringViewType w) => w,
            (OrcTypeKind.Binary, BinaryType, BinaryViewType w) => w,
            (OrcTypeKind.Long, Int64Type, Time64Type { Unit: TimeUnit.Microsecond } w) => w,
            (OrcTypeKind.List, ListType o, ListType w) => new ListType(Child(o.ValueField, orc.Subtypes[0], w.ValueDataType)),
            (OrcTypeKind.Map, MapType o, MapType w) =>
                new MapType(Child(o.KeyField, orc.Subtypes[0], w.KeyField.DataType), Child(o.ValueField, orc.Subtypes[1], w.ValueField.DataType), o.KeySorted),
            (OrcTypeKind.Struct, StructType o, StructType w) =>
                new StructType([.. o.Fields.Select((f, i) => w.GetFieldIndex(f.Name) is int k and >= 0 ? Child(f, orc.Subtypes[i], w.Fields[k].DataType) : f)]),
            _ => own,
        };

        Field Child(Field field, int child, IArrowType type) => new(field.Name, DecodedAs(schema, child, field.DataType, type), field.IsNullable, field.Metadata);
    }

    /// <summary>Refuses a column whose subtree an encryption variant covers.</summary>
    private static void CheckEncryption(OrcFooter footer, OrcSchema schema, string name, int column, int end)
    {
        foreach (OrcEncryptedColumn encrypted in footer.Encrypted)
        {
            if (encrypted.Root < 0 || encrypted.Root >= schema.Types.Length) continue;
            int encryptedEnd = schema.SubtreeEnd(encrypted.Root);
            if (encrypted.Root < end && column < encryptedEnd)
            {
                throw new OrcFormatException($"The ORC column '{name}' is encrypted (ORC column encryption{(encrypted.Key is { } key ? $", key '{key}'" : "")}"
                    + $"{(encrypted.Mask is { } mask ? $", masked by '{mask}'" : "")}): this reader holds no keys and does not deliver the masked copy as data. "
                    + "Leave the column out of the columns to read to read the others.");
            }
        }
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _decoding.Dispose();
    }

    /// <summary>The root struct: writers give it no nulls (a row is never null); a stripe whose root has some is refused.</summary>
    private sealed class RootColumn() : OrcColumn(0, "<root>")
    {
        public void Check(OrcDecoding decoding, int rows)
        {
            Mask(decoding, rows, default, out int valid);
            if (valid != rows) throw new OrcFormatException($"ORC stripe {decoding.Stripe.Index} has {rows - valid} null rows at its root, which no writer writes: the file is damaged.");
        }

        public override void Read(OrcDecoding decoding, int rows, ReadOnlySpan<byte> parent, NativeColumnBuilder builder) =>
            throw new NotSupportedException();
    }
}
