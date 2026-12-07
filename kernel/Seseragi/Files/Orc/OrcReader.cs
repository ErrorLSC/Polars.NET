using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Filters;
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
public sealed class OrcReader : IDisposable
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
    private long _groupsPruned;
    private int _stripesSkippedByGroups;
    private readonly RootColumn? _root;
    private readonly long[] _starts; // per stripe, the number of its first row in the file
    private readonly OrcDecoding _decoding = new();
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
        if (_pruning is not null && options.PruneRowGroups && file.RowIndexStride > 0)
        {
            _indexed = new bool[schema.Types.Length];
            foreach (int c in _pruning.Columns) _indexed[c] = true;
            _blooms = OrcStripePruning.TrustsBlooms(file.Footer.Writer, file.Footer.SoftwareVersion);
            _bloomed = new bool[schema.Types.Length];
            if (_blooms) foreach (int c in _pruning.BloomColumns) _bloomed[c] = true;
        }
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
    }

    /// <summary>The schema of the batches: the row index first (when asked), then the selected columns in file order.</summary>
    public Schema Schema { get; }

    /// <summary>Whether the rows delivered are exactly those the filter keeps (true without a filter).</summary>
    public bool FiltersExactly { get; }

    /// <summary>Reads the batches in order (a stripe each, the empty ones left out).</summary>
    /// <exception cref="OrcFormatException">A stripe is damaged, or holds a value its Arrow type cannot hold exactly.</exception>
    public IEnumerable<RecordBatch> ReadBatches()
    {
        var batches = ReadBatchesCoreAsync(useAsync: false, default).GetAsyncEnumerator();
        try
        {
            while (DualMode.Sync(batches.MoveNextAsync())) yield return batches.Current;
        }
        finally
        {
            DualMode.Sync(batches.DisposeAsync());
        }
    }

    /// <inheritdoc cref="ReadBatches"/>
    public IAsyncEnumerable<RecordBatch> ReadBatchesAsync(CancellationToken cancellationToken = default) => ReadBatchesCoreAsync(useAsync: true, cancellationToken);

    private async IAsyncEnumerable<RecordBatch> ReadBatchesCoreAsync(bool useAsync, [EnumeratorCancellation] CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        await PruneAsync(useAsync, ct).ConfigureAwait(false);
        long max = _options.MaxRows ?? long.MaxValue, delivered = 0;
        for (int s = 0; s < _file.StripeCount && delivered < max; s++)
        {
            RecordBatch? kept = await ReadStripeAsync(s, max - delivered, _decoding, useAsync, ct).ConfigureAwait(false);
            if (kept is null) continue;
            if (kept.Length > max - delivered) kept = RowFilter.First(kept, (int)(max - delivered));
            delivered += kept.Length;
            yield return kept;
        }
    }

    /// <summary>Whether stripe <paramref name="index"/> holds rows to read (rows at all, some of them selected).</summary>
    internal bool Reads(int index) => _file.StripeRows(index) > 0 && _options.Rows?.Slice(_starts[index], _file.StripeRows(index)).IsEmpty != true
        && _ruledOut?[index] != true;

    /// <summary>The stripes the filter's statistics ruled out (for tests).</summary>
    internal int StripesPruned { get; private set; }

    /// <summary>The row groups the filter's row indexes and Bloom filters ruled out in the stripes read so far (for tests).</summary>
    internal long GroupsPruned => Interlocked.Read(ref _groupsPruned);

    /// <summary>The stripes read so far whose every row group was ruled out: their data not read (for tests).</summary>
    internal int StripesSkippedByGroups => Volatile.Read(ref _stripesSkippedByGroups);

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
    /// none. Without a filter, rows are decoded only as far as <paramref name="wanted"/> rows delivered need. Safe on
    /// several threads at once, each with a <paramref name="decoding"/> of its own (a dataset decodes stripes side by side).
    /// </summary>
    internal async ValueTask<RecordBatch?> ReadStripeAsync(int index, long wanted, OrcDecoding decoding, bool useAsync, CancellationToken ct)
    {
        if (!Reads(index)) return null;
        using OrcStripe stripe = await FetchStripeAsync(index, useAsync, ct).ConfigureAwait(false);
        int sideBySide = 0;
        return Deliver(stripe, wanted, decoding, threads: null, parallel: false, ref sideBySide);
    }

    /// <summary>
    /// Reads the bytes of stripe <paramref name="index"/> that the columns decoded need (the I/O of a stripe): with a
    /// row index to rule on its row groups, first the index streams of the filter's columns, then the data streams only
    /// when a group is left (the stripe then delivers the groups left).
    /// </summary>
    internal async ValueTask<OrcStripe> FetchStripeAsync(int index, bool useAsync, CancellationToken ct)
    {
        OrcStripeFooter footer = await _file.ReadStripeFooterAsync(index, useAsync, ct).ConfigureAwait(false);
        RowRanges? groups = _indexed is null ? null : await KeptGroupsAsync(index, footer, useAsync, ct).ConfigureAwait(false);
        var range = groups is { IsEmpty: true } ? null : OrcStripe.Range(index, _file.Footer.Stripes[index], footer, _needed.Length, c => _needed[c]);
        return await _file.ReadStreamsAsync(index, footer, range, groups, useAsync, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The rows of stripe <paramref name="index"/> in the row groups its row indexes and Bloom filters do not rule out
    /// (see <see cref="OrcStripePruning.KeptGroups"/>); null: every row. Not read when they cannot tell more than the
    /// stripe's statistics did (a single group, no Bloom filter), or lie outside the stripe's index.
    /// </summary>
    private async ValueTask<RowRanges?> KeptGroupsAsync(int index, OrcStripeFooter footer, bool useAsync, CancellationToken ct)
    {
        bool[] indexed = _indexed!, bloomed = _bloomed!;
        OrcStripeInfo info = _file.Footer.Stripes[index];
        long stride = _file.RowIndexStride;
        bool blooms = footer.Streams.Any(s => s.Kind == OrcStreamKind.BloomFilterUtf8 && s.Length > 0 && (uint)s.Column < (uint)bloomed.Length && bloomed[s.Column]);
        if ((long)info.Rows <= stride && !blooms) return null;
        if (OrcStripe.IndexRange(index, info, footer, indexed.Length, c => indexed[c], c => bloomed[c]) is not var (start, end)
            || end > (long)(info.Offset + info.IndexLength)) return null;
        using OrcStripe read = await _file.ReadStreamsAsync(index, footer, (start, end), null, useAsync, ct).ConfigureAwait(false);
        RowRanges? kept = _pruning!.KeptGroups(read, stride, _blooms, indexed.Length, out int ruledOut);
        if (ruledOut > 0) Interlocked.Add(ref _groupsPruned, ruledOut);
        if (kept is { IsEmpty: true }) Interlocked.Increment(ref _stripesSkippedByGroups);
        return kept;
    }

    /// <summary>
    /// The rows of a stripe read the reader delivers (see <see cref="ReadStripeAsync"/>; the decoding of a stripe): its
    /// decode counted among the read's <paramref name="threads"/> (none: not counted), its columns side by side when
    /// <paramref name="parallel"/> (decodes of <paramref name="threads"/>' group; counted in <paramref name="sideBySide"/>
    /// when they are, more than one column decoded).
    /// </summary>
    internal RecordBatch? Deliver(OrcStripe stripe, long wanted, OrcDecoding decoding, DecodeThreads? threads, bool parallel, ref int sideBySide)
    {
        long first = _starts[stripe.Index], stripeRows = _file.StripeRows(stripe.Index);
        RowRanges? selected = _options.Rows?.Slice(first, stripeRows);
        if (stripe.Groups is { } groups) selected = selected?.Intersect(groups) ?? groups; // the row groups the filter's row index leaves
        if (stripeRows == 0 || selected is { IsEmpty: true }) return null;
        if (_filter is null && selected is not null) selected = selected.Take(wanted);
        // Decoded up to the last row selected; without a filter, no further than the rows still wanted.
        long rows = selected?.End ?? (_filter is null ? Math.Min(stripeRows, wanted) : stripeRows);
        RecordBatch batch = Decode(stripe, decoding, (int)rows, first, threads, parallel, ref sideBySide);
        if (selected is null) return _filter is null ? batch : _filter.Apply(batch);
        ulong[] mask = new ulong[Masks.Words((int)rows)];
        foreach (var (start, count) in selected) Masks.SetRange(mask, (int)start, (int)count);
        return _filter is null ? RowFilter.Keep(batch, mask, (int)selected.RowCount) : _filter.Apply(batch, mask, (int)selected.RowCount);
    }

    /// <summary>The first <paramref name="rows"/> rows of a stripe, of the decoded columns (and the row index, numbering from <paramref name="first"/>).</summary>
    private RecordBatch Decode(OrcStripe stripe, OrcDecoding decoding, int rows, long first, DecodeThreads? threads, bool parallel, ref int sideBySide)
    {
        decoding.Begin(stripe);
        string? index = _options.RowIndexColumn;
        Schema schema = _batch;
        // No column at all (none selected, or a root without fields): batches of rows without columns.
        if (schema.FieldsList.Count == 0)
        {
            _root?.Check(decoding, rows);
            return new RecordBatch(schema, [], rows);
        }
        var root = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        try
        {
            int at = 0;
            if (index is not null)
            {
                Span<long> numbers = ((NativeFixedWidthBuilder<long>)root.Children[0]).AppendSlots(rows);
                long start = first + _options.RowIndexOffset;
                for (int i = 0; i < rows; i++) numbers[i] = start + i;
                at = 1;
            }
            _root?.Check(decoding, rows);
            // This thread works for the read while it decodes (a slot held already when it runs the stripe for the read's window).
            using WorkBudget.Holding holding = threads?.Work.Hold() ?? default;
            if (parallel && threads is not null && _columns.Length > 1)
            {
                Interlocked.Increment(ref sideBySide);
                DecodeSideBySide(decoding, rows, root, at, threads);
            }
            else
            {
                threads?.DecodeStarts();
                try
                {
                    for (int c = 0; c < _columns.Length; c++) _columns[c].Read(decoding.For(c), rows, default, root.Children[at + c]);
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
    private void DecodeSideBySide(OrcDecoding decoding, int rows, NativeStructBuilder root, int at, DecodeThreads threads)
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
                    column.Read(own, rows, default, builder);
                }
                finally
                {
                    threads.DecodeEnds();
                }
            });
        }
        foreach (Work column in work) threads.Decodes.Drain(column); // the oldest stripes' columns first
        if (System.Array.Find(work, static w => w.Failure is not null) is { } failed) ExceptionDispatchInfo.Throw(failed.Failure!);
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
            (OrcTypeKind.Binary, BinaryType, FixedSizeBinaryType w) => w,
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
