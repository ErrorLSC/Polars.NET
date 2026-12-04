using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Concurrency;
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
    private readonly RootColumn? _root;
    private readonly OrcDecoding _decoding = new();
    private bool _disposed;

    internal OrcReader(OrcFile file, OrcReadOptions options)
    {
        options.Validate();
        _file = file;
        _options = options;
        OrcSchema schema = file.OrcSchema;
        List<Field> fields = [];
        List<int> columns = [];
        for (int i = 0; i < schema.Schema.FieldsList.Count; i++)
        {
            Field field = schema.Schema.FieldsList[i];
            if (options.Types?.TryGetValue(field.Name, out IArrowType? type) == true) field = Retyped(field, type, schema.Types[schema.Columns[i]]);
            fields.Add(field);
            columns.Add(schema.Columns[i]);
        }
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
        long max = _options.MaxRows ?? long.MaxValue, delivered = 0, first = 0;
        for (int s = 0; s < _file.StripeCount && delivered < max; s++)
        {
            long stripeRows = _file.StripeRows(s);
            if (stripeRows == 0) continue;
            // Without a filter only the rows still wanted are decoded.
            int rows = (int)(_filter is null ? Math.Min(stripeRows, max - delivered) : stripeRows);
            RecordBatch batch;
            using (OrcStripe stripe = await _file.ReadStripeAsync(s, c => _needed[c], useAsync, ct).ConfigureAwait(false))
            {
                batch = Decode(stripe, rows, first);
            }
            first += stripeRows;
            RecordBatch? kept = _filter is null ? batch : _filter.Apply(batch);
            if (kept is null) continue;
            if (kept.Length > max - delivered) kept = RowFilter.First(kept, (int)(max - delivered));
            delivered += kept.Length;
            yield return kept;
        }
    }

    /// <summary>The first <paramref name="rows"/> rows of a stripe, of the decoded columns (and the row index, numbering from <paramref name="first"/>).</summary>
    private RecordBatch Decode(OrcStripe stripe, int rows, long first)
    {
        _decoding.Begin(stripe);
        string? index = _options.RowIndexColumn;
        Schema schema = _batch;
        // No column at all (none selected, or a root without fields): batches of rows without columns.
        if (schema.FieldsList.Count == 0)
        {
            _root?.Check(_decoding, rows);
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
            _root?.Check(_decoding, rows);
            for (int c = 0; c < _columns.Length; c++) _columns[c].Read(_decoding, rows, default, root.Children[at + c]);
            root.EndStructs(rows);
            return root.ExportBatch(schema);
        }
        finally
        {
            root.Dispose();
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
    /// A column read as another type: a timestamp in another unit, a decimal of another precision and scale (values
    /// brought to it exactly, else refused).
    /// </summary>
    private static Field Retyped(Field field, IArrowType type, OrcType orc)
    {
        if (type is TimestampType wanted && field.DataType is TimestampType own && (wanted.Timezone is null) == (own.Timezone is null)
            && orc.Kind is OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant)
            return new Field(field.Name, new TimestampType(wanted.Unit, own.Timezone), field.IsNullable, field.Metadata);
        if (type is Decimal128Type decimals && orc.Kind == OrcTypeKind.Decimal)
            return new Field(field.Name, decimals, field.IsNullable, field.Metadata);
        if (type.TypeId == field.DataType.TypeId && type.Equals(field.DataType)) return field;
        throw new ArgumentException($"The ORC column '{field.Name}' ({orc.Kind}) cannot be read as {type}.");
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
