using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>
/// A record batch decoded: its rows (all, the first ones, or those a filter kept), how many the message held, and with a
/// row index asked and rows filtered, which ones it kept (a bit per row of the message). Disposing it disposes the batch
/// (a batch taken from it is the taker's).
/// </summary>
internal sealed record IpcDecoded(RecordBatch Batch, long Rows, ulong[]? Kept) : IDisposable
{
    public void Dispose() => Batch.Dispose();
}

/// <summary>
/// What a reader decodes from each record batch: the selected columns, and (with <see cref="IpcReadOptions.FilterRows"/>)
/// the columns a row filter reads, decoded and evaluated first, then those of the row tests (<see cref="IpcReadOptions.RowTests"/>),
/// asked of the rows it keeps, the other columns decoded only when a row is left.
/// Immutable: batches are decoded with it on several threads at once.
/// </summary>
internal sealed class IpcDecoding
{
    private readonly IpcSchema _schema;
    private readonly bool[]? _selected;
    private readonly bool _validateUtf8;
    private readonly int _parallelism;
    private readonly long _parallelFrom;
    private readonly RowFilter? _filter;
    private readonly (IRowTest Test, int[] Fields)[] _tests = []; // the row tests that can be asked, each with the fields it reads (selected ones)

    public IpcDecoding(IpcSchema schema, IpcReadOptions options)
    {
        _schema = schema;
        _selected = IpcFraming.Select(schema, options.Columns);
        Schema = IpcFraming.Project(schema, _selected);
        _validateUtf8 = options.ValidateUtf8;
        _parallelism = options.MaxDegreeOfParallelism;
        _parallelFrom = options.ParallelDecompressFrom;
        FiltersExactly = options.FilterRows;
        bool[]? read = _selected;
        if (options.FilterRows && options.Filter is { } filter)
        {
            LoweredFilter lowered = FilterLowering.lower(schema.Schema, filter);
            FiltersExactly = lowered.Exact;
            if (Microsoft.FSharp.Core.OptionModule.IsSome(lowered.Program))
            {
                _filter = new RowFilter(lowered.Program.Value, schema);
                if (Schema.FieldsList.FirstOrDefault(f => !Filterable(f.DataType)) is { } field)
                    throw new NotSupportedException($"Rows of column '{field.Name}' ({ArrowTypes.Describe(field.DataType)}) cannot be filtered: "
                        + "list views, unions and run-end encoded arrays are read whole only (leave FilterRows off, or the column out).");
                read = Union(_selected, _filter.Reads, schema.Fields.Length);
            }
        }
        if (options.FilterRows && options.RowTests.Count > 0 && Schema.FieldsList.All(static f => Filterable(f.DataType)))
        {
            // (Asked of columns that are read anyway, as the test reads them.)
            _tests = [.. options.RowTests.Where(t => t.Columns.Zip(t.Types).All(c => schema.Schema.GetFieldIndex(c.First) is >= 0 and var at && Selected(at)
                    && ArrowTypes.SameType(schema.Schema.FieldsList[at].DataType, c.Second)))
                .Select(t => (t, t.Columns.Select(c => schema.Schema.GetFieldIndex(c)).ToArray()))];
            // A test saves what is done for the other columns: without one it saves nothing.
            if (Enumerable.Range(0, schema.Fields.Length).All(i => !Selected(i) || _filter?.Reads[i] == true || _tests.Any(t => t.Fields.Contains(i)))) _tests = [];
        }
        Read = read;
        DictionaryIds = IpcFraming.DictionaryIds(schema.Fields, read);
        _rowIndex = options.RowIndexColumn;
        if (_rowIndex is { } index)
        {
            if (Schema.GetFieldIndex(index) >= 0) throw new ArgumentException($"The row index column '{index}' has the name of a column read.", nameof(options));
            OutputSchema = new Schema([new Field(index, Int64Type.Default, nullable: false), .. Schema.FieldsList], Schema.Metadata);
        }
        else OutputSchema = Schema;
    }

    private readonly string? _rowIndex;

    private bool Selected(int field) => _selected is null || _selected[field];

    // Whether a row test may still leave rows out.
    private bool Asks => System.Array.Exists(_tests, static t => t.Test.Asks);

    /// <summary>The schema of the columns decoded (the selected columns).</summary>
    public Schema Schema { get; }

    /// <summary>The schema of the batches delivered: the row index first when asked, then the selected columns.</summary>
    public Schema OutputSchema { get; }

    /// <summary>
    /// A decoded batch as delivered: the row index put first when asked, numbered from <paramref name="next"/> (the rows
    /// of the data before this batch), which then moves past every row the batch's message held. Called in the order of
    /// the data.
    /// </summary>
    public RecordBatch Deliver(IpcDecoded decoded, ref long next)
    {
        long start = next;
        next += decoded.Rows;
        RecordBatch batch = decoded.Batch;
        if (_rowIndex is null) return batch;
        int length = batch.Length;
        IArrowArray index = decoded.Kept is { } kept ? RowNumbers.Selected(start, kept, length) : RowNumbers.Range(start, length);
        return new RecordBatch(OutputSchema, [index, .. batch.Arrays], length);
    }

    /// <summary>Whether the batches hold exactly the rows the filter keeps (see <see cref="IpcReader.FiltersExactly"/>).</summary>
    public bool FiltersExactly { get; }

    /// <summary>Whether rows are filtered (batches may then come empty: readers pass over them).</summary>
    public bool Filters => _filter is not null || _tests.Length > 0;

    /// <summary>Whether a batch delivered is passed over (disposed here): rows are filtered and it holds none.</summary>
    public bool PassOver(RecordBatch batch)
    {
        if (batch.Length > 0 || !Filters) return false;
        batch.Dispose();
        return true;
    }

    /// <summary>The top-level fields whose buffers are read: the selected ones and those the filter reads (null: all).</summary>
    public bool[]? Read { get; }

    /// <summary>The dictionaries the fields read reach.</summary>
    public HashSet<long> DictionaryIds { get; }

    /// <summary>Which buffers of a message the fields read need.</summary>
    public bool[] Plan(IpcMessage message) => IpcIO.Plan(_schema.Fields, Read, message, message.Version);

    /// <summary>
    /// Decodes a record batch from its body (released once the batch holds what it needs): its first
    /// <paramref name="rows"/> rows, or with a filter the first <paramref name="rows"/> rows it keeps.
    /// </summary>
    /// <exception cref="IpcFormatException">The batch is damaged or invalid.</exception>
    public IpcDecoded Decode(IpcMessage message, IpcBody body, IpcDictionaries dictionaries, long rows)
    {
        IpcRecordBatch header = message.RecordBatch!;
        IpcMetadataVersion version = message.Version;
        try
        {
            if (_filter is null && !Asks)
            {
                body.Prepare(header, Plan(message), _parallelism, _parallelFrom);
                IpcArray?[] arrays = IpcBatchDecoder.Decode(_schema.Fields, _selected, header, version, body, dictionaries, _validateUtf8);
                return new IpcDecoded(IpcFraming.Assemble(Schema, arrays, (int)Math.Min(rows, header.Length)), header.Length, null);
            }
            return Filtered(message, body, dictionaries, rows);
        }
        catch (InvalidDataException e)
        {
            throw IpcIO.Format(e);
        }
        finally
        {
            body.Memory.Sealed();
        }
    }

    private IpcDecoded Filtered(IpcMessage message, IpcBody body, IpcDictionaries dictionaries, long most)
    {
        IpcRecordBatch header = message.RecordBatch!;
        IpcMetadataVersion version = message.Version;
        int length = (int)header.Length;
        int fields = _schema.Fields.Length;
        var columns = new IArrowArray?[fields];
        try
        {
            ulong[] mask = new ulong[Masks.Words(length)];
            int kept = length;
            if (_filter is { } filter)
            {
                // The filter's columns first.
                Fields(filter.Reads);
                IArrowArray[] arguments = [.. filter.Arguments.Select(a => ArrowProjection.Below(columns[a.Column]!, a.Fields))];
                kept = filter.Program.Evaluate(arguments, length, mask);
            }
            else Masks.Fill(mask, length, true);
            foreach (var (test, reads) in _tests)
            {
                // Then those of the row tests, each asked of the rows left.
                if (kept == 0) break;
                if (!test.Asks) continue;
                if (reads.Any(i => columns[i] is null)) Fields([.. Enumerable.Range(0, fields).Select(i => columns[i] is null && reads.Contains(i))]);
                test.Keep([.. reads.Select(i => columns[i]!)], length, mask);
                kept = Masks.Count(mask);
            }
            if (kept > most) kept = Masks.KeepFirst(mask, (int)most);
            ulong[]? keptRows = _rowIndex is null ? null : mask; // the rows' numbers, for the row index
            if (kept == 0) return new IpcDecoded(Empty(), length, keptRows);

            // Then the other selected columns.
            Fields([.. Enumerable.Range(0, fields).Select(i => columns[i] is null && Selected(i))]);

            List<IArrowArray> output = new(Schema.FieldsList.Count);
            try
            {
                for (int i = 0; i < fields; i++)
                {
                    if (!Selected(i)) continue;
                    output.Add(kept == length ? Take(i) : ArrowFilter.Filter(columns[i]!, mask));
                }
            }
            catch
            {
                foreach (IArrowArray array in output) array.Dispose();
                throw;
            }
            return new IpcDecoded(new RecordBatch(Schema, output, kept), length, keptRows);
        }
        finally
        {
            foreach (IArrowArray? column in columns) column?.Dispose();
        }

        void Fields(bool[] which)
        {
            body.Prepare(header, IpcIO.Plan(_schema.Fields, which, message, version), _parallelism, _parallelFrom);
            IpcArray?[] decoded = IpcBatchDecoder.Decode(_schema.Fields, which, header, version, body, dictionaries, _validateUtf8);
            for (int i = 0; i < decoded.Length; i++)
            {
                if (decoded[i] is { } array) columns[i] = ArrowArrayFactory.BuildArray(IpcBatchDecoder.Prefix(array, length).ToArrayData());
            }
        }

        IArrowArray Take(int i)
        {
            IArrowArray array = columns[i]!;
            columns[i] = null;
            return array;
        }
    }

    /// <summary>A batch of no rows.</summary>
    private RecordBatch Empty() =>
        new(Schema, [.. Schema.FieldsList.Select(f => ArrowArrayFactory.BuildArray(IpcBatchDecoder.Empty(f.DataType).ToArrayData()))], 0);

    /// <summary>Whether <see cref="ArrowFilter"/> filters arrays of a type.</summary>
    private static bool Filterable(IArrowType type) => type switch
    {
        ListViewType or LargeListViewType or UnionType or RunEndEncodedType => false,
        DictionaryType d => Filterable(d.ValueType),
        NestedType n => n.Fields.All(f => Filterable(f.DataType)),
        _ => true,
    };

    private static bool[]? Union(bool[]? a, bool[] b, int length) =>
        a is null ? null : [.. Enumerable.Range(0, length).Select(i => a[i] || b[i])];

    /// <summary>A lowered row filter: its program, the top-level fields it reads and, per argument, the field and the struct fields below it.</summary>
    private sealed class RowFilter
    {
        public RowFilter(FilterProgram program, IpcSchema schema)
        {
            Program = program;
            Reads = new bool[schema.Fields.Length];
            Arguments = new (int, string[])[program.Columns.Count];
            for (int a = 0; a < Arguments.Length; a++)
            {
                string[] path = program.Columns[a].Path;
                int column = schema.Schema.GetFieldIndex(path[0]);
                if (column < 0) throw new ArgumentException($"The filter reads column '{path[0]}', which the Arrow IPC data does not have.");
                Reads[column] = true;
                Arguments[a] = (column, path[1..]);
            }
        }

        public FilterProgram Program { get; }

        public bool[] Reads { get; }

        public (int Column, string[] Fields)[] Arguments { get; }
    }
}
