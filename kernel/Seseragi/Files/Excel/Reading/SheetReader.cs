using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Seseragi.Files.Excel.Reading;

/// <summary>The cell range a read is limited to (a table), header and totals rows given separately.</summary>
internal readonly record struct ReadRange(int FirstRow, int FirstColumn, int LastRow, int LastColumn, int HeaderRows, int TotalsRows);

/// <summary>
/// Turns the rows of a sheet into Arrow record batches, whatever the container format: finds the header, infers
/// column types from the first rows (held back meanwhile), applies overrides and the projection, then streams.
/// </summary>
internal sealed class SheetReader : IDisposable
{
    private readonly SheetSource _source;
    private readonly ExcelReadOptions _options;
    private readonly AppendContext _context;
    private readonly ReadRange? _range;
    private readonly RowBuffer _row = new();
    private readonly HeldRows _held = new();
    private readonly RowBuffer _header = new();

    private int _origin;          // first sheet column of the read
    private int _width;           // columns from the origin
    private int[] _slots = [];    // per column from the origin: output slot, NotSelected, or Dropped
    private ColumnAppender[] _appenders = [];
    private int[] _cellOfSlot = [];
    private NativeStructBuilder? _root;
    private int _lastRow = -1;    // the last sheet row emitted (or the header row)
    private int _gapLeft;         // empty rows still to append before _afterGap (kept empty rows past a batch's end)
    private bool _afterGap;       // _row holds the row that follows them
    private bool _sourceDone;
    private bool _projected;

    private const int NotSelected = -1;
    private const int Dropped = -2;

    private SheetReader(SheetSource source, ExcelReadOptions options, string sheet, bool date1904, ReadRange? range)
    {
        _source = source;
        _options = options;
        _context = new(sheet, date1904, !options.LeadingZerosAreNumbers, options.IgnoreErrors);
        _range = range;
    }

    public Schema Schema { get; private set; } = null!;

    /// <summary>About how many rows there are, as opening saw it; null where nothing says so.</summary>
    public long? EstimatedRows { get; private set; }

    public static async ValueTask<SheetReader> OpenAsync(SheetSource source, ExcelReadOptions options, string sheet,
        bool date1904, ReadRange? range, bool useAsync, CancellationToken cancellationToken)
    {
        var reader = new SheetReader(source, options, sheet, date1904, range);
        try
        {
            await reader.PrepareAsync(useAsync, cancellationToken).ConfigureAwait(false);
            return reader;
        }
        catch
        {
            reader.Dispose();
            throw;
        }
    }

    // ------------------------------------------------------------------ opening: header, window, schema

    private async ValueTask<bool> NextRowAsync(bool useAsync, CancellationToken ct)
    {
        while (true)
        {
            if (_sourceDone) return false;
            bool got = useAsync ? await _source.ReadRowAsync(_row, ct).ConfigureAwait(false) : _source.ReadRow(_row);
            if (!got)
            {
                _sourceDone = true;
                return false;
            }
            if (_range is { } r)
            {
                if (_row.Row < r.FirstRow) continue;
                if (_row.Row > r.LastRow - r.TotalsRows)
                {
                    _sourceDone = true;
                    return false;
                }
            }
            else if (_row.Row < _options.SkipRows) continue;
            return true;
        }
    }

    private bool HasValue(ReadOnlySpan<Cell> cells)
    {
        foreach (ref readonly var c in cells)
            if (c.Type is not (CellType.Empty or CellType.Error) && InRange(c.Column)) return true;
        return false;
    }

    private bool InRange(int column) => _range is not { } r || (column >= r.FirstColumn && column <= r.LastColumn);

    private async ValueTask PrepareAsync(bool useAsync, CancellationToken ct)
    {
        // Header: the first row with a value (a table's first row).
        RowBuffer? header = null;
        bool hasHeader = _range is { } tr ? tr.HeaderRows > 0 : _options.HasHeader;
        if (hasHeader)
        {
            while (await NextRowAsync(useAsync, ct).ConfigureAwait(false))
            {
                if (_range is { } r ? _row.Row == r.FirstRow : HasValue(_row.Cells))
                {
                    _header.CopyFrom(_row);
                    header = _header;
                    _lastRow = _row.Row;
                    break;
                }
                if (_range is { } r2 && _row.Row > r2.FirstRow) break; // the table's header row is empty
            }
        }

        // Window: the first data rows, held back until the schema is known.
        int window = _options.InferSchemaLength ?? int.MaxValue;
        int skipFirst = _range is { } rr && hasHeader ? rr.FirstRow : -1;
        while (_held.Count < Math.Max(window, 1) && await NextRowAsync(useAsync, ct).ConfigureAwait(false))
        {
            if (_row.Row == skipFirst && header is null) continue; // empty table header row
            if (_lastRow < 0 && !HasValue(_row.Cells)) continue;  // leading empty rows
            _held.Add(_row);
        }

        // Column range: the range's columns, or from the leftmost value to the rightmost cell seen or declared.
        int first = int.MaxValue, last = -1;
        if (_range is { } t)
        {
            first = t.FirstColumn;
            last = t.LastColumn;
        }
        else
        {
            if (header is not null) Span(header.Cells);
            for (int h = 0; h < _held.Count; h++) Span(_held.CellsAt(h));
            if (last >= 0 && _source.Dimension is { } dim && dim.LastColumn > last && dim.LastColumn < ExcelCellReference.MaxColumns)
                last = dim.LastColumn;
        }
        if (_options.RaiseIfEmpty && _sourceDone && !AnyHeldValue())
            throw new ExcelFormatException($"Sheet '{_context.Sheet}' has no data.");
        if (last < 0)
        {
            first = 0;
            last = -1;
        }
        _origin = first;
        _width = last - first + 1;

        // Names: header text, blank → __UNNAMED__i, duplicates → name_k (first k from 1 not taken).
        string[] names = new string[_width];
        bool[] unnamed = new bool[_width];
        if (header is not null)
        {
            Span<byte> buffer = stackalloc byte[CellText.MaxLength];
            foreach (ref readonly var c in header.Cells)
            {
                int i = c.Column - _origin;
                if ((uint)i >= (uint)_width) continue;
                if (c.Type is CellType.String or CellType.SharedString) names[i] = Encoding.UTF8.GetString(header.GetText(c));
                else if (CellText.TryFormat(c, _context.Date1904, _context.Zeros, buffer, out int len)) names[i] = Encoding.UTF8.GetString(buffer[..len]);
            }
            for (int i = 0; i < _width; i++)
            {
                if (string.IsNullOrEmpty(names[i]))
                {
                    names[i] = $"__UNNAMED__{i}";
                    unnamed[i] = true;
                }
            }
            HashSet<string> taken = [];
            for (int i = 0; i < _width; i++)
            {
                string name = names[i];
                if (!taken.Add(name))
                {
                    int k = 1;
                    while (!taken.Add($"{name}_{k}")) k++;
                    names[i] = $"{name}_{k}";
                }
            }
        }
        else
        {
            for (int i = 0; i < _width; i++) names[i] = $"column_{i + 1}";
        }

        // Types: overrides by name, else inferred over the window.
        var overrides = _options.SchemaOverrides;
        if (overrides is not null)
        {
            var missing = overrides.Keys.Where(k => !names.Contains(k)).ToList();
            if (missing.Count > 0)
                throw new ArgumentException($"Schema overrides name columns sheet '{_context.Sheet}' does not have: {string.Join(", ", missing)} (its columns: {string.Join(", ", names)}).");
        }
        var inference = new ColumnInference[_width];
        if (window > 0)
        {
            for (int h = 0; h < _held.Count; h++)
            {
                foreach (ref readonly var c in _held.CellsAt(h))
                {
                    int i = c.Column - _origin;
                    if ((uint)i < (uint)_width) inference[i].Add(c, _context.Date1904, _context.Zeros);
                }
            }
        }

        // Which columns: drop unnamed empty ones, then the projection.
        _slots = new int[_width];
        List<int> kept = [];
        for (int i = 0; i < _width; i++)
        {
            if (_options.DropEmptyColumns && unnamed[i] && !HasValueInColumn(i)) _slots[i] = Dropped;
            else kept.Add(i);
        }
        List<int> selected = kept;
        if (_options.Columns is { } wanted)
        {
            _projected = true;
            var byName = kept.ToDictionary(i => names[i]);
            var unknown = wanted.Where(w => !byName.ContainsKey(w)).ToList();
            if (unknown.Count > 0) throw new ArgumentException($"Sheet '{_context.Sheet}' has no columns named {string.Join(", ", unknown)}.");
            var set = wanted.Select(w => byName[w]).ToHashSet();
            selected = [.. kept.Where(set.Contains)];
        }
        else if (_options.ColumnIndices is { } indices)
        {
            _projected = true;
            var bad = indices.Where(i => (uint)i >= (uint)kept.Count).ToList();
            if (bad.Count > 0) throw new ArgumentException($"Column indices out of range (sheet '{_context.Sheet}' has {kept.Count} columns): {string.Join(", ", bad)}.");
            var set = indices.Select(i => kept[i]).ToHashSet();
            selected = [.. kept.Where(set.Contains)];
        }
        foreach (int i in kept) _slots[i] = NotSelected;

        List<Field> fields = [];
        List<ColumnAppender> appenders = [];
        foreach (int i in selected)
        {
            SheetMember member = default;
            bool isMember = _options.Members?.TryGetValue(names[i], out member) == true;
            bool inferred = !isMember && (overrides is null || !overrides.ContainsKey(names[i]));
            IArrowType type = isMember ? member.Type : inferred ? inference[i].Type : overrides![names[i]];
            var appender = (isMember ? ColumnAppender.Create(member) : ColumnAppender.Create(type))
                ?? throw new ArgumentException($"Column '{names[i]}' cannot be read as {ArrowTypes.Describe(type)}.");
            appender.Inferred = inferred;
            _slots[i] = appenders.Count;
            appenders.Add(appender);
            fields.Add(new Field(names[i], appender.Builder.Type, nullable: true));
        }
        _appenders = [.. appenders];
        _cellOfSlot = new int[_appenders.Length];
        Schema = new Schema(fields, null);
        EstimatedRows = _sourceDone ? _held.Count
            : _range is { } whole ? whole.LastRow - whole.FirstRow + 1 - whole.HeaderRows - whole.TotalsRows
            : _source.Dimension is { } used ? Math.Max(_held.Count, used.LastRow - (_lastRow >= 0 ? _lastRow : Math.Max(used.FirstRow, _options.SkipRows) - 1))
            : null;
        // A sheet without columns has no batches (an Arrow struct needs at least one field).
        _root = fields.Count == 0 ? null : new NativeStructBuilder(new StructType(fields), [.. _appenders.Select(a => a.Builder)]);

        void Span(ReadOnlySpan<Cell> cells)
        {
            foreach (ref readonly var c in cells)
            {
                if (c.Type is CellType.Empty or CellType.Error) continue;
                first = Math.Min(first, c.Column);
                last = Math.Max(last, c.Column);
            }
        }

        bool AnyHeldValue()
        {
            for (int h = 0; h < _held.Count; h++)
                if (HasValue(_held.CellsAt(h))) return true;
            return false;
        }

        bool HasValueInColumn(int i)
        {
            for (int h = 0; h < _held.Count; h++)
                foreach (ref readonly var c in _held.CellsAt(h))
                    if (c.Column - _origin == i && c.Type is not (CellType.Empty or CellType.Error)) return true;
            return false;
        }
    }

    // ------------------------------------------------------------------ streaming

    public IEnumerable<RecordBatch> ReadBatches()
    {
        while (DualMode.Sync(FillBatchAsync(false, default)) is { } batch) yield return batch;
    }

    public async IAsyncEnumerable<RecordBatch> ReadBatchesAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (await FillBatchAsync(true, cancellationToken).ConfigureAwait(false) is { } batch) yield return batch;
    }

    private async ValueTask<RecordBatch?> FillBatchAsync(bool useAsync, CancellationToken ct)
    {
        if (_root is not { } root) return null;
        int target = _options.BatchSize;
        while (root.Length < target)
        {
            if (_gapLeft > 0)
            {
                int now = (int)Math.Min(_gapLeft, target - root.Length);
                for (int k = 0; k < now; k++) root.AppendNull();
                _gapLeft -= now;
                continue;
            }
            if (_afterGap)
            {
                _afterGap = false;
                AppendCells(_row);
                continue;
            }
            if (_held.Count > 0) _held.TakeInto(_row);
            else if (!await NextRowAsync(useAsync, ct).ConfigureAwait(false)) break;
            Emit(_row);
        }
        return root.Length > 0 ? root.ExportBatch(Schema) : null;
    }

    // One sheet row: its cells checked, then the empty rows before it when they are kept (appended by the batch loop,
    // across batches when they do not fit), then its cells. An empty row is only written once a later row has values,
    // so trailing empty rows never are.
    private void Emit(RowBuffer row)
    {
        _cellOfSlot.AsSpan().Fill(-1);
        bool any = false;
        var cells = row.Cells;
        for (int k = 0; k < cells.Length; k++)
        {
            ref readonly var c = ref cells[k];
            int i = c.Column - _origin;
            if ((uint)i >= (uint)_width)
            {
                if (c.Type is CellType.Empty or CellType.Error || _projected || !InRange(c.Column)) continue;
                throw _context.Mismatch(row.Row, c,
                    "lies outside the columns found in the first rows; read with a larger InferSchemaLength or select Columns");
            }
            int slot = _slots[i];
            if (slot >= 0)
            {
                _cellOfSlot[slot] = k;
                if (c.Type is not (CellType.Empty or CellType.Error)) any = true;
            }
            else if (slot == NotSelected && _options.RowsOfAllColumns)
            {
                if (c.Type is not (CellType.Empty or CellType.Error)) any = true;
            }
            else if (slot == Dropped && !_projected && c.Type is not (CellType.Empty or CellType.Error))
            {
                throw _context.Mismatch(row.Row, c,
                    "has a value in a column without a header that was empty in the first rows and dropped; read with DropEmptyColumns off or a larger InferSchemaLength");
            }
        }
        if (!any) return;
        int gap = !_options.DropEmptyRows && _lastRow >= 0 ? row.Row - _lastRow - 1 : 0;
        _lastRow = row.Row;
        if (gap > 0)
        {
            _gapLeft = gap;
            _afterGap = true;
            return;
        }
        AppendCells(row);
    }

    // The row's cells into the columns (found by Emit), then the struct's row.
    private void AppendCells(RowBuffer row)
    {
        var cells = row.Cells;
        for (int s = 0; s < _appenders.Length; s++)
        {
            int k = _cellOfSlot[s];
            if (k < 0 || cells[k].Type is CellType.Empty or CellType.Error) _appenders[s].AppendNull();
            else _appenders[s].Append(row, cells[k], _context);
        }
        _root!.EndStruct();
    }

    public void Dispose()
    {
        _root?.Dispose();
        _root = null;
        foreach (ColumnAppender appender in _appenders) appender.Dispose();
        _source.Dispose();
        _row.Dispose();
        _header.Dispose();
        _held.Dispose();
    }
}

/// <summary>What the inference window saw in one column, and the Arrow type that follows.</summary>
internal struct ColumnInference
{
    [Flags]
    private enum Seen : ushort
    {
        None = 0,
        Integer = 1,
        Fraction = 2,
        Boolean = 4,
        Text = 8,
        Date = 16,
        DateTime = 32,
        Time = 64,
        Duration = 128,
    }

    private Seen _seen;

    public void Add(in Cell cell, bool date1904, bool zeros)
    {
        _seen |= cell.Type switch
        {
            // Shown with leading zeros, a number is a code; a negative one is a number padded.
            CellType.Number when zeros && cell.Zeros != 0 && cell.Number >= 0 => Seen.Text,
            CellType.Number => cell.Kind switch
            {
                ExcelValueKind.Number => cell.Number == Math.Floor(cell.Number) && Math.Abs(cell.Number) < 9.2e18 ? Seen.Integer : Seen.Fraction,
                ExcelValueKind.Date => ExcelDates.TrySplit(cell.Number, date1904, out _, out long ofDay)
                    ? ofDay == 0 ? Seen.Date : Seen.DateTime
                    : Seen.Fraction,
                ExcelValueKind.DateTime => ExcelDates.TrySplit(cell.Number, date1904, out _, out _) ? Seen.DateTime : Seen.Fraction,
                // A time format over a whole serial shows the clock time of a full date-time.
                ExcelValueKind.Time => cell.Number is >= 0 and < 1 ? Seen.Time
                    : ExcelDates.TrySplit(cell.Number, date1904, out _, out _) ? Seen.DateTime : Seen.Fraction,
                _ => Seen.Duration,
            },
            CellType.Temporal => cell.Kind switch
            {
                ExcelValueKind.Date => cell.Micros % ExcelDates.MicrosPerDay == 0 ? Seen.Date : Seen.DateTime,
                ExcelValueKind.Time => Seen.Time,
                ExcelValueKind.Duration => Seen.Duration,
                _ => Seen.DateTime,
            },
            CellType.Boolean => Seen.Boolean,
            CellType.String or CellType.SharedString => Seen.Text,
            _ => Seen.None,
        };
    }

    public readonly IArrowType Type => _seen switch
    {
        Seen.Integer => Int64Type.Default,
        Seen.Fraction or (Seen.Integer | Seen.Fraction) => DoubleType.Default,
        Seen.Boolean => BooleanType.Default,
        Seen.Date => Date32Type.Default,
        _ when _seen != Seen.None && (_seen & ~(Seen.Date | Seen.DateTime | Seen.Time)) == 0 && (_seen & (Seen.Date | Seen.DateTime)) != 0
            => new TimestampType(TimeUnit.Microsecond, (string?)null),
        Seen.Time => new Time64Type(TimeUnit.Microsecond),
        _ when _seen != Seen.None && (_seen & ~(Seen.Time | Seen.Duration)) == 0 => DurationType.Microsecond,
        _ => StringType.Default,
    };
}
