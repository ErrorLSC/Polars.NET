using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text.Xml;

namespace Kaminari.Seseragi.Files.Excel.Reading;

/// <summary>What a cell holds, as stored in the file.</summary>
internal enum CellType : byte
{
    /// <summary>No value (a formatted but empty cell).</summary>
    Empty,

    /// <summary>A number; <see cref="Cell.Kind"/> says whether its format makes it a date, time or duration.</summary>
    Number,

    /// <summary>Text in the row's text buffer.</summary>
    String,

    /// <summary>Text in the workbook's shared string table, by index.</summary>
    SharedString,

    /// <summary>A boolean (<see cref="Cell.Number"/> is 0 or 1).</summary>
    Boolean,

    /// <summary>An error value (#N/A, #DIV/0! …): read as null.</summary>
    Error,

    /// <summary>A date, date-time, time or duration stored as such (<see cref="Cell.Kind"/>; <see cref="Cell.Micros"/>:
    /// Unix microseconds, microseconds of the day for times, microseconds for durations).</summary>
    Temporal,
}

/// <summary>One non-empty cell of a row (zero-based column).</summary>
internal struct Cell
{
    public int Column;
    public CellType Type;
    public ExcelValueKind Kind;
    public double Number;
    public long Micros;
    public int Offset; // String: start in the row text; SharedString: the index
    public int Length; // String: byte length
    public uint Zeros; // Number: the layout its format shows it by with leading zeros (ExcelZeroPadding), or 0
}

/// <summary>The shared string table of a workbook: UTF-8 strings by index.</summary>
internal interface ISharedStrings
{
    int Count { get; }

    ReadOnlySpan<byte> Get(int index);
}

/// <summary>Where XML character data goes once decoded (a row's text, a shared string being read).</summary>
internal interface IXmlTextTarget
{
    /// <summary>Appends raw XML text (entities decoded unless CDATA); returns the bytes added.</summary>
    int AppendXmlText(ReadOnlySpan<byte> raw, bool cdata);
}

/// <summary>
/// A row of cells as a sheet source produces it: the cells in column order (empty ones left out), and the bytes
/// of the strings stored inline, in native memory. Reused from row to row.
/// </summary>
internal sealed class RowBuffer : IDisposable, IXmlTextTarget
{
    private readonly NativeArray<Cell> _cells = new(16);
    private readonly NativeArray<byte> _text = new(256);

    /// <summary>Zero-based row number.</summary>
    public int Row { get; set; }

    public int Count { get; private set; }

    public int TextLength { get; private set; }

    public ISharedStrings? SharedStrings { get; set; }

    public ReadOnlySpan<Cell> Cells => _cells.AsSpan(0, Count);

    public ref Cell this[int i] => ref _cells[i];

    public void Clear()
    {
        Count = 0;
        TextLength = 0;
    }

    public ref Cell Add()
    {
        if (Count == _cells.Capacity) _cells.Grow(Count + 1, Count);
        ref Cell c = ref _cells.At(Count++);
        c = default;
        return ref c;
    }

    /// <summary>Removes the last added cell (it turned out empty).</summary>
    public void RemoveLast() => Count--;

    /// <summary>A number, with the kind and the leading zeros its number format gives it.</summary>
    public void AddNumber(int column, double value, CellFormat format)
    {
        ref Cell cell = ref Add();
        cell.Column = column;
        cell.Type = CellType.Number;
        cell.Number = value;
        cell.Kind = format.Kind;
        cell.Zeros = format.Zeros?.LayoutOf(value) ?? 0;
    }

    public void AddBoolean(int column, bool value)
    {
        ref Cell cell = ref Add();
        cell.Column = column;
        cell.Type = CellType.Boolean;
        cell.Number = value ? 1 : 0;
    }

    public void AddError(int column)
    {
        ref Cell cell = ref Add();
        cell.Column = column;
        cell.Type = CellType.Error;
    }

    /// <summary>
    /// A shared string by index: none when the table holds empty text there (an empty cell); an index beyond the table
    /// fails when the value is read.
    /// </summary>
    public void AddSharedString(int column, uint index, ISharedStrings? table)
    {
        if (IsEmptyString(index, table)) return;
        if (index > int.MaxValue) throw new ExcelFormatException($"Invalid shared string index {index}.");
        ref Cell cell = ref Add();
        cell.Column = column;
        cell.Type = CellType.SharedString;
        cell.Offset = (int)index;
    }

    /// <summary>Whether the shared string at <paramref name="index"/> is empty text (an empty cell).</summary>
    public static bool IsEmptyString(uint index, ISharedStrings? table) =>
        table is not null && index < (uint)table.Count && table.Get((int)index).IsEmpty;

    /// <summary>Space for <paramref name="bytes"/> more text bytes at <see cref="TextLength"/>.</summary>
    public Span<byte> ReserveText(int bytes)
    {
        if (TextLength + bytes > _text.Capacity) _text.Grow(checked(TextLength + bytes), TextLength);
        return _text.AsSpan(TextLength, bytes);
    }

    /// <summary>Commits <paramref name="bytes"/> text bytes written into the reserved span; returns their offset.</summary>
    public int CommitText(int bytes)
    {
        int at = TextLength;
        TextLength += bytes;
        return at;
    }

    /// <summary>Committed text bytes, for decoding in place.</summary>
    public Span<byte> TextRange(int offset, int length) => _text.AsSpan(offset, length);

    /// <summary>Drops committed text from <paramref name="length"/> on.</summary>
    public void TruncateText(int length) => TextLength = length;

    /// <inheritdoc/>
    public int AppendXmlText(ReadOnlySpan<byte> raw, bool cdata)
    {
        if (raw.IsEmpty) return 0;
        int n = XmlText.Decode<Xml.ExcelXml>(raw, cdata, ReserveText(raw.Length));
        CommitText(n);
        return n;
    }

    /// <summary>The text of a string cell.</summary>
    public ReadOnlySpan<byte> GetText(scoped in Cell cell) => cell.Type switch
    {
        CellType.String => _text.AsSpan(cell.Offset, cell.Length),
        CellType.SharedString => (SharedStrings ?? throw new ExcelFormatException("A cell refers to the shared string table, which the workbook lacks.")).Get(cell.Offset),
        _ => default,
    };

    /// <summary>The committed text bytes.</summary>
    public ReadOnlySpan<byte> Text => _text.AsSpan(0, TextLength);

    /// <summary>Makes this row a copy of <paramref name="other"/> (a header kept, a row repeated in the file).</summary>
    public void CopyFrom(RowBuffer other) => CopyFrom(other.Row, other.Cells, other.Text, other.SharedStrings);

    /// <summary>Makes this row the given cells and text.</summary>
    public void CopyFrom(int row, ReadOnlySpan<Cell> cells, ReadOnlySpan<byte> text, ISharedStrings? sharedStrings)
    {
        Row = row;
        SharedStrings = sharedStrings;
        Clear();
        if (cells.Length > _cells.Capacity) _cells.Reserve(cells.Length);
        cells.CopyTo(_cells.Span);
        Count = cells.Length;
        text.CopyTo(ReserveText(text.Length));
        CommitText(text.Length);
    }

    public void Dispose()
    {
        _cells.Dispose();
        _text.Dispose();
    }
}

/// <summary>
/// Rows held back while the column types are inferred, in order: their cells and text in native memory (no object per
/// row), taken out again into a <see cref="RowBuffer"/>.
/// </summary>
internal sealed class HeldRows : IDisposable
{
    private struct Entry
    {
        public int Row;
        public int CellStart;
        public int CellCount;
        public int TextStart;
        public int TextLength;
    }

    private readonly NativeArray<Entry> _rows = new();
    private readonly NativeArray<Cell> _cells = new();
    private readonly NativeArray<byte> _text = new();
    private int _count, _head, _cellCount, _textLength;
    private ISharedStrings? _sharedStrings; // one table for every row of a sheet

    /// <summary>Rows held and not taken yet.</summary>
    public int Count => _count - _head;

    public void Add(RowBuffer row)
    {
        var cells = row.Cells;
        var text = row.Text;
        if ((long)_textLength + text.Length > int.MaxValue)
            throw new NotSupportedException("The rows held to infer the column types hold more than 2 GiB of text; read with a smaller InferSchemaLength or schema overrides.");
        if (_count == _rows.Capacity) _rows.Grow(_count + 1, _count);
        if (_cellCount + cells.Length > _cells.Capacity) _cells.Grow(checked(_cellCount + cells.Length), _cellCount);
        if (_textLength + text.Length > _text.Capacity) _text.Grow(_textLength + text.Length, _textLength);
        cells.CopyTo(_cells.AsSpan(_cellCount));
        text.CopyTo(_text.AsSpan(_textLength));
        _rows[_count++] = new Entry { Row = row.Row, CellStart = _cellCount, CellCount = cells.Length, TextStart = _textLength, TextLength = text.Length };
        _cellCount += cells.Length;
        _textLength += text.Length;
        _sharedStrings = row.SharedStrings;
    }

    /// <summary>The cells of the held row <paramref name="index"/> (from the first not taken).</summary>
    public ReadOnlySpan<Cell> CellsAt(int index)
    {
        ref Entry e = ref _rows[_head + index];
        return _cells.AsSpan(e.CellStart, e.CellCount);
    }

    /// <summary>Takes the first held row into <paramref name="row"/>.</summary>
    public void TakeInto(RowBuffer row)
    {
        ref Entry e = ref _rows[_head++];
        row.CopyFrom(e.Row, _cells.AsSpan(e.CellStart, e.CellCount), _text.AsSpan(e.TextStart, e.TextLength), _sharedStrings);
    }

    public void Dispose()
    {
        _rows.Dispose();
        _cells.Dispose();
        _text.Dispose();
    }
}

/// <summary>The rows of one sheet, in order, from a format-specific parser.</summary>
internal abstract class SheetSource : IDisposable
{
    /// <summary>The sheet's used range as the file declares it (<c>&lt;dimension&gt;</c>), when it does.</summary>
    public (int FirstRow, int FirstColumn, int LastRow, int LastColumn)? Dimension { get; protected set; }

    /// <summary>Fills <paramref name="row"/> with the next row that has cells (rows come in increasing order);
    /// false at the end of the sheet.</summary>
    public abstract bool ReadRow(RowBuffer row);

    /// <inheritdoc cref="ReadRow"/>
    public abstract ValueTask<bool> ReadRowAsync(RowBuffer row, CancellationToken cancellationToken);

    public abstract void Dispose();
}
