using System.Buffers;
using System.Text;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files.Excel.Reading;
using Kaminari.Sazanami.Text.Xml;
using Kaminari.Seseragi.Files.Excel.Xml;

namespace Kaminari.Seseragi.Files.Excel.Xlsx;

/// <summary>
/// Streams the rows of a worksheet part. The part is decompressed into a native buffer; each <c>&lt;row&gt;</c>
/// element is parsed once it is buffered whole, so a refill (synchronous or asynchronous) only happens between rows.
/// Rows and cells without an <c>r</c> attribute take the position after the previous one.
/// </summary>
internal sealed class XlsxSheetSource : SheetSource
{
    // Bytes that cannot sit between '<' and "sheetData" in a sheetData tag (only a namespace prefix may).
    private static readonly SearchValues<byte> NotInPrefix = SearchValues.Create(" \t\r\n/>\""u8);

    private readonly Stream _stream;
    private readonly ChunkReader _reader;
    private readonly CellFormat[] _styles;
    private readonly SharedStringStore? _sharedStrings;
    private byte[] _rowEnd = "</row>"u8.ToArray();
    private int _nextRow;
    private bool _done;

    private XlsxSheetSource(Stream stream, CellFormat[] styles, SharedStringStore? sharedStrings)
    {
        _stream = stream;
        _reader = new ChunkReader(stream);
        _styles = styles;
        _sharedStrings = sharedStrings;
    }

    public static async ValueTask<XlsxSheetSource> OpenAsync(Stream stream, CellFormat[] styles,
        SharedStringStore? sharedStrings, bool useAsync, CancellationToken cancellationToken)
    {
        var source = new XlsxSheetSource(stream, styles, sharedStrings);
        try
        {
            while (!source.TryReadHead())
            {
                bool more = useAsync ? await source._reader.FillAsync(cancellationToken).ConfigureAwait(false) : source._reader.Fill();
                if (!more && !source.TryReadHead()) throw new ExcelFormatException("The worksheet has no sheetData element.");
                if (!more) break;
            }
            return source;
        }
        catch
        {
            source.Dispose();
            throw;
        }
    }

    // Finds <sheetData> in the buffer; reads <dimension> before it. False when more input is needed.
    private bool TryReadHead()
    {
        var buf = _reader.Buffered;
        int at = 0;
        while (true)
        {
            int i = buf[at..].IndexOf("sheetData"u8);
            if (i < 0) return false;
            i += at;
            // Preceded by '<' or "<prefix:".
            int lt = buf[..i].LastIndexOf((byte)'<');
            if (lt < 0 || buf[(lt + 1)..i].IndexOfAny(NotInPrefix) >= 0)
            {
                at = i + 9;
                continue;
            }
            int gt = buf[i..].IndexOf((byte)'>');
            if (gt < 0) return false;
            gt += i;
            ReadDimension(buf[..lt]);
            var prefix = buf[(lt + 1)..i];
            _rowEnd = [.. "</"u8, .. prefix, .. "row>"u8];
            _done = buf[gt - 1] == (byte)'/';
            _reader.Consume(gt + 1);
            return true;
        }

        void ReadDimension(ReadOnlySpan<byte> head)
        {
            var x = new XmlSpanScanner<ExcelXml>(head);
            while (x.Read())
            {
                if (x.Token != XmlToken.StartElement || !x.Is("dimension"u8)) continue;
                if (x.TryGetAttribute("ref"u8, out var r) && ExcelCellReference.TryParseRange(Encoding.ASCII.GetString(r), out var first, out var last))
                    Dimension = (first.Row, first.Column, last.Row, last.Column);
                return;
            }
        }
    }

    private enum Step : byte { Row, NeedMore, End }

    public override bool ReadRow(RowBuffer row)
    {
        while (true)
        {
            switch (TryReadRow(row))
            {
                case Step.Row: return true;
                case Step.End: return false;
            }
            if (!_reader.Fill() && TryReadRow(row) is var last)
                return last == Step.Row || (last == Step.End ? false : throw Truncated());
        }
    }

    public override async ValueTask<bool> ReadRowAsync(RowBuffer row, CancellationToken cancellationToken)
    {
        while (true)
        {
            switch (TryReadRow(row))
            {
                case Step.Row: return true;
                case Step.End: return false;
            }
            if (!await _reader.FillAsync(cancellationToken).ConfigureAwait(false) && TryReadRow(row) is var last)
                return last == Step.Row || (last == Step.End ? false : throw Truncated());
        }
    }

    private static ExcelFormatException Truncated() => new("The worksheet is truncated.");

    // Parses the next buffered row that has cells.
    private Step TryReadRow(RowBuffer row)
    {
        if (_done) return Step.End;
        while (true)
        {
            var buf = _reader.Buffered;
            int lt = buf.IndexOf((byte)'<');
            if (lt < 0)
            {
                _reader.Consume(buf.Length);
                return _reader.EndOfStream ? End() : Step.NeedMore;
            }
            var rest = buf[lt..];
            if (rest.Length < 2) return _reader.EndOfStream ? End() : Step.NeedMore;
            if (rest[1] == (byte)'/') return End(); // </sheetData>
            int gt = rest.IndexOf((byte)'>');
            if (gt < 0) return _reader.EndOfStream ? throw Truncated() : Step.NeedMore;
            if (!XlsxSharedStrings.IsTag(rest, "row"u8, out _))
            {
                _reader.Consume(lt + gt + 1); // a comment or an unexpected element start: skip the tag
                continue;
            }
            if (rest[gt - 1] == (byte)'/')
            {
                // <row r="…"/>: no cells.
                var x = new XmlSpanScanner<ExcelXml>(rest[..(gt + 1)]);
                x.Read();
                RowNumber(ref x);
                _reader.Consume(lt + gt + 1);
                continue;
            }
            int end = rest.IndexOf(_rowEnd);
            if (end < 0) return _reader.EndOfStream ? throw Truncated() : Step.NeedMore;
            end += _rowEnd.Length;
            ParseRow(rest[..end], row);
            _reader.Consume(lt + end);
            if (row.Count > 0) return Step.Row;
        }

        Step End()
        {
            _done = true;
            return Step.End;
        }
    }

    private int RowNumber(ref XmlSpanScanner<ExcelXml> x)
    {
        int row = _nextRow;
        if (x.TryGetAttribute("r"u8, out var r))
        {
            if (!ExcelXml.TryParseInt(r, out int n) || n < 1 || n > ExcelCellReference.MaxRows)
                throw new ExcelFormatException($"Invalid row number '{Utf8Text.Shown(r)}'.");
            row = n - 1;
        }
        _nextRow = row + 1;
        return row;
    }

    private void ParseRow(ReadOnlySpan<byte> xml, RowBuffer row)
    {
        row.Clear();
        row.SharedStrings = _sharedStrings;
        var x = new XmlSpanScanner<ExcelXml>(xml);
        x.Read(); // <row>
        row.Row = RowNumber(ref x);
        int nextColumn = 0;
        while (x.Read())
        {
            if (x.Token != XmlToken.StartElement) continue;
            if (!x.Is("c"u8))
            {
                x.SkipElement();
                continue;
            }
            // r, s and t in one walk over the attributes.
            int column = nextColumn;
            CellFormat format = default;
            ReadOnlySpan<byte> type = "n"u8;
            foreach (var a in x.EnumerateAttributes())
            {
                if (a.LocalName.Length != 1) continue;
                switch (a.LocalName[0])
                {
                    case (byte)'r':
                        if (!ExcelCellReference.TryParse(a.Value, out _, out column) || column >= ExcelCellReference.MaxColumns)
                            throw new ExcelFormatException($"Invalid cell reference '{Utf8Text.Shown(a.Value)}'.");
                        break;
                    case (byte)'s':
                        if (ExcelXml.TryParseInt(a.Value, out int style) && (uint)style < (uint)_styles.Length) format = _styles[style];
                        break;
                    case (byte)'t':
                        type = a.Value;
                        break;
                }
            }
            nextColumn = column + 1;
            if (x.IsEmptyElement) continue;
            ParseCell(ref x, row, column, format, type, _sharedStrings);
        }
    }

    // Text without characters (a formula's "", an empty shared string) is an empty cell, as calamine reads it.
    private static void ParseCell(ref XmlSpanScanner<ExcelXml> x, RowBuffer row, int column, CellFormat format, ReadOnlySpan<byte> type,
        SharedStringStore? sharedStrings)
    {
        ReadOnlySpan<byte> value = default;
        bool hasValue = false, valueCData = false;
        int textStart = row.TextLength;
        int inlineLength = -1;
        while (x.Read())
        {
            if (x.Token == XmlToken.EndElement)
            {
                if (x.Is("c"u8)) break;
                continue;
            }
            if (x.Token != XmlToken.StartElement) continue;
            if (x.Is("v"u8))
            {
                hasValue = true;
                if (x.IsEmptyElement) continue;
                // The value: one text token (or none for <v></v>), then </v>.
                if (x.Read() && x.Token == XmlToken.Text)
                {
                    value = x.Text;
                    valueCData = x.IsCData;
                    x.Read();
                }
            }
            else if (x.Is("is"u8))
            {
                inlineLength = ReadInline(ref x, row);
            }
            else
            {
                x.SkipElement(); // <f>, <extLst>
            }
        }

        ref Cell cell = ref row.Add();
        cell.Column = column;
        switch (type.Length == 1 ? type[0] : type.SequenceEqual("str"u8) ? (byte)'f' : type.SequenceEqual("inlineStr"u8) ? (byte)'i' : (byte)'?')
        {
            case (byte)'n':
                if (!hasValue || value.IsEmpty || !ExcelXml.TryParseNumber(value, out double number))
                {
                    if (hasValue && !value.IsEmpty) throw new ExcelFormatException($"Invalid number '{Utf8Text.Shown(value)}' in cell {ExcelCellReference.Format(row.Row, column)}.");
                    row.RemoveLast();
                    return;
                }
                cell.Type = CellType.Number;
                cell.Number = number;
                cell.Kind = format.Kind;
                cell.Zeros = format.Zeros?.LayoutOf(number) ?? 0;
                return;
            case (byte)'s':
                if (!hasValue) row.RemoveLast();
                else if (!ExcelXml.TryParseInt(value, out int index))
                    throw new ExcelFormatException($"Invalid shared string index '{Utf8Text.Shown(value)}' in cell {ExcelCellReference.Format(row.Row, column)}.");
                else if (RowBuffer.IsEmptyString((uint)index, sharedStrings)) row.RemoveLast();
                else
                {
                    cell.Type = CellType.SharedString;
                    cell.Offset = index;
                }
                return;
            case (byte)'f': // formula string: the cached result in <v>
            {
                if (!hasValue)
                {
                    row.RemoveLast();
                    return;
                }
                int n = row.AppendXmlText(value, valueCData);
                n = ExcelXml.DecodeEscapes(row.TextRange(textStart, n));
                row.TruncateText(textStart + n);
                if (n == 0)
                {
                    row.RemoveLast();
                    return;
                }
                cell.Type = CellType.String;
                cell.Offset = textStart;
                cell.Length = n;
                return;
            }
            case (byte)'i':
                if (inlineLength <= 0)
                {
                    row.RemoveLast();
                    return;
                }
                cell.Type = CellType.String;
                cell.Offset = textStart;
                cell.Length = inlineLength;
                return;
            case (byte)'b':
                if (!hasValue)
                {
                    row.RemoveLast();
                    return;
                }
                if (!ExcelXml.TryParseBoolean(value, out bool boolean))
                    throw new ExcelFormatException($"Invalid boolean '{Utf8Text.Shown(value)}' in cell {ExcelCellReference.Format(row.Row, column)}.");
                cell.Type = CellType.Boolean;
                cell.Number = boolean ? 1 : 0;
                return;
            case (byte)'e':
                cell.Type = CellType.Error;
                return;
            case (byte)'d':
                if (!hasValue || !TryParseIso(XmlText.Trim(value), out cell.Micros, out cell.Kind))
                {
                    if (hasValue && !XmlText.Trim(value).IsEmpty)
                        throw new ExcelFormatException($"Invalid ISO 8601 date '{Utf8Text.Shown(value)}' in cell {ExcelCellReference.Format(row.Row, column)}.");
                    row.RemoveLast();
                    return;
                }
                cell.Type = CellType.Temporal;
                return;
            default:
                throw new ExcelFormatException($"Unknown cell type '{Utf8Text.Shown(type)}' in cell {ExcelCellReference.Format(row.Row, column)}.");
        }
    }

    // <is>: text of its <t> elements outside <rPh>, appended to the row text; returns the decoded length.
    private static int ReadInline(ref XmlSpanScanner<ExcelXml> x, RowBuffer row)
    {
        int start = row.TextLength;
        if (x.IsEmptyElement) return 0;
        if (!XlsxSharedStrings.ReadRuns(ref x, row, "is"u8)) throw new ExcelFormatException("An inline string is not closed.");
        int n = ExcelXml.DecodeEscapes(row.TextRange(start, row.TextLength - start));
        row.TruncateText(start + n);
        return n;
    }

    // t="d" cells: an ISO 8601 date (yyyy-MM-dd), date-time or time of day (HH:mm[:ss[.f]], 'T' before it or not):
    // the wall-clock value, to the microsecond; an offset is ignored, as Excel keeps no time zones.
    private static bool TryParseIso(ReadOnlySpan<byte> text, out long micros, out ExcelValueKind kind)
    {
        micros = 0;
        kind = ExcelValueKind.Time;
        if (!text.IsEmpty && text[0] is (byte)'T' or (byte)'t') return Clock(text[1..], out micros);
        if (text.Length >= 3 && text[2] == ':') return Clock(text, out micros);
        if (text.Length < 10 || !IsoTemporal.TryParseDate(text[..10], out int days)) return false;
        kind = ExcelValueKind.Date;
        micros = days * ExcelDates.MicrosPerDay;
        if (text.Length == 10) return true;
        kind = ExcelValueKind.DateTime;
        if (text[10] is not ((byte)'T' or (byte)'t' or (byte)' ') || !Clock(text[11..], out long ofDay)) return false;
        micros += ofDay;
        return true;

        // A time of day, an offset (Z, ±hh[:mm]) after it dropped.
        static bool Clock(ReadOnlySpan<byte> time, out long micros)
        {
            micros = 0;
            if (!time.IsEmpty && time[^1] is (byte)'Z' or (byte)'z') time = time[..^1];
            else if (time.IndexOfAny((byte)'+', (byte)'-') is >= 0 and var zone) time = time[..zone];
            if (!IsoTemporal.TryParseTime(time, out long nanos)) return false;
            micros = nanos / 1000;
            return true;
        }
    }

    public override void Dispose()
    {
        _reader.Dispose();
        _stream.Dispose();
    }
}
