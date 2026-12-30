# Kaminari.Seseragi.Files.Excel.Reading

The half of reading that is the same for every container format: the cells a format's parser produces, the base
classes of a workbook and of a sheet's rows, and `SheetReader`, which turns a sheet's rows into Arrow record batches
(header, inference window, column types, projection, batches). Everything here is internal; `ExcelReader` and
`ExcelWorkbook` in the parent folder are the public face.

## The flow

1. A format's `WorkbookSource` opens a sheet as a `SheetSource` (or, for OpenDocument, `TryOpenSheetDirectAsync`
   opens it without listing every sheet first).
2. `SheetReader.OpenAsync` pulls rows from it into one reused `RowBuffer`: the header row, then the rows of the
   inference window, copied into `HeldRows` until the column types are known.
3. The columns follow (range, names, overrides, inferred types, the empty ones dropped, the projection), each with
   its `ColumnAppender`; the appenders' builders are the children of one `NativeStructBuilder`.
4. `ReadBatches` / `ReadBatchesAsync` hand out the held rows, then the rest of the sheet, `BatchSize` rows to a batch
   exported as built (kept empty rows too: a gap longer than a batch runs on into the next ones).

## Rules

* **A row holds the non-empty cells of one sheet row**, in increasing column order; rows come in increasing order, and
  a source hands out only rows that have cells. Strings are either in the row's own text buffer (`String`) or an index
  into the workbook's shared strings (`SharedString`, resolved through `ISharedStrings` when read).
* **Numbers carry the kind their number format gives them** (`ExcelValueKind`: a plain number, a date, a date-time, a
  time of day, a duration) and the layout of the leading zeros it shows them with, if any (`ExcelZeroPadding`); formats that store temporal values as such (OpenDocument, xlsx `t="d"`) give `Temporal`
  cells in microseconds instead. Errors are `Error` cells; empty text adds no cell.
* **Error and empty cells are nulls** for every type, and never make a row worth keeping.
* **An inferred column takes no text** unless it is a string column; a column whose type was given parses text into it. A cell
  its column cannot hold is an `ExcelValueException` naming the sheet and the cell, with the remedy when the type was
  inferred.
* **A sheet without columns has no batches** (an Arrow struct needs a field); its schema is empty.
* **Rows live in native memory**: the row buffer, the held rows (one arena for all, whatever the window) and the
  shared strings read.
* Sources buffer decompressing parts with `ChunkReader`, so a refill, synchronous or asynchronous, only happens
  between whole chunks (a row, a shared string, a record): parsers never wait inside one.

## The files

| File | What it holds |
|---|---|
| `SheetCells.cs` | `CellType`, `Cell` (one non-empty cell), `ISharedStrings`, `IXmlTextTarget` (where decoded XML text goes), `RowBuffer` (a row's cells and inline text in native memory, reused row to row; the cell kinds every source adds: `AddNumber`, `AddBoolean`, `AddError`, `AddSharedString`; `CopyFrom` for kept and repeated rows), `HeldRows` (the inference window's rows in one native arena), `SheetSource` (a sheet's rows, synchronously or asynchronously; its declared `Dimension`) |
| `WorkbookSource.cs` | `WorkbookSource`: a container format's workbook (format, date system, sheets, tables, a row source per sheet; `TryOpenSheetDirectAsync` for formats whose sheet list costs a pass over the whole workbook; `Visibility` of the binary formats' sheet states) |
| `ChunkReader.cs` | `ChunkReader`: a (decompressing) stream buffered in native memory, refilled between complete chunks, grown when a chunk does not fit; XML parts checked for a byte order mark |
| `SharedStringStore.cs` | `SharedStringStore`: a workbook's shared strings as read, one native UTF-8 buffer and an offset per string (up to 2 GiB) |
| `SheetReader.cs` | `ReadRange` (a table's cells), `SheetReader` (header, window, column range, names, overrides, inference, dropped columns, projection, batches) and `ColumnInference` (what the window saw in a column, and the Arrow type that follows) |
| `ColumnAppenders.cs` | `AppendContext` (the date system, the sheet, errors naming the cell), `ColumnAppender` and one per Arrow type read (`NullAppender`, `BooleanAppender`, `IntegerAppender<T>`, `FloatAppender<T>`, `StringAppender`, `DecimalAppender`, `DateAppender`, `TimestampAppender`, `TimeAppender`, `DurationAppender`) |
| `CellText.cs` | `CellText`: a non-string cell as UTF-8 text, for string columns and header names; `TryParseDuration`, the durations it writes read back (with ISO 8601 and .NET's `TimeSpan` text) |
