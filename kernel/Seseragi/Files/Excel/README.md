# Kaminari.Seseragi.Files.Excel

Spreadsheets read as Apache Arrow record batches in native memory, and record batches written as a spreadsheet:
xlsx (transitional and strict), xlsb, xls (BIFF8) and OpenDocument spreadsheets (.ods packages and flat .fods
documents) are read; xlsx is written. Both ways stream: a sheet is decompressed and parsed as its batches are read,
and written rows are compressed into the sheet as they arrive. Polars.NET's `ReadExcel`, `ScanExcel`, `WriteExcel`
and `SinkExcel` run on it (through `Polars.NET.Core`'s `Wrappers.Excel.cs`, which maps the engine's parameters onto
these options).

The public types live in `Kaminari.Seseragi.Files.Excel`; the machinery behind them in the folders below.

## Which one to use

| You need | Use |
|---|---|
| The format, sheets, tables and date system of a workbook in a file, a stream or memory | `ExcelWorkbook` (`Open` / `OpenAsync`; `Format`, `Sheets`, `Tables`, `Date1904`) |
| One sheet or table as record batches | `ExcelReader` (`Open` / `OpenAsync`; `Schema`, `Sheet`, `ReadBatches` / `ReadBatchesAsync`) with `ExcelReadOptions` |
| Several sheets of one workbook, opened once | `ExcelWorkbook.OpenSheet` / `OpenSheetAsync` (the workbook stays open while its readers are used) |
| Record batches written as one sheet of an xlsx workbook to a file, a stream or an `IBufferWriter<byte>` (a pipe) | `ExcelWriter` (`Create`, `Write` / `WriteAsync`, `Complete` / `CompleteAsync`; in one call `ExcelWriter.Write` / `WriteAsync`) with `ExcelWriteOptions` |
| What went wrong | `ExcelFormatException` (the workbook: malformed, encrypted, a format not read), `ExcelValueException` (a cell its column cannot hold: `Sheet`, `Cell`), `NotSupportedException` (a value or type the writer refuses) |

## Workbooks

* **Inputs.** A path, a stream or memory (`ReadOnlyMemory<byte>`, read in place: it must stay unchanged until the
  workbook is disposed). A stream that cannot seek is copied into native memory first: a zip archive's directory sits
  at its end, and a compound file is read at offsets throughout.
* **The format comes from the content**, never from the file name: a zip whose workbook part is XML (xlsx) or BIFF12
  records (xlsb); an OLE2 compound file with a BIFF8 workbook stream (xls); a zip whose `mimetype` part (or manifest)
  names an OpenDocument spreadsheet or template (ods); XML whose root is `office:document` of that type (flat ods).
* **What a workbook tells.** `Sheets` in tab order, hidden sheets and chart sheets included (name, position,
  visibility, kind: worksheet, chart sheet, or a dialog or macro sheet); `Tables` (list objects: name, sheet, range,
  header and totals rows; xls and ods have none); `Date1904` (in ods, a 1904-01-01 null date).
* **Refused by name:** encrypted workbooks (password-protected xlsx and xlsb, which come in an OLE2 file; xls with a
  FILEPASS record, which Excel also writes for workbooks that are only structure- or sheet-protected; ods with
  manifest encryption data), BIFF2 to BIFF7 xls, and OpenDocument files of other types.
* **OpenDocument sheets are found on demand.** They follow one another in one document, so opening reads the styles
  and stops at the first sheet; reading a sheet goes on from there, and only `Sheets` scans to the end (it can then
  raise `ExcelFormatException` for a malformed document).

## Reading

`ExcelReader` reads one sheet or table, synchronously or asynchronously, as record batches of `BatchSize` rows.
Opening reads the header and the inference window, so `Schema` is known at once; the rest is read as the batches are.

* **Which sheet.** `SheetName` (any case) or `SheetIndex` (tab position, chart, dialog and macro sheets counted;
  reading one of those is an `ArgumentException`). `TableName` reads a table's range, its own header row, its totals
  row left out.
* **Header and names.** The first row with a value holds the names (a table's first row), behind the `SkipRows` first rows of the sheet (counted as Excel numbers them, empty ones too; not for a table): a blank name becomes
  `__UNNAMED__i` (i the column's position), a repeated one `name_1`, `name_2`… (the first suffix not taken). Without
  `HasHeader`, columns are `column_1`, `column_2`…
* **Which columns.** From the leftmost value to the rightmost cell of the header, the window or the sheet's declared
  dimension. `DropEmptyColumns` leaves out columns without a name and without values in the window; `Columns` (by
  name) or `ColumnIndices` (by position) project, in sheet order. A later value outside the columns found, or in a
  dropped column, is an `ExcelValueException` (none when the read is projected).
* **Types.** Inferred over the first `InferSchemaLength` rows, held back meanwhile (null: the whole sheet; 0: every
  column Utf8): whole numbers Int64, other numbers Float64, booleans Boolean, text Utf8; by number format, dates
  Date32, dates with a time of day Timestamp(µs), times of day Time64(µs) (a time format over a whole serial number is
  a date-time), elapsed times Duration(µs); numbers whose format shows leading zeros Utf8, as shown (below); any other mix, or no value at all, Utf8. A later value that does not fit
  an inferred type is an `ExcelValueException` naming the sheet and cell; with `IgnoreErrors` a value that fits neither an inferred type nor a given one is a null.
* **Leading zeros.** A number format of zeros alone, two at least, with single hyphens between them (`0000`,
  `000-0000`; by the value where its sections have conditions, as Excel's Japanese postal code) shows codes: a whole
  number in it is text to inference, and in any string column reads as shown (`0001`, `060-0001`). Negative numbers and
  fractions are numbers to inference still. An override with a number type reads the numbers. Codes typed as text are
  text cells, and strings are written as text cells: their zeros are kept both ways. Polars.NET's `ReadExcel` and
  `ScanExcel` read the numbers, without the zeros.
* **Overrides.** `SchemaOverrides` types columns by name: numbers into any integer type (whole values in range),
  floating point, Decimal128 (exact at the scale), strings and temporal types (as serial numbers); booleans as
  booleans or strings; text parsed into them, trimmed: numbers in the invariant culture, dates, times and timestamps
  in ISO 8601 (a timestamp with an offset or `Z` is that instant), durations in ISO 8601, as .NET writes a
  `TimeSpan`, or as string columns show them (`[-]h:mm:ss`). A time zone on a timestamp type reads the workbook's clock
  times as that zone's local time (a time the clocks skip is refused, one they show twice read in standard time).
* **Strings of other cells.** A string column takes any cell as text: whole numbers without a fraction (with the leading zeros shown), other numbers
  in their shortest round-trip form, `true` / `false`, temporal values in ISO 8601 with a space between date and time
  (the fraction only when not zero), durations as `[-]h:mm:ss`.
* **Empty and error cells.** Error values (`#N/A`, `#DIV/0!`, any code) and empty text (a formula's `""`) are empty
  cells. `DropEmptyRows` skips rows without values (else the empty rows between rows with values read as nulls, in
  batches of `BatchSize` rows like any other); `RaiseIfEmpty` makes a sheet without data rows an `ExcelFormatException`.
* **Dates.** The 1900 system, with Lotus 1-2-3's fictitious 1900-02-29 (serial 60 reads as 1900-02-28), and the 1904
  system; times rounded to the nearest microsecond (a time of day that rounds to a whole day is the day's last
  microsecond).
* **What each format holds** is in its folder: [Xlsx](Xlsx/README.md), [Xlsb](Xlsb/README.md), [Xls](Xls/README.md),
  [Ods](Ods/README.md).

## Writing

`ExcelWriter` writes record batches as one sheet of an xlsx workbook: rows are encoded as they arrive and compressed
into the sheet's zip entry; the shared strings, styles, workbook and package parts follow on `Complete`.

* **Outputs.** A path (a failure deletes the partial file), a stream, or an `IBufferWriter<byte>` (a pipe: flushed
  once a mebibyte is written and on completion, never completed here).
* **Options.** `SheetName` (checked as Excel requires), `IncludeHeader`, a number format per temporal kind
  (`DateFormat`, `DatetimeFormat`, `TimeFormat`, `DurationFormat`), `SharedStrings` (on: each distinct string once,
  kept in native memory and written last; off: strings inline in their cells, nothing kept), `Autofit` (column widths
  from the header and the first `AutofitRows` rows, held back until then), `FreezeHeader`, `CompressionLevel`.
* **Values by type:**
  * Boolean: a boolean cell. Int8 to Int32, UInt8 to UInt32: numbers. Int64 and UInt64: numbers up to 2^53 in
    magnitude, text beyond.
  * Float16 and Float32: numbers in their shortest single-precision form; Float64: the shortest round-trip number;
    NaN and infinities: `#NUM!` error cells.
  * Decimal32 to Decimal256: a number when the nearest double's shortest text is the same decimal value, else text.
  * Utf8, LargeUtf8, Utf8View and dictionaries of them: strings (leading or trailing white space preserved;
    characters XML cannot carry, and literal `_xHHHH_` sequences, escaped).
  * Date32, Date64 (midnight only), Timestamp of any unit (a zoned value as its wall-clock time in its zone, from the
    system's time zone database to the second), Time32, Time64 and Duration: serial numbers with the format of their
    kind, the nearest double of the microsecond value.
  * The null type: empty cells.
* **Refused** (`NotSupportedException`, never changed silently): binary, nested and interval types; sub-microsecond
  parts; dates and timestamps before 1900-01-01 or after 9999-12-31 (a zoned one by its wall-clock time); times of
  day outside 00:00 to 24:00; strings longer than 32,767 UTF-16 units; more than 1,048,576 rows or 16,384 columns;
  more than 2 GiB of shared strings. A batch whose types differ from the writer's schema (a unit, a scale, a zone) is
  an `ArgumentException`.

## How it is laid out

A container format is a pair of classes: a `WorkbookSource` (sheets, tables, the date system, and a row source per
sheet) and a `SheetSource` that fills a `RowBuffer` with the next row's cells (numbers with the kind their number
format gives them, strings inline or by shared-string index, booleans, errors, temporal values). Everything from the
header on, whatever the format, is `Reading`'s `SheetReader`. Writing is the same split the other way: cell encoders
know Arrow values and Excel's rules, a cell sink knows how xlsx stores a cell.

## What it builds on

* **Sazanami** — `Arrow/Builders`: the native column builders and `NativeStructBuilder` (a batch exported as built),
  `NativeGrowBuffer` (XML output). `Arrow/TypeSystem`: `ArrowTypes` (types compared and named, units). `Buffers`:
  `NativeByteBuffer` (parts read and buffered as they decompress), `NativeArray<T>` (rows, held rows, shared strings
  read, record text), `PointerMemory`. `Encodings`: `ByteArrayDictionary` (the shared strings written). `Text`:
  `IsoTemporal` (temporal text read and pieces written), `TimeZoneOffsets` (zones both ways), `DecimalText`,
  `FastDouble`, `Utf16Utf8` (record text to UTF-8), `Utf8Text` (byte order mark, values shortened in errors).
  `Concurrency`: `DualMode` (the blocking calls).
* **Files** — `IO`: `NativeCopy` (a stream that cannot seek), `RandomAccessSource` / `RandomAccessStream` /
  `MemoryRandomAccess` (compound files and flat documents read at offsets), `BufferWriterStream`, `OverwrittenFile`.
* **.NET** — `ZipArchive` (the packages, both ways).

## The files and folders

| File or folder | What it holds |
|---|---|
| `ExcelWorkbook.cs` | `ExcelWorkbook`: opening, format detection, `Sheets`, `Tables`, readers over its sheets |
| `ExcelReader.cs` | `ExcelReader`, `ExcelReadOptions` |
| `ExcelWriter.cs` | `ExcelWriter`, `ExcelWriteOptions`: the sheet streamed into its zip entry, the other parts on completion |
| `ExcelTypes.cs` | `ExcelFormat`, `ExcelSheetVisibility`, `ExcelSheetKind`, `ExcelSheetInfo`, `ExcelTableInfo`, `ExcelFormatException`, `ExcelValueException` |
| `ExcelNumberFormat.cs` | `ExcelValueKind` and `ExcelNumberFormat`: what a number format makes of a number (built-in ids; format codes by their first section, quotes, escapes, fills and brackets skipped but the elapsed-time ones, `m` as minutes or months by its neighbours); `CellFormat`, what the reader keeps of a cell's format |
| `ExcelZeroPadding.cs` | `ExcelZeroPadding`: the formats that show whole numbers with leading zeros, their sections, and numbers written by them |
| `ExcelDates.cs` | `ExcelDates`: serial numbers to and from Unix days and microseconds (the 1900 system's fictitious leap day, the 1904 system), durations |
| `ExcelCellReference.cs` | `ExcelCellReference`: A1 references and ranges to and from row and column numbers, the sheet's limits |
| [Reading](Reading/README.md) | The format-neutral reading half: the cell model and row buffer, the sources' base classes, header, inference, projection and batches, cells into Arrow columns |
| [Writing](Writing/README.md) | Arrow values into cells, the xlsx cell form, XML output, the shared string table, the package's other parts |
| [Xml](Xml/README.md) | The XML tokenizer and text decoding the xlsx and OpenDocument readers share |
| [Packaging](Packaging/README.md) | The containers: zip packages (OPC) and OLE2 compound files |
| [Xlsx](Xlsx/README.md) | xlsx: workbook, styles, tables, shared strings, worksheet rows |
| [Xlsb](Xlsb/README.md) | xlsb: BIFF12 records, workbook, styles, tables, shared strings, worksheet rows |
| [Xls](Xls/README.md) | xls: BIFF8 records, workbook globals, shared strings, worksheet substreams |
| [Ods](Ods/README.md) | OpenDocument spreadsheets: the document scanned for sheets, styles, typed values, table rows |
