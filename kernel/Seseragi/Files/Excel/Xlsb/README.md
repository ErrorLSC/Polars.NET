# Kaminari.Seseragi.Files.Excel.Xlsb

xlsb workbooks read ([MS-XLSB]): the same OPC zip package and relationships as xlsx, with BIFF12 record parts for the
workbook, styles, shared strings, sheets and tables. A `WorkbookSource` / `SheetSource` pair for `Reading`'s
`SheetReader`. xlsb is not written. Everything here is internal.

## What is read

* **The workbook** (at open): sheets from the BrtBundleSh records (visibility, kind from their relationship), the
  1904 flag (BrtWbProp), the number format of every cell format (BrtFmt, and the BrtXF records between BrtBeginCellXFs
  and BrtEndCellXFs). Tables (BrtBeginList) are read on first use, shared strings (BrtSSTItem, text only) when the
  first sheet is opened.
* **Cells**: RK numbers (integers or doubles, either divided by 100), doubles, booleans, errors, inline strings,
  rich strings (their text) and shared strings, and the cached values of formulas (numbers, strings, booleans,
  errors). Number formats come from `styles.bin`, so dates stored as RK integers read as dates. BrtWsDim is the
  sheet's declared range.
* **Empty text** is an empty cell.

## Rules

* **Records are parsed once buffered whole**; a row is handed out when the next row header (or the end of the sheet
  data) is reached, so a refill only happens between records.
* **Records the reader does not use are skipped** (row formatting, column spans, alternate-content and future-record
  blocks). The one-byte types 12 to 18, unassigned among the cell records, are refused: a cell kind the
  specification does not describe must not vanish silently.
* **Every field read is bounds-checked** (`RecordReader`): a record shorter than its contents, a row out of order or
  range, a column past the sheet's last, a cell before the first row, a part ending inside a record are
  `ExcelFormatException`s.
* Record text (UTF-16LE) becomes UTF-8 as it is read, unpaired surrogates as U+FFFD.

## The files

| File | What it holds |
|---|---|
| `Biff12.cs` | `Brt` (the record types used), `Biff12` (record headers: one- or two-byte types, one- to four-byte sizes), `RecordEnumerator` (the records of a part in memory), `RecordReader` (bounds-checked little-endian fields, wide strings; the xls reader uses it too), `WideText` (UTF-16LE to UTF-8, through Sazanami's `Utf16Utf8`) |
| `XlsbWorkbook.cs` | `XlsbWorkbook` (an `OpcWorkbook`): `workbook.bin` and `styles.bin` at open; a table part's table |
| `XlsbSharedStrings.cs` | `XlsbSharedStrings`: `sharedStrings.bin` into a `SharedStringStore`, record by record as it decompresses |
| `XlsbSheetSource.cs` | `XlsbSheetSource`: a worksheet part to rows (the head up to BrtBeginSheetData, then record by record); `Rk`, the RK number decoding xls shares |
