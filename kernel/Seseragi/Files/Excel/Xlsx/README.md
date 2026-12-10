# Kaminari.Seseragi.Files.Excel.Xlsx

xlsx workbooks read (SpreadsheetML in an OPC zip package, transitional or strict): the workbook part, styles,
tables, shared strings and worksheet rows, as a `WorkbookSource` / `SheetSource` pair for `Reading`'s `SheetReader`.
Writing xlsx is `Excel/Writing`. Everything here is internal.

## What is read

* **The workbook** (at open): the sheets in tab order with their visibility and kind (from their relationship's
  type), the 1904 flag, the number format of every cell format (`cellXfs`, custom formats from `numFmts`, built-in ids
  otherwise). Tables are read on first use, shared strings when the first sheet is opened.
* **Cells**: numbers, shared strings, inline strings (rich-text runs joined, phonetic runs left out), formula string
  results (`t="str"`) and the cached values of other formulas, booleans, errors and ISO 8601 dates (`t="d"`: a date,
  date-time or time, read as its clock time, an offset ignored). Entities, CDATA and `_xHHHH_` escapes are decoded.
* **Positions**: rows and cells without an `r` attribute take the position after the previous one; the sheet's
  `<dimension>` is its declared range.
* **Empty text** (a formula's `""`, an empty shared string) is an empty cell.

## Rules

* **A row is parsed once it is buffered whole** (up to its `</row>`, with the sheet's own namespace prefix), so a
  refill only happens between rows; rows without cells are passed over.
* **Shared strings load as the part decompresses**, one `<si>` at a time, into native memory.
* **Errors**: a number, boolean, shared string index or ISO 8601 date that does not parse, a row number or cell
  reference out of range, an unknown cell type, a part cut short.

## The files

| File | What it holds |
|---|---|
| `XlsxWorkbook.cs` | `XlsxWorkbook` (an `OpcWorkbook`): the workbook part and styles at open; a table part's table |
| `XlsxSharedStrings.cs` | `XlsxSharedStrings`: `sharedStrings.xml` into a `SharedStringStore`, `<si>` by `<si>`; `ReadRuns`, the text of rich text (shared and inline strings); the prefix-aware tag helpers the sheet reader shares |
| `XlsxSheetSource.cs` | `XlsxSheetSource`: a worksheet part to rows (the head up to `<sheetData>`, then row by row) |
