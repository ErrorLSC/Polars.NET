# Kaminari.Seseragi.Files.Excel.Xls

Excel 97–2003 workbooks read ([MS-XLS], BIFF8): the workbook stream of an OLE2 compound file, a globals substream
followed by one substream per sheet. A `WorkbookSource` / `SheetSource` pair for `Reading`'s `SheetReader`. xls is not
written. Everything here is internal.

## What is read

* **The stream**: "Workbook", else "Book" (the BIFF5 name, which some writers give BIFF8 streams; the BOF record
  tells the version).
* **The globals** (at open): sheets (BoundSheet8: name, visibility, kind; worksheets told from dialog sheets by their
  WsBool record), the 1904 flag, number formats (Format) and the format of every XF record (XF indexes count cell and
  style XFs alike), where the shared string table sits. The shared strings are read when the first sheet is opened.
* **Cells**: Number, RK and MulRk numbers; LabelSst strings, and Label strings (which [MS-XLS] describes for charts
  only, but other writers put in worksheets); BoolErr booleans and errors; the cached values of formulas, whose string
  results come in the String record after them (past an optional Array, Table or ShrFmla record), which may run on
  into Continue records. Blank and MulBlank add no cells. Dimensions is the sheet's declared range.
* **Shared strings** may break across Continue records anywhere in their characters, formatting runs and phonetic
  data; a continuation that resumes the characters gives their width again. Their declared counts are not trusted:
  strings are read until the records end.
* **Empty text** is an empty cell.

## Rules

* **Cells come in order**: increasing rows, and increasing columns within a row, as Excel writes them; cells out of
  order are refused. A row is handed out when a cell of a later row (or the substream's EOF) arrives, that cell's
  record read again for the next row.
* **Substreams nested in a sheet** (embedded charts, whose data cache holds Number and Label records too) are skipped,
  and so are the records that are not cells (formatting, layout, objects): the cells are the records of the CELL rule
  of [MS-XLS] 2.1.7.20.5. RString, a BIFF5/7 rich-text cell [MS-XLS] does not describe, is refused rather than dropped.
* **Older versions are named, not read**: a BOF of BIFF2 to BIFF7 is an `ExcelFormatException` that says which.
  FILEPASS (encryption, also written for structure- or sheet-protected workbooks) is refused.
* Characters are one byte (Latin-1, the low bytes of UTF-16) or two (UTF-16LE) each, as each string or continuation
  says; they are gathered before converting, so a surrogate pair split across records converts whole.

## The files

| File | What it holds |
|---|---|
| `Biff8.cs` | `Rt` (the record types used), `BiffRecords` (records pulled one at a time from a buffer over the stream; one can be kept for the next pull) and `BiffText` (the characters of a string, across Continue records) |
| `XlsWorkbook.cs` | `XlsWorkbook`: the workbook stream found, its globals read, BOF records checked; sheets opened at their offsets |
| `XlsSharedStrings.cs` | `XlsSharedStrings`: the SST record and its Continue records into a `SharedStringStore` (a push parser over the records) |
| `XlsSheetSource.cs` | `XlsSheetSource`: a worksheet substream to rows |
