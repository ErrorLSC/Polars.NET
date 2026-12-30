# Kaminari.Seseragi.Files.Excel.Ods

OpenDocument spreadsheets read ([ODF 1.3]): a package (.ods, .ots: a zip with `mimetype`, `content.xml` and
`styles.xml`) or a flat document (.fods: one XML file). A `WorkbookSource` / `SheetSource` pair for `Reading`'s
`SheetReader`. OpenDocument is not written. Everything here is internal.

## Sheets on demand

The sheets are the `table:table` children of `office:spreadsheet`, one after another in one XML document, so listing
them takes a pass over all of it. The workbook finds them as it needs them:

* **Opening** reads `styles.xml`, then scans `content.xml` (or the flat document) up to the first sheet's start tag,
  feeding the styles and settings it passes to `OdsStyles`.
* **Reading a sheet** goes on from where the scan stands, skipping the sheets before it, on the same stream: the
  document is decompressed once, and the reader takes the stream over.
* **A sheet the scan has passed** is read by starting the document again at the sheet's offset (decompressing and
  discarding what comes before it in a package, seeking in a flat file).
* **`Sheets` scans to the end**, so structural errors past the sheets read surface only then.

## What is read

* **Values by `office:value-type`**: float, percentage and currency numbers; dates and date-times (a column is a date
  column when no value has a time of day; a zone suffix is ignored); times, as times of day, or as durations when the
  cell's data style does not wrap at 24 hours (`number:truncate-on-overflow="false"`, found through parent styles and
  the column's and row's default cell styles) or the value lies outside a day; booleans; strings.
* **Leading zeros**: a cell's `number:number-style` of digits alone (two at least, hyphens as `number:embedded-text`; the
  styles its `style:map`s name for some values) shows its number with leading zeros, as a format code does in xlsx.
* **A string** is `office:string-value`, else the cell's paragraphs (`text:p`, `text:h`) joined by line feeds, their
  text kept as written (as LibreOffice reads it, not collapsed), with `text:s`, `text:tab` and `text:line-break` as
  spaces, tabs and line feeds. Spans, links and fields give their text; annotations, notes, ruby annotations and
  drawing objects are left out with their text, as are annotations, lists, drawings and nested tables in a cell.
* **Errors**: LibreOffice's error results (`calcext:value-type="error"`) are error cells; a cell without a value type is
  empty, and so is empty text.
* **Repeats**: rows and cells repeat by `number-rows-repeated` and `number-columns-repeated`; empty ones only move the
  position (LibreOffice pads sheets with them), others are emitted that many times; values past 1,048,576 rows or
  16,384 columns are refused. Covered cells read like cells; row and column groups and header rows are entered;
  shapes, forms and named expressions are skipped.
* **The workbook**: sheets hidden by their table style (`table:display="false"`) are `Hidden`; a 1904-01-01 null date
  is the 1904 system. A package whose manifest has encryption data is refused.

## Rules

* **Markup is parsed up to the last `<` buffered**, also at the end of the input, so every tag and text run handed to
  the scanner is whole; a document cut short is an `ExcelFormatException`.
* **Typed values are read exactly**: xsd dates, date-times and durations to the microsecond, finer digits rounded to
  the nearest; years and months in a duration only when zero.

## The files

| File | What it holds |
|---|---|
| `OdsWorkbook.cs` | `OdsWorkbook`: detection (media type of a package, root of a flat document), the encryption check, the scan for sheets (its `Cursor`), sheets opened by offset or straight from the scan |
| `OdsStyles.cs` | `OdsStyles`: hidden table styles, cell styles whose data style shows elapsed time or leading zeros (through parents), the null date |
| `OdsValues.cs` | `OdsValues`: xsd dates and date-times to Unix microseconds, xsd durations to microseconds |
| `OdsSheetSource.cs` | `OdsSheetSource`: a `table:table` to rows (repeats, value types, paragraph text, column and row default styles) |
