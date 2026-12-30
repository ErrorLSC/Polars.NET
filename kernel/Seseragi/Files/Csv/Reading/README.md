# Kaminari.Seseragi.Files.Csv.Reading

How `CsvReader` turns text into record batches: the input opened in its encoding and cut into units, the record
grammar, a unit decoded into columns (under a row filter, in two phases), the decoder of each Arrow type, and the
inference of the columns. Everything here is internal; the public API is in the parent folder.

## The path of a read

1. **`CsvInput`** opens the input: the first bytes tell compression, then the encoding is chosen (`Choose`: a byte
   order mark, the encoding given) and the input becomes units of whole records (`TextUnits` from `Files/IO`) by one of
   these paths:
   * *On its own bytes*: text whose ASCII bytes are ASCII wherever they are (UTF-8, the table code pages; a double-byte
     page only when no structural byte can be a trail byte) is cut as it is. `SkipLines` slices the source after the
     lines (`LineSkip`), so the cut starts clean.
   * *UTF-16 in place* (memory, a local file): cut on its code units, each unit decoded into UTF-8 when it is read.
   * *Decoded whole*: local, uncompressed text of an encoding whose characters can be found from any boundary (read
     with several threads) is decoded into native memory on every core, then read as UTF-8 in memory is.
   * *Decoded as a stream* (everything else, and compressed input): a decoding stream, blocks side by side when
     characters can be found from any boundary, else in order.

   `UnitBytesAsync` sizes the units by the table's width, counted on the first line.
2. **`CsvReader.Prelude`** (in the parent folder) reads the first records in file order: skipped lines, rows and
   comments, the header, the columns (`Plan`: given, inferred by `CsvInference`, overridden, or a dataset's), the
   pattern group of every temporal column, and where the data starts. A dataset reads only the names and the inference
   (`CsvHead`) to unite several files' columns.
3. **`CsvDecode.Decode`** decodes each unit: the tokenizer fills a column-major table of fields for a chunk of records,
   each column's decoder appends the chunk's values to its builder, and the rows are exported as batches.
4. **`CsvReader.Delivery`** (parent folder) takes the units in order: a unit that read a temporal column in another
   group than the file's (or refused values before it knew one) is decoded again; a failure is placed at its row and
   line in the whole input.

## The files

| File | What it holds |
|---|---|
| `CsvInput.cs` | `CsvInput` (opening a source or a stream in its encoding, the unit size) and `CsvOpened` (the units, the charset, the mark, the lines skipped) |
| `CsvCharset.cs` | How a unit's bytes become text: used as they are, or a field holding non-ASCII bytes decoded first; how a strict read checks a unit |
| `CsvTokenizer.cs` | The record grammar: `CsvField` (a field's place and flags), `FieldEnd` (what ended it), `CsvTokenizer` (one record, or many into a table; comment lines, skipped records, line counting) |
| `CsvDecode.cs` | `CsvDecode` (a unit into batches, unfiltered or in two phases), `CsvDecodeSettings` (the columns decoded and delivered, the slots, the chunk size), `CsvUnit` and `CsvUnitError` |
| `CsvFieldText.cs` | `CsvFieldText`: a field's text as values read it, doubled quotes undoubled and other encodings decoded, in two native scratch buffers (the columns, the plan, the header's names) |
| `CsvColumns.cs` | `CsvValueRules` (nulls, booleans, number forms), `CsvColumn` (a field's text, refusals, the plain fast path) and a decoder per type |
| `CsvRowColumns.cs` | The decoders typed rows add (GUIDs, enum member names, durations, half floats) and the metadata keys that mark those columns |
| `CsvInference.cs` | The kinds of each column's values, merged into Arrow types, and the pattern group of every temporal column |
| `CsvSample.cs` | A whole unit taken into an inference of its own, for long samples taken in side by side |
| `CsvHead.cs` | A file's names and the inference of its first records (for a dataset) |
| `CsvDatasetColumns.cs` | How a dataset's file maps onto the dataset: its columns take the dataset's types by name, the columns read and the filter decided once the names are known |

## The grammar

* A field starting with the quote runs to the next quote that is not doubled, and is followed by a separator, a line
  end or the end; a quote inside an unquoted field, text after a closing quote, a quote never closed and a field longer
  than `CsvField.MaxLength` are errors (`FieldEnd`).
* A record ends at a line end outside quotes: LF, CR or CRLF, or the chosen byte. An empty line is a blank record (a
  null row). A record start that begins with the comment prefix is a comment line, to its line end, quotes and all.
* **Many records at once** (`Records`): field `c` of record `r` goes to `table[slots[c] * capacity + r]` for the columns
  kept; fewer fields are `Missing`, a blank line's `Blank`. Well-formed records are found 64 bytes at a time as a bit
  mask of the bytes that end fields; the rest (the input's last bytes, a failing record, comment lines, truncation)
  one field at a time, with the same records, errors and positions.
* **Skipped records** (`SkipRecord`) are found as the cut finds them: every quote toggles, nothing is checked.
* `CountLines` counts line ends (inside quotes too) for error lines: LF, a CR not before LF, or the chosen byte.

## Decoding a unit

* **Chunks of records** are tokenized at once (about as many fields as stay in the caches), then decoded column by
  column. Builders reserve for the unit's rows from the first chunk's density.
* **Failures in record order.** In one chunk: an input error (the tokenizer's, or text the encoding does not define),
  then values refused in earlier records, or in earlier columns of the same record. The unit stops at the first, and
  the reader raises the first in file order.
* **Invalid text.** A strict read finds the first invalid byte by checking the unit whole, except for a unit of another
  encoding that is all ASCII (nothing to check), and for text of another encoding with every column decoded, which is
  checked as its fields are decoded. Invalid text
  in comment lines is never seen.
* **Under a row filter** (`DecodeFiltered`): phase one decodes the columns the filter reads for every record and runs
  its program into a row mask; phase two decodes the delivered columns for the kept records only, from a table of
  their fields alone. A delivered column the filter read takes its kept values from the tested array when its builder
  can. `MaxRows` counts the rows kept: nothing after the last of them is read, nor fails.
* **Temporal groups.** A temporal column without a group takes the group of its first value that reads; under a filter
  the dropped rows still decide it, in file order. The unit reports what it took (`CsvUnit.Guesses`) for the reader to
  check against the file's.

## Decoders

`CsvColumn.For` picks the decoder of a field's type; a type without one is refused when the reader opens.

* **Text of a field** (`Text`, `Content`): quotes undoubled into scratch, decoded when the unit is not clean; absent,
  empty (for columns other than strings) and null values are nulls.
* **Numbers** skip leading spaces and tabs; with a decimal comma or a thousands separator their text is rewritten
  (groups checked) before parsing. Integers read eight digits at a time (`AsciiDigits`) and check their range; 128-bit
  integers, doubles and floats (`FastDouble`), half floats and decimals (`DecimalText`, refusing more fraction digits
  than the scale with the fix: a larger scale).
* **The plain fast path** (`DecodePlain`): clean text with no null values to compare and no number to rewrite is parsed
  into scratch with a validity byte each and appended at once; the first field that needs more sends the chunk back to
  the value-by-value path.
* **Temporal values** read in their pattern group (`TemporalPatterns`): dates, datetimes in the column's unit (an offset
  read as the instant; finer values and values out of range refused with the fix), times of day.
* **Strings** are appended as they are, or decoded straight into the column's buffer. **Categoricals** build each
  batch's dictionary in order of first appearance; **Enums** take the categories of their metadata and refuse others.
* **Refusals** (`Refuse`) name the column, the value (shortened) and why; a column inferred from the first rows adds the
  fixes. With `IgnoreErrors` the value becomes a null.

## Inference

`CsvInference` takes each record of the sample in file order: the kind of every field's text (`ValueInference`, on the
text inside the quotes with its quotes still doubled, as the engine infers it: `"""2024-01-01"""` is a string; nulls and
empty fields left out), the true and false values given as booleans, numbers grouped
by the thousands separator as numbers, numbers written with a leading zero as strings (`ValueInference.HasLeadingZero`;
not for Polars.NET's `ReadCsv` and `ScanCsv`, which infer as the engine does: `LeadingZerosAreNumbers`). The kinds of a column merge as the engine merges them (`TextValues.Finish`:
Int64 with Float64 is Float64, other mixes strings), dates with naive datetimes of the same day-month-year order become
datetimes, and a datetime needing nanoseconds makes its column datetime[ns]. A dataset unites the inference of several
files' heads (`Absorb`), as if they were one file.

A sample longer than the first unit is taken in unit by unit side by side (`CsvSample`), each into an inference of its
own, united in file order. A unit with a record that fails or is wider than the columns known, and the unit the sample
ends in, are walked in order instead: failures, their lines and widened columns come from one place. A record's line is
counted only once it fails.
