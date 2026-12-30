# Kaminari.Seseragi.Files.Csv

Delimited text (CSV, TSV, …) read as Apache Arrow record batches in native memory, written from them, and read and
written as datasets of many files. Polars.NET's `ReadCsv`, `ScanCsv`, `WriteCsv` and `SinkCsv` run on it (through
`Polars.NET.Core`'s `ManagedCsv`, which maps the engine's parameters onto these options).

The public types live in `Kaminari.Seseragi.Files.Csv`; the machinery behind them in `.Reading` and `.Writing`.

## Which one to use

| You need | Use |
|---|---|
| The records of a file, a stream, an object read at offsets, bytes in memory or a string, as record batches | `CsvReader` (`Open` / `OpenAsync` / `Parse`; `ReadBatches` / `ReadBatchesAsync`), with `CsvReadOptions` |
| The records as rows of a type | `CsvReader<T>` (`Open`, `where` pushed into the read), or `CsvReader.ReadList<T>` / `ReadListAsync<T>` |
| Record batches written as CSV to a file, a stream, an `IBufferWriter<byte>` (a pipe), a `TextWriter` or a string | `CsvWriter` (`Create`, `Write`, `Complete`; one call: `Write` / `WriteAsync` / `WriteString`), with `CsvWriteOptions` |
| Rows of a type written as CSV | `CsvWriter<T>`, or in one call `CsvWriter.WriteRows<T>` / `WriteRowsAsync<T>` / `WriteString<T>` |
| Many files (paths, directories, globs, a list known beforehand; a store) read as one table, Hive partitions | `CsvDataset` (`Open`, `OpenReader`, `OpenReader<T>`, `ReadList<T>`) with `CsvDatasetOptions` → `CsvDatasetReader` / `CsvDatasetReader<T>` |
| Batches or rows written as a dataset of files, partitioned | `CsvDatasetWriter` / `CsvDatasetWriter<T>` with `CsvWriteOptions` and `DatasetWriteOptions`; in one call `CsvDatasetWriter.Write` / `WriteRows<T>` |
| What went wrong | `CsvFormatException` (the input), `CsvValueException` (a value), `CsvWriteException` (a value the writer cannot write) |

## Reading

* **Inputs.** A path (read through a memory mapping unless `MemoryMap` is `Off`), a stream (seekable ones are read at
  offsets, others in order), any `IRandomAccess` source (an object in a store), bytes in memory read in place, or a
  string encoded to UTF-8 once (unpaired surrogates refused). gzip, zlib and zstd input is found by its first bytes and
  decompressed on the way.
* **Units read side by side.** The input is cut into units of whole records, quotes taken into account, decoded on up
  to `MaxDegreeOfParallelism` threads and handed over in order. The unit size follows the table's width (a few dozen
  KiB of text per column), so that a unit's batches are worth their per-column costs.
* **Encodings.** UTF-8 by default, or any `Encoding` given. A byte order mark (UTF-8, UTF-16) decides when none is
  given, and conflicts with another encoding given. Text whose bytes below 0x80 are ASCII wherever they appear (UTF-8,
  the table code pages) is cut and tokenized on its own bytes, and only fields holding other bytes are decoded, so
  values, nulls and inference see the text a UTF-8 file would hold. UTF-16 in memory or a local file is cut on its own
  code units and decoded unit by unit. Other text (UTF-16 streams, stateful or EBCDIC pages) is decoded into UTF-8 first:
  in blocks side by side when characters can be found from any boundary, else in order. `.Lossy()` of an encoding makes text the
  encoding does not define an error (its row and line) or U+FFFD.
* **Records.** `Separator`, `Quote` (or none), `LineEnd` (LF, CRLF or a CR alone by default, or one chosen byte). A
  quoted field doubles its quotes and may hold separators and line ends. A blank line is a row of nulls. A record with
  fewer fields has nulls (`MissingIsNull`, else empty strings); one with more fields is an error unless
  `TruncateRaggedLines` drops the extra fields (still tokenized: a malformed one fails).
* **Header.** Blank lines before it are passed over; its names lose their quotes; duplicates become
  `name_duplicated_0`, `_1` …. Without a header the columns are `column_1` …, as many as the widest of the first
  `InferSchemaLength` records.
* **Skips and comments**, in file order: `SkipLines` raw lines (quotes ignored, nothing in them read), blank and comment
  lines, `SkipRows` records (blank lines count, comment lines do not), the header, `SkipRowsAfterHeader` records.
  Skipped records are found as the cut finds them (every quote toggles) and never read. `CommentPrefix` (any length)
  makes a record start that begins with it a comment line, passed over before quotes or separators are looked at
  (invalid text in it is never seen); the input is cut in order up to the last comment line, side by side after it. Rows (errors, the row index, `MaxRows`, the
  inference sample) count the data records after the skips; error lines count every line of the input.
* **Columns.** Inferred from the first `InferSchemaLength` records in file order, as the engine's CSV reader infers
  them: booleans (and the `TrueValues` / `FalseValues` given), Int64 or Int128, Float64, dates, times, datetimes
  (nanoseconds when a value needs them; UTC with an offset), else strings (Utf8View with `ViewTypes`). A year has four digits: `26-6-3` and `1.2.3` are strings. A number written with a
  leading zero (`0001`, `01.10`, `00`; not `0`, `0.5` or `-01`) is a code, and its column strings, zeros kept. Past the
  records inferred from, such a text in a column of numbers is the number it spells: where codes may come late, type
  the column in `SchemaOverrides`, or infer from more records. Partition values (`month=01`) are numbers, as in
  Spark. Or given:
  `Schema` names the file's columns with a header (the output in the schema's order) and gives them by position
  without one; `SchemaOverrides` types some
  inferred columns by name. Every temporal column reads in the pattern group of its first value that reads, in file
  order, whichever unit decodes it first (a unit that guessed another is decoded again).
* **Values.** `NullValues`, `DecimalComma`, `ThousandsSeparator` (groups checked: "1.5" with '.' is no number), numbers
  after leading spaces. Decimals refuse more fraction digits than their scale, datetimes values finer than their unit,
  Enums values outside their categories; categoricals are built per batch. `IgnoreErrors` makes refused values nulls;
  input errors (quoting, encoding, extra fields) stay errors. A value past the inferred rows that its inferred type
  cannot hold is refused with the rows the type came from and the fixes (`SchemaOverrides`, `InferSchemaLength`).
* **What is read.** `Columns` decodes only the named columns (the others are passed over undecoded), `MaxRows` stops
  after the first rows (failures past them are not raised), `RowIndexColumn` / `RowIndexOffset` number the records,
  `BatchSize` cuts batches (a batch never spans units).
* **Row filters.** `Filter` (the query compiler's IR) with `FilterRows` delivers only the rows it keeps, decoded in two
  phases per chunk of records: the columns the filter reads for every record, then the delivered columns for the kept
  records only. A value a dropped record holds in a column the filter does not read is never decoded, so never refused (the
  engine's own reader decodes it and fails);
  values in the columns the filter reads, and input errors, fail whatever it keeps. `MaxRows` counts the rows kept; row
  numbers stay the records'. Conjuncts the reader cannot evaluate keep their rows (`FiltersExactly` is false).
* **Tests of rows** (`RowTests`, internal: Sazanami's `IRowTest`) are asked beside the filter, of the rows it keeps, by whoever
  knows rows that no one needs (a join, of its keys): their columns are decoded after the filter's, for the records it keeps,
  and the others for the records left. A value of the wrong type is refused in a column a test reads, and not where only a
  record left out holds it. None is asked where every column delivered is the filter's or a test's (nothing is saved), of a
  column not delivered, beside a row index, or by a chunk that does not know the format of a tested date or time yet.
* **Errors.** `CsvFormatException` for the input, `CsvValueException` for a value (its column, row, line and text, with
  the fix when there is one). The first failure in file order is raised, the same whatever the unit size.

## Writing

* **The text the reference engine writes.** A header naming the columns, then one line per row. Integers of every width;
  floats as their shortest round-trip digits (`NaN`, `inf`, `-inf`), or in scientific or positional notation, or
  rounded (`FloatScientific`, `FloatPrecision`); decimals with every digit of their scale; booleans `true` / `false`;
  dates `yyyy-MM-dd`; times `HH:mm:ss.fffffffff`; timestamps `yyyy-MM-ddTHH:mm:ss` with the digits of their unit (a
  zoned one in its local time with its offset `+0900`); durations in ISO 8601 (`PT1.5S`); categoricals and enums as
  their values; nulls as `NullValue`.
* **Formats.** `DateFormat`, `TimeFormat`, `DatetimeFormat` take a .NET format or, holding '%', a chrono one; a format
  that does not fit a column is refused before anything is written. `DecimalComma` and `ThousandsSeparator` lay numbers
  out as the locale writes them.
* **Quoting.** `QuoteStyle`: `Necessary` (a field holding the separator, the quote, CR or LF, and an empty string),
  `Always`, `NonNumeric`, `Never`. Floats and decimals are quoted when the decimal comma is also the separator, every
  number when the thousands separator holds a byte that needs quotes.
* **Columns CSV cannot hold** (binary, nested, a time zone not known) are refused when the writer is made.
* **Encodings.** UTF-8 by default (with a byte order mark: `IncludeBom`), or any .NET encoding without shift states. A
  character the encoding cannot write is an error naming its row and column, or '?' (`CsvEncoding.ShiftJis.Lossy()`), never a look-alike.
* **Compression.** gzip or Zstandard (`Compression = Compression.Gzip()`, `Compression.Zstd(9)`; not said, a file is
  compressed as its name ends, `.gz` or `.zst`): each piece of rows a member or frame of its own, one valid file that
  every reader decompresses whole.
* **Pieces side by side.** Rows are cut into pieces encoded (and compressed) on several threads into native memory and
  written in order as they come; the bytes written depend neither on the threads nor on `BatchOwnership` (`Writer`: the
  writer takes each batch, encodes several at once and disposes them).
* **Outputs.** A path, a stream, an `IBufferWriter<byte>` (a `PipeWriter` is flushed after every piece), a
  `TextWriter` or a string. `Flush` writes the rows on their way; `Complete` finishes the output; `Abort` gives it up.

## Typed rows

`CsvReader<T>`, `CsvWriter<T>`, `CsvDatasetReader<T>` and `CsvDatasetWriter<T>` lay rows out as `DataFrame.From<T>` /
`Rows<T>()` lay them out, one column per member, named by the header.

* Reading matches the header by name, exactly or ignoring case (two columns naming one member are an error), passes the
  file's other columns over without decoding them, and refuses a member the header does not name (a column whose values
  are all empty reads as nulls). Without a header the members are the columns in order.
* GUIDs as their text (any usual form read), enums as their member names (read from names in any case or numbers), time
  spans in ISO 8601 (also read as `[-][d.]hh:mm:ss[.f]`), decimals written with the fewest digits that hold them.
* A member that is a record, a collection, a dictionary or bytes is refused when the reader or writer is made: a CSV field
  holds one value.
* A `where` predicate is translated by the query compiler and evaluated by the reader (its columns decoded first, the
  others for the kept rows; partition members prune files); its other conjuncts run on the rows when the client
  evaluation policy allows. Rows are made on several threads and delivered in order.

## What it builds on

* **Sazanami** — `Text`: the record cut (`QuoteSegments`, `LazyCut`, through `Files/IO/TextUnits`), the encodings
  (`TextEncodings`, the decoders and encoders, `ParallelTextDecodingStream`, `Utf16Utf8`), numbers (`FastDouble`,
  `AsciiDigits`, `DecimalText`, `FloatText`), temporal values (`TemporalPatterns`, `TemporalFormat`, `IsoTemporal`,
  `TimeZoneOffsets`) and inference (`ValueInference`, `TextValues`). `Arrow/Builders` for the columns,
  `Arrow/TypeSystem` (`ArrowTypes`, `ArrowFields`), `Concurrency` (`OrderedWindow`, `OrderedUnits`, `WorkGroup`, `DualMode`), `Filters` (`FilterProgram`, `Masks`),
  `Encodings` (`ByteArrayDictionary`), `Marshalling` (`EnumNameLookup`), `Data/Building` (`ArrowRowBuilder<T>`).
* **Files** — `IO`: the units of text (`TextUnits`, `StreamInput`), skipped lines (`LineSkip`), sources (`IRandomAccess`
  and its kin), row filters (`RowFilter`) and the writing pipeline (`IO/Writing`: `RowWriter`, `BatchCells`, `ArrayCell`,
  `TextOut`, the byte sinks). The package root: typed rows (`TypedRows`, `TypedPlan`, `RowBatcher`). `Datasets`: file listing,
  partitions, shapes and dataset writing (`DatasetFiles`, `DatasetShape`, `Partitions`, `DatasetSink`).

## The folders

| Folder | What it holds |
|---|---|
| (this folder) | The public API: `CsvReader`, `CsvReader<T>`, `CsvWriter`, `CsvWriter<T>`, their options, the exceptions, `CsvRowSchema` (the columns of typed rows) |
| [Reading](Reading/README.md) | Opening an input in its encoding, the record grammar, units decoded into columns (and under a row filter), the decoders per type, inference |
| [Writing](Writing/README.md) | The writer's syntax (quoting, numbers, formats) and a cell per Arrow type that writes its values as fields |
| [Datasets](Datasets/README.md) | Datasets of CSV files: opened, inferred, read side by side, written partitioned |
