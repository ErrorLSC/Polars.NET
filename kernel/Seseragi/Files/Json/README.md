# Kaminari.Seseragi.Files.Json

JSON read as Apache Arrow record batches in native memory, written from them, and read and written as datasets of
many files: newline-delimited JSON (one object per line) and documents (an array of objects, or one object).
Polars.NET's JSON reads, scans, writes and sinks run on it (through `Polars.NET.Core`'s `ManagedJson`, which maps the
engine's parameters onto these options).

The public types live in `Kaminari.Seseragi.Files.Json`; the machinery behind them in `.Reading` and `.Writing`.

## Which one to use

| You need | Use |
|---|---|
| The records of a file, a stream, an object read at offsets, bytes in memory or a string, as record batches | `JsonReader` (`Open` / `OpenAsync` / `Parse`; `ReadBatches` / `ReadBatchesAsync`), with `JsonReadOptions` (`Format`: `Lines` or `Document`) |
| The records as rows of a type | `JsonReader<T>` (`Open`, `Parse`, `where` pushed into the read), or `JsonReader.ReadList<T>` / `ReadListAsync<T>` (a path) / `ParseList<T>` (a string) |
| Record batches written as JSON to a file, a stream, an `IBufferWriter<byte>` (a pipe), a `TextWriter` or a string | `JsonWriter` (`Create`, `Write`, `Flush`, `Complete`; one call: `Write` / `WriteAsync` / `WriteString`), with `JsonWriteOptions` |
| Rows of a type written as JSON | `JsonWriter<T>`, or in one call `JsonWriter.WriteRows<T>` / `WriteRowsAsync<T>` / `WriteString<T>` |
| Many files (paths, directories, globs, a list known beforehand; a store) read as one table, Hive partitions | `JsonDataset` (`Open`, `OpenReader`, `OpenReader<T>`, `ReadList<T>`) with `JsonDatasetOptions` → `JsonDatasetReader` / `JsonDatasetReader<T>` |
| Batches or rows written as a dataset of files, partitioned | `JsonDatasetWriter` / `JsonDatasetWriter<T>` with `JsonWriteOptions` and `DatasetWriteOptions`; in one call `JsonDatasetWriter.Write` / `WriteRows<T>` |
| What went wrong | `JsonFormatException` (the input), `JsonValueException` (a value, read or written) |

## Reading

* **Inputs.** A path (read through a memory mapping unless `MemoryMap` is `Off`), a stream (seekable ones are read at
  offsets, others in order), any `IRandomAccess` source (an object in a store), bytes in memory read in place, or a
  string encoded to UTF-8 once into native memory (long ones in pieces side by side; unpaired surrogates refused).
  gzip, zlib and zstd input is found by its first bytes and decompressed on the way.
* **Lines** (`JsonFormat.Lines`, the default). The input is cut into units of whole lines (a unit holds the lines that
  start in its block), decoded on up to `MaxDegreeOfParallelism` threads and handed over in order through a bounded
  window. Blank lines are passed over, CRLF and a leading byte order mark accepted. Each line is exactly one object of
  strict JSON (no comments, trailing commas, `NaN` or raw control characters), its strings checked to be UTF-8.
* **Documents** (`JsonFormat.Document`). An array of objects (a row per element) or one object (one row), indented or
  compact, a byte order mark and whitespace around. `[]` has no columns and no rows, `{}` and `[{}]` a row without
  columns per object. Elements that are not objects, missing elements (`[,`, `,,`, `,]`), data after the document, an
  unclosed array, a top-level scalar, `null` or nothing are refused at their line (and array index). The array is cut
  between elements in parallel: in place for memory and mapped files, segments read at offsets for other sources; a
  stream that cannot seek, or compressed input, is scanned in order as it is read.
* **Columns.** Given (`Schema`: nothing inferred, other fields passed over, missing ones null), or inferred from the
  first `InferSchemaLength` records in input order, as the engine infers them: integers with floats Float64, anything
  with strings String (other values as their text in the input), integers beyond Int64 Int128 (decimal(38, 0) marked
  as such), objects structs of every field seen, ordered as the engine merges record types, arrays lists of their
  items' type, nulls alone Null. Booleans with numbers, objects or arrays with numbers or each other, and columns of
  empty objects only are refused. `SchemaOverrides` types some inferred columns by name. Fields first seen after the
  inferred records are passed over (lines) or errors (documents, unless `IgnoreErrors`).
* **Names.** Fields match columns by their exact name; `KeysIgnoreCase` also matches them ignoring case when no field
  has the exact name. Within an object the first matching field gives the value.
* **Values into types.** Integers of every width (whole numbers in range), floats, Decimal128 (numbers or decimal
  strings, exact at the scale), strings (unescaped; other values as their text, objects and arrays as their source
  text), binaries (base64 strings), dates (`yyyy-MM-dd`), timestamps (ISO 8601; with an offset or `Z` the instant, else
  the wall clock read as UTC), times of day (months, days, hours, minutes and seconds of one digit too: `2026-6-3 9:5`), durations (ISO 8601 such as `PT1.5S`, or .NET's
  `[-][d.]hh:mm:ss[.f]`), lists, fixed-size lists (exact length), structs, maps (objects, string keys) and
  dictionary-encoded strings. A fraction finer than a temporal column's unit is refused, never cut. A column that is
  not nullable takes no null or missing field. `IgnoreErrors` makes a value its type cannot hold a null. In documents,
  values the engine's document reader changes (booleans into integers, fractions into integers) are refused.
* **What is read.** `Columns` decodes only the named columns (the other values are passed over), `MaxRows` stops after
  the first rows, `RowIndexColumn` numbers the records first, `BatchSize` cuts batches (a batch never spans units).
  With no columns at all (`Columns = []`, an empty schema, a document of empty objects) the batches count the rows,
  every record still checked.
* **Row filters.** `Filter` (the query compiler's IR) with `FilterRows` delivers only the rows it keeps: each unit is
  filtered on the thread that decoded it, the columns the filter reads decoded even when not selected. Conjuncts the
  filter kernels cannot evaluate keep their rows (`FiltersExactly` is false). `MaxRows` counts the rows delivered; row
  numbers stay the records'.
* **Errors.** `JsonFormatException` for the input, `JsonValueException` for a value its column's type cannot hold,
  each at its line (and array index). The first failure in input order is raised; a failure past `MaxRows` is not.

## Writing

* **The text the engine writes**, byte for byte: `Lines` (an object per line) or `Document` (an array of objects),
  compact, every field of every row, nulls included. Integers of every width as numbers (128-bit ones too); floats as
  their shortest round-trip digits, in decimal notation from 1e-5 to below 1e16 (`1.0`, `0.00001`) and `1e+16` /
  `1.5e-6` beyond, NaN and infinities null; decimals as strings with every digit of their scale; strings with quotes,
  backslashes and control characters escaped (`\u00xx` lowercase), the rest as it is; binaries as base64; dates
  `yyyy-MM-dd` (years beyond 0000–9999 signed); times and naive timestamps (`yyyy-MM-dd HH:mm:ss`) with the shortest of
  3, 6 or 9 fraction digits; zoned timestamps in RFC 3339 with the zone's offset at that instant; durations `PT…S`
  (`P0D` for zero); lists as arrays, structs and maps (string keys) as objects, dictionaries as their values.
* **Columns JSON cannot hold** (intervals, Decimal256, maps with other keys, a time zone not known) are refused when the
  writer is made; a map key that is null is refused at its row.
* **Compression.** gzip or Zstandard (`Compression = Compression.Gzip()`, `Compression.Zstd(9)`; not said, a file is
  compressed as its name ends, `.gz` or `.zst`): each piece of rows a member or frame of its own, one valid file that
  every reader decompresses whole.
* **Pieces side by side.** Rows are cut into pieces encoded (and compressed) by up to `MaxDegreeOfParallelism` workers
  (the physical cores by default) into native memory and written in order; the bytes written depend neither on the
  threads, the pieces, the batches nor on `BatchOwnership` (`Writer`: the writer takes each batch, encodes several at
  once and disposes them). A batch of one piece is encoded by the caller into the piece being filled.
* **Outputs.** A path, a stream, an `IBufferWriter<byte>` (a `PipeWriter` is flushed after every piece and left
  uncompleted), a `TextWriter` or a string. `Flush` writes the rows on their way; `Complete` finishes the output (a
  document's array closed); `Abort` gives it up.

## Typed rows

`JsonReader<T>`, `JsonWriter<T>`, `JsonDatasetReader<T>` and `JsonDatasetWriter<T>` lay rows out as `DataFrame.From<T>` /
`Rows<T>()` lay them out, one field per member (`JsonRowSchema`), as JSON serializers write them: nested records as
objects, collections as arrays, enums as their member names, decimals as strings, GUIDs as strings, dictionaries keyed
by strings as objects and other dictionaries as arrays of `{"Key": …, "Value": …}` objects.

* Reading takes the members' columns (nothing inferred), matches fields ignoring case when none has the exact name and
  passes other fields over. GUIDs read from strings, enums from their names (any case) or numbers (as the member names,
  so that a predicate compares names), time spans from ISO 8601 or `[-][d.]hh:mm:ss[.f]`. JSON that System.Text.Json
  wrote reads as it is.
* A member of a value type takes no null or missing field (the error names the row among all the rows read); an
  object whose members are all null or missing is an object of nulls.
* A `where` predicate is translated by the query compiler and evaluated by the reader on each unit (`FilterRows`); its
  other conjuncts run on the rows when the client evaluation policy allows. Units are decoded, filtered and turned into
  rows on several threads, the rows delivered in order.
* Writing gathers rows into batches in native memory, handed to a `JsonWriter` that owns them; the output depends on the
  rows alone. A row the layout refuses aborts the output.

## What it builds on

* **Sazanami** — `Json`: `JsonTokenReader` (strict JSON in one pass, records framed by their lines),
  `JsonArrayScanner` (where a document's array is cut) and `JsonStrings` (escapes written). `Text`: `IsoTemporal`, `DecimalText`, `FloatText`, `Utf8Text`,
  `Utf16Utf8`, `TimeZoneOffsets`. `Arrow/Builders` for the columns, `Arrow/Compute` (`RowNumbers`, `ArrowBytes`),
  `Arrow/TypeSystem` (`ArrowTypes`, `ArrowFields`),
  `Concurrency` (`OrderedWindow`, `OrderedUnits`, `WorkGroup`, `DualMode`), `Encodings` (`ByteArrayDictionary`),
  `Marshalling` (`EnumNameLookup`), `Data/Building` (`ArrowRowBuilder<T>`, `WideIntegers`).
* **Files** — `IO`: the units of text (`TextUnits`, `BlockInput`, `StreamInput`), sources (`IRandomAccess`,
  `RandomAccessSource`), row filters (`RowFilter`) and the writing pipeline (`IO/Writing`: `RowWriter`, `BatchCells`,
  `ArrayCell`, `TextOut`, the byte sinks, `EncodeBudget`). The package root: typed rows (`TypedRows`, `TypedPlan`, `RowBatcher`).
  `Datasets`: file listing, partitions, shapes and dataset writing (`DatasetFiles`, `DatasetShape`, `Partitions`,
  `DatasetWriting`, `DatasetFileFormat`, `DatasetRows`).

## The folders

| Folder | What it holds |
|---|---|
| (this folder) | The public API: `JsonReader`, `JsonReader<T>`, `JsonWriter`, `JsonWriter<T>`, their options, `JsonFormat`, `JsonMemoryMap`, the exceptions, `JsonRowSchema` (the columns of typed rows) |
| [Reading](Reading/README.md) | A unit of lines or document elements decoded into columns, the document cut into units, a decoder per Arrow type, inference |
| [Writing](Writing/README.md) | A cell per Arrow type that writes its values as JSON, and the text of numbers, strings and names |
| [Datasets](Datasets/README.md) | Datasets of JSON files: opened, inferred, read side by side, written partitioned |
