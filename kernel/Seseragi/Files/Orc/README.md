# Kaminari.Seseragi.Files.Orc

ORC files read as Apache Arrow record batches in native memory, read as datasets of many files, and written (for
Iceberg tables stored in ORC). The whole format is managed code: the protobuf tail and stripe footers, every codec,
the run-length encodings, row indexes and Bloom filters, the type mapping both ways. This folder holds the reader; the
writer is [Writing](Writing/README.md), the datasets [Datasets](Datasets/README.md).

The public types (`OrcFile`, `OrcReader`, `OrcReadOptions`, `OrcCompression`, `OrcFormatException`, the datasets')
live in `Kaminari.Seseragi.Files.Orc`; the writer is internal (Iceberg writes reach it through the package's dataset
writing).

## Which one to use

| You need | Use |
|---|---|
| A file's schema and facts (version, codec, writer, rows, stripes, row index stride, user metadata), from a path, a stream, memory or an `IRandomAccess` source | `OrcFile` (`Open` / `OpenAsync`) |
| Its batches (columns, a row limit, a filter pushed down or applied, a row index column) | `OrcFile.OpenReader` → `OrcReader` (`ReadBatches` / `ReadBatchesAsync`, `FiltersExactly`) with `OrcReadOptions` |
| Many files (paths, directories, globs, a list known beforehand; a store) read as one table | `OrcDataset` → `OrcDatasetReader` (see [Datasets](Datasets/README.md)) |
| A file written (internal: Iceberg data and delete files) | `OrcWriter` (see [Writing](Writing/README.md)) |
| What went wrong | `OrcFormatException` (damaged data, a version or feature not read, a value its Arrow type cannot hold exactly; naming the column, stripe and stream) |

## Files

* **Inputs.** A path, bytes in memory, a stream (one that cannot seek is copied into native memory first) or any
  `IRandomAccess` source; synchronously or asynchronously.
* **The tail** (postscript, footer) is read with one ranged read for most files and checked: the type tree must be a
  tree (nested at most 200 deep), every stripe must lie within the file and their rows must add up to the footer's.
  File format versions 0.11 and 0.12 (Hive 0.11 files without a version or a postscript magic too); others (the
  experimental 1.9999, later ones) are refused by version.
* **Facts**: `FileVersion`, `Compression`, `CompressionBlockSize`, `Writer` (ORC Java, ORC C++, Presto, Trino, …,
  this library's), `SoftwareVersion`, `RowCount`, `StripeCount`, `StripeRows`, `RowIndexStride`, `UserMetadata`.
  Statistics (internal): the footer's per column, each stripe's from the metadata section when first asked for (a
  section that does not decompress or parse gives none, as ORC Java takes it).

## Reading

* **A batch per stripe**, sync or async, its columns decoded into Sazanami's native builders a block of rows at a time.
  Every codec (ZLIB, Snappy, LZO, LZ4, Zstandard, through Sazanami's), run-length encodings versions 1 and 2, direct
  and dictionary strings.
* **Columns** (by top-level name): a stripe's bytes are read from the first stream of the columns read to the last; the
  others' streams in between are not decompressed or decoded. `MaxRows` decodes the last stripe only as far as needed.
* **Filters** (`Filter`, an IR predicate): stripes whose statistics show that no row passes are not read; the file's
  statistics first. Statistics are taken only where their meaning is settled for the writer that wrote them (string
  bounds from ORC Java past HIVE-8732 and ORC C++, cut bounds as bounds; NaN never ruled out). Within a stripe, its row
  index (the groups' statistics) and Bloom filters (equality, as ORC Java tests them; ORC C++ versions whose filters
  Java distrusts passed over) rule out row groups: the index streams of the filter's columns are read first, the data
  only when a group is left. The groups left are decoded as runs from their positions in the streams, reading only
  their bytes (nearby pieces coalesced into one read); positions in doubt decode the stripe front to back. With
  `FilterRows` the rows are filtered as they decode; `FiltersExactly` tells whether every conjunct was evaluated.
  They are filtered in stages (`OrcReader.Stages.cs`): the columns of the filter that cost least to decode first (numbers and
  dates, then decimals, then strings), each further column for the rows left alone, the row groups without one passed over by their positions.
* **Row numbers.** `RowIndexColumn` numbers rows in file order before any filter (a row keeps its number).
* **Datasets** read a file's selected rows by number (stripes holding none not read, row groups holding none left out as
  the filter's are: the groups holding them decoded as runs from their positions), decode stripes of several files
  and slices of large stripes side by side, and read columns straight into a dataset's types: see
  [Datasets](Datasets/README.md).

## Schema

Columns map as pyarrow reads them. Integers of their width, floats, strings (CHAR and VARCHAR as stored), binaries,
Date32; TIMESTAMP as zone-less nanoseconds holding the writer's wall clock (the stripe's writer zone, its rules from
the system's time zone database, local mean time included; UTC where a stripe names none), TIMESTAMP_INSTANT as
nanoseconds in UTC; values beyond the nanosecond range are refused, and read in a coarser unit when one is asked for
(values finer than it are refused, not cut); negative nanoseconds (ORC C++'s values before 1970) read as its reader
reads them. DECIMAL as Decimal128 of its precision and scale, each value brought to the scale exactly or refused
(Hive 0.11's decimals without a precision as decimal(38, 6)). LIST, MAP (null keys refused) and STRUCT as their Arrow
types; UNION as a struct of its tag (Int8) and a field per member (`field0`, `field1`, …), only the chosen member set;
a struct without fields as nulls. A root type that is not a struct reads as one column, `value`; no column selected
gives batches of rows without columns. Type attributes become field metadata, an `iceberg.id` also the field id
(`PARQUET:field_id`). Encrypted columns (ORC column encryption) are refused, naming the key and the mask: there are no
keys here, and the masked copy is not the data; the other columns read.

## The files

| File | What it holds |
|---|---|
| `OrcFile.cs` | `OrcFile`: opening (any source), the tail checked, the facts, statistics, the stripes' byte ranges for the columns read |
| `OrcReader.cs`, `OrcReader.Stages.cs`, `OrcReadOptions.cs` | `OrcReader` (a stripe at a time: pruning, row groups, runs, filters, row numbers; `DualMode` sync and async) and its options; the stripe read and decoded apart for datasets |
| `OrcProto.cs` | The protobuf messages of the tail, stripe footers, row indexes and Bloom filters (Sazanami's `ProtobufReader`; unknown fields skipped); `OrcCompression` and the format's enums |
| `OrcSchema.cs` | The type tree (column ids in preorder) to an Arrow schema, attributes as field metadata; versions read and refused |
| `OrcStripe.cs` | A stripe's streams by column and kind, checked against the stripe; encodings checked; runs of row groups (`OrcRun`) |
| `OrcStripePruning.cs` | Stripes and row groups ruled out by statistics, row indexes and Bloom filters (the filter compiled by the statistics pruning every format shares, `Pruning/`) |
| `OrcSeek.cs` | `OrcSeekIndex`: the row groups' positions in the streams decoded, from the row indexes, taken only when every one is sound |
| `OrcCodec.cs` | Compressed streams: 3-byte chunk headers, each chunk decompressed with Sazanami's codecs into native scratch |
| `OrcStreamWindow.cs` | A stream read front to back, its chunks decompressed into a small window as the reading reaches them |
| `OrcRle.cs` | Integer run-length versions 1 and 2, read a block of values at a time; byte and boolean runs; the width codes (shared with the writer) |
| `OrcColumns.cs` | Column decoders into native builders, a block of rows at a time: integers, floats, booleans, strings (direct and dictionary), binaries, decimals, dates, times, timestamps, lists, maps, structs, unions |
| `OrcFormatException.cs` | `OrcFormatException` |

## Folders

| Folder | What it holds |
|---|---|
| [Datasets](Datasets/README.md) | `OrcDataset`, `OrcDatasetReader`, `OrcDatasetOptions`, `OrcDatasetFile`; `OrcFileFormat`, the ORC format of dataset writing |
| [Writing](Writing/README.md) | `OrcWriter` and its pieces (internal) |
