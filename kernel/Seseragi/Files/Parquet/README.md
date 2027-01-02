# Kaminari.Seseragi.Files.Parquet

Parquet files read as Apache Arrow record batches in native memory and written from them, read and written as rows of
a type, and read and written as datasets of many files. The whole format is managed code: the Thrift footer and page
headers, the schema mapping both ways, every encoding and codec, nested columns, page indexes, Bloom filters, modular
encryption, variants and geospatial types. This folder holds the entry points and the orchestration of a read and a
write (what runs when, on which threads, within which memory); the folders below it hold the pieces.

The public types live in `Kaminari.Seseragi.Files.Parquet`, those of the datasets too.

## Which one to use

| You need | Use |
|---|---|
| A file's footer, schema and metadata, from a path, a stream, memory or an `IRandomAccess` source (an object in a store) | `ParquetFile` (`Open` / `OpenAsync`; `Metadata`, `Schema`); `Open(path or source, metadata)` with a footer read before |
| The footer of a file whose bytes you read yourself | `ParquetMetadata.FooterRange` (where it lies, from the file's last bytes), then `ParquetMetadata.Parse`; `FromFile` for a whole file in memory |
| Its batches (columns or field paths, row groups, rows by number, a filter pushed down or applied, a row index, side by side) | `ParquetFile.OpenReader` → `ParquetReader` (`ReadBatches` / `ReadBatchesAsync`, `ReadArrowStream`) with `ParquetReadOptions` |
| The rows as a type, a predicate pushed into the read | `ParquetReader<T>` (`ParquetFile.OpenReader<T>(where)`), `ParquetFile.ReadList<T>` / `ReadListAsync<T>` (a path) |
| Record batches written as a file to a path, a stream or an `IBufferWriter<byte>` | `ParquetWriter` (`Create`, `Write` / `WriteAsync`, `EndRowGroup`, `Complete`, `Abort`; in one call `ParquetWriter.Write` / `WriteAsync`) with `ParquetWriteOptions` |
| Settings per column (an encoding, the dictionary, a Bloom filter) | `ParquetWriteOptions.Columns` → `ParquetColumnOptions`, `ParquetBloomFilterOptions`, `ParquetValueEncoding` |
| Rows of a type written | `ParquetWriter<T>`, or in one call `ParquetWriter.WriteRows<T>` / `WriteRowsAsync<T>` |
| An encrypted file read or written (modular encryption, keys given directly) | `ParquetDecryptionOptions` / `ParquetEncryptionOptions` (see [Encryption](Encryption/README.md)) |
| A declared row order (`sorting_columns`) written, checked, or the one a file proves | `ParquetWriteOptions.SortingColumns` / `VerifySortingColumns`, `ParquetReadOptions.VerifySortingColumns`, `ParquetMetadata.FileOrder` (`ParquetSortingColumn`) |
| The row groups whose geospatial statistics meet a box | `ParquetMetadata.RowGroupsIntersecting` |
| Many files (paths, directories, globs, a list known beforehand; a store) read as one table, written partitioned | `ParquetDataset`, `ParquetDatasetWriter` and their typed twins (see [Datasets](Datasets/README.md)) |
| What went wrong | `ParquetFormatException` (data that is not Parquet, damaged, or a feature not read); `NotSupportedException` (a value or type a write cannot hold exactly) |

## Files

* **Inputs.** A path, bytes in memory (read in place), a stream (memory streams and unmanaged memory streams read in
  place, a seekable one read at offsets, another first copied into native memory) or any `IRandomAccess` source (the
  caller keeps it); synchronously or asynchronously.
* **The footer** is read with one ranged read for most files (a second when it is longer than the guess); a file
  smaller than the guess is held whole by that read and never read again. The schema tree must account for every
  element and each row group must hold a chunk per leaf; a damaged footer is a `ParquetFormatException`.
* **One stream holds one file.** Data the footer does not describe before it (beyond the metadata copy some writers
  leave there, or zero padding) is refused as files joined together; a source cheap to read at its start must begin
  with `PAR1` (`PARE` when the footer is encrypted); a column chunk reaching into the footer is refused when read.
* **Metadata** (`ParquetMetadata`): a read-only view of the footer (schema elements with their annotations, row count,
  row groups, chunk statistics and geospatial statistics, `CreatedBy`, key-value metadata, the declared and proven row
  orders), its parts parsed when first asked for. The full `parquet.thrift` model underneath is internal
  ([Metadata](Metadata/README.md), [Thrift](Thrift/README.md)).
* **Schema** (`ParquetFile.Schema`): the Arrow schema of the file as a reader with default options reads it: leaves by
  their logical, converted or physical type, groups as structs, lists and maps (with the backward-compatibility
  rules), refined by the Arrow schema a writer stored (`ARROW:schema`) where Parquet cannot say it; field ids as
  `PARQUET:field_id`. See [Schema](Schema/README.md).

## Reading

A read is planned when its enumeration starts, then decoded row group by row group; a batch never spans two row groups.

* **Planning.** The row groups asked for (`RowGroups`, all by default), less those whose statistics show no row passes
  `Filter`, then those whose Bloom filters rule out an equality (`BloomFilters`, loaded for this plan alone), each with
  its rows: those `Rows` selects (Sazanami `RowRanges`, a deletion vector's complement), less the pages whose column
  index shows no row passes, up to `MaxRows`. A row group left without rows is not read. Page indexes are read only when
  rows are selected or the filter tests a leaf, kept on the `ParquetFile` for every reader of it
  (`PageIndexes`). Parquet's units and footer rules are [Pruning](Pruning/README.md)'s, the filter compiler
  [Files/Pruning](../Pruning/README.md)'s.
* **The unit of work** is a column of a row group (a nested column's leaves together), decoded from its first page to
  its last into native Arrow builders and cut into batches of `BatchSize` rows; the row group's batches are put
  together once its columns are done, the row index column (`RowIndexColumn`) first.
* **Where the bytes come from** (chosen per reader): a source that lives in memory is sliced; a local file is read page
  by page through a window, or decoded from its memory mapping (`MemoryMap`: automatic by default, for the chunks a
  mapping pays for: Snappy-compressed ones, uncompressed fixed-width ones and uncompressed short strings without a
  dictionary; only files opened by path); any other source (a store) has the row group's chunks fetched first, with
  few ranged reads (nearby chunks coalesced; where rows are skipped and a chunk has an offset index, only its
  dictionary page and the pages holding wanted rows).
* **Side by side** (`MaxDegreeOfParallelism`, all cores by default; 1 reads on the calling thread). Row groups are
  decoded ahead of the consumer in a window bounded by their uncompressed sizes (Sazanami `OrderedWindow`), each
  row group's columns side by side, all within one budget of busy threads: blocking, the row groups and columns are work
  items (Sazanami `WorkGroup`) that a helper of the pool runs when the budget has a thread, else the thread that needs
  them; asynchronously, tasks on the reader's scheduler. A large row group of whole rows decodes in slices of a few
  batches each (the heaviest columns' first), its chunks' dictionaries loaded once for all their slices, so the
  threads share its slowest column; a chunk's next pages are decompressed and decrypted ahead by threads the decodes
  leave, within a byte budget per read. The batches are delivered in order; a consumer that stops early frees what
  was decoded ahead, and disposing the reader ends a read at its next batch.
* **Row filters** (`Filter` in Samidare's IR, with `FilterRows`): late materialization. The filter is lowered into a
  Sazanami `FilterProgram` over the columns as read; its columns are decoded first (string columns as dictionaries
  where their chunks are, decimals, and whole numbers and dates looked up in a list, where the
  chunk's dictionary is small: each entry is tested once), the program
  evaluated batch by batch. Where the file is at hand and not fetched, it is evaluated in two parts, the second's columns
  read for the rows the first keeps: the parts of a column of whole numbers or dates that leaves few rows by its
  statistics (`Pruning/FilterShare`) come before all others, else those that compare other decimals behind the rest.
  Then the other selected columns are read for the
  rows kept only: masked (their readers append only the rows kept) when nearly every page holds a kept row, else by
  row ranges, passing over the pages without one. A selected column the filter read is not read again: the others
  are then read in the filter's batches, either way, and lie beside it. Row groups keeping no row deliver
  nothing; `MaxRows` then counts the rows delivered. `FiltersExactly` tells whether every conjunct was evaluated (the
  rest are left to the caller); without `FilterRows` the filter only prunes.
* **Tests of rows** (`RowTests`, internal: Sazanami's `IRowTest`) are asked beside the filter, of the rows it keeps: whoever
  reads the file knows rows that no one needs (a join, of its keys). Without a filter their columns are read first, as a
  filter's are; beside one, those it does not read are read after it, for the rows it keeps, the tests asked of those rows,
  and the other columns read for what is left. The batches of a row group are asked side by side where its columns are
  decoded so (a test's search is work too). A test saves what is read after it: where every selected column is read for
  the filter or for a test, none that reads a column of its own is asked; nor beside a filter that keeps few of a row group's rows, where its columns
  decode side by side (reading the tests' columns apart is a pass more, which few rows do not win back). A
  test is asked only where the file has its columns as flat columns of the types it names, and in a dataset only where
  those are the files' own columns as the dataset gives them (not a value of the path, a number made by the reader, nor a
  column converted); elsewhere every row is delivered. A test that no longer asks is not asked: a file opened after
  that reads no column for it, and a filter of nothing but such tests reads its row groups as no filter does. Without offset indexes the rows tests keep are read
  masked: they lie anywhere, so ranges would pass over no page.
* **Layouts.** Strings and binaries in Arrow's view layout by default (`ViewTypes`), or as `Utf8` / `Binary`;
  `BinaryAsString`; INT96 timestamps in microseconds as Spark reads them, or in nanoseconds (`Int96Unit`, checked);
  values beyond their Arrow type are errors, never truncated. `VariantFields` takes values out of VARIANT columns at a
  path (Spark's syntax), reading only the leaves the path needs. `VerifyChecksums` checks page CRCs;
  `VerifySortingColumns` checks each row group's declared order as it is read.
  A long string read as a view stays in the page it was decompressed to (pages of 64 KB or more, columns read whole), which the batches hold: views, bounds
  and UTF-8 in one pass over the page.
* **Datasets** drive readers unit by unit on threads and buffers they share (`ReadBudget`): a reader plans its units,
  tells their sizes and rows, and decodes one when asked, its requests to a store admitted in file order.

How pages, leaves, nested columns and variants decode is [Reading](Reading/README.md)'s.

## Writing

A writer checks each batch (its types, its lengths, nulls in non-nullable columns at any depth, variant layouts and
rows) before any of it is written, and refuses values Parquet cannot hold exactly; nothing is written before the first
row group closes. How the schema maps, nested rows shred, columns encode, and statistics, indexes and Bloom filters are
made is [Writing](Writing/README.md)'s; this folder runs the row groups.

* **Segments.** A batch's rows go to the columns in segments of 16 384 rows (fewer at a row group's end); with
  `MaxDegreeOfParallelism` above 1 the columns write side by side, a run of segments at a time (each column its
  segments in turn, the slowest columns started first), the run as long as the row group cannot reach `RowGroupBytes`
  within it. A row group closes at `RowGroupRows`, at `RowGroupBytes` (its encoded pages, checked after every segment),
  or on `EndRowGroup` (which returns once its bytes, and those before, are in the stream). Segments and runs depend on
  the rows alone: the file is the same, byte for byte, whatever the number of threads.
* **The caller's batches** (`BatchOwnership.Caller`, the default): each batch is encoded before `Write` returns. With
  several threads a full row group is sealed: a work item finishes it (last pages, dictionary pages, statistics,
  indexes) on its set of column writers while the next row group fills a second set.
* **The writer's batches** (`BatchOwnership.Writer`): the writer takes every batch (disposing it once its rows are
  encoded, also on failure) and, on several threads, encodes several row groups side by side straight from the
  batches, each by a set of column writers of its own, a lane per column encoding that column's segments as they come
  (work items run by helpers within the budget, else by whoever waits). The rows waiting for encoders and the row
  groups at once are bounded by their bytes (two row groups at least); row groups close on rows or on the rows' logical
  Arrow bytes, so the file is again the same whatever the threads. Faster where the columns are few or cheap, for more
  memory.
* **Laid out in order, written behind.** Row groups are laid out in the order they closed (each chunk's offsets and
  metadata into the footer being built) and their bytes go to the stream while the next row group is encoded: one row
  group on its way at most, by a task for an asynchronous caller, by a work item (a helper, else whoever waits) for a
  blocking one. A failure to write surfaces from a later call.
* **Completing** writes the last row group, then the Bloom filters (together, as pyarrow places them), the column
  indexes, the offset indexes and the footer (the Arrow schema stored unless `StoreArrowSchema` is off, key-value
  `Metadata`), and flushes. `Metadata` is the footer written; `BytesWritten` and `PendingBytes` tell what is in the
  stream and what the row groups not there yet will take, so that a caller can split files by size.
* **Giving up.** Disposing an incomplete writer completes the file unless writing failed or `Abort` was called; then
  the rows in flight are let go (an asynchronous dispose awaits the work in flight, never blocks on it) and the stream
  keeps what was written, without a footer. The one-call writes to a path delete a partial file. Tokens cancel the call
  they are given to, never the bytes of a row group already laid out.
* **Outputs.** A path, a stream (closed with the writer unless `leaveOpen`; the one-call writes never close it), or an `IBufferWriter<byte>` (a pipe flushed every mebibyte and at the
  end, never completed by the writer).
* **Writers of a sink** (one per partition of a dataset write, many open at once) share one budget of threads and one
  write plan, do not seal row groups (a second set of column writers each would double what they hold), tell what they
  hold without waiting for pages being compressed, and give their scratch back between row groups.

## Typed rows

`ParquetReader<T>`, `ParquetWriter<T>` and the datasets' typed reader and writer map members by name over Sazanami's
`ArrowRowMapper<T>` / `ArrowRowBuilder<T>` (`DataFrame.From<T>`'s layout), through the package's `TypedRows` and
`RowBatcher`.

* **Reading** takes the columns the members map. A `where` predicate is translated by Samidare and pushed into the read
  as `Filter` with `FilterRows`; conjuncts it cannot translate, or that the reader cannot evaluate exactly, run on the
  rows as the client evaluation policy allows (Strict, the default, refuses them). An enum stored as its names is
  compared by its names. Batches are turned into rows on several threads, the rows delivered in order; rows point into
  their batch until the reader moves on (`ReadList` copies each batch's values once). UUID columns read as `Guid`, maps
  into dictionary members, variants and WKB into Sazanami's `Variant` and `Wkb`.
* **Writing** gathers rows into batches of 16 384 in native memory (an array's or a list's made in parallel), handed
  to a `ParquetWriter` that owns them; the `BatchOwnership` given to `Create` chooses how they are encoded, the file the same
  either way. Dictionaries are written as MAP groups, `Guid` as UUID, `[Geometry]` / `[Geography]` members with their
  CRS. A null row is refused alone; a value the layout refuses aborts the file.

## Delta checkpoints

The lakehouse describes the checkpoint schema as `ParquetNode`s (fields, structs, three-level lists, string maps,
annotated leaves); `ParquetNodeArrow` turns them into the Arrow schema that `ParquetWriter` writes back to the same
Parquet types, and the lakehouse builds the batches straight into native column builders.

## What it builds on

* **Sazanami** — `Buffers` (`NativeMemoryPool`, `NativeBufferWriter`, `NativeArray<T>`, `NativeByteBuffer`, `MappedFile`,
  `PointerMemory`), `Arrow/Builders` (the native column builders), `Arrow/Interop` (batches exported without copying),
  `Arrow/Compute` (`ArrowFilter`, `ArrowBatches`, `ArrowSizes`, `ArrowWidening`, `DictionaryUnifier`), `Filters`
  (`FilterProgram`, `Masks`, `SplitBlockBloomFilter`), `Rows` (`RowRanges`), `Encodings` (bit packing, varints, byte
  stream split, value dictionaries), `Compression` (Snappy, LZ4, Zstandard, gzip; Brotli is the BCL's), `Crypto` (AES-CTR),
  `Variants`, `Geo`, `Concurrency` (`WorkGroup`, `WorkBudget`, `ByteBudget`, `OrderedWindow`, `OrderedUnits`,
  `DecodeThreads`, `DualMode`), `Network` (`RequestGate`), `Data/Building` and `Data/Mapping` (typed rows).
* **Samidare** — the IR (`ScalarExpr`), `FilterShapes`, `FilterLowering`, `LiteralConversion`, the LINQ translator for
  typed predicates.
* **Files** — `IO` (sources, outputs, `CoalescedReads`, `OwningBatchStream`), the package root (`BatchOwnership`,
  `TypedRows`, `RowBatcher`, `CompressionType`) and `Datasets`.

## The files

| File | What it holds |
|---|---|
| `ParquetFile.cs` | `ParquetFile`: opening every kind of source (the tail read and checked, small files held whole, a footer given or kept), the schema shape shared with a dataset's files, page indexes, reads at offsets |
| `ParquetFooter.cs` | `ParquetFooter`: a written footer's Thrift bytes in native memory, parsed only when asked (a sink reads its files' statistics from them); the exact float bounds a writer kept |
| `ParquetMetadata.cs` | `ParquetMetadata` and its records (`ParquetSchemaElement`, `ParquetRowGroup`, `ParquetColumnChunk`, `ParquetColumnStatistics`, `ParquetGeospatialStatistics`, `ParquetSortingColumn`, `ParquetGeoType`, `ParquetTimeUnit`, `ParquetEdgeInterpolation`); `FooterRange`, `Parse`, `FromFile`; the magics |
| `ParquetFormatException.cs` | The exception |
| `ParquetReader.cs` | `ParquetReader`: the plan (row groups, rows, pruning by statistics, Bloom filters and page indexes), the chunks read as the source suits, row groups and columns side by side, slices of a row group, pages read ahead, the late-materialized row filter, the units a dataset drives |
| `ParquetReaderOfT.cs` | `ParquetReader<T>`: typed rows over `TypedRows` |
| `ParquetReadOptions.cs` | `ParquetReadOptions`, `ParquetMemoryMap`, `VariantField` |
| `ReadBudget.cs` | The threads, scratch buffers, bytes in flight and requests several readers share when a dataset drives them |
| `PageIndexes.cs` | The column and offset indexes of a file's chunks, read as readers ask for them (nearby ones together), checked, kept for every reader |
| `BloomFilters.cs` | The Bloom filters of a plan's chunks, read together, their bitsets in native memory until the plan is done |
| `ParquetWriter.cs` | `ParquetWriter`: batches checked, segments and runs, row groups sealed or encoded side by side in lanes, laid out in order and written behind, Bloom filters, page indexes and the footer, giving up; the one-call `Write` and `WriteRows` families; the write plan sinks share |
| `ParquetWriterOfT.cs` | `ParquetWriter<T>`: typed rows over `RowBatcher`, handed to the writer it owns |
| `ParquetWriteOptions.cs` | `ParquetWriteOptions`, `ParquetPageVersion` |
| `ParquetColumnOptions.cs` | `ParquetColumnOptions`, `ParquetBloomFilterOptions`, `ParquetValueEncoding` |
| `ParquetDecryptionOptions.cs`, `ParquetEncryptionOptions.cs` | The keys to read, how to write (`ParquetEncryptionAlgorithm`) |
| `ParquetNode.cs` | `ParquetNode` and its kinds: a Parquet schema described as nodes (the Delta checkpoint schema) |
| `ParquetNodeArrow.cs` | `ParquetNodeArrow`: nodes as the Arrow schema the writer writes back to the same Parquet types |

## The folders

| Folder | What it holds |
|---|---|
| [Thrift](Thrift/README.md) | The Thrift compact protocol |
| [Metadata](Metadata/README.md) | The `parquet.thrift` structs read and written |
| [Schema](Schema/README.md) | The schema tree, leaf types, the Arrow mapping with each node's level rules, projection by path |
| [Encryption](Encryption/README.md) | Modular encryption: files' and columns' ciphers, modules sealed and opened |
| [Codecs](Codecs/README.md) | The page codecs |
| [Encodings](Encodings/README.md) | The RLE / bit-packing hybrid and the delta encodings, both ways |
| [Pruning](Pruning/README.md) | Row groups, their Bloom filters and pages as units of the shared filter compiler (`Files/Pruning`); which footer statistics may be used; declared and proven orders |
| [Reading](Reading/README.md) | Pages, leaf readers, value conversion, nested assembly, variants, order checks |
| [Writing](Writing/README.md) | The write schema, shredding, column writers, page jobs, statistics, Bloom filters, the footer |
| [Datasets](Datasets/README.md) | Datasets of Parquet files: opened, matched by name or field id, read side by side, written partitioned |
