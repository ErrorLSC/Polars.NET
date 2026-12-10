# Kaminari.Seseragi.Files

Managed file-format readers and writers. It holds **Avro** (object container files, specification 1.12, streaming
Apache Arrow record batches), **Excel** (xlsx, xlsb, xls and OpenDocument workbooks read, xlsx written, streaming Arrow record batches) and
**Parquet** (files and their full footer metadata read and written), **Arrow IPC** (the file format, Feather v2, and
the stream format, read and written), **JSON** (newline-delimited and documents, read and written), **CSV**
(delimited text, read and written) and **ORC** (files read). Pieces shared by formats, such as the compression codecs, live at the package root, each format in its own
folder.

Polars.NET's `ReadAvro`, `ScanAvro` (Avro datasets), `WriteAvro*`, `SinkAvro`, and `ReadExcel`, `ScanExcel`, `WriteExcel` and
`SinkExcel` run on this package (xlsx, xlsb, xls, ods and flat ods), as do `ReadCsv`, `ScanCsv`, `WriteCsv` and `SinkCsv`.

## Design rules

* Depends on `Kaminari.Sazanami` (Arrow infrastructure) and pure managed codec packages (`ZstdSharp.Port`,
  `Snappier`; Zstandard and XxHash come through Sazanami), never on Polars.NET or Seseragi.Lakehouse; the sources never mention the engine.
* Off the managed heap where it matters: file blocks, decompression output and Arrow buffers are native memory, from
  Sazanami's native memory pool (freed blocks kept for reuse, as many as were in use at once lately, at most
  `POLARS_NET_POOL_RETAIN`: a size such as `512MiB` or a share such as `10%`, 1 GiB by default).
* Values a format cannot hold exactly are refused with an exception, never changed silently.
* No reflection JSON (AOT): schemas are parsed with `JsonDocument` and written with `Utf8JsonWriter`.
* Generic native infrastructure (builders, buffers, the row view) belongs in Sazanami, not here.
* Modern .NET only (see `AGENTS.md`).

**Buffer writers**: every writer that writes a stream also writes an `IBufferWriter<byte>` (`Create`, the static
`Write` / `WriteAsync`, typed `WriteRows` / `WriteRowsAsync`): an `ArrayBufferWriter`, a native buffer writer, a
`PipeWriter`. The output holds the bytes once the writer completes (or is disposed). A pipe is flushed as the bytes
go (every mebibyte, and on completion), so writing waits while its reader is behind, and is never completed by the
writer: the caller ends it. A reader that stops fails the writer with an `IOException`.

## Parquet

Parquet files read as record batches (any source; the footer, schema and metadata; columns and field paths, row
groups, rows by number; row groups pruned by statistics, Bloom filters and page indexes; row filters with late
materialization; row groups, columns and slices decoded side by side; memory mapping; variants and geospatial types;
modular encryption) and written from them (every Arrow type Parquet holds, nested ones too; encodings, codecs,
statistics, page indexes, Bloom filters, declared orders; columns and row groups encoded side by side, the same bytes
whatever the threads), as rows of a type, and as datasets of files (matched by name or Iceberg field id). See
[Parquet/README.md](Parquet/README.md), and its folders' READMEs.

## Datasets and stores (every format)

**Stores.** Dataset files come from an `IFileStore` (`IO/`): the local file system by default (`LocalFileStore`),
HTTP(S) URLs (`HttpFileStore`, chosen for http(s) URLs when no store is given), Hugging Face Hub repositories
(`HuggingFaceFileStore`, chosen for `hf://datasets/…` and `hf://spaces/…`), object stores (`CloudFileStore.Open("s3://bucket")`
of the lakehouse library: S3, Azure Blob Storage, Google Cloud Storage through its managed clients, read
asynchronously, files opened by their ends and read at the version first seen; a path without a trailing '/' names a
file), or a store of the caller. Over HTTP a file is opened with one ranged request for its last bytes (its size and
footer; explicit ranges where a server has no suffix ranges), never a HEAD (presigned URLs are signed for GET only);
later ranges require the version first seen (`If-Match`, else `If-Unmodified-Since`), so a file changed while read
fails; answers must not be compressed; a server ignoring ranges gives small files whole
(`HttpFileStoreOptions.WholeFileLimit`). A plain server cannot list (files are named by URL); the Hub lists through its
tree API, so globs and directories work there. A store's failure names the file and surfaces in order; a hung request
ends with the caller's cancellation. Paths are expanded as Polars expands them (each glob's or directory's files in
path order, inputs in the order given, empty files left out, hidden and `_` files read unless `IgnorePrefixes` says
otherwise, a directory given alone holding one extension); `Glob = false` reads wildcard characters as names. A
`FooterCache` (`DatasetOptions.FooterCache`, off by default) shares Parquet and Arrow IPC footers between scans: files
of a store another scan opened (same size, and the same ETag or time written where the listing or the store tells
them; files of a table's log by path and size) are opened at that version without their footer read; only footers
that cost a request of their own are kept, as raw bytes in native memory, least recently used out first.

**Partitions** (`HivePartitioning`, `PartitionSchema`, `ParseHiveDates`, a dataset file's `PartitionValues`): Hive
`key=value` directories give partition columns as Polars reads them — by default for a directory given alone, on
request for globs and files (their whole path); values percent-decoded, `__HIVE_DEFAULT_PARTITION__` null, an empty
value null (an empty string for strings); the keys are the first path's and every path must hold them all. A key's
type is the partition schema's, else the files' column of that name, else inferred over all values with Polars' CSV
rules (booleans, floats, integers — beyond Int64 a decimal(38, 0) — dates and timestamps, strings; dates parsed by
default; times of day and mixed date orders stay strings: a partition schema reads times too). Values may also come
with a list of files (typed by the partition schema; strings read as Hive values). Partition columns follow the
files' columns; a key the files hold takes that column's place with the path's value. A filter's conjuncts over
partition columns (and the file path column, a value per file as well: `file == "…"`, prefixes, suffixes, pieces,
comparisons, lists) only decide which files are read (the IR's semantics, evaluated on a table of one row per file);
conjuncts over both these and file columns get each file's values as literals, folded (`FilterShapes.foldConstants`)
before the file is read. Row numbers count the rows of files left out.

**Writing datasets** (`DatasetWriteOptions`, `DatasetWriteResult`, shared by every format's dataset writer): record
batches written as files under a path (a directory, or a prefix of an `IWritableFileStore`), sync or async, or in one
call. `PartitionBy` splits the rows into Hive partitions: a directory `key=value/` per column, in order, values
rendered as Polars renders them (floats by their shortest digits, timestamps with their unit's digits and their zone's
offset, decimals with their scale's digits, times with their fraction), escaped as Hive and Spark escape them, a null
`__HIVE_DEFAULT_PARTITION__` and an empty string an empty value (two partitions); integers, floats, decimals,
booleans, strings, dates, times, timestamps and dictionaries of them. The partition columns stay out of the files
unless `IncludePartitionColumns`. Each batch's rows are grouped by their keys and gathered once (a large batch in
slices that stay in the caches), and the partitions' files are written side by side. Files are cut by rows
(`MaxRowsPerFile`, exactly) and by size on disk (`ApproxBytesPerFile`: rows cut to fit, the size of the rows to come
estimated from those written), named `part-00000-<write id>.<extension>` and so on (the index sorts the files of one
write in the order written; the write's id keeps them apart from any other write's; `FileName` names them otherwise)
and published whole (a file appears with its footer or not at all). Files under the path already fail the write
(`ExistingData.Error`, the default; a store that cannot list cannot be checked), are kept (`Append`) or replaced
(`ReplacePartitions`: those of the partitions written — or every file without partitions — deleted once every new
file is published; the other partitions stay). A failed write gives its open files up and deletes the files it
published, so the path is as it was; `DatasetWriteException` lists what it could not delete. The files open at once
hold their bytes within a memory budget (`MemoryBudget`: an eighth of the memory the process may use by default):
files being published are waited for, then the largest files' row groups ended early (as many as it takes), then the
largest files closed early. Rows of a type are gathered into native batches and written the same way; a row the
layout refuses gives the write up, a null row is refused alone, disposing an uncompleted writer gives the write up.

**The shared folders.** `IO/` holds what the formats share for reading at offsets: `IRandomAccess`, the stream-backed
source (in-memory streams sliced without a lock), the native copy of streams that cannot seek, coalesced ranged reads,
the text inputs cut into units of whole records (`TextUnits`: blocks that find their own record starts, inputs in
place cut at starts planned beforehand, streams cut at their last record start; a format's `UnitCut` says where its
records end: JSON lines, CSV records with quotes), and the file stores datasets list and open (`IFileStore`,
`StoredFile`, `LocalFileStore`, `HttpFileStore` over Sazanami's `HttpSender`, `HuggingFaceFileStore`); and for writing,
the stores files are written to (`IWritableFileStore`: local files here, cloud file systems through the lakehouse's
`FileSystemStore`; an internal memory store for tests) and `FileWriteStream`, a file that appears whole at its commit
or not at all (locally a hidden temporary file renamed into place; create-only commits atomic against other writers).
`Datasets/` holds what datasets of every format share: their options and files (`DatasetOptions`, `DatasetFile`,
`HivePartitioning`, `DatasetSchemaMode`), path expansion, stores, partitions and schemas united by name, files opened at
the version first read (`DatasetFiles`), partition values (`Partitions`: Hive paths or given values as a typed table of
one row per file), the columns, filter split and batch conversion around each file's reader (`DatasetShape`), footers
kept between reads (`KeptFooters`) and how far readers read ahead (`DatasetLimits`); for writing, the options and
results (`DatasetWriteOptions`), the sink every format's dataset writer writes through (`DatasetSink`: rows split by
their keys' values, files cut, written side by side within a memory budget and published while the next rows are
written), the format seam (`DatasetFileFormat`), the write around it (`DatasetWriting`: partitions, existing files,
names, undoing a failed write), typed rows written through it (`DatasetRows`: `RowBatcher` batches handed to the
write, a refused row giving it up) and Hive partition paths (`HivePaths`: values rendered and escaped, shared with the
Delta writer). Each format's datasets live in its own `Datasets/` folder.

## Arrow IPC

Arrow IPC data read as record batches (the file format and stream-format data from a path, a stream, memory or a
store, read at offsets, through a mapping, side by side; a forward reader of any `Stream`; selected columns, row
filters, a row index), written from them (either format, compression, write-behind, batches the writer owns), as rows
of a type, and as datasets of files. The codec is Sazanami's `Arrow/Ipc`. See [Ipc/README.md](Ipc/README.md), and
its folder's README.

## ORC

**Files** (`OrcFile`): opened from a path, memory, a stream (one that cannot seek is copied into native memory first)
or any `IRandomAccess` source, synchronously or asynchronously. The tail (postscript, footer) is read with one ranged
read for most files and checked: the type tree must be a tree, every stripe must lie within the file and their rows
must add up to the footer's. File format versions 0.11 and 0.12 (Hive 0.11 files without a version or a postscript
magic too); others (the experimental 1.9999, later ones) are refused by version. `FileVersion`, `Compression`,
`CompressionBlockSize`, `Writer` (ORC Java, ORC C++, Presto, Trino, …), `SoftwareVersion`, `RowCount`, `StripeCount`,
`StripeRows`, `RowIndexStride`, `UserMetadata`. Damaged files fail with `OrcFormatException`, naming the column, the
stripe and the stream.

**Reading** (`OrcFile.OpenReader`, `OrcReader`, `OrcReadOptions`): a batch per stripe, sync or async, in native
memory; every codec (ZLIB, Snappy, LZO, LZ4, Zstandard, through Sazanami's codecs: LZO1X and raw DEFLATE among them),
run-length encodings versions 1 and 2 (short repeats, direct, patched bases, deltas), direct and dictionary strings.
`Columns` (by name; a stripe's bytes are read from the first stream of the columns read to the last, the others' streams in between are not decompressed or decoded), `MaxRows` (the last stripe decoded only as far as
needed), `RowIndexColumn`, and `Filter` with `FilterRows` (an IR predicate evaluated on each stripe's rows, as the
other readers evaluate it; `FiltersExactly` tells whether every conjunct was).

**Schema** (`OrcFile.Schema`): columns map as pyarrow reads them. Integers of their width, floats, strings (CHAR and
VARCHAR as stored), binaries, Date32; TIMESTAMP as zone-less nanoseconds holding the writer's wall clock (the stripe's
writer zone, its rules from the system's time zone database, local mean time included; UTC where a stripe names none),
TIMESTAMP_INSTANT as nanoseconds in UTC; values beyond the nanosecond range are refused, and read in a coarser unit
when one is asked for (values finer than it are refused, not cut); negative nanoseconds (ORC C++'s values before
1970) read as its reader reads them. DECIMAL as Decimal128 of its precision and scale, each value brought to the scale
exactly or refused (Hive 0.11's decimals without a precision as decimal(38, 6)). LIST, MAP (null keys refused) and
STRUCT as their Arrow types; UNION as a struct of its tag (Int8) and a field per member (`field0`, `field1`, …), only
the chosen member set; a struct without fields as nulls (Arrow has no struct without fields). A root type that is not
a struct reads as one column, `value`; no column selected gives batches of rows without columns. Type attributes become field
metadata, an `iceberg.id` also the field id (`PARQUET:field_id`). Encrypted columns (ORC column encryption) are refused,
naming the key and the mask: there are no keys here, and the masked copy is not the data; the other columns read.

**Datasets** (`OrcDataset`, `OrcDatasetOptions`, `OrcDatasetFile`, `OrcDatasetReader`): the reading Iceberg tables
need, shaped like the other formats' datasets. Files named, directories, globs or a list of files known beforehand
(each with its partition values, the rows it reads by number, the defaults of the columns it lacks, the rows it leaves
out by key); the columns the first file's, every file's united by name, or given. Files' columns match the dataset's
by name or by Iceberg field id (`iceberg.id`; files without ids through a name mapping) and are read straight in the
dataset's types where their values decode into them (a timestamp's unit, a decimal of no fewer digits, a BINARY as a
fixed-size binary, a LONG as a time of day in microseconds: a value that does not fit is refused, naming the file and
the column), else converted by the datasets' lossless widenings. A stripe is the unit: stripes holding none of a
file's selected rows are not read; with `MaxDegreeOfParallelism`, stripes of several files are read and decoded side
by side, delivered in file order. Row index across files, file row index, file path and partition columns, filters
(their conjuncts over partition columns decide the files read) as the other datasets give them.

## JSON

Newline-delimited JSON and documents read as record batches (any source and compression; units of lines or of a
document's array elements decoded side by side; columns given or inferred; row filters), written from them (the
engine's text, compression, pieces encoded side by side), as rows of a type, and as datasets of files. See
[Json/README.md](Json/README.md), and its folders' READMEs.

## CSV

Delimited text read as record batches (any source, compression and encoding; units of whole records decoded side by
side; columns given or inferred; row filters), written from them (quoting, formats, encodings, compression, pieces
encoded side by side), as rows of a type, and as datasets of files. See [Csv/README.md](Csv/README.md), and its
folders' READMEs.

## Avro

Object container files read as record batches (from a path, a stream or memory; projection, row limit, blocks decoded
side by side, row filters), read as another schema (Avro schema resolution, fields matched by name or Iceberg field
id), written from record batches (codecs, the Arrow schema mapped or a given Avro schema written exactly), as rows of a
type, and as datasets of files; the schema model is public (parsed, built in code, written as JSON). See
[Avro/README.md](Avro/README.md), and its folder's README.

## Excel

Workbooks read as record batches (xlsx, xlsb, xls and OpenDocument spreadsheets, the format found from the content;
one sheet or table streamed; header, inference, overrides, projection) and record batches written as one xlsx sheet,
streaming. See [Excel/README.md](Excel/README.md), and its folders' READMEs.

## Code map

| Where | What |
| :--- | :--- |
| `IO/BufferWriterStream.cs` | A write-only stream into an `IBufferWriter<byte>` (the writers' buffer-writer outputs), a `PipeWriter` flushed every mebibyte and on `Flush`; `PipeFlush`, a pipe's flush checked (a stopped reader is an `IOException`). |
| `CompressionType.cs` | Codec objects shared by formats. Which format accepts which codec is a compile-time fact: marker interfaces (`IAvroCompression`, with an `internal` member so only this package implements it). |
| `Avro/` | Avro: object container files read and written, reader and given writer schemas, the schema model, typed rows, datasets. See [Avro/README.md](Avro/README.md). |
| `Datasets/FieldIdNames.cs` | A file's Arrow schema renamed to a dataset's names by field id (a name mapping for files without ids), as Parquet's field-id projection renames schema elements. |
| `Json/` | JSON: reading, writing, typed rows, datasets. See [Json/README.md](Json/README.md). |
| `IO/RowFilter.cs` | A file reader's row filter (lowered by the query compiler): the columns decoded (the selected ones and those it reads) and its program; evaluated on each decoded batch and compacted with `ArrowFilter` (JSON), or by a reader that decodes the columns it reads first (CSV). |
| `Csv/` | CSV: reading, writing, typed rows, datasets. See [Csv/README.md](Csv/README.md). |
| `IO/LineSkip.cs`, `IO/RandomAccessSlice.cs` | Raw lines passed over at the start of a text input (memory, ranged sources, streams; a CRLF split between chunks), and a source read from an offset (local sources stay local: memory sliced, mapping shifted). |
| `Excel/` | Excel: workbooks (xlsx, xlsb, xls, ods) read, xlsx written. See [Excel/README.md](Excel/README.md). |
| `IO/OwningBatchStream.cs` | A reader's batches as an Arrow stream that owns them (the `ReadArrowStream` of the IPC, Parquet, ORC and Avro readers): each batch disposed when the next is read or the stream is. |
| `IO/RandomAccessSource.cs`, `IO/NativeCopy.cs` | A seekable stream read at offsets by several readers (`RandomAccessSource`: a file handle, bytes in memory, or any stream under a gate) and a read-only stream over a range of a source (`RandomAccessStream`); a stream that cannot seek copied into native memory (`NativeCopy`). |
| `Ipc/` | Arrow IPC: files and stream-format data read, streams read forward, writing, typed rows, datasets. See [Ipc/README.md](Ipc/README.md). |
| `Datasets/` | What datasets of every format share (see "Datasets and stores" above): `DatasetOptions`, `DatasetFiles`, `Partitions`, `DatasetShape`, `KeptFooters`, `DatasetLimits`. |
| `Parquet/` | Parquet: files and metadata read, reading, writing, typed rows, datasets, encryption. See [Parquet/README.md](Parquet/README.md). |
| `TypedRows.cs` | Typed rows read (every format's `XReader<T>` and dataset reader of `T`): the `where` predicate translated by Samidare and pushed into the read, the rest evaluated on the rows by the client policy; batches turned into rows in parallel (`OrderedParallel`), `ReadList` copying the batches' rows once into an exact-size list. |
| `BatchOwnership.cs` | Who owns the batches given to a writer (Parquet's and Arrow IPC's): the caller, or the writer, which then encodes several side by side and disposes them. |
| `RowBatcher.cs` | Typed rows written (every format's `XWriter<T>` and dataset writers of `T`): rows gathered into native batches by Sazanami's `ArrowRowBuilder<T>` (an array's or a list's whole batches made in parallel by a pool of builders, up to its first null row), handed in order to the writer; a refused value aborts the output. |
| `Orc/OrcProto.cs` | The protobuf messages of the file tail, stripe footers and row indexes (postscript, footer, metadata, types, stripes, streams, encodings, statistics, encryption), read with Sazanami's `ProtobufReader`; unknown fields skipped. |
| `Orc/OrcCodec.cs` | Compressed streams: 3-byte chunk headers (length, original flag), each chunk decompressed with Sazanami's codecs (raw DEFLATE, Snappy, LZO1X, LZ4, Zstandard) into native scratch. |
| `Orc/OrcStreamWindow.cs` | A stream read front to back, its chunks decompressed into a small window as the reading reaches them (an uncompressed stream read in place): the bytes ahead, taken, and the most the stream holds. |
| `Orc/OrcRle.cs` | Integer run-length versions 1 and 2 (short repeat, direct, patched base, delta; MSB-first bit unpacking), read a block of values at a time (`IntegerRuns`: a version 2 run cut by a block kept for the next, a run's bytes at hand through a window); byte runs and boolean runs (PRESENT, booleans). |
| `Orc/OrcSchema.cs` | The type tree (column ids in preorder) to an Arrow schema: unions as structs of a tag and members, a non-struct root as `value`, a struct without fields as nulls, attributes as field metadata; versions read and refused. |
| `Orc/OrcFile.cs` | Opening: the postscript and footer (any source: path, memory, seekable or not), the stripes' byte ranges for the columns read (one range per stripe, decompressed only for those columns); the columns' statistics (the footer's, each stripe's from the metadata section when first asked for: messages that do not parse as none, as ORC Java takes them). |
| `Orc/OrcStripe.cs` | A stripe's streams by (column, kind), checked against the stripe and the file's columns; encodings checked (unknown ones and dictionaries of non-strings refused). |
| `Orc/OrcColumns.cs` | Column decoders appending to native builders a block of rows at a time (scratch that stays in the caches; nulls spread per block): integers, floats, booleans, strings (direct and dictionary; each length checked against the bytes left), binary, decimals (64- and 128-bit, refused when they do not fit), dates, timestamps (writer zone, nanoseconds, any unit asked), lists, maps, structs, unions. |
| `Orc/OrcReader.cs`, `OrcReadOptions.cs` | Batches per stripe: column selection, row limit, row index column, row filter (Sazanami's `RowFilter`); synchronous and asynchronous (`DualMode`). For datasets: columns under the dataset's names, types decoded straight (nested ones too), rows selected by number, a stripe read and decoded apart on any thread. |
| `Orc/Datasets/` | `OrcDataset` (files, columns, partitions), `OrcDatasetReader` (the window over files' stripes; a plan per file), `OrcDatasetOptions` (field matching, name mapping), `OrcDatasetFile`. |

In Sazanami (generic, reusable by other formats):

| Where | What |
| :--- | :--- |
| `Arrow/Builders/NativeGrowBuffer.cs` | Growable 64-byte-aligned native buffer and bitmap. |
| `Arrow/Builders/` (`NativeColumnBuilder.cs`, `FixedWidthBuilders.cs`, `BinaryBuilders.cs`, `DictionaryBuilder.cs`, `NestedBuilders.cs`) | Arrow column builders in native memory (fixed width, boolean, binary, fixed-size binary, dictionary, list/map, struct, null) with lazy validity. |
| `Arrow/Interop/NativeArrayExport.cs` | Builders to a `RecordBatch` without copying: buffers are detached into an Arrow C data interface `ArrowArray` (`NativeCArray`) and made into Apache.Arrow arrays over that memory, freed with the last buffer. |
| `Arrow/Interop/ArrowCImport.cs` | Imports Arrow C data interface arrays and streams (from the engine or any producer) as Apache.Arrow arrays over the producer's memory, released with the last buffer; replaces Apache.Arrow's importer, which reports every buffer to the GC as memory pressure (banned: `BannedSymbols.txt`). |
| `Arrow/Interop/ArrowCExport.cs` | Exports Apache.Arrow arrays and record batches through the Arrow C data interface without copying: each buffer retained (shared with the caller, who may dispose at once) and pinned until the consumer releases it; replaces Apache.Arrow's exporter (banned). |
| `Arrow/Builders/PooledArrowAllocator.cs` | The allocator Apache.Arrow builders build with: zeroed `NativeMemoryPool` blocks, without the GC memory pressure Apache.Arrow's default allocator reports. |
| `Arrow/Compute/ArrowFilter.cs` | Keeps the rows a row mask selects from an Arrow array (flat, or structs, lists, maps and fixed-size lists of them), into native memory of its own; long view values and dictionaries are shared with a native input when enough rows are kept (the result then holds its memory), copied otherwise. |
| `Buffers/NativeByteBuffer.cs`, `NativeByteBufferStream.cs` | Native I/O buffers (block bytes, decompression, writer output) and a write stream over them. |
| `Buffers/NativeBufferWriter.cs`, `NativeStreamWriter.cs` | `IBufferWriter<byte>` in native memory: a growable one shaped like `ArrayBufferWriter` (Parquet pages, levels, scratch), and a small window that hands its bytes to a stream (JSON written line by line). |
| `Buffers/NativeMemoryPool.cs` | The process's native memory for large buffers: blocks kept by size class and released when idle; `Poison` (the tests and the fuzzer) hands every block out filled with 0xCC, so code counting on zeroed memory fails. |
| `Buffers/NativeArray.cs` | A growable array of unmanaged values in pooled native memory (page values, levels, indices, hash tables): growth keeps what it is told to keep, memory is not zeroed. |
| `Text/ShortestDouble.cs` | The shortest round-trip digits of a double (Ryū; tables computed once), with digits removed several at a time in the common case. |
| `Text/IsoTemporalFormat.cs`, `TimeZoneOffsets.cs` | Dates, times, fractions and offsets written as ISO 8601 (any year); a zone's UTC offset at an instant to the second (TZif files, TimeZoneInfo past them or without them, fixed offsets). |
| `Json/JsonArrayScanner.cs` | Where a JSON array can be cut between top-level elements: a 64-byte bitmask scan (quotes, escapes by odd backslash runs, a prefix XOR for strings, depth by population counts) on portable vectors, a byte-at-a-time reference, piece summaries for an exact parallel cut. |
| `Text/GlobPattern.cs` | Globs over '/'-separated paths as the `glob` crate (Polars' local expansion) matches them: the literal prefix to list from, whether to list recursively, segment-wise matching with `**` backtracking. |
| `Arrow/Builders/ConstantArrays.cs` | Arrays of one value on every row (a dataset's file path and partition columns): string views over one copy, repeated strings, any flat type repeated from one element of an array. |
| `Text/TextValues.cs` | Text values inferred and parsed as Polars' CSV reader does: booleans, floats, integers (Int128 beyond Int64), dates and date-times with offsets; the kind of a column from the kinds of its values. |
| `Arrow/TypeSystem/ArrowTypes.cs` | Whether two Arrow types hold values the same way (parameters compared, nested nullability not); decimal parameters; types as messages show them. |
| `Arrow/Compute/ArrowWidening.cs`, `ArrowConversion.cs` | Conversions between Arrow types as datasets need them: which compile (lossless widenings, lossy ones on request, struct fields by name with missing ones null on request), the narrowest common type of two, and the conversions themselves into native memory (unchanged parts shared with a native source; portable vector paths for the common numeric widenings); arrays of nulls of any type. |
| `Buffers/MemoryStreams.cs`, `PointerMemory.cs` | A memory stream's bytes read in place (its buffer visible or, for a plain `MemoryStream`, hidden: read through `UnsafeAccessor`); native bytes another owner holds (a mapping, an unmanaged memory stream) as `ReadOnlyMemory<byte>`. |
| `Arrow/TypeSystem/ArrowFieldIds.cs` | The field-id metadata key (`PARQUET:field_id`) and helpers to read or set an Arrow field's id. |
| `Arrow/Ipc/IpcSchemaMessage.cs` | Parquet's `ARROW:schema`: an Arrow IPC schema message written and read by the IPC codec (every FlatBuffer position checked; damaged or unknown messages read as absent). |
| `Encodings/BitUnpacking.cs`, `BitUnpack.cs` | LSB-first bit unpacking of 0–64-bit values (above 32 into 64-bit integers): per-width group kernels and a bounds-checked path. |
| `Encodings/ByteStreamSplit.cs` | Joins byte streams back into values (portable widening for 2-, 4- and 8-byte values). |
| `Rows/RowRanges.cs` | Sets of row numbers as sorted, disjoint ranges: union, intersection, difference, complement, slice, take; from indices or a bitmap. |
| `Filters/SplitBlockBloomFilter.cs` | Split block Bloom filters (Parquet's): insert and look up by a 64-bit hash (insert also into a bitset held elsewhere, such as native memory), size for a count and a false positive rate. |
| `Filters/FilterProgram.cs`, `FilterNode.cs`, `LeafTests.cs`, `CompareKernels.cs`, `BinaryKernels.cs`, `Masks.cs` | Physical row predicates over Arrow columns (comparisons, IN, prefix, suffix and substring (ordinal bytes), null and NaN tests, Kleene AND/OR/NOT/COALESCE; values in the column's stored representation), checked once and evaluated per batch into a row mask: vector compares on fixed-width columns, view-prefix shortcuts on strings, dictionaries tested per entry; the mask algebra. |
| `Network/RetrySettings.cs`, `HttpSender.cs`, `RequestGate.cs` | HTTP requests with retries shared by the file stores and the lakehouse's object store clients: network failures (a failed body read included), 408, 429 and 5xx retried with jittered backoff (`Retry-After` honoured up to the cap), failures an answer decided never retried, caller cancellations never retried; synchronous and asynchronous; requests counted per flow; a bound on requests at once that lets waiters in by their order (the dataset reader's request budget). |
| `Buffers/GuardedMemory.cs` | Fuzzing only: blocks that end at an inaccessible page; with it on, `NativeMemoryPool` and the Parquet page reader put one after every buffer. |
| `Encodings/BitPacker.cs` | LSB-first packing of 0–32-bit values (the inverse of bit unpacking). |
| `Encodings/ValueDictionary.cs` | Dictionaries of fixed-width values and of byte strings (open addressing, values in first-appearance order, native memory) for dictionary encoding. |
| `Data/Building/` (`ArrowRowBuilder.cs`, `RowLayout.cs`, `ValueWriters.cs`, `ValueConverters.cs`) | Rows of `T` as Arrow batches in native memory (the mirror of `ArrowRowMapper<T>`): the engine's layout per .NET type, appended by code compiled once per type (sealed writers, struct converters, no boxing); records refused when null; a value the layout refuses faults the builder; the paths of its dictionary columns (`MapColumns`); `ArrowColumnBuilder<T>` (one array); `WideIntegers` (128-bit integers as marked decimal(38, 0) until Apache.Arrow has 128-bit integer types). |
| `Data/Mapping/` accessors (`NestedAccessors.cs`: `MapAccessor`; `ScalarAccessors.cs`: `WideIntegerAccessor`) | Decimal(p, 0) columns into `Int128` / `UInt128` members (a column marked unsigned by its bits). Map columns (Arrow maps, lists of two-field structs: key / value by name, else by position) read into `Dictionary`, `IDictionary`, `IReadOnlyDictionary` and F# `Map` members; null keys refused, a repeated key keeps its last value. |
| `Concurrency/OrderedParallel.cs` | Maps a sequence's items on the thread pool, a window opening 1, 2, 4 … at a time, results in the source's order; failures where a sequential loop raises them; running maps waited for when the consumer stops. |
| `Concurrency/OrderedWindow.cs` | Numbered work items run ahead of a consumer taking them in order, a window opening 1, 2, 4 … at a time within a size budget; results that own resources disposed when never taken. |
| `Arrow/Builders/ArrowBatchAppender.cs` | Rows of many record batches appended as ranges, copied once into growable native buffers, taken as one batch (flat layouts, views with their long values copied, structs, lists, maps, fixed-size lists, dictionaries while they stay the same): the IPC dataset writer's gathering of short runs. |
| `Concurrency/OrderedUnits.cs` | The datasets' read window, for any format: groups (files) planned ahead in order, their units (row groups, record batches) run ahead of a consumer taking the results in order within unit, byte and group bounds; units of a group found as it is read join as they are found; failures in order; a group freed when its last unit is taken (or kept for a result that still needs it). |
| `Compression/Lz4Block.cs`, `Lz4Frame.cs`, `ZstdBlock.cs`, `SnappyBlock.cs` | Block codecs shared by Parquet, Arrow IPC and Avro. LZ4: the decoder copies 16 bytes at a time where the output leaves room (each sequence checked whole first, exact copies near the end, runs and short periods expanded); the encoder is LZ4's fast compressor (8192-entry table reused across calls without clearing, the step growing over data without matches, matches extended backward and compared 8 bytes at a time), its output depending on the input alone; frames of independent 64 KiB blocks, which writers compress side by side. |
| `Encodings/Varint.cs` | Base-128 varints of 64 and 128 bits (one byte inline, an 8-byte load where the data leaves room; overlong and overflowing ones refused) and zigzag both ways. |
| `Encodings/ProtobufReader.cs` | A protobuf wire-format reader over a span (fields, varints, fixed widths, length-delimited bytes, skipping; damage as `InvalidDataException`). |
| `Encodings/BitUnpackingMsb.cs` | MSB-first bit unpacking of 1–64-bit values (ORC's run-length version 2), fast paths for 8, 16, 32 and 64 bits. |
| `Compression/LzoBlock.cs`, `DeflateBlock.cs`, `GzipBlock.cs` | LZO1X decompression (ported from aircompressor's, Apache-2.0: one block or several end to end, every read, write and match checked), raw DEFLATE (no zlib header, as ORC's ZLIB codec stores it) and gzip both ways (every member of concatenated data; Parquet's GZIP pages). |
| `Arrow/RowViews/ArrowRows.cs`, `ArrowRow.cs`, `ArrowList.cs`, `ArrowRowNode.cs` | Row view over a `RecordBatch` or `StructArray`: typed getters by ordinal, name or field id, nested structs, lists and maps, no allocation per row. |

In Polars.NET (the engine integration):

| Where | What |
| :--- | :--- |
| `Polars.NET.Core/Wrappers/Wrappers.Excel.cs` | `ReadExcel` (path, stream), `ScanExcel`, `WriteExcel` (path, stream), `ExcelBatchSink` (for `SinkExcel`); schema overrides from the engine's schema. |
| `api/Polars.CSharp/IO/Excel/*.cs`, `api/Polars.FSharp/IO/Excel.fs` | Public Excel API. |
| `Polars.NET.Core/Wrappers/Wrappers.Avro.cs` | `ReadAvro` (path, span, stream), `ScanAvro`, `WriteAvro*`, `AvroBatchSink` (for `SinkAvro`), and the option mapping. |
| `Polars.NET.Core/Arrow/PolarsArrowCompat.cs` | Rewrites Arrow types the engine cannot import: Decimal256 is refused with the column name; a month-day-nano interval becomes `struct{months, days, nanoseconds: Duration(ns)}`. |
| `api/Polars.CSharp/IO/Avro/*.cs`, `api/Polars.FSharp/IO/Avro.fs` | Public API (F# names the parallel switch `paralleling`; `parallel` is reserved in F#). |

## Testing

* Avro (`tests/Seseragi.Files.Tests/Avro*Tests.cs`, xUnit): read fixtures; write round trips; hand-built containers
  for encodings reference writers do not produce (negative block counts, corrupt data, DuckDB-shaped maps); schema
  parsing, construction and resolution; given writer schemas; the cache; parallel = sequential; typed rows; datasets.
  Fixtures: `TestData/avro/generate_fixtures.py` writes them with fastavro (the C# tests hard-code the values it
  writes). `TestData/avro/apache/` holds the Apache Avro sample files (`README.md` there).
* Avro interop (opt-in): `SESERAGI_AVRO_PYTHON=<python with fastavro, cramjam, polars[, duckdb]> dotnet test
  tests/Seseragi.Files.Tests --filter Category=Interop` checks our files with fastavro, Python Polars and DuckDB
  (`interop_check.py`).
* Row view: `tests/Sazanami.Tests/ArrowRowsTests.cs`, and over Avro batches `AvroRowViewTests.cs`.
* Row predicates and filtering: `tests/Sazanami.Tests/FilterProgramTests.cs` (random programs on every column type and layout against a row-by-row model of the IR's semantics) and `ArrowFilterTests.cs` (against a model gather; shared memory and its lifetime).
* CSV (`tests/Seseragi.Files.Tests/Csv`): the behaviour table (`TestData/csv/cases.json` read by Polars' native reader
  into `native.expected`) case by case, with the decided deviations and errors named, also in units of a few bytes from
  every kind of source; random files read in any unit size against the whole input (`CSV_UNITS_CASES`); options; row
  filters on random files and predicates against the unfiltered read filtered afterwards (`CsvFilterTests`,
  `CSV_FILTER_CASES`), and the errors a filter does and does not raise; random files decorated with comment lines and
  skipped lines and rows (junk that would fail if read) against the plain file, in any unit size (`CsvSkipTests`,
  `CSV_SKIP_CASES`), and skips on every input path; `LineSkipTests` (raw lines in any chunks).
* Arrow IPC (`tests/Seseragi.Files.Tests/Ipc`): every corpus file against pyarrow and Python Polars value by value
  and batch by batch (`IpcValueTests`, `TestData/ipc/values.json`), its structure against an independent FlatBuffer
  reading (`IpcStructureTests`, `messages.json`; the corpus and how it is written: `TestData/ipc/README.md`), every
  reading mode alike (mapped or not, sync or async, memory), projection and row limits, Apache.Arrow's reader on the
  uncompressed files, the Arrow C++ fuzz reproducers, random damage, arrays breaking each checked rule
  (`IpcRobustnessTests`, `IpcDecoderTests`, `IpcEdgeCaseTests`), lifetimes, metadata and errors (`IpcApiTests`). The
  writer: every corpus file written again in both formats and every codec reads back the same, slices, dictionaries,
  bytes independent of parallelism, Apache.Arrow's reader on what is written (`IpcWriterTests`); interop (opt-in:
  `SESERAGI_IPC_PYTHON=<python with pyarrow, polars> dotnet test --filter Category=Interop`): pyarrow and Python Polars
  read our files as they read the originals (`IpcWriterInteropTests`, `TestData/ipc/writer_interop.py`; slices of views
  validated fully by pyarrow). Row numbers in every way of reading (`IpcRowIndexTests`); datasets: expansion, every
  corpus file as a one-file dataset, partitions and pruning, row index across files, schema modes and layouts, errors
  naming files, footers on stores (`IpcDatasetTests`), the window against one thread, remote stores, early stops,
  failures in order, requests bounded, typed rows (`IpcDatasetWindowTests`), guarded memory (`GuardedMemoryTests`). Parallel
  reading gives every corpus file's batches as one thread does, row limits, early stops, a live pipe never stalled,
  failures in place, batch metadata with its batch (`IpcParallelTests`); row filters against the IR evaluator over the
  corpus (`IpcFilterTests`); typed rows in both formats and every codec, the output independent of how rows are passed
  (`IpcTypedTests`).
* Parquet (`tests/Seseragi.Files.Tests/Parquet`): every corpus file against pyarrow and DuckDB oracles
  (`ParquetValueTests`, `TestData/parquet/values.json`, `footers.json`; the corpus and how it is written:
  `TestData/parquet/README.md`), readers and options (`ParquetReaderTests`), nested data, kernels against their
  reference paths (`ParquetKernelTests`), the value encodings against reference encoders (`ParquetEncodingTests`),
  what the fuzzer found (`ParquetFuzzRegressionTests`, `TestData/parquet-fuzz/`), pushdown (`ParquetPruningTests`:
  an evaluator of the IR's semantics checks that no matching row is lost on the corpus and the fixtures, that single
  comparisons on every type keep exactly the row groups with matches, and that lying statistics, indexes and Bloom
  filters are used or ignored as intended; `ParquetRowSelectionTests`: selected rows equal the full read's in every
  way of reading; `ParquetFilterRowsTests`: with `FilterRows`, the rows delivered are those the filter keeps, with the
  full read's values, densely, sparsely and masked in every way of reading, on the fixtures and the corpus; the fixtures and
  how they are written: `TestData/parquet-pushdown/write_pushdown.py`; `ParquetTypedRowsTests`: `ParquetReader<T>` skips
what its predicate cannot match, and gives the rows of one thread on several). Sources and datasets:
  `ParquetMemorySourceTests` (memory, memory streams and unmanaged streams read in place), `ParquetSingleFileTests`
  (joined, prefixed and cut files refused; padding and metadata copies accepted), `FileStoreTests`, `HttpFileStoreTests`
  (ranges, versions, servers without ranges or suffix ranges, compression, the Hub's listing; a local server for
  datasets of URLs), `ParquetDatasetFaultTests` (stores failing, hanging and answering late),
  `ParquetDatasetTests` (expansion, order, schema across files, row index, limits, file paths, stores),
  `ParquetDatasetSchemaTests` (schema modes, conversions, missing and extra columns and fields, filters over converted
  and missing columns),
  `ParquetDatasetWindowTests` (several threads read the rows one thread reads, failures in order, the in-flight
  budget, files open at once, typed rows), `ParquetDatasetRequestTests` (requests to remote stores bounded apart from
  the files open, a slow file not stopping the files after it, early stops with requests waiting),
  `ParquetHiveTests` (keys, types, values, collisions, given values, the glob switch, partition pruning),
  `FilterConstantFoldingTests` and, opt-in with `SESERAGI_PARQUET_PYTHON`, `ParquetDatasetInteropTests` (the same
  datasets, plain and partitioned, read by Python Polars, `TestData/parquet/dataset_polars.py`; files of mixed types
  read by Polars, DuckDB and pyarrow where the rules agree, `TestData/parquet/dataset_schema_oracle.py`). Writing: `ParquetWriterTests` (every type in every
  page layout, codec and dictionary setting read back by our reader with checksums verified; slices, empty batches,
  row groups, the footer's chunks and encodings, the async API, refusals), `ParquetWriterStatisticsTests` (bounds of
  every order, truncation, null and NaN counts; filtered reads at the bounds with statistics against without),
  `ParquetWriterOwnershipTests` (the writer owning its batches: the caller's file whatever the threads, each batch
  disposed once after its rows are encoded — watched memory poisoned on disposal — also on failures and abandoned
  writers; row groups in flight bounded by count and bytes; row groups by the batches' bytes), `ParquetNodeArrowTests`
  (checkpoint-shaped rows through Arrow and the writer: the minimal writer's schema and values),
  `ParquetWriterOfTTests` (typed rows back through `ParquetReader<T>`; the same file whatever the way rows are passed
  or the threads; row groups, null rows, refused values, failing sources), `ParquetGuidTests` (UUID columns of pyarrow
  and DuckDB read as their Guids; `arrow.uuid` fields written annotated),
  `ParquetWriterInteropTests` (opt-in, `Category=Interop`: pyarrow, DuckDB, Python Polars and Spark — vectorized and
  not — read our files, `TestData/parquet/writer_interop.py` and `writer_spark.py`, each also filtering at the bounds
  with statistics and without; the readers' own limits are listed there); `ParquetNestedWriterTests` (random nested columns —
  every list layout, maps, run-end encoded and dictionary-encoded nested values, nulls at every level, slices —
  checked against the generator's own model of each row; the schema and levels pyarrow and Spark write; field ids;
  refusals); the interop test also reads nested files with the four readers and compares the footer of a nested
  file with the one pyarrow writes for the same table; the fuzzer's writer cases, flat and nested. The evaluator of the IR's semantics these share
  is `IrEvaluator.cs`; `FilterLoweringTests.cs` checks Samidare's filter lowering against it. Process-wide state (memory pool,
  guard pages, early stops, `ParquetReader<T>` under each client evaluation policy) is tested in the serial
`tests/Polars.Config.Tests`. Through the engine:
  `tests/Polars.CSharp.Tests/IO/ParquetRowReaderTests.cs` (`ParquetReader<T>` rows and predicates against
`DataFrame.Rows<T>()` and the LINQ provider), `tests/Polars.CSharp.Tests/IO/ParquetManagedPipelineTests.cs` (managed read imported into Polars against Polars'
  own read). Through the Delta kernel: `tests/Seseragi.Lakehouse.Tests` (`ParquetFootersTests`,
  `CheckpointStatisticsTests`, `FileTypesTests`) and the F# `SeseragiFooterStatisticsTests`.
* ORC (`tests/Seseragi.Files.Tests/Orc`): every corpus file against pyarrow's reading (`OrcOracle`; `TestData/orc`:
  `gen_corpus.py` for pyarrow-written files, `oracle_examples.py` for the Apache ORC examples), LZO files and a
  non-struct root against ORC Java's JSON dump, refusals (versions, encryption, damage), timestamp units, options;
  `OrcDamageTests` builds files by hand (`HandBuiltOrc`) for damage no writer produces; fuzz findings kept under
  `TestData/orc/fuzz`. Datasets: `OrcDatasetTests` (`TestData/orc/datasets`, `gen_datasets.py`: multi-stripe files
  pyarrow wrote, and Apache ORC's Iceberg-written example), `OrcCrossFormatTests` (the same tables as Parquet, IPC and
  Avro datasets: one schema, the same rows, filtered alike), `OrcReadHookTests`; statistics against ORC Java's
  (`OrcStatisticsTests`, `TestData/orc/statistics.jsonl.gz` from `StatsDump.java`, orc-core 2.3.0) and against the
  values the stripes hold. The whole examples corpus is opt-in (`SESERAGI_ORC_CORPUS`). Shared pieces:
  `tests/Sazanami.Tests` (`VarintTests`, `ProtobufReaderTests`, `BitUnpackingMsbTests`, `LzoBlockTests` against
  liblzo2's blocks).
* Fuzzing (by hand): `tests/Seseragi.Files.Fuzz` (`README.md` there: contract, guard pages, how to run it capped).
* Engine level: `tests/Polars.CSharp.Tests/IO/AvroManagedTests.cs`, F# `AvroManagedTests.fs`.
* Excel (`tests/Seseragi.Files.Tests`): `ExcelReadTests` (fixtures from openpyxl, xlsxwriter and a hand-written
  strict package, `TestData/excel/generate_fixtures.py`; error paths), `ExcelWriteTests` (round trips of every type,
  refusals, limits), `ExcelFormatTests` (number formats, ported from calamine's and openpyxl's cases; serial dates),
  `XlsbReadTests` (calamine's Excel-written .xlsb files in `TestData/excel/calamine`, MIT; and workbooks built record
  by record with `XlsbBuilder` for records Excel's files do not show, and malformed ones), `XlsReadTests` (calamine's
  .xls files, LibreOffice's .xls copies of the fixtures, and workbooks built with `XlsBuilder`, whose
  `CompoundFileBuilder` also writes version 4, mini-stream, DIFAT and broken compound files), `OdsReadTests`
  (calamine's .ods files, LibreOffice's .ods and .fods copies of the fixtures, and spreadsheets written from markup
  by `OdsBuilder` as packages and flat documents).
  Interop (opt-in): `SESERAGI_EXCEL_PYTHON=<python with openpyxl, polars, fastexcel, pyxlsb, xlrd, olefile> dotnet test
  tests/Seseragi.Files.Tests --filter Category=Interop` reads our workbooks with openpyxl, Python Polars and, when
  `soffice` is installed, LibreOffice (`interop_check.py`); pyxlsb and Python Polars check the .xlsb fixtures, and
  LibreOffice's .xlsx copies of them must read as our xlsb reader reads the originals. `ExcelXlsInteropTests`
  compares every cell of the .xls fixtures and of built workbooks with xlrd (`xls_check.py`; olefile hands xlrd the
  workbook stream of version 4 files), and LibreOffice's .xlsx copies with our xls reader; `ExcelOdsInteropTests`
  compares LibreOffice's .xlsx copies of OpenDocument spreadsheets with our reading of the originals. Engine level: `tests/Polars.CSharp.Tests/IO/ExcelTests.cs`,
  F# `ExcelTests.fs`.
* Benchmarks: `Polars.Benchmarks/ExcelBenchmarks.cs` (`--filter '*ExcelBenchmarks*'`), `Polars.Benchmarks/AvroBenchmarks.cs` (`--filter '*AvroBenchmarks*'`) and
  `AvroSmallFileBenchmarks.cs` (`--filter '*AvroSmallFileBenchmarks*'`).

## Extending

* **A new Arrow type on read:** map it in `AvroReadSchema.ToArrowType`, give `NativeColumnBuilder.Create` a builder
  if the layout is new, add a decoder case in `AvroDecoder.Compile`, a fixture row, and (if the engine cannot import
  it) a rewrite in `PolarsArrowCompat`.
* **A new type on write:** a case in `AvroWriteSchema.MapType` and in `AvroGivenSchema`, an encoder (pin buffers in
  `Bind`; override `EncodeRange` if it can appear as list items), a `SameEncoding` case if parameters change the
  encoding, a round trip in `AvroWriteTests.Wide`, a lossy-value case in `LossyValues`.
* **A new resolution rule:** a case in `AvroResolver.Context.Resolve` (checks at open) and, if values convert, a
  decoder; mirror it in `AvroGivenSchema` for writing.
* **A new codec:** a record in `CompressionType.cs` implementing the format's marker interface, an `AvroCodec`
  subclass, a name in `AvroCodec.ForName`.
* **A new Excel container:** a `WorkbookSource` and a `SheetSource` producing `RowBuffer`s (cell
  types, number-format kinds, strings inline or through `ISharedStrings`); detection in `ExcelWorkbook`; everything from
  the header on is shared.
* **A new format:** a folder beside `Avro/`, its own codec marker interface, the Sazanami native builders and buffers.
