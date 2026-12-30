# Kaminari.Seseragi.Files.Ipc

Arrow IPC data (the file format: `.arrow`, Feather v2; the stream format: `.arrows`) read as Apache Arrow record
batches in native memory or the file's mapping, written from them, read and written as rows of a type, and read and
written as datasets of many files. Arrow's own layout throughout: Apache.Arrow's IPC classes are not used. The codec
under it (FlatBuffer metadata, framing, the decoder and its checks, the encoder, compression, dictionaries) is
Sazanami's [`Arrow/Ipc`](../../../Sazanami/Arrow/Ipc/README.md); this folder does the I/O, the parallelism and the API.
Polars.NET.Core spools the sources of its managed scans through it.

The public types live in `Kaminari.Seseragi.Files.Ipc`, those of the datasets too.

## Which one to use

| You need | Use |
|---|---|
| The schema, metadata and batches of a file or of stream-format data, from a path, a stream, memory or an `IRandomAccess` source (an object in a store), read at offsets | `IpcFile` (`Open` / `OpenAsync`; `Schema`, `FileMetadata`, `IsStream`, `BatchCount`, `ReadBatch`, `GetBatchMetadata`) |
| Its batches read in order (selected columns, rows, filters, a row index, side by side), or one at random | `IpcFile.OpenReader` → `IpcReader` (`ReadBatches` / `ReadBatchesAsync`, `ReadBatch`, `ReadArrowStream`) with `IpcReadOptions` |
| A stream read forward from any `Stream` (a pipe, a socket) | `IpcStreamReader` (`Open` / `OpenAsync`; `ReadNext`, `ReadBatches`, `SchemaMessageMetadata`, `BatchMetadata`) |
| The rows as a type | `IpcReader<T>` (`IpcFile.OpenReader<T>(where)`), `IpcFile.ReadList<T>` / `ReadListAsync<T>` (a path), `IpcStreamReader<T>` (a stream, read once) |
| Record batches written as the file or the stream format to a path, a stream or an `IBufferWriter<byte>` | `IpcWriter` (`Create`, `Write` / `WriteAsync`, `Complete`, `Abort`; in one call `IpcWriter.Write` / `WriteAsync`) with `IpcWriteOptions` (`IpcFormat`, compression, ownership) |
| Rows of a type written | `IpcWriter<T>`, or in one call `IpcWriter.WriteRows<T>` / `WriteRowsAsync<T>` |
| Many files (paths, directories, globs, a list known beforehand; a store) read as one table, Hive partitions | `IpcDataset` (`Open`, `OpenReader`, `OpenReader<T>`, `ReadList<T>`) with `IpcDatasetOptions` → `IpcDatasetReader` / `IpcDatasetReader<T>` |
| Batches or rows written as a dataset of files, partitioned | `IpcDatasetWriter` / `IpcDatasetWriter<T>` with `IpcWriteOptions` and `DatasetWriteOptions`; in one call `IpcDatasetWriter.Write` / `WriteRows<T>` |
| What went wrong | `IpcFormatException` (data that is not Arrow IPC, damaged or invalid, or a feature not read) |

## Files and stream-format data

* **Inputs.** A path (its batches read through a mapping unless `MemoryMap` is `Off`), a stream (a seekable one read
  at offsets, another first copied into native memory; never mapped), bytes in memory (batches copied out: they never
  point into it) or any `IRandomAccess` source (the caller keeps it).
* **The file format.** The footer is read and checked on open: every block must lie inside the data. Only the footer
  locates messages: the stream after the magic is never parsed (Polars writes its schema message there without a
  prefix). Locally the start is checked for the magic too; on a store the tail is read first, the footer most often
  in the same request.
* **Stream-format data opens alike** (`IsStream`; told apart by its content, not its extension): its schema message
  is read on open, its other messages scanned as far as reading needs them (their prefixes and metadata, bodies passed
  over by their length; in place in memory, through the mapping of a file opened by path, else a stretch at a time),
  the whole stream when `BatchCount` is asked. Its batches are then read at offsets as a file's, each with the
  dictionaries the stream sent before it (replacements and deltas). A missing end-of-stream marker ends it; a damaged
  message, or data ending inside one, is an error once reading reaches it, after the batches before it.
* **What is read.** Metadata V4 (unions with their old validity buffer, refused when it holds nulls) and V5; the
  pre-0.15 framing (no continuation marker); every type of the columnar format: null, booleans, integers, floats (half
  to double), decimals of 32 to 256 bits, dates, times, timestamps (with zones), durations, the three interval kinds,
  binaries and strings plain, large and as views (any number of variadic buffers), fixed-size binary, lists, large
  lists, list views, large list views, fixed-size lists, structs, maps, sparse and dense unions, run-end encoding,
  dictionaries of every index type (a dictionary a stream sends after an all-null batch reads as empty), extension types
  (as their storage, the extension kept in the field metadata). Polars' Int128 / UInt128 read as `decimal128(38, 0)` /
  `decimal256(39, 0)`. Bodies compressed with LZ4 frames (linked or independent blocks, checksums verified) or
  Zstandard, buffers stored raw or empty without a length. Apache.Arrow names map fields canonically (`entries`, `key`,
  `value`).
* **Refused by name:** Feather v1, data that is neither format; what the codec refuses (big-endian data, metadata before
  V4, tensor messages, buffers over 2 GiB, types Apache.Arrow cannot hold: a struct without fields, fixed-size binary of
  width 0). Damaged or invalid data fails with `IpcFormatException`.

## Reading

* **What is read.** `Columns` selects top-level columns: the buffers of the others are never read, decompressed or
  checked (small gaps between the needed buffers are read rather than skipped). `MaxRows` cuts the rows. Every array
  is checked before it is handed out (Sazanami's `IpcValidation`); `ValidateUtf8` checks strings too (off by default,
  as pyarrow and Polars read).
* **Mapping** (`MemoryMap`, `IpcMemoryMap`: `Auto` by default, as `On` today). A local file opened by path is read
  through its mapping: messages are parsed in it, uncompressed batches point into it, compressed ones are decompressed
  out of it. The mapping lives as long as a batch does; a file truncated meanwhile ends the process, hence `Off` for
  files that may change.
* **Dictionaries.** A file's are read with the first batch, in footer order (deltas appended; a second non-delta
  dictionary of an id is refused, as the format says), only those the columns read reach. A stream's are applied in
  order as far as each batch needs; the dictionaries of the batches delivered are let go as a read goes on (a batch
  read at random before them starts the stream's dictionaries again).
* **Side by side** (`MaxDegreeOfParallelism`, all cores by default). `ReadBatches` reads and decodes batches ahead of
  the consumer in a window bounded by their body sizes (a stream-format file scanned as far as the window reaches), the
  batches delivered in order; a consumer that stops early frees what was decoded ahead. The compressed buffers of a
  large batch are decompressed side by side.
* **Row filters** (`Filter` in Samidare's IR, with `FilterRows`). IPC data has no statistics to skip batches by:
  without `FilterRows` the filter does nothing. Within each batch the columns the filter reads are decoded first (read
  even when not selected), the other selected columns only when it keeps a row, then filtered (Sazanami's
  `ArrowFilter`); batches keeping no row are passed over, `MaxRows` counts the rows delivered. `FiltersExactly` tells
  whether every conjunct was evaluated. When a conjunct is evaluated, list-view, union and run-end encoded columns
  cannot be selected (refused on open); a filter only such columns reach evaluates nothing.
* **Tests of rows** (`RowTests`, internal: Sazanami's `IRowTest`) are asked beside the filter, of the rows it keeps, by whoever
  knows rows that no one needs (a join, of its keys): their columns are decoded after the filter's, and the others only when
  a row of the batch is left. None is asked where every selected column is the filter's or a test's, of a column not
  selected, or where a selected column cannot be filtered.
* **Row index** (`RowIndexColumn`): an Int64 column put first, numbering every row in the order of the data before any
  filter (a batch read alone numbered after the batches before it).

## Streams

`IpcStreamReader` reads the stream format forward from any `Stream`, sync or async: the schema first, then dictionary
batches (replacements and deltas, applied from the next batch) and record batches, until the end-of-stream marker or
the end of the data. The buffers of unselected columns are skipped (seeked past, or read through a small scratch); a
forged length allocates no more than twice what the stream holds. Above one thread the stream is read ahead (messages in
order, dictionary batches applied there), each record batch decoded against a snapshot of the dictionaries. Begun by a
blocking read, on a dedicated thread (Sazanami's `DedicatedThreads`) reading the stream blocking, the batches decoded
as work items (by a helper of the pool when one is free, else by the consumer when it reaches the batch: a blocking
read never waits for the pool); begun by an asynchronous read, by a task reading the stream asynchronously, the
batches decoded by tasks of the pool. A batch is delivered
as soon as it is decoded, so the stream's position runs ahead of the batches delivered. Disposing cancels the read
ahead and waits for it a short while (a read that blocks finishes in the background, then frees what was read ahead).

## Typed rows

`IpcReader<T>`, `IpcStreamReader<T>`, `IpcWriter<T>` and the datasets' typed reader and writer map members by name over
Sazanami's `ArrowRowMapper<T>` / `ArrowRowBuilder<T>`, as Parquet's typed API does (`DataFrame.From<T>`'s layout).

* Reading takes the columns the members map (a stream's chosen once its schema is read). A `where` predicate is
  translated by Samidare and evaluated by the reader within each batch (`FilterRows`); conjuncts it cannot evaluate run
  on the rows as the client evaluation policy allows. Batches are turned into rows on several threads, the rows
  delivered in order. A stream's rows can be read once.
* Writing gathers rows into record batches in native memory (an array's or a list's batches made in parallel), handed
  to an `IpcWriter` that owns them; the output depends on the rows alone. A row the layout refuses aborts the output; a
  failed one-call write to a path deletes the file.

## Writing

* **Formats and outputs.** The file format (default) or the stream format (`IpcFormat`), to a path, a stream or an
  `IBufferWriter<byte>` (a pipe is flushed as it fills and left uncompleted), sync or async. Nothing is written before
  the first batch or `Complete`; disposing completes unless the writer was aborted or failed, and
  closes the stream unless `leaveOpen` (the one-call writes never close it). A one-call
  write to a path that fails deletes the file.
* **What is written.** Metadata V5, little-endian; schema, field, message (`Write(batch, metadata)`) and footer
  (`IpcWriteOptions.Metadata`) metadata; extension types as their storage with the `ARROW:extension:*` keys. Buffers 64-byte
  aligned. A batch that does not match the schema is refused before anything of it is written.
* **Arrays are written from where they are.** A slice as its own rows (offsets rebased, bitmaps shifted, run ends cut;
  string and list views of a slice write only what they use).
* **Dictionaries.** Each written with the first batch that uses it (after the dictionaries its values use), then
  compared with the last one written: the same is not written again, one whose first values are the last one's goes as
  a delta, another is a replacement in the stream format and refused in the file format.
* **Compression** (`NoCompression` by default, `Lz4FrameCompression`, `ZstandardCompression(level)`): each buffer on its
  own, in units compressed on up to `MaxDegreeOfParallelism` threads, the bytes the same for any number of threads; a
  buffer that does not shrink is stored as it is. A batch is compressed before `Write` returns and written while the
  next is compressed (a failure of the output then surfaces from the next call); on a seekable output a large batch is
  written buffer by buffer as they are compressed, its metadata written over a placeholder once known.
* **Ownership** (`BatchOwnership`, shared with Parquet's writer). `Caller` by default: a batch may be disposed once
  `Write` returns. `Writer`: the writer takes every batch, returns once it is checked and its dictionaries settled,
  compresses several side by side within a byte budget and writes them in order, disposing each once written (also on
  failure, abort or dispose). The bytes are the same either way.

## What it builds on

* **Sazanami** — `Arrow/Ipc` (the codec: `IpcMetadata`, `IpcFraming`, `IpcBody`, `IpcBatchDecoder`, `IpcValidation`,
  `IpcDictionaries`, `IpcMessageEncoder`, `IpcBatchEncoder`, `IpcBodyStream`, `IpcMetadataWriter`), `Compression` (LZ4
  frames, Zstandard), `Buffers` (`NativeMemoryPool`, `NativeByteBuffer`, `MappedFile`, `PointerMemory`),
  `Arrow/Compute` (`ArrowFilter`, `ArrowBatches`, `ArrowProjection`, `RowNumbers`, `ArrowWidening`, `DictionaryUnifier`),
  `Arrow/TypeSystem` (`ArrowTypes`), `Filters` (`Masks`), `Concurrency` (`OrderedWindow`, `OrderedUnits`, `WorkGroup`,
  `DedicatedThreads`, `DualMode`), `Data/Building` (`ArrowRowBuilder<T>`).
* **Files** — `IO`: sources (`IRandomAccess`, `RandomAccessSource`, `ILocalSource`, `NativeCopy`), outputs
  (`OverwrittenFile`, `BufferWriterStream`). The package root: `BatchOwnership`, typed rows (`TypedRows`, `TypedPlan`,
  `RowBatcher`, `IBatchSink`). `Datasets`: file listing, partitions, shapes, kept footers and dataset writing.

## The files

| File | What it holds |
|---|---|
| `IpcFile.cs` | `IpcFile`: opening (format detection, the footer read and checked, or a stream's scan begun; kept footers and scans for datasets), schema and metadata, batch blocks, row counts |
| `IpcStreamScan.cs` | The scan of stream-format data read at offsets: messages found as readers need them (record batches with their rows and the dictionary batches before each), published as found; a whole scan kept as bytes |
| `IpcIO.cs` | Messages and bodies read at offsets (the needed ranges into native memory, or the mapping), dictionary batches applied, buffer plans, row counts and custom metadata; what both stream readers refuse; errors as `IpcFormatException` |
| `IpcReader.cs` | `IpcReader`: batches read in order, at random, or side by side ahead of the consumer; a file's dictionaries, a stream's applied batch by batch with snapshots; the row index; the split into requests and decoding that datasets use |
| `IpcDecoding.cs` | What a reader decodes from each batch: the selection, the row filter and the row tests (their columns first, the others when a row is left), the dictionaries reached, the row index put first; shared by both readers, immutable |
| `IpcStreamReader.cs` | `IpcStreamReader`: the stream format read forward from a `Stream`; above one thread, the read ahead on a thread of its own and the decodes as work items |
| `IpcReadOptions.cs` | `IpcReadOptions` and `IpcMemoryMap` |
| `IpcReaderOfT.cs`, `IpcStreamReaderOfT.cs` | `IpcReader<T>` and `IpcStreamReader<T>`: typed rows over `TypedRows` |
| `IpcWriter.cs` | `IpcWriter`: messages written with their bodies' padding, write-behind and batches the writer owns (work items for blocking calls, tasks for asynchronous ones), streamed bodies, the footer; the one-call `Write` and `WriteRows` families |
| `IpcWriteOptions.cs` | `IpcWriteOptions` and `IpcFormat` |
| `IpcWriterOfT.cs` | `IpcWriter<T>`: typed rows over `RowBatcher`, handed to the writer it owns |
| `IpcFormatException.cs` | The exception |

## The folders

| Folder | What it holds |
|---|---|
| [Datasets](Datasets/README.md) | Datasets of IPC files: opened, united, read side by side, written partitioned |
