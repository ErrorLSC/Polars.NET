# Kaminari.Sazanami.Arrow.Ipc

The Arrow IPC codec, short of I/O: FlatBuffer metadata read and written, message framing, record batch bodies decoded
into arrays over native memory and encoded from Apache.Arrow arrays, compression and dictionaries. Seseragi's IPC
reader and writer (`Seseragi/Files/Ipc`) do the I/O over it, and the Parquet writer and reader keep `ARROW:schema`
with it. Look here before writing a FlatBuffer parser, an IPC message or a body layout of your own.

## Which one to use

| You need | Use |
|---|---|
| A FlatBuffer read with every position checked against the buffer | `FlatBufferTable` (`Root`, `TryTable`, `Vector`, `TableAt`, `String`) |
| A FlatBuffer written front to back into native memory | `FlatBufferWriter` (`Table` with `FlatBufferField`s, `Patch`, `Root`) |
| Message and footer metadata parsed | `IpcMetadata` (`ParseMessage`, `ParseFooter`): `IpcMessage`, `IpcSchema`, `IpcField`, `IpcRecordBatch`, `IpcDictionaryBatch`, `IpcFooter` |
| Schema, record batch, dictionary batch and footer metadata written | `IpcMetadataWriter` (`Schema`, `SchemaMessage`, `RecordBatchMessage`, `DictionaryBatchMessage`, `Footer`) |
| Message prefixes, the file magic, the body ranges a projection needs, columns selected, a batch assembled | `IpcFraming` (`MetadataLength`, `HasContinuation`, `FileMagic`, `Ranges`, `Select`, `Project`, `DictionaryIds`, `Assemble`) |
| A message body in native memory, its buffers handed out decompressed | `IpcBody` (`Prepare`, `Slice`) over `IpcBodyMemory` |
| A record batch's arrays decoded | `IpcBatchDecoder` (`Plan`, `Decode`, `Empty`, `Prefix`), into `IpcArray` |
| The structural checks of decoded data | `IpcValidation` |
| The dictionaries of a stream or file by id | `IpcDictionaries` (`Get`, `Set`, `Append`, `Snapshot`) |
| Batches turned into messages to write | `IpcMessageEncoder` (`SchemaMessage`, `Batch`, `Prepare`), giving `IpcOutgoingMessage` (`Compress`, `CompressAll`, `Frame`, `StreamBody`) |
| Arrays into the nodes and buffers of a body, compressed and laid out | `IpcBatchEncoder` (`Encode`, `Compress`, `Layout`) into `IpcEncodedBody` |
| A body's buffers handed over one by one as their compression finishes | `IpcBodyStream` (`Ready`, `Release`) |
| A schema as one IPC message (Parquet's `ARROW:schema`) | `IpcSchemaMessage` (`Write`, `TryRead`) |
| The format's small records and enums | `IpcMetadataVersion`, `IpcMessageKind`, `IpcCompression`, `IpcFieldNode`, `IpcBuffer`, `IpcBlock` (a footer block), `IpcBodySegment` (a body range in memory), `IpcConversion` |
| A streamed body's buffer as written | `IpcStreamedBuffer` (its `IpcPiece`, and `IpcChunkPiece`s in `IpcChunk`s), with `IpcBodyStream.Lz4FrameHeader` / `Lz4FrameEnd` around a split LZ4 buffer |

## Reading

A batch is read in these steps (Seseragi's readers run them):

1. `IpcFraming.MetadataLength` reads a message prefix (the continuation marker and a length, or the length alone
   before Arrow 0.15; a zero length ends a stream), then `IpcMetadata.ParseMessage` its FlatBuffer.
2. `IpcBatchDecoder.Plan` names the buffers the selected top-level fields need; `IpcFraming.Ranges` joins them into
   the body ranges to read.
3. The ranges are read into an `IpcBodyMemory` (or a range of a `MappedFile` is held), and `IpcBody.Prepare`
   decompresses the needed buffers of a large compressed batch side by side.
4. `IpcBatchDecoder.Decode` makes the selected fields' arrays (the others are walked past, their buffers untouched);
   `IpcFraming.Assemble` makes the record batch.

Rules the reader keeps:

* **Damage never reads outside a buffer.** Every FlatBuffer position is checked (`FlatBufferTable`), and so are
  metadata versions, types, units, widths, little-endian data and nesting depth. Damaged metadata or invalid data
  throws `InvalidDataException`; a forged length is refused before anything is allocated for it.
* **Arrays are checked before they are handed out** (`IpcValidation`): buffer sizes against lengths, null counts against
  validity bitmaps, offsets, views, list views, union type ids, run ends, dictionary indices. Values themselves are not
  (decimal precision, date64 whole days); UTF-8 only when asked.
* **Buffers** are used in place when stored uncompressed and 8-byte aligned, copied when not aligned, and decompressed
  (LZ4 frame, Zstandard) into memory of their own. A buffer over 2 GiB is not supported.
* **128-bit integers**, which dataframe engines write as an Arrow `Int` of 128 bits, are read by their `IpcConversion`:
  signed as `decimal128(38, 0)`, unsigned widened to `decimal256(39, 0)`. `IpcSchemaMessage.TryRead` reads such a
  schema as absent, as it does a damaged one.
* A key that repeats in a schema's or a field's custom metadata takes its last value (Apache.Arrow's schemas and
  fields hold metadata as a dictionary).

## Memory and dictionaries

* **`IpcBodyMemory`** is a `NativeMemoryOwner` (see `../Interop/README.md`): the pool blocks of one message's body,
  copies and decompressed buffers, or a file mapping released when it is freed. Whoever makes it calls `Sealed()` once
  the batch's arrays are made (in a `finally`); from then on only the references taken on it keep it.
* **`IpcArray`** keeps a decoded array as native slices (`IpcSlice`: an owner, a pointer, a length), which take no
  reference themselves. `ToArrayData` makes Apache.Arrow array data, any number of times, each buffer of it taking a
  reference on its owner until disposed. `Hold` / `Unhold` take and drop a reference per slice, for an array kept
  between batches (a dictionary).
* **`IpcDictionaries`**: a dictionary batch replaces the dictionary of its id (`Set`) or, as a delta, appends to it
  (`Append`); each holds its memory until replaced or disposed. `Get` reads an undefined dictionary as empty for a
  column whose values are all null. Not thread-safe: `Snapshot` gives a set of its own to a batch decoded on another
  thread while later dictionary batches change the original.

## Writing

* **`IpcMessageEncoder(schema, compression, level, parallelism, fileFormat)`** holds the schema in its IPC form
  (`IpcMetadataWriter.Schema`: extension types as their storage with the `ARROW:extension:*` keys, dictionary-encoded
  fields numbered in pre-order). Not thread-safe; compression runs in parallel inside one batch.
* **`Batch`** gives a batch's messages compressed and framed: the dictionary batches it needs, then the record batch.
  The caller disposes them once written. **`Prepare`** gives them before compression, for writers that compress
  elsewhere: `Compress` on any thread (several messages at once), then `Frame` in order, where each is written.
* **Dictionaries are kept as last written**: a dictionary the same as before writes nothing, one longer with the same
  first values writes a delta, any other a replacement, which the file format refuses (`InvalidOperationException`).
* **Arrays are read where they are**: a slice is written as its own rows (offsets rebased, bitmaps shifted, run ends
  cut); other buffers are pinned in the caller's arrays until the body is disposed, or copied into the body (`detach`)
  so that the arrays may go first.
* **Compression** writes each buffer's uncompressed length first, or -1 and the bytes as they are when compressing does
  not make them smaller; empty buffers stay empty. The bytes are the same whatever the number of threads.
* **Layout**: every buffer 64-byte aligned (`IpcBatchEncoder.Alignment`); `IpcMessageEncoder.Frame` writes the
  continuation marker, the length and the metadata padded so that the body starts at a multiple of 64 from where the
  writing began. Metadata version V5, little-endian.
* **`StreamBody`** (a compressed record batch, called before `Compress`) hands the buffers over through an
  `IpcBodyStream` as their compression finishes, for a writer that writes the body before its metadata:
  `Placeholder` is metadata of the same length, written first and overwritten once the message is framed. The writer
  takes each buffer (`Ready`), writes it and lets its memory go (`Release`).
