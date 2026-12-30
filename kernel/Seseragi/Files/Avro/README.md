# Kaminari.Seseragi.Files.Avro

Avro object container files (specification 1.12) read as Apache Arrow record batches in native memory, written from
them, read and written as rows of a type, and read and written as datasets of many files. The schema model is public:
schemas are parsed, built in code, written back as JSON and mapped to Arrow, Iceberg's field ids included. Values are
decoded straight into Sazanami's native column builders and encoded straight from Arrow buffers; no Avro library is
used. Polars.NET's `ReadAvro`, `ScanAvro`, `WriteAvro*` and `SinkAvro` run on it, and Seseragi.Lakehouse reads and
writes Iceberg's manifests and Avro data files with it.

The public types live in `Kaminari.Seseragi.Files.Avro`, those of the datasets too.

## Which one to use

| You need | Use |
|---|---|
| The batches of a file, from a path, a stream or memory (selected columns, rows, filters, a row index, blocks decoded side by side) | `AvroReader` (`Open` / `OpenAsync`, `ReadBatches` / `ReadBatchesAsync`; `Schema`, `WriterSchema`, `WriterSchemaJson`, `Codec`, `Metadata`) with `AvroReadOptions` |
| The data read as another schema (Avro schema resolution), fields matched by name or by Iceberg field id | `AvroReadOptions.ReaderSchema` with `FieldMatching` (`AvroFieldMatching`) |
| Many small files of one schema (Iceberg manifests) opened without parsing and resolving the schema again | `AvroReadCache` (`AvroReadOptions.Cache`) |
| The rows as a type | `AvroReader<T>` (`Open` / `OpenAsync`), `AvroReader.ReadList<T>` / `ReadListAsync<T>` |
| Record batches written as a file, to a path, a stream or an `IBufferWriter<byte>` | `AvroWriter` (`Create`, `Write` / `WriteAsync`, `Complete`; in one call `AvroWriter.Write` / `WriteAsync`) with `AvroWriteOptions` |
| A file written as exactly a given Avro schema (record names, defaults, field ids, encodings) | `AvroWriteOptions.WriterSchema` with `FieldMatching` |
| Rows of a type written | `AvroWriter<T>`, or in one call `AvroWriter.WriteRows<T>` / `WriteRowsAsync<T>` |
| An Avro schema parsed, built in code, written as JSON, or the Arrow schema it reads as | `AvroSchema` (`Parse`, the factory methods, `ToJson`, `ToArrowSchema`) and its subclasses, `AvroField` (`Required`, `Optional`) |
| Many files (paths, directories, globs, a list known beforehand; a store) read as one table, Hive partitions | `AvroDataset` (`Open`, `OpenReader`, `OpenReader<T>`, `ReadList<T>`) with `AvroDatasetOptions` / `AvroDatasetFile` → `AvroDatasetReader` / `AvroDatasetReader<T>` |
| Batches or rows written as a dataset of files, partitioned | `AvroDatasetWriter` / `AvroDatasetWriter<T>` with `AvroWriteOptions` and `DatasetWriteOptions`; in one call `AvroDatasetWriter.Write` / `WriteRows<T>` |
| What went wrong | `AvroFormatException` (data that is not Avro, damaged, or a value outside its schema), `AvroResolutionException` (a writer schema the reader schema cannot read, or a value it cannot hold) |

## Files

* **Inputs.** A path, a stream read forward from its position (any stream: a pipe or a socket too; disposed with the
  reader unless `LeaveOpen`) or bytes in memory (read in place: the caller keeps them unchanged until the reader is
  disposed), synchronously or asynchronously.
* **The header** is read on open: the magic, the metadata (`Metadata`: every key, `avro.schema` and `avro.codec`
  included) and the sync marker. The writer schema is parsed (`WriterSchema`, `WriterSchemaJson`), or taken from the
  cache.
* **Blocks** are read whole into native memory, their sync marker checked, decompressed and decoded record by record.
  A block whose records leave bytes over, a count or size out of range, or data ending within a block is an error.
* **Codecs** (`Codec`): `null`, `deflate`, `snappy` (its CRC32 checked) and `zstandard`; `bzip2` and `xz` are refused
  by name.
* **What is checked as it is decoded:** strings and map keys are valid UTF-8, union branches and enum indices are in
  range, array and map block counts fit the data left, decimals fit their type. Damaged data fails with
  `AvroFormatException`.

## Reading

* **Batches** of `BatchSize` rows (65,536 by default; the last shorter), backed by native memory the batches own;
  batches do not follow block bounds.
* **What is read.** `Columns` or `ColumnIndices` select top-level columns, delivered in file order: the others are
  passed over without being decoded (an array or map block whose writer recorded its size is passed over whole).
  `MaxRows` stops after that many rows.
* **Side by side** (`MaxDegreeOfParallelism`: 1 by default, -1 for one thread per processor). Above 1, the file is read
  ahead in runs of whole blocks of up to `BatchSize` rows (as many runs as threads), decompressed and decoded side by
  side, each by a decoding context of its own (builders, decoders, codec, buffers) reused across runs, the batches
  delivered in file order; a batch then holds at most `BatchSize` rows (it ends where a run ends). Begun by a blocking
  read, the stream is read ahead on a dedicated thread (Sazanami's `DedicatedThreads`) and each run decoded as a work
  item, by a helper of the pool when one is free, else by the consumer when it reaches the run: a blocking read never
  waits for the pool. Begun by an asynchronous read, the stream is read ahead by a task and the runs decoded by tasks of
  the pool. Disposing stops the read-ahead and frees what it holds (a read that blocks finishes in the background,
  then frees it).
* **Row filters** (`Filter` in Samidare's IR, with `FilterRows`). Avro data has no statistics to skip blocks by:
  without `FilterRows` the filter does nothing. The columns the filter reads are decoded with the selected ones, the
  rows it rules out left out of each batch; `FiltersExactly` tells whether every conjunct was evaluated. `MaxRows` then
  counts the rows delivered.
* **Row index** (`RowIndexColumn`): an Int64 column put first, numbering the rows from 0 in the order of the data,
  before any filter.

## Reader schemas

`ReaderSchema` reads the data as another schema (the specification's schema resolution, with this package's rules):

* **Records** match their fields by name, or by Iceberg field id with `AvroFieldMatching.ByFieldId` (ids only, no
  fallback to names; every reader field needs one); record names are never compared, except to tell the record
  branches of a union apart. Writer-only fields are skipped; a reader field the writer lacks takes its default, and is
  an error without one.
* **Types.** Numbers promote (int → long, float, double; long → float, double; float → double), strings and bytes
  read as each other, decimals widen their precision at an equal scale (across `bytes` and `fixed`). A lossy
  promotion is checked per value: a value it would change fails the read. Two different logical types are refused (an
  instant against a wall-clock time, a `timestamp-*` with `adjust-to-utc: false` counting as a wall-clock time); a
  plain type against a logical one is allowed. Enums remap their symbols (an unknown one takes the reader's default,
  else fails when read); unions resolve branch by branch.
* **The plan** is worked out on open: every schema check happens there, the values a branch or a symbol cannot hold
  fail when read. Subtrees that read alike decode with the reader schema's own decoders.
* `Columns` and `ColumnIndices` then select reader fields; batches have the reader schema's Arrow types.

**The cache** (`AvroReadCache`, an explicit object shared through `AvroReadOptions.Cache`): what opening works out from
a schema (the parsed writer schema, the projection, the Arrow schema, the resolution plan), keyed by the writer
schema's bytes, the reader schema's content, the matching and the projection. Thread-safe, bounded (`Capacity`, the
least recently used dropped), holding no native memory; nothing about a single file (metadata, codec, sync marker) is
kept.

## Writing

* **Outputs.** A path (a failed one-call write deletes the file: Avro has no footer, so a file cut at a block bound
  would read as complete), a stream or an `IBufferWriter<byte>`, sync or async. The header is written with the first
  block, or on completion of an empty file; disposing completes unless the writer was aborted or a write failed (the
  output then stays without its last block) and closes the stream unless `leaveOpen` (the one-call writes never close it).
* **Blocks** close once their encoded rows reach `BlockSize` (1 MiB by default, before compression), compressed by
  `Compression`: `NoCompression` (default), `DeflateCompression(level)`, `SnappyCompression`,
  `ZstandardCompression(level)`. The sync marker is random.
* **The schema** is mapped from the Arrow schema (see the type mapping below; the top-level record named by
  `RecordName` and `RecordNamespace`), or is `WriterSchema` as given: each Avro field takes the column matched by name
  or by field id (`FieldMatching`), a field the batches lack writes its declared default (an error without one), a
  column the schema lacks is an error. Types follow the reading rules in reverse: lossless widening is free, a lossy
  conversion is checked per value, different meanings are refused before anything is written; `[T, "null"]` unions,
  fixed decimals, enums and array-encoded maps are written; general unions are not. `AvroSchema.ToArrowSchema` gives
  the Arrow schema that matches a given schema exactly.
* **Batches** are checked against the writer's Arrow schema (units, zones, decimal parameters, nested fields) before
  any row is encoded. A value Avro cannot hold exactly is refused with `NotSupportedException`, never changed.
* **Metadata**: `Metadata` adds header keys; keys starting with `avro.` are reserved.

## Type mapping

Reading (Avro → Arrow):

* Unions: `["null", T]` → nullable `T`; `[int, long]` → Int64; `[float, double]` → Float64 (each ± null); any other
  union → a struct of nullable `member0..n` (the null branch → a null struct); `["null"]` alone → Null.
* `enum` → Dictionary(Int32, Utf8) of the symbols; `fixed` → FixedSizeBinary; `map` → Map(Utf8 key); an `array` with
  `logicalType: map` over a two-field record (key `T` or `["null", T]`) → Map(key, value), a null key refused; `null` →
  Null; `uuid` → Utf8 (or the fixed(16) bytes); a record without fields → Null (Arrow has no struct of no fields).
* `decimal` → Decimal128 (≤ 38 digits) or Decimal256 (≤ 76), else the raw bytes.
* `duration` → Interval(MonthDayNano).
* `timestamp-*` → Timestamp(unit, "UTC" or the `kaminari.timezone` attribute), without a zone when `adjust-to-utc` is
  `false`; `local-timestamp-*` → Timestamp without a zone; `date`, `time-millis`, `time-micros` → Date32, Time32(ms),
  Time64(us); Spark's intervals (`spark.sql.catalyst.type`) → Duration(us) and Interval(YearMonth).
* A schema whose top level is not a record → one column `value`.
* Ids (`field-id`, `element-id`, `key-id`, `value-id`) → `PARQUET:field_id` field metadata (Sazanami's
  `ArrowFieldIds`) on the field, the list item, the map key and value, only when present.
* Recursive records are refused unless projected away.

Writing (Arrow → Avro, the default mapping): a nullable field → `["null", T]`; narrow integers → `int`, UInt32 and
UInt64 → `long` (UInt64 above Int64.MaxValue refused); Float16 → `float`; Decimal32 to Decimal256 → `bytes` decimal;
Utf8, LargeUtf8, Utf8View → `string`; dictionaries → their values; FixedSizeBinary → `fixed`; lists → `array`; a Map
with string keys → `map`, with other keys → an `array` of key/value records with `logicalType: map`; Struct → a record
named after the field inside the parent's namespace; Date64 → `date` (midnight only); Time → `time-millis` or
`time-micros` (sub-µs refused); a zoned Timestamp → `timestamp-*` (+ `kaminari.timezone` unless UTC); a naive one →
`local-timestamp-*`; Duration → Spark's day-time `long` (sub-µs refused); Interval → `duration` (negative or sub-ms
refused) or Spark's year-month `int`; Arrow field ids → Avro ids. The top-level record is `topLevelRecord` by default;
field names are written as given.

## Typed rows

`AvroReader<T>`, `AvroWriter<T>` and the datasets' typed reader and writer map members by name over Sazanami's
`ArrowRowMapper<T>` / `ArrowRowBuilder<T>`, as the other formats' typed API does (`DataFrame.From<T>`'s layout).

* Reading takes the columns the members map (a column matched ignoring case when none matches exactly), chosen once
  the header is read: the file's columns as a reader schema resolves them. A `where` predicate is translated by
  Samidare and evaluated by the reader as it decodes; conjuncts it cannot evaluate run on the rows as the client
  evaluation policy allows. A file's rows can be read once (it is read front to back).
* Writing gathers rows into record batches of 16 Ki rows in native memory (those of an array or a list on every
  processor), written as `AvroWriter` writes batches; a given `WriterSchema` matches them by name or field id. A failed
  one-call write to a path deletes the file.

## Schemas

* **Parsed** from JSON (`AvroSchema.Parse`, text or UTF-8): named types and namespaces, recursion, logical types (an
  invalid or unknown one falls back to its base type and stays in `Properties`), Spark's interval tags, the
  `kaminari.timezone` attribute. Every attribute the package does not interpret is kept in `Properties` and written
  back; Iceberg's ids and `adjust-to-utc` have typed accessors. Attributes on a reference to a named type or on a
  `{"type": {…}}` wrapper have no node of their own and are dropped. Field names are not validated.
* **Built in code** with factory methods (`AvroSchema.Record`, `Array`, `ArrayMap`, `Map`, `Union`, `Nullable`,
  `TimestampMicros`, `DecimalFixed`, `UuidFixed`, …; `AvroField.Required`, `Optional`), each node validated as built
  (names, logical types, unions, defaults): a built schema parses back to the same model. Built schemas are not
  recursive.
* **Written** as JSON (`ToJson`): a named type in full once, then by its full name; two different types of one name are
  refused.
* **Defaults** are encoded for their type when a field is built or resolved (`bytes` and `fixed` as strings of code
  points 0–255, a union's default by the first branch it matches).

```csharp
AvroRecordSchema dataFile = AvroSchema.Record("r2",
[
    AvroField.Required("file_path", AvroSchema.String, fieldId: 100),
    AvroField.Required("record_count", AvroSchema.Long, fieldId: 103),
    AvroField.Optional("column_sizes",
        AvroSchema.ArrayMap("k117_v118", AvroSchema.Int, AvroSchema.Long, keyId: 117, valueId: 118), fieldId: 108),
    AvroField.Optional("created", AvroSchema.TimestampMicros(adjustToUtc: true), fieldId: 200),
]);

await using var reader = await AvroReader.OpenAsync(path, new()
{
    ReaderSchema = dataFile,
    FieldMatching = AvroFieldMatching.ByFieldId,
    Cache = cache,
});
```

Sazanami's `ArrowRows` reads the batches row by row, by name or by field id.

## What it builds on

* **Sazanami** — `Arrow/Builders` (the native column builders the decoders append to, batches exported without a
  copy), `Buffers` (`NativeByteBuffer`, `NativeByteBufferStream`), `Compression` (`SnappyBlock`, `ZstdBlock`),
  `Encodings` (`Varint`, `ByteHash`), `Kernels` (`PowersOfTen`, `TwosComplement`), `Arrow/TypeSystem` (`ArrowFieldIds`, `ArrowTypes`),
  `Arrow/Compute` (`RowNumbers`, `ArrowFilter`, `ArrowBatches`, `ArrowBytes`), `Rows` (`RowRanges`), `Concurrency`
  (`WorkGroup`, `DedicatedThreads`, `OrderedUnits`, `DualMode`), `Network` (`RequestGate`), `Text` (`Utf8Text`),
  `Data/Building` (`ArrowRowBuilder<T>`).
* **Files** — `IO`: the row filter (`RowFilter`), sources (`IRandomAccess`, `RandomAccessStream`, `MemoryRandomAccess`),
  outputs (`OverwrittenFile`, `BufferWriterStream`), `OwningBatchStream`. The package root: the codec objects (`CompressionType`,
  `IAvroCompression`), typed rows (`TypedRows`, `TypedPlan`, `RowBatcher`, `IBatchSink`). `Datasets`: file listing,
  partitions, shapes, field-id renaming and dataset writing.
* Snappy blocks are compressed with Snappier, deflate blocks by the BCL's `DeflateStream`.

## The files

| File | What it holds |
|---|---|
| `AvroSchema.cs` | The schema model (`AvroSchema` and subclasses, `AvroField`, `AvroType`, `AvroLogicalKind`; internal constructors), the attributes kept as JSON and Iceberg's id attributes (`AvroProperties`), and the parser |
| `AvroSchema.Construction.cs` | The factory methods and their validation (`AvroConstruction`) |
| `AvroSchemaJsonWriter.cs` | Schema to JSON: named types written once, then by full name |
| `AvroDefaults.cs` | A field's JSON `default` encoded as Avro binary for its type (validates defaults, fills fields on read and write) |
| `AvroBinary.cs` | `AvroSpanReader` (bounds-checked reads, varints decoded 8 bytes at a time), `AvroBufferWriter` (a native buffer, varints encoded 8 bytes at a time), `AvroFormatException` |
| `AvroCodecs.cs` | The block codecs: null, deflate, snappy (with its CRC32), zstandard |
| `AvroReadSchema.cs` | Avro → Arrow types and union shapes |
| `AvroDecoders.cs` | Decoders compiled once per schema, appending to native builders (arrays of long, int, float and double without a call per item); skippers for values passed over |
| `AvroResolution.cs` | `AvroFieldMatching`, `AvroResolutionException`; the resolver (`AvroResolver`) and its immutable plan (`ResolvedNode` and subclasses), compiled per decoding context; the decoders resolution adds (promotions, defaults, enum remaps, unions) |
| `AvroReadCache.cs` | `AvroReadCache` and what it keeps (`PreparedRead`) |
| `AvroReader.cs` | `AvroReadOptions` and `AvroReader`: the header, the block loop, batching, projection, the row limit, the read-ahead (a producer reading runs of blocks, their decodes as work items or tasks), the reader schema, the row filter and row index on delivery, options chosen once the header is read (typed readers) |
| `AvroBlockDecoder.cs` | One decoding context (builders, row decoder, record skipper, codec, decompression buffer); runs of records decoded, or counted when no column is |
| `AvroBlocks.cs` | The container's framing and its errors (`AvroContainer`), a file's header (`AvroFileHead`: parsed from the bytes buffered, or read at offsets) and its blocks found front to back in units of whole blocks (`AvroBlockUnits`, `AvroUnit`) |
| `AvroUnitDecoding.cs` | A unit decoded (a run the reader read ahead, a dataset's unit): the records outside the rows kept passed over (blocks holding none not decompressed), rows numbered, the row filter applied |
| `AvroReaderOfT.cs` | `AvroReader<T>`: typed rows over `TypedRows` |
| `AvroWriter.cs` | `AvroWriteOptions` and `AvroWriter`: blocks by size, the header with the first block, failure handling, the one-call `Write` and `WriteRows` families |
| `AvroWriteSchema.cs` | Arrow → Avro mapping and the encoders for it; the per-batch type check (`SameEncoding`) |
| `AvroGivenSchema.cs` | The encoders of a given writer schema: fields matched to columns, defaults, the reading rules in reverse |
| `AvroEncoders.cs` | Encoders over pinned Arrow buffers (`RowEncoder`, one per column, loops for list items) |
| `AvroWriterOfT.cs` | `AvroWriter<T>`: typed rows over `RowBatcher` |

## The folders

| Folder | What it holds |
|---|---|
| [Datasets](Datasets/README.md) | Datasets of Avro files: opened, read side by side, written partitioned |
