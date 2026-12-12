# Kaminari.Seseragi.Files.Orc (writing)

ORC files written from Apache Arrow record batches, as ORC Java lays them out, for Iceberg tables stored in ORC. Every
type here is internal: Seseragi.Lakehouse writes ORC data and position delete files through the ORC file format of the
package's dataset writing (`OrcFileFormat`, [Datasets](../Datasets/README.md)); there is no public ORC writer. The types
live in the namespace `Kaminari.Seseragi.Files.Orc`, beside the reader's.

## Which one to use

| You need | Use |
|---|---|
| A file written from record batches | `OrcWriter` (`Create`, `Write`, `FlushStripe`, `Complete`, `Abort`) with `OrcWriteOptions` |
| What the file holds once written (rows, stripes, each column's statistics and bytes, NaN counts and ranges of floats, the types) | `OrcWriteResult` (Iceberg's metrics are made from it) |
| The ORC types of an Arrow schema, or the columns an `orc.bloom.filter.columns` value names | `OrcWriteSchema` (`Of`, `ColumnsNamed`) |
| A value no ORC reader would read back as given | `OrcValueException` (an `ArgumentException` naming the column, the value and why) |

## The file

* **Layout.** ORC 0.12: the magic, stripes (each its row indexes and Bloom filters, then its data streams, then its
  footer), the stripes' statistics, the footer (types with their attributes, stripes, user metadata, the file's
  statistics, the row index stride, the calendar), the postscript and its length. The writer names itself with id 404
  (registered with no one: ORC's readers take an unknown writer as a newer one) and version 6, its software
  `Kaminari.Seseragi <version>`; the calendar is Julian and Gregorian, as Iceberg's proleptic days are read.
* **Types** (`OrcWriteSchema`): the root is a struct of the schema's fields. Booleans, 8- to 64-bit integers, floats
  and doubles as themselves; strings (any layout, dictionaries of them) as STRING; binaries (fixed size too,
  and dictionaries of binaries) as BINARY; dates as DATE; timestamps without a zone as TIMESTAMP (written as UTC: stripe footers
  then name UTC), with one as TIMESTAMP_INSTANT; times of day as LONG microseconds; Decimal128 as DECIMAL; lists, maps
  and structs as themselves. A field's metadata entries `ORC:attribute:<name>` become its type's attributes (Iceberg's
  `iceberg.id`, `iceberg.required`, …). Other types are refused, naming the column.
* **Encodings.** Run-length encoding version 2 for integers, lengths, dates, timestamps and decimal scales, its runs
  chosen as ORC Java chooses them (its speed strategy: widths aligned); byte and boolean runs; floats and doubles as
  their bits; decimals as zigzag varints of their unscaled values. Strings are dictionary-encoded where a stripe's
  distinct values are at most 0.8 of its values, judged at the stripe's first row group end (each stripe on its own,
  where ORC Java decides once per file), else written directly.
* **Nulls.** A column's PRESENT stream is written only in stripes where one of its slots is null; until the first null
  its bits are counted, not written. A struct's fields, a list's items and a map's keys and values are written for the
  slots whose parents have a value. A row is null by its array's validity: a dictionary's values hold no nulls (as
  Polars exports them).
* **Statistics** as ORC Java's writer gathers them: values and nulls, the bytes each column's streams take; integers'
  bounds and sum (none once it overflows); doubles' bounds as Java compares them and their sum; strings' bounds in UTF-8
  byte order (past 1024 bytes kept as a cut lower or upper bound) and summed lengths; booleans' trues; decimals' bounds
  and sum as text (the sum as HiveDecimal adds); dates' days; timestamps' milliseconds with the nanoseconds below them;
  lists' and maps' entries per value. A stripe's statistics are its row groups' merged, the file's its stripes'.
  `OrcWriteResult` adds what the file does not keep and Iceberg's metrics need: NaN counts and the range of the other
  values of float and double columns.
* **Row index and Bloom filters.** Each column gets a row index (`RowIndexStride` rows to a group, 10000 by default; 0
  writes none): per group, where it starts in each of the column's streams, as ORC Java records the positions, and its
  statistics. Columns named in `BloomFilterColumns` (ORC Java's `orc.bloom.filter.columns` rules, `*` for all) get a
  BLOOM_FILTER_UTF8 filter per group, sized for the stride at `BloomFilterFpp`, values hashed as ORC Java hashes them.
* **Stripes and chunks.** A stripe is written out when its streams reach about `StripeBytes` (64 MiB), checked between
  segments of at most 8192 rows that end at row group ends; `FlushStripe` ends one at once. With a codec, each stream
  is cut into chunks of `CompressionBlockSize` (256 KiB) behind 3-byte headers, a chunk that does not shrink stored as
  it is; a chunk is compressed when bytes come after it, as ORC Java spills them, so a position at a chunk's end is that
  chunk's. zlib (the default), Zstandard, Snappy and LZ4 through Sazanami's codecs; LZO is refused. With
  `CompressionStrategy.Compression`, zlib compresses the data, dictionary and Bloom filter streams and the metadata at
  its default level, the others at its fastest; with `Speed` (the default) all at its fastest.

## Threads

* **One file, its columns side by side.** With `MaxDegreeOfParallelism` above 1, the top-level columns of each segment
  (of enough values) are written side by side on Sazanami's `WorkGroup` (helpers of the pool, the caller the rest), and
  so are the ends of row groups and stripes; each such column has its own run scratch (`OrcCompressor.Twin`).
* **Chunks compressed apart.** With a codec, the chunks cut are compressed by helpers while the columns go on
  (`OrcChunkPipeline`: a few per thread wait at most, the thread cutting one more compresses the oldest). A stream's
  length counts a chunk being compressed as it would be stored at most: the stripe's size is checked on that bound, and
  exactly, every chunk done, only once the bound reaches `StripeBytes`; positions in chunks being compressed name the
  chunk and are resolved when the stripe ends.
* **The same bytes.** Written on one thread or many, the file is byte for byte the same.

## Refusals

* `NotSupportedException`: a type ORC does not hold, or LZO.
* `OrcValueException`: a time of day finer than microseconds (ORC times keep microseconds); a timestamp of the last
  second before 1970 whose fraction reaches a millisecond (ORC stores it so that every reader, ORC Java's and ORC
  C++'s too, reads it a second late); a map entry that is null.

## The files

| File | What it holds |
|---|---|
| `OrcWriter.cs` | `OrcWriter`: segments of rows, row groups, stripes cut by size, the stripe's streams (indexes first), its footer and statistics, the file's metadata, footer and postscript; columns written side by side |
| `OrcWriteOptions.cs` | `OrcWriteOptions`, `OrcCompressionStrategy`, `OrcWriteResult` |
| `OrcWriteSchema.cs` | `OrcWriteSchema` (the type tree of an Arrow schema, `ColumnsNamed`), `OrcWriteNode` |
| `OrcColumnWriters.cs` | `OrcColumnWriter` (PRESENT, groups and their statistics, row index positions, Bloom filters, the stripe's streams) and a writer per type: boolean, byte, integer (dates, times), float, string (dictionary or direct), binary, timestamp, decimal, struct, list, map |
| `OrcRleWriters.cs` | `ByteRleWriter`, `BooleanRleWriter`, `IntegerRleV2Writer` (runs chosen as ORC Java's; positions for the row index) |
| `OrcStatisticsBuilder.cs` | `OrcStatisticsBuilder`: a column's statistics over a group, stripe or file, merged as ORC Java merges them, written as `ColumnStatistics` |
| `OrcRowIndex.cs` | `OrcRowIndex`: a column's positions and statistics per group over a stripe, its `RowIndex` message |
| `OrcOutStream.cs` | `OrcOutStream` (a stream's bytes, cut into chunks, positions), `OrcCompressor` (the codec, levels per stream kind, run scratch) |
| `OrcChunkPipeline.cs` | `OrcChunkPipeline` (chunks compressed off the threads writing the columns), `OrcChunk` |
| `OrcValueException.cs` | `OrcValueException` |
