# Kaminari.Seseragi.Files.Parquet.Reading

The decoding half of the Parquet reader: the pages of one column chunk walked, their levels and values decoded into
native Arrow column builders, nested columns put together from their levels, variants put back together, and the
declared row orders checked. `ParquetReader` in the parent folder plans the read (row groups, row ranges, the filter)
and drives the decodes of one row group's columns, side by side or in slices of rows; everything here is internal.

## Which one to use

| You need | Use |
|---|---|
| The pages of a column chunk, decompressed, checked, decrypted | `PageReader` (`TryNext`; from memory, from fetched pieces, or from a local file through a window) |
| A chunk's pages read by its offset index, pages without a wanted row passed over unread | `PageReader.UseIndex`, then `TrySkipByIndex` |
| A run of a chunk's pages only (a slice of the row group's rows) | `PageReader.UseSlice` with the chunk's `ChunkPages` |
| Where a chunk's data pages start and which rows they hold | `ChunkPages` (`ChunkPages.FromIndex`, `PageReader.WalkDataPages`, or `NestedPageWalk` for a nested chunk without an index) |
| Pages decompressed ahead of their decode by helper threads | `PageReader.UseReadAhead` |
| The reader of a leaf for its value kind | `LeafReaders.Create` (a `DictionaryOutputLeafReader` for a filter's string column read as a dictionary) |
| Records read into the leaf's builder, or skipped | `LeafReader.Read` / `Skip`, after `Configure` and (once per batch) `Reserve`; `Finish` at the row group's end |
| Only the rows a filter keeps appended | `LeafReader.Keep` (flat leaves whose `CanKeep` is true) |
| A nested column put together from its leaves | `NestedAssembler.CreateBuilder`, then `Assemble` per batch |
| One dictionary page loaded once for all the slices of a chunk | `SharedDictionary`, given to each slice's reader by `ReadsSlice` |
| PLAIN fixed-width values converted to an Arrow type (checked) | an `IValueConverter<T>` (`SameBits`, `NarrowInt32`, `IntegerDecimal` / `IntegerDecimal64`, `FixedBytesDecimal64` / `128` / `256`, `Int96Timestamp`, `WideTimestamp`, `IntervalValue`) |
| A big-endian two's complement decimal checked against its precision | `Decimals.ToInt64` / `ToInt128` / `ToInt256`, `Decimals.LongBound` for 64-bit values |
| A VARIANT group's layout checked, its fields taken out, its values put back together | `VariantReads` (`Check`, `CheckArrow`, `Extractions`, `Finish`) |
| The keys of a declared row order checked while reading | `SortingChecks.Plan`, then a `RowGroupOrderCheck` per row group |

## Pages

* **Where the bytes come from.** A chunk in memory (a source that lives in memory, or a file's mapping) is sliced; a
  chunk fetched in pieces (only the pages holding wanted rows, from a store) reads from its pieces, and a page outside
  them is an error; a local file is read through a window of about a megabyte that the pages reuse, each byte read
  once (a body with room for the next page's header). A header is parsed from its first 64 KiB, then from more for
  headers with large statistics.
* **Checks.** Sizes against the header and the rest of the chunk, the CRC when asked, a page read by the offset index
  against the index (its size and rows). A data page v2's levels are never compressed; its values are unless the page
  says otherwise or holds none.
* **Encryption.** Each header and page is a module of its own; the first header of a chunk is tried as the dictionary
  page's (the AAD tells them apart), the others as data pages of the next ordinal.
* **Reading ahead.** A chunk read whole and in order may have its next pages (up to four) read, checked, decrypted and
  decompressed by helper threads while the column decodes the page before. A page is queued only while a thread is
  free, no column decode of the read waits for one, and the read's pages ahead hold less than their budget (128 KiB
  per thread across the read); a helper takes its thread when it starts. When none could be queued the reader reads
  the next page itself. A failure surfaces at the page it concerns, as reading in order would report it.
* **Page tables for slices.** A flat chunk's data pages are found from their headers alone, a value per row; a
  nested chunk's from its offset index, else from each page's repetition levels (`NestedPageWalk`: pages counted side
  by side, each page's levels decompressed from the start of its body alone). A nested page may start inside a record
  (pyarrow before 23 writes such pages): the page table says so, and the slice starting there passes over the record's
  end first.

## Leaves

* **Levels.** RLE (a data page v1's after a 4-byte length) or the deprecated BIT_PACKED, checked against their maximum.
  A flat optional leaf keeps its definition levels as validity bits. A record starts at repetition level 0: records are
  counted with vector compares, and read or skipped from anywhere in a page.
* **Slots.** Entries at the leaf's slot level or deeper are slots of its array, those at the maximum valid; a
  fixed-size list holds placeholders for its null and empty lists; a map key may not be null.
* **Values.** PLAIN, dictionary indices (decoded as they are read, not a page at once, and checked against the
  dictionary; those skipped are only counted; one dictionary page per chunk), RLE booleans; DELTA_BINARY_PACKED, the
  delta byte arrays and BYTE_STREAM_SPLIT are turned into PLAIN layout when the page is entered (string kinds take the
  delta byte arrays as data with starts and lengths instead).
  Values the Arrow type cannot hold exactly (a narrowed integer out of range, a decimal wider than its precision, a
  timestamp beyond 64 bits) are errors. STRING values are checked to be UTF-8, at once when a region is ASCII.
* **Skipping.** Pages wholly inside a skip are passed over by their headers (a flat page holds a value per row, a
  nested v2 page counts its rows) or by the offset index, their bodies never read.
* **Rows kept.** A flat leaf told which rows a filter keeps appends those only: dictionary indices, byte arrays or
  fixed-width values compacted by the mask (values not kept are not looked at).
* **Strings.** Views by default: a dictionary-encoded page costs a 16-byte copy per value, the dictionary's long
  values added to each batch as one buffer. A column the file's Arrow schema marks as a dictionary gets one per batch,
  of the distinct values in first-seen order.

## Nested columns and variants

Each struct, list and map takes its slots, validity and list lengths from the levels of its first leaf (branch-free
loops); the other leaves must agree, which is checked once a batch is assembled, as is a fixed-size list's length. A
variant is read as its Parquet fields and put back together after export (Sazanami `VariantShredding.UnshredValues`)
into `struct<metadata, value>`; a field taken out by `ParquetReadOptions.VariantFields` reads only the leaves its path
needs (Sazanami `VariantGet`).

## Declared row orders

With `ParquetReadOptions.VerifySortingColumns`, each row group's `sorting_columns` are checked row by row as its
batches are read, up to the first key whose values cannot be checked (repeated, INT96, an interval, a chunk not
readable). Key columns the selection lacks are read as hidden columns and dropped from the batches. A row out of order
is a `ParquetFormatException` naming the row, the key and the order declared. A row group's rows are checked whole
before the first of them is given.

What such a read proves of a whole dataset's rows is `ParquetDataset.CheckedOrder` (internal, for an engine that
leaves a sort out by it): of one file whose columns are its own, the keys of the footer's proven order
(`ParquetMetadata.FileOrder`) that are columns themselves and that the check reads in every row group, up to one that
a partition column of its name stands in for. Of several files (up to 64: every footer is read for it), the leading keys
that is so of in each, where the files, as they are listed, follow each other by their statistics on the first key as row
groups do (`SortOrders.Between`; where two tie, that key alone), or by all keys where they tell their first and last rows (`Writing/FileOrderMark`); files are not listed anew for it. Such a read checks those
keys alone (`SortingKeysVerified`), not what a file declares behind them.

## The files

| File | What it holds |
|---|---|
| `PageReader.cs` | `PageReader`, `Page` (a page, decompressed), `IPageMemory` |
| `ChunkPages.cs` | `ChunkPages` (a chunk's data pages: where, how large, the rows starting in each) |
| `NestedPageWalk.cs` | `NestedPageWalk` (a nested chunk's records per page, from its repetition levels) |
| `LeafReader.cs` | `LeafReader` (pages, levels, records, slots, rows kept; the value kinds below decode the values) |
| `LeafReaders.cs` | `LeafReaders` (`Create`, PLAIN byte array parsing, UTF-8 checks), the kinds: `FixedLeafReader<T, TConvert>`, `BooleanLeafReader`, `BinaryLeafReader`, `BinaryViewLeafReader`, `DictionaryOutputLeafReader`, `FixedBinaryLeafReader`, `ByteArrayDecimalLeafReader<T>`, `NullLeafReader`; `PlainScratch` |
| `ValueConverters.cs` | `IValueConverter<T>` and the converters, `Decimals` |
| `DictionaryEntries.cs` | `DictionaryEntries` (a dictionary page as a kind loads it): `DictionaryValues<T>`, `ByteArrayEntries`, `ViewEntries` |
| `SharedDictionary.cs` | `SharedDictionary` |
| `NestedAssembler.cs` | `NestedAssembler` |
| `VariantReads.cs` | `VariantReads` |
| `SortingChecks.cs` | `SortingChecks`, `RowGroupOrder`, `RowGroupOrderCheck` |
