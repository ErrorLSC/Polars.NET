# Kaminari.Seseragi.Files.Parquet.Writing

The encoding half of the Parquet writer: the Arrow schema mapped to a Parquet schema, each leaf with the source of its
values and the order of its statistics; nested rows shredded into levels; each leaf column's pages gathered, judged
for a dictionary, bounded, encoded and compressed; Bloom filters; the footer and page indexes kept as Thrift bytes
until the file ends. `ParquetWriter` in the parent folder owns the row groups (segments and runs of rows, row groups
sealed or encoded side by side, their layout in order, the bytes written behind) and `ParquetWriter<T>` the typed
rows; everything here is internal.

## Which one to use

| You need | Use |
|---|---|
| The Parquet schema of an Arrow schema and its leaf columns | `WriteSchema.Plan` (a `ColumnPlan` per leaf: its top-level field, path, shredding steps and `LeafPlan`) |
| Which `ParquetWriteOptions.Columns` entry applies to a leaf, and whether the leaf can take it | `ColumnSettings.Resolve`; `ColumnSettings.Takes` (encodings by physical type) |
| The page options every column writer of a file shares | `PageSettings` (with the file's `WorkBudget`, the page group pages are compressed in, the `PageJobPool`) |
| A leaf column of a row group written | `LeafPlan.CreateWriter`, a `ColumnWriter`: `Write` (flat rows, or shredded levels), `Finish` (a `FinishedChunk`), `Reset` for the next row group, `Trim` between row groups |
| Rows of a nested column as levels and positions of the values present | `Shredder.Shred` (`Validate` refuses nulls in non-nullable nodes first) |
| At most how much rows add to a chunk, before they are encoded | `ColumnGrowth.Measure`, then `ColumnWriter.GrowthBound` |
| The order the row groups declare (`sorting_columns`) and the columns that check it | `SortingKeys.Of` |
| What a file says of the order of all its rows, with its first and last row's keys (written for the engine's sorted queries), and when it is believed | `FileOrderMark`, `RowEdges` |
| A variant column's layout and rows checked | `VariantColumns.CheckLayout`, `VariantColumns.CheckRows` |
| A chunk's Bloom filter | `BloomBuilder` (`Add` a value's PLAIN bytes, `Finish`) |
| String and binary bounds cut short | `BoundTruncation` |
| The footer and page indexes laid out as row groups close | `FooterBuilder` |
| Arrow values as the writer reads them (nulls in dictionary values, raw fixed-width bytes, indices) | `ArrowValues` |

## The schema

* **Groups.** A struct becomes a group (one without fields is refused), a list of any layout (list, large, fixed size,
  view, large view) a three-level LIST group (`list` / `element`), a map a MAP group (`key_value` / `key`, required,
  and `value`); a list of key/value structs named in `ParquetWriteOptions.MapColumns` is written as a map too. A
  dictionary of nested values and a run-end encoded array take their values' type, their rows remapped while
  shredding. Unions are refused. Field ids come from `PARQUET:field_id`; levels deeper than 255 are refused when the
  plan is made, before any writer exists.
* **Leaves.** Each Arrow type maps to a physical type, its annotations (logical and converted types) and a value
  source: values taken as they are (read straight from the array where no conversion is
  needed), narrowed or widened, rescaled (timestamps to `TimestampUnit`, times of day to `TimeOfDayUnit`, dates of
  milliseconds to days, INT96), or made into bytes (decimals wider than 18 digits as big-endian two's complement of
  the fewest bytes their precision needs, intervals, half floats). A value the stored type cannot hold exactly is
  refused with `NotSupportedException`, checked on valid rows only. A dictionary column is written by its values: the
  column writer converts each dictionary once and gathers the rows' values by index; an entry the stored type cannot
  hold is refused only where a row holds it.
* **Annotated types.** A 16-byte fixed binary tagged `arrow.uuid` (or below a variant's typed values) is UUID; a
  decimal(38, 0) marked as a 128-bit integer (Sazanami `WideIntegers`) refuses values beyond 38 digits; a binary
  tagged `geoarrow.wkb` is GEOMETRY, or GEOGRAPHY when its metadata names edges, with its CRS; a struct tagged
  `arrow.parquet.variant` is a VARIANT group whose layout is checked as the Variant shredding specification asks of
  writers, and whose rows are checked by putting them together.

## Shredding

`Shredder` turns rows of a nested column into the definition and repetition levels of one leaf and the positions of
its values present (Dremel). Children are taken from their parents' raw array data (a parent's offset applies to
them; a parent's null hides what its children hold). Lists of offsets or of a fixed size, structs and the leaf are
walked step by step for all rows at once, with fast paths for a list of plain values and for structs down to a plain
leaf (validity read a word at a time); list views, dictionaries of nested values and run-end encoding are walked row
by row. Where the values present lie together, only the first position is given. A null where the schema says
non-nullable is refused; the walk that checks it runs only when a non-nullable node's array holds a null at all.

## Column writers

* **Pages.** Rows go to the open page until it holds `DataPageRows` rows or `DataPageBytes` bytes of plain values
  (checked every 1024 rows, or every few thousand levels of whole rows: a nested page closes only between rows).
  Levels are kept a byte each and encoded as RLE / bit-packed runs when the page closes (format 1: after a 4-byte
  length; format 2: uncompressed ahead of the values). A flat optional column reads its validity a word at a time.
* **Dictionaries.** The first page holding values judges the dictionary for the whole chunk: mapped in steps, it is
  dropped as soon as the dictionary and its indices stop being smaller than the plain values (for fixed-width values
  under a codec, smaller than three quarters of them). A dictionary that outgrows `DictionaryPageBytes` ends at the
  next page. Pages without the dictionary are written in the column's fallback encoding (PLAIN, or the encoding
  `ParquetColumnOptions.Encoding` names). Booleans are never dictionary-encoded.
* **A page's way.** A closed page's values are taken (`PageValues`) and prepared on any thread (mapped to a dictionary
  of their own, bounds gathered: `PagePreparation`); the column writer then lays pages out in order (the dictionary
  judged, or the page's merged into the chunk's in order of first appearance, so the indices are those one thread
  mapping every value would give; its encoding and bounds; its header fields) and queues each to be encoded and
  compressed by whichever thread of the budget is free first (`PageJob`, an item of the page group), a few pages in
  flight per column. A page with nothing to prepare, and the chunk's last, are laid out and encoded at once from the
  open page. Bytes are the same whichever thread did what.
* **Finishing a chunk.** The last page, then the dictionary page (PLAIN), compressed and checksummed; the encodings
  and encoding statistics, the chunk statistics, the column index, the size statistics and the Bloom filter. The
  chunk then owns its pages, its dictionary page, its column index and its filter (`FinishedChunk`), and the writer
  is ready for the next row group (`Reset`). `Trim` gives the writer's scratch memory back between row groups.
* **Sizes.** `BufferedBytes` is the chunk so far, its pages as compressed (it waits for pages in flight) and the open
  page and dictionary as plainly encoded; `BufferedBytesBound` is at least as large without waiting (pages in flight
  at their largest compressed size). `GrowthBound` is what rows of known values,
  levels and plain bytes may add at most, whatever happens to the pages meanwhile: the parent ends a run of segments
  encoded side by side where the row group's bound could reach `RowGroupBytes`, so row groups end where one thread
  checking after every segment ends them.

## Statistics, indexes and filters

* **Bounds.** By the type's order: signed and unsigned integers, floats (NaN counted apart and kept out of the bounds;
  a chunk holding a NaN gets no bounds; zero bounds signed -0 / +0), half floats likewise, decimals in fixed bytes as
  big-endian two's complement, strings and binary bytewise; INT96, intervals and geometries get no min / max. The
  deprecated min / max are written beside the new ones for signed integers (not decimals), floats and booleans.
  String and binary bounds longer than `StatisticsTruncateLength` are cut (the upper bound rounded up, on a UTF-8
  character boundary for strings; none when no shorter bound exists) and marked inexact. Geometries and geographies
  get geospatial statistics (Sazanami `GeoBoundsBuilder` / `GeographyBoundsBuilder`).
* **Page indexes.** Each page's bounds and null count go to a native arena as the page is laid out; the column index
  (with its boundary order and, with size statistics, the level histograms that say more than the null counts) is
  written from it when the chunk finishes, and left out when a page holds a NaN, values without an order, or a bound
  that cannot be cut short. The offset index is written as the chunk is laid out in the file.
* **Size statistics.** The unencoded bytes of byte-array values, and the repetition and definition level histograms
  where they say more than the null count.
* **Bloom filters.** Each value's PLAIN bytes (byte arrays without their length) are hashed with XXH64 as they enter a
  page. The distinct hashes are counted in a table while they are few, then appended and sorted and deduplicated by
  buckets at the chunk's end (Sazanami `HashKeys`); the split-block filter is sized for them (at most
  `DistinctValues`, cut to `MaxBytes`), filled in parts by the threads the budget lends.
* **Encryption.** An encrypted column's pages are sealed as they are compressed (each body and header a module, named
  by the row group the writer fills, the column and the page), its dictionary page, its indexes and its Bloom filter
  (written by the parent) too.

## The footer

`FooterBuilder` keeps each chunk's metadata as Thrift bytes in native memory from the moment its row group is laid
out (the fields before and after the Bloom filter's, which are known only when the filters are written), with its
page indexes; the footer is written from them once the file ends, together with the row groups' sizes, the declared
order and the key-value metadata. In an encrypted file a chunk's metadata is kept in plain under an encrypted footer,
sealed into `encrypted_column_metadata` with its column's key, or without statistics in a plaintext footer.

## The files

| File | What it holds |
|---|---|
| `WriteSchema.cs` | `WriteSchema` (the plan, value sources, decimal and time conversions), `ArrowValues`, `LeafPlan`, `ColumnPlan`, `Int96` |
| `Shredding.cs` | `Shredder` and its steps: `StructStep`, `ListStep` (`ListLayout`), `RemapStep`, `LeafStep` |
| `ColumnGrowth.cs` | `ColumnGrowth` |
| `ColumnSettings.cs` | `ColumnSettings` |
| `ColumnWriter.cs` | `ColumnWriter`, `PageSettings`, `FinishedChunk`, `PageRecord` |
| `TypedColumnWriters.cs` | `FixedColumnWriter<T, TOrder>` and the orders (`SignedOrder<T>`, `UnsignedOrder32` / `64`, `FloatOrder`, `DoubleOrder`, `NoOrder<T>`), `BytesColumnWriter` (`BytesOrder`, `GeoColumn`, `ByteBounds`), `BooleanColumnWriter`, `BoundTruncation` |
| `PageValues.cs` | `PageValues`, `PagePreparation` |
| `PageJobs.cs` | `PageJob`, `PageJobPool`, `ParquetPageTiming` |
| `BloomBuilder.cs` | `BloomBuilder` |
| `FooterBuilder.cs` | `FooterBuilder` |
| `SortingKeys.cs` | `SortingKeys` |
| `FileOrderMark.cs` | `FileOrderMark`, `RowEdges` |
| `VariantColumns.cs` | `VariantColumns` |
