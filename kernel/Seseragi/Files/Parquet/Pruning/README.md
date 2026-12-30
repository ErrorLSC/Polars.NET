# Kaminari.Seseragi.Files.Parquet.Pruning

Parquet's side of pruning by statistics (the filter compiler and its outcomes are
[Files/Pruning](../../Pruning/README.md)'s, shared by every format): a file's columns as the compiler names them, the
statistics of row groups (then their Bloom filters) and of pages (column indexes) as units, and which footer
statistics a leaf's bounds may be read from, and their fold into a file's (Delta's file statistics and Iceberg's data
file metrics share it). Also here: the row orders a footer declares and proves. Internal.

## Which one to use

| You need | Use |
|---|---|
| A file's columns for the filter compiler | `new ParquetPruneColumns(tree, options)` (each leaf read as `LeafTypes` maps it with the reader's options); `ParquetPruneColumns.Column` for one leaf |
| A row group as a unit | `RowGroupStatistics` (with its Bloom filters when loaded) |
| Which footer statistics a leaf's bounds may be read from | `FooterBounds` (`Typed`, `Legacy`, `Pick`) |
| A leaf's statistics in a file, folded from its chunks | `LeafBoundsFold` (bounds as `BoundBytes`, in the leaf's `BoundOrder`) |
| The rows of a row group its pages' column indexes keep | `PagePruning.Keep` |
| The order a row group declares, by leaf path | `SortOrders.Declared` |
| The order the footer proves for the whole file | `SortOrders.Proven` (`ParquetMetadata.FileOrder`) |
| Whether one file's rows come behind another's on a key | `SortOrders.Between` |

## Statistics rules

A leaf under a repeated field, or of a type whose bounds are not modelled (INT96 and 12-byte timestamps, intervals,
binaries), holds nothing the filter tests. As pyarrow and Arrow C++ read them (probed): with column orders, only
`min_value` / `max_value`, and only under an order that fits the type (`TYPE_DEFINED_ORDER`, or
`IEEE_754_TOTAL_ORDER` for floating leaves); without, only the deprecated `min` / `max` of signed fixed-width
physical types (`FooterBounds`). A leaf whose value count is not the row group's rows
has no statistics; null counts and NaN counts that are absent or out of range are not believed (never assumed 0);
min above max is damage and assumes nothing. A page's `null_pages` flag is believed only where its null count agrees
(parquet-mr 1.13 files written without statistics mark every page all-null). Bloom filters answer equality with a
literal, by the XXH64 hash of the PLAIN bytes a value equal to it is stored as (both zeros for a floating zero).

## A file's statistics

A leaf's bounds over a file's row groups (`LeafBoundsFold`): the least minimum and greatest maximum of its chunks in
the order of its physical type and annotation (`BoundOrder`: integers signed or unsigned, floats by value with -0
below +0, decimals in bytes as big-endian two's complement of any length, other bytes unsigned; INT96 and INTERVAL
none). A chunk of nulls only, of nulls and NaN when its NaN count is given, or of no values changes no bound; one
with values but no usable bound (none trusted, another width, NaN) leaves the file without it. The null count is
unknown once a chunk gives none. Bounds stay where they are: arrays of a parsed footer, or ranges of its Thrift bytes.

## Pages

The row group is cut wherever a tested leaf with a usable column index starts a page; on each cut every such leaf is
one page, whose bounds and null counts stand for the rows of the cut, and the other leaves stand by their row group's
statistics. Cuts whose outcomes lack true are not read.

## Declared and proven orders

A row group's `sorting_columns` name column chunks by ordinal; a declaration naming no leaf, a repeated leaf or one
leaf twice reads as none. The footer proves the whole file sorted by a declared prefix when every row group holding
rows declares the same keys and, at each boundary between row groups, the first key's bounds (and null counts, where
the key puts its nulls) are in order: strictly everywhere for the whole declaration, else for the first key alone.
A file this library wrote sorted throughout says so itself (`Writing/FileOrderMark`) and needs no such proof. The mark
is believed only in the file it was written for (its `created_by` and its number of rows): pyarrow carries a file's
metadata into the files written of its rows, in whatever order they are then.

## The files

| File | What it holds |
|---|---|
| `ParquetPruneColumns.cs` | `ParquetPruneColumns`, `FooterBounds`, `RowGroupStatistics` |
| `FooterBoundsFold.cs` | `BoundBytes`, `BoundOrder`, `LeafBoundsFold` |
| `PagePruning.cs` | `PagePruning` |
| `SortOrders.cs` | `SortOrders` |
