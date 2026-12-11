# Kaminari.Seseragi.Files.Parquet.Pruning

Parquet's side of pruning by statistics (the filter compiler and its outcomes are
[Files/Pruning](../../Pruning/README.md)'s, shared by every format): a file's columns as the compiler names them, the
statistics of row groups (then their Bloom filters) and of pages (column indexes) as units, and which footer
statistics a leaf's bounds may be read from. Also here: the row orders a footer declares and proves. Internal.

## Which one to use

| You need | Use |
|---|---|
| A file's columns for the filter compiler | `new ParquetPruneColumns(tree, options)` (each leaf read as `LeafTypes` maps it with the reader's options); `ParquetPruneColumns.Column` for one leaf |
| A row group as a unit | `RowGroupStatistics` (with its Bloom filters when loaded) |
| Which footer statistics a leaf's bounds may be read from | `FooterBounds` (`Typed`, `Legacy`) |
| The rows of a row group its pages' column indexes keep | `PagePruning.Keep` |
| The order a row group declares, by leaf path | `SortOrders.Declared` |
| The order the footer proves for the whole file | `SortOrders.Proven` (`ParquetMetadata.FileOrder`) |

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

## Pages

The row group is cut wherever a tested leaf with a usable column index starts a page; on each cut every such leaf is
one page, whose bounds and null counts stand for the rows of the cut, and the other leaves stand by their row group's
statistics. Cuts whose outcomes lack true are not read.

## Declared and proven orders

A row group's `sorting_columns` name column chunks by ordinal; a declaration naming no leaf, a repeated leaf or one
leaf twice reads as none. The footer proves the whole file sorted by a declared prefix when every row group holding
rows declares the same keys and, at each boundary between row groups, the first key's bounds (and null counts, where
the key puts its nulls) are in order: strictly everywhere for the whole declaration, else for the first key alone.

## The files

| File | What it holds |
|---|---|
| `ParquetPruneColumns.cs` | `ParquetPruneColumns`, `FooterBounds`, `RowGroupStatistics` |
| `PagePruning.cs` | `PagePruning` |
| `SortOrders.cs` | `SortOrders` |
