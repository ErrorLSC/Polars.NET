# Kaminari.Sazanami.Ordering

The order of Arrow values and what is built on it: checking that rows follow a sort order (across batches), images of
values that sort as the values do, range boundaries and clustering keys (Z-order, Hilbert), and the sorts that put rows
or hashes in order without comparisons. Look here before writing a comparer of Arrow values, an "is this sorted"
check, a sampler of range boundaries or a counting sort of your own.

## Which one to use

| You need | Use |
|---|---|
| Whether a type has an order here | `ArrowOrder.CanOrder` |
| How two rows compare by several keys (direction, where nulls go) | `ArrowOrder.Compare` with `OrderColumn`s and `SortKey`s |
| The first row of a batch that breaks a sort order | `ArrowOrder.FirstOutOfOrder` |
| The same across batch after batch (a writer checking its declared sorting columns) | `OrderCheck` (`Check`, `Restart`) → `OrderBreak` |
| A key nested in structs of a column | `OrderColumn(column, fields)`; its type: `ArrowOrder.KeyType` |
| A value of a key as text, for a message | `ArrowOrder.Format` |
| Order-preserving 64-bit images of a column's values (radix sorts, space-filling curves) | `OrderedPrefix.Write`, `PrefixOptions` (`CanImage`) |
| Range boundaries of a column from a sample, and every value's range id | `RangeBoundaries` (`FromSample`, `Assign`, `RangeCount`) |
| Z-order keys of rows from their range ids | `ClusteringKeys.ZOrderKeys` |
| Liquid clustering: Hilbert keys, bucket boundaries from a sample, each row's bucket | `ClusteringKeys.HilbertKeys` / `BucketBoundaries` / `Buckets` / `Bucket` |
| A range id spread over a number of bits; the bits a range id takes | `ClusteringKeys.Scaled` / `BitsFor` |
| The order of rows by several keys, or its first rows, by several threads | `RowSort.Order` |
| Rows ordered by a column of lists, maps or structs | `Grouping/NestedKeys.Encoded` gives binaries that sort as the values do: a key for `RowSort` |
| A bound for the first rows of a sort that several threads look for | `FirstImages`, over the numbers `OrderedPrefix.Write` gives a block's values (`Value`: back) |
| Rows in partitions, each in an order of its own, and where partitions and tied rows begin | `RowSort.Partition` (read through `Windowing.RowPartitions`) |
| Rows put in group order from dense group ids (stable, no comparisons) | `CountingSort.Permutation` |
| 64-bit hashes sorted and deduplicated by buckets of their top 16 bits | `HashKeys` (`Bucket`, `SortDistinct`) |

## The natural order

`ArrowOrder` and `OrderCheck` compare values in one order (`RangeBoundaries` too, for the types it takes):

* numbers by value; NaN above every number and equal to itself; -0.0 equal to 0.0;
* unsigned integers unsigned; decimals by value (one scale per column);
* dates, times, timestamps and durations by their stored count (one unit per column);
* booleans false first;
* strings and binaries by their bytes, unsigned (code point order for UTF-8);
* dictionary-encoded values by the values their indices name.

Rows are read by the addresses of a column's buffers where those are known for as long as the column is used
(`ArrowOrder.Columns`, internal): native memory as it is, other memory through the `Arrow/Interop/Pins` the caller gives and
keeps; validity, whole numbers, 32 and 64 bit floats and views are read so, with the row and every view checked against
its buffer. Without an address (managed memory and no pins, a validity shorter than its rows) and for the other kinds a row
is read through its array, to the same result.

A `SortKey(Descending, NullsFirst)` gives each key its direction and where its nulls go. A row is null at a nested key
(`OrderColumn.Fields`: the child index at each struct level) when the field or a struct above it is null.

## Checking an order

* **`ArrowOrder.FirstOutOfOrder(keys, order, start, count, out key)`** returns the first row of the range that sorts
  before the row above it, or -1; ties are in order. It throws `NotSupportedException` for a key without an order.
* **`OrderCheck`** keeps the last row checked (each key's value as bytes in native memory) to compare the next batch's
  first row with. `Check(keys, start, count, out OrderBreak broken)` returns false at the first break; `OrderBreak`
  holds the row (counted from the first row checked), the key, and both values as text. Rows after a break are not
  checked. `Restart()` starts over without comparing with what came before; `Dispose()` frees the kept values.

## Images and clustering

* **`OrderedPrefix.Write(column, images, options)`** writes one image per value: when a value sorts before another,
  its image is not above the other's (as unsigned numbers). Equal values, and strings sharing their first eight bytes,
  share an image. Nulls take `PrefixOptions.NullImage`. `PrefixOptions.Natural` follows the natural order; the other
  settings (`EqualZeros`, `TrueImage`, `WholeCharacters`, `Unit`) reproduce other systems' encodings, such as Iceberg's
  Z-order bytes.
* **`RangeBoundaries.FromSample(sample, maxRanges)`** cuts a sample into at most `maxRanges` ranges of about equal row
  counts. `Assign` gives any value of the column its range id: equal values share a range, nulls take range 0 with
  the smallest values.
* **`ClusteringKeys`** makes Spark's multi-dimensional clustering keys from range ids, one `RangeBoundaries` per
  column. `ZOrderKeys` scales each column's ids to one width (`Scaled`, so a column of few ranges still takes the
  whole width) and interleaves them into byte keys (a `FixedSizeBinaryArray`) that rows sort by. `HilbertKeys` places
  the ids on a Hilbert curve, a noise byte below (at most 56 bits of ids in all), and `Buckets` assigns rows to
  buckets by key range.

## Rows in order

* **`RowSort.Order(keys, orders, rows, order, threads)`** writes the numbers of the rows in order, ties as they came; as many
  as there are places, the first ones. It says when they came in order. Keys become numbers of the bits they need and are packed into 64; a radix sort of those does the
  work, in parts cut by sampled bounds where there are many rows. Bits that are the same in all values of a key take no room (digits as text: 4 of each 8), and values
  that are few, though many rows have them, become their ranks where they are long strings or leave no room for the next key. Values are compared only among rows whose numbers are equal and do not
  say all, from the first key on that is not all in them. A key that is not all in its number ends the packing: one behind it would be looked at too early.
* **`RowSort.Partition(keys, partitionBy, orders, rows, order, breaks, threads)`** needs no order of the partitions, only that their rows
  come together: where the first `partitionBy` keys do not go into the number whole, or leave no room for those behind them,
  they are replaced by dense ids, unless most rows seem to have a partition of their own. Many partitions of like size go into parts by a hash, few or uneven ones by the bounds. What begins at each place is read off the sorted numbers.

## Counting sorts

* **`CountingSort.Permutation(groups, starts, permutation)`** puts rows in group order: `permutation` receives row
  numbers (group 0's first, each group's in their order), `starts` where each group starts (group count + 1 entries).
  It returns true when the rows were in group order already (the permutation is then the identity, and the gather can
  be skipped). The caller owns every buffer; nothing is allocated.
* **`HashKeys`** scatters hashes into `HashKeys.Buckets` buckets by their top 16 bits, then sorts and deduplicates
  ranges of buckets independently (side by side if the caller wishes); read bucket by bucket, the distinct keys come
  in ascending order.
