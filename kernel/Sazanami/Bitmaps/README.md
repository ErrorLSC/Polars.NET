# Kaminari.Sazanami.Bitmaps

Sets of row numbers as roaring bitmaps in native memory, read and written in the portable 64-bit serialization that
Delta and Iceberg deletion vectors wrap in their own framing. Look here before writing a row set, a deletion-vector
codec or a selection mask of your own.

## Which one to use

| You need | Use |
|---|---|
| A set of row numbers (non-negative 64-bit) from rows in ascending order | `RoaringBitmap64.FromSorted` |
| The same from rows in any order, repeats allowed | `RoaringBitmap64.FromRows` / `RoaringBitmap64.Builder` (`Add`, `AddRange`, `Build`) |
| An empty set | `RoaringBitmap64.Empty()` |
| Whether a row is in the set; how many rows | `Contains` / `Cardinality`, `IsEmpty` |
| The rows themselves, or as ranges | `CopyTo` / `Ranges` (maximal `(Start, Count)` ranges, ascending) |
| A selection mask over a slice of rows (a deletion vector's kept rows) | `FillMask(firstRow, count, mask, complement)` |
| Union, intersection, difference | `Union` / `Intersect` / `Except` |
| Whether two sets hold the same rows; a copy | `SetEquals` / `Clone` |
| The portable 64-bit format (CRoaring's `roaring64_bitmap_portable_serialize`) | `Serialize` (`SerializedSize`) / `Deserialize` |

## RoaringBitmap64

* **Containers.** The rows sharing their high 48 bits form a container, held as a sorted array of 16-bit values, a
  65536-bit bitset or a list of runs, whichever the portable writers would choose. So `Serialize` writes containers as
  they are, and two equal sets serialize to the same bytes.
* **Immutable.** `Union`, `Intersect`, `Except` and `Clone` return a new bitmap; concurrent reads are safe.
* **Native memory.** Every bitmap holds `NativeArray<T>`s from `NativeMemoryPool`: whoever gets one (built,
  deserialized, combined, cloned) disposes it. A disposed bitmap refuses queries.
* **`FillMask`** writes 64-bit words, least significant bit first (bit `i` is row `firstRow + i`): set for the rows in
  the set, or, with `complement`, for the rows not in it. Bits past `count` in the last word are cleared; words after it
  are left alone.
* **`Deserialize(data, out bytesRead)`** reads from the start of `data`, which may go on past the bitmap; damaged or
  truncated bytes are an `InvalidDataException`.
* **`Builder`** collects rows in native memory and sorts and deduplicates them in `Build()`; it is empty after, ready
  for the next set. Not thread-safe; dispose it.
