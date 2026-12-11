# Kaminari.Sazanami.Rows

Sets of row numbers, as readers select rows and pruning keeps them: row groups, pages and stripes that survive a
predicate, deletion vectors, position deletes, a row limit. Look here before writing a list of row ranges, or set
operations over one, of your own.

## Which one to use

| You need | Use |
|---|---|
| Rows as half-open ranges, built from ranges in any order (overlapping or touching ones merged) | `RowRanges.Of` |
| Rows from a list of row numbers (any order, repeats allowed) | `RowRanges.FromIndices` |
| Rows from the set bits of an LSB-first bitmap (Arrow's layout), numbered from a first row | `RowRanges.FromBits` |
| Every row of `[0, count)`, or none | `RowRanges.All` / `RowRanges.Empty` |
| Union, intersection, difference, complement | `Union` / `Intersect` / `Except` / `Complement(count)` |
| The rows inside a window, renumbered from 0 (a row group's share of a file's selection) | `Slice(start, count)` |
| Where a window's rows of the set start and end, or whether it holds any, without copying them | `Bounds(start, count)` |
| How many rows of the set a window holds, without copying them | `CountWithin(start, count)` |
| A window's rows of the set as bits of a mask (a reader's rows selected among those it decoded), without copying them | `ToMask(start, count, mask, at)` |
| The first n rows of a set (a limit) | `Take(rows)` |
| The blocks of n rows of a window that hold a row of the set (the row groups a reader decodes for a selection) | `Blocks(start, count, size)` |

## RowRanges

`RowRanges` is a set of row numbers as sorted, disjoint, non-adjacent ranges; a range `(Start, Count)` covers
`[Start, Start + Count)`.

* **Immutable.** Every operation returns a set and leaves its operands as they were; a set can be shared between
  threads.
* **Normalized.** Ranges are always sorted, merged where they overlap or touch, and empty ones dropped, so two sets of
  the same rows are equal (`Equals`, `GetHashCode`) and enumerate the same ranges.
* **Set operations merge in one pass** over both operands.
* **Reading it:** it is an `IReadOnlyList<(long Start, long Count)>` of its ranges in order; `Count` is the number of
  ranges, `RowCount` the number of rows, `End` the row after the last one (0 when empty), `IsEmpty`, and
  `Contains(row)` (a binary search).
* **Complement** takes the row count of the whole: `Complement(count)` is the rows of `[0, count)` not in the set.
  A deletion vector becomes the rows to read as `RowRanges.FromIndices(deleted).Complement(rowCount)`.
* **Refusals:** negative row numbers, negative counts and ranges ending past `long.MaxValue` throw
  `ArgumentOutOfRangeException`; a bitmap shorter than its bit count throws `ArgumentException`.
* `ToString()` writes the set as `{0..9, 15, 20..29}`.
