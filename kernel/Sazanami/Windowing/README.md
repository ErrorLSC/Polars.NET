# Kaminari.Sazanami.Windowing

Values that a row gets from other rows of its partition: aggregates over all of them or up to the row, ranks, shifts.
The rows never move: a permutation says how they lie in their partitions, and every value is written at its row's own
place. Look here before walking sorted rows partition by partition.

## Which one to use

| You need | Use |
|---|---|
| Rows in partitions, each in an order of its own: which row is at each place, where partitions and runs of tied rows (peers) begin | `RowPartitions.Of`; the other way around: `Reversed` |
| An aggregate of the whole partition, of the rows up to each one, or up to the last one tied with it (`WindowSpan`) | `WindowFolds.Run` with an `IFold` |
| Sums, means, extremes, counts; the first or last row, that of the least or greatest string | `IntegerSum`, `RealSum`, `DecimalSum`, `Extreme`, `ValueCount`, `RowOf`, `TextExtreme` |
| Ranks, row numbers, sizes of frames; which row is some places before | `WindowRanks` |
| The results read as column blocks | `WindowColumn`: `ValuesColumn` (values), `RowsColumn` (another row's value, by its number), `GroupsColumn` (a value of each group) |

## Rules

* **Partitions are equal keys as grouping has them** (null equals null, NaN equals NaN, -0.0 equals 0.0); rows tied in
  the order stay as they came.
* **Partitions may be of any size.** Threads take runs of a constant number of places. A partition that goes on
  over several is added up in pieces first, whose states are put together in order (`IFold.Merge`: the rows of `next`
  come behind), so that a total is known before it is written and a running value begins with what came before. Tied rows are
  never cut apart where they share a value: a run of them longer than a piece is one thread's.
* **What is told from the partition's end** (a frame from the row to the end, a cumulative function the other way) is a run from the start of the
  `Reversed` partitions; the first row is the last one there.
* **A value of another row is a row number** (-1: null), whatever the type: strings are not copied, and the reader takes
  the values block by block.
* **Rows are written in any order by several threads**: whether a value is there is a byte per row, made bits as it is read.
