# Kaminari.Sazanami.Windowing

Values that a row gets from other rows of its partition: aggregates over all of them, up to the row or over a frame around it, ranks, shifts.
The rows never move: a permutation says how they lie in their partitions, and every value is written at its row's own
place. Look here before walking sorted rows partition by partition.

## Which one to use

| You need | Use |
|---|---|
| Rows in partitions, each in an order of its own: which row is at each place, where partitions and runs of tied rows (peers) begin | `RowPartitions.Of`; the other way around: `Reversed`; the same order cut finer, by what the rows are ordered by first: `Finer` |
| An aggregate of the whole partition, of the rows up to each one, or up to the last one tied with it (`WindowSpan`) | `WindowFolds.Run` with an `IFold` |
| Frames that begin or end at a distance from the row, in rows, in runs of peers or in values of the order's key | `RowFrames.OfRows`, `OfPeers`, `OfValues` |
| An aggregate over such a frame; its size, its first or last row | `WindowFolds.Run` with the frames; `RowFrames.Sizes`, `Edges` |
| Sums, means, extremes, counts; the first or last row, that of the least or greatest string | `IntegerSum`, `RealSum`, `DecimalSum`, `Spread` (variances), `Related` (covariances, correlations, regressions), `Measured` (skewness, kurtosis, careful sums, products), `Extreme`, `ValueCount`, `RowOf`, `TextExtreme`, `RankedRow` (the first or last row in an order of its own) |
| What goes by all the values of a frame: the value at a place in their order, distances from the median, how often each comes, each of them once | `ValueNumbers` (the values as numbers in their order, which nulls have none of), then `FrameCounts.Run` with an `IFrameState`: `FrameQuantile`, `FramePlaced`, `FrameDeviation`, `FrameMode`, `FrameEntropy`, `FrameDistinct`, `FrameFold` (an `IFold` over each value once), `FrameFrequent` and `FrameEnds` (lists, as a `RunsColumn`) |
| Numbers that come and go: the next one that is there, the one at a place, the one with the greatest count | `NumberSet`, `PlaceCursor` (a place that moves little), `PlaceTree` (any place), `GreatestTree` |
| Ranks, row numbers, sizes of frames; which row is some places before | `WindowRanks` |
| Which rows of a block may still be among the first ones of their partition, before the rows are gathered (a rank with an upper bound) | `LeadingRows`; for several threads with one `LeadingBounds` |
| The results read as column blocks | `WindowColumn`: `ValuesColumn` (values), `RowsColumn` (another row's value, by its number), `GroupsColumn` (a value of each group), `RunsColumn` (a list of other rows' values), `FrameLists` and `FrameHistograms` (the values of each row's frame as a list, or how often each comes, made as a block is read), `FrameKernelColumn` (what a kernel makes of those lists: for frames of few rows) |

## Rules

* **Partitions are equal keys as grouping has them** (null equals null, NaN equals NaN, -0.0 equals 0.0); rows tied in
  the order stay as they came.
* **Partitions may be of any size.** Threads take runs of a constant number of places. A partition that goes on
  over several is added up in pieces first, whose states are put together in order (`IFold.Merge`: the rows of `next`
  come behind), so that a total is known before it is written and a running value begins with what came before. Tied rows are
  never cut apart where they share a value: a run of them longer than a piece is one thread's.
* **What is told from the partition's end** (a frame from the row to the end, a cumulative function the other way) is a run from the start of the
  `Reversed` partitions; the first row is the last one there.
* **Neither end of a frame moves back** from a row to the next one of its partition. Rows that share a frame are a unit (a run of peers, or a row),
  whose value is worked out once.
* **Nothing is taken out of a state again**: a sum of floating values, or a greatest value, does not tell what it was without a row. A frame is
  two parts: the states from each of its first rows up to a middle, worked out backwards at once, and that of the rows behind the middle, which grows
  (`WindowFolds.Frames.cs`). The first part has at most a constant number of rows; what is behind it in a wide frame is put together of a tree of states.
  Time and memory follow the rows, not the frames' sizes. Threads take the same pieces however many they are, so sums of floating values do not depend on them.
* **Whole numbers are taken out again** (`FrameCounts.cs`): what goes by the values' order or by their counts keeps counts by their numbers, which a value that leaves takes with it. An entropy adds up weights in whole 2^60ths
  for that. A state is emptied by what is in it leaving, never cleared: a partition of few rows costs few, whatever came before. A piece counts its first frame from nothing, so that pieces of a partition whose frames are wide are
  few for a thread, not of a constant length; where a piece has few of the partition's values they are numbered anew, so that no thread has room for all. Fewer threads work where their states together would be far larger than the rows.
* **Values are read in loops of their own**, some hundred rows ahead: they lie anywhere in memory, and a loop that does little else waits for many at a time.
* **`LeadingRows` leaves out only what surely is not among the first**: as many rows as are asked for were seen before it. It looks at the order's first key alone, tied rows
  stay: whoever asks still ranks what is left. Threads tell a `LeadingBounds` what they saw, each row at most once and some rows later: what is not told yet only leaves out less, and
  a bound only ever falls, so it is read without a lock. Where partitions are many or hold few rows it gives up, and says so (`Pays`).
* **A key plus a distance does not wrap**: it is beyond all keys then.
* **A value of another row is a row number** (-1: null), whatever the type: strings are not copied, and the reader takes
  the values block by block.
* **Rows are written in any order by several threads**: whether a value is there is a byte per row, made bits as it is read.
