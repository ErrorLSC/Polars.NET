# Kaminari.Inazuma

The managed query engine: it runs plans of the query compiler's IR (`Samidare`) over Arrow batches, in C# alone, under
the JIT as under Native AOT. In development: not packed, without a public API, used by tests alone. LINQ queries reach
it through its facade, `api/Kaminari`.

## What it runs

* **Operators:** Scan, Filter, Project, WithColumns, Rename, Limit (rows skipped are passed over by a source that can, a file by its footer; also counted from the end: the last rows alone are held, and none where the source knows how many rows it has or is read from its end, as memory, Parquet, ORC and IPC files and uncompressed lines of JSON are), SkipLast and Reverse (all rows held; the first rows of a Reverse are the last ones, held alone), HorizontalConcat (a full join by the rows' numbers), Empty, Shared (computed once), GroupBy with its having, GroupingSets (any
  sets of up to 128 keys, with every aggregate a GroupBy has), a Project of aggregates (one row), windows in projections, filters, sort and group keys and the arguments of aggregates over all rows, Sort, Union, WithRowIndex, Distinct (keeping the first or any of equal rows), Join
  of every kind on any number of keys, JoinAsOf of every kind.
* **Aggregates:** Len, Count (also of distinct values), Sum and SumOrNull of numbers, booleans, decimals (exact, a total checked against 38
  digits) and durations, Mean, variance and standard deviation of numbers, covariance, correlation and regression of pairs of them, skewness, kurtosis, careful sums and products of doubles, the median distance from their median, what is made of how often each value comes (entropy, histogram, the most frequent ones), the four Min and Max of numbers, dates, times, strings and binaries, First and Last (also of the values
  that are not null) of every type, the Median of numbers and Quantiles between two values (of doubles) or as one of them (of numbers and decimals); expressions over them.
* **Windows:** every aggregate over a whole partition, and over a frame of rows, groups of peers or a range of the order's key, with any ends (medians, quantiles, distinct values and counts of values too: by what enters and leaves a frame, `Execution/Windows.Values.cs`); `RollingWindow`, as such a range;
  ranks by the order or by a value, shifts, cumulative functions, the last value that is not null. A frame function stands for a window over all rows, and so does an aggregate in a filter, or in a projection beside other columns (where every column aggregates there is one row).
* **Expressions:** columns, literals, arithmetic and numeric casts, decimal arithmetic and casts (exact, checked against
  38 digits), comparisons, three-valued logic, IN over values, prefix, suffix and substring tests, LIKE and regular
  expressions that are pieces with `.*` between them, null and NaN tests, conditionals, coalesce, the year of a date or
  time, dates and times moved by a duration, a substring counted from the start, strings in upper and lower case, in Unicode's normalization forms and behind each other,
  numbers rounded to places, booleans as numbers, checked casts and checked counts under a guard, absolute values.
* **Types:** every fixed-width Arrow type of up to 128 bits, strings, binaries and dictionaries of them.
* **Delta tables:** `kernel/Inazuma.Lakehouse` has the table in a directory as a table of the engine (`DeltaTable`, `DeltaBatchSource`) and a directory of them (`DeltaDirectory`, `LakeTable`); `DeltaWrite` writes a query's rows to one (`DeltaFiles`), updates, deletes and merges rows (`DeltaWrite.Changes.cs`) and compacts files (`DeltaWrite.Optimize.cs`), `DeltaUpkeep` brings versions back and deletes old files, `DeltaHistory` has the commits as rows, `DeltaAlteration` changes its columns and properties, `DeltaDefinition` makes one, over the same datasets; `Seseragi.Lakehouse` reads the log.
* **Files:** `kernel/Inazuma.Files` has Parquet files as a table (`ParquetBatchSource` over `Seseragi.Files`' datasets), with what their
  footers say of rows and values for the optimizer, and the order of the rows, of one file or of several that follow each other, that the footers prove and a read can check.
  CSV, JSON, Arrow IPC, ORC and Avro files are tables too (`ReaderBatchSource`): their readers read the columns asked for, filter the rows and stop at a limit. What they
  say beforehand (`DatasetStatistics`): ORC, Arrow IPC and Avro how many rows they hold, by which rows are passed over; ORC the bounds of its columns; ORC and Arrow IPC
  give samples; of CSV and JSON the rows are estimated by the first records and the files' sizes. `FileTables` makes the table of a row type's members (`MemberColumns`: which column each is, in which type it is read).
  `FileContentSource` has files that are no tables: their paths, their contents, the JSON values in them.
* **Everything else is refused before the first row is read**, by an `UnsupportedPlanException` that names every part of
  the plan the engine does not run. What it runs gives what the IR's semantics say (`kernel/Samidare/IR/SEMANTICS.md`).

## How it works

`CompiledQuery.Create(plan, sources)` binds the plan; `Execute()` runs it as a stream of
batches (`IBatchStream`), read by awaiting or by waiting. Compiled with `EngineOptions.Explains` it has a text of
its plan (`Explain()`), for people to read: what binding found of its tables (`Binding/PlanReads`), written by `Samidare/Facade/PlanText.fs`.

| Folder | What it holds |
|---|---|
| `Binding` | The plan into stages: `PlanBinder` (operators, names into registers), `ExpressionBinder` (expressions into programs), `Scope` |
| `Execution` | The `Stage`s, each some pipelines of steps and what gathers their rows (`Aggregation`, `GroupingSets`, `Sorting`, `Top`, `Joining`, `Keeping`, `Windows`), the join that merges two streams of rows (`Merging`) and the grouping of a stream of rows as they come (`Grouping`) and the rows up to a limit (`Limiting`) or read from the end with their ties turned back (`Turning`), which are entries of a stage (`StageEntry`), the `StageInput` it reads, the `Workers` that run it on one thread (a `Worker` per pipeline), the `StageRun` that puts the threads to work, the `ResultStream` that runs the stages and gives batches |

* **Stages.** An aggregation, a sort or a distinct must see all its rows: it ends a stage. What it gathered (`IRowBlocks`)
  is read by later stages by blocks, as a batch is, and freed when the last of them has. The stages run one after
  another, each after those it reads; binding goes from the first to the last, pruning back, so a stage computes only
  the keys, aggregates and columns that are read of it.
* **Pipelines.** A stage is one or more pipelines, each with registers of its own, whose rows flow together: they enter at
  those with an input (a source, or a stage before) and go from each to its next, block by block, down to the stage's
  end. A union is two that go on into one, the left one's rows first. A limit ends the pipelines before it, not those
  beside it.
* **A subplan read more than once** (`Shared`) is computed once: by the aggregation or sort it ends in, or by a stage that
  keeps its rows (`KeepSink`). Its readers then see the same rows in the same order, which numbers given to them rely on.
  What a query's text repeats is found once the plan is optimized (Samidare's `RepeatedSubplans`): subplans that are the same but for their columns' names. Groupings of the same rows by the same keys, and aggregates of all of the same rows, are made one that computes what each of them asks for.
  Not kept are the rows of a large table joined with small ones, where they would take more than 256 MB: each reader reads and joins them itself (`SharedReads.apart`).
* **A table a query names several times** is read once, its rows kept for all, where the optimizer reckons that to cost less than
  reading it for each (`SharedReads` in Samidare): dimensions mostly, and facts
  that every reader joins with a filtered dimension by the same column, of which the rows with a key of one of these are kept. What a read costs by itself, as of a text file that is gone
  through from end to end whatever is read of it, the source says.
* **Strings of small tables as numbers.** Where many rows are grouped by strings of a small table, and windows or joins behind the grouping go on by them, or nothing behind it reads them,
  the plan has a number in their place, and fetches the strings where their values are first needed, if they are (Samidare's `NumberedStrings`).
* **Joins.** One side ends a stage, which keeps its rows and builds a table of them (`Sazanami/Joining`); the other side's
  pipeline probes it. A semi or an anti join is a step that keeps rows, where the right side is built. Other joins end the pipeline: its rows go on into
  the next one, with the built side's columns taken by row number. Where no key has two rows, known once the table is
  there, they go on in place, else as pairs, a block of them at a time. A cross join has one key for all rows.
* **Which side is built:** the one estimated to have fewer rows (Samidare's estimates, from what the sources say; one
  that says nothing counts as a million rows), the right one where they are equal. The rows of the probing side stay in order, so the left one is built only where the plan
  asks for no order, or for a semi or an anti join, whose rows are read from the built side again.
* **A small left side whose rows must stay in order** (an inner or a left join; its tables say how many rows they have) is read first, and kept with a table of its keys. The
  right side's rows without a match are left out by it, the rest is built, and the left one probes that, in its order.
* **Rows of the built side without a match** (of a full join; of a left or an anti join that built the left one; or, of a
  semi join, those with one): the probes mark the keys they find, and a pipeline beside theirs reads those rows once all of
  them are done (`BuildRows`).
* **A build side without rows** spares the other one, where the join drops what it does not match.
* **An as-of join** (`JoinAsOf`) is such a join in which a row finds one row at most, the nearest of its key by a time or a number (`Sazanami/Joining/NearestRows`):
  the right side is built, the left rows stay in their order, and neither has to come sorted. Without `by` keys no table is made. The right rows that are no one's
  match (Right and Full) are read behind the others; the probes mark the row found, not its key. The `on` keys are whole numbers, floating numbers,
  decimals, dates and times; others, two types that no type holds all values of, and a tolerance as text are refused.
  * **Where both sides come in the order of the `on` keys nothing is built: they are merged** (`MergedNearest`; unless `EngineOptions.Merge` refuses it). The order may be of the `on`
    key alone, or of some of the `by` keys, or all, and the `on` key behind them (`RowOrders.MergeNearest`): a table by time as well as one by symbol and time. Both sides must be in
    the same one, the `on` key ascending. For Inner, Left, Semi and Anti joins without a tolerance that ask for the last row up to a value (`>=`, `>`), or, where all `by` keys lead the order (or there are none), for the first one from it on (`<=`, `<`); others are hashed.
    * The thread that reads both sides cuts them into stretches of that order: some left rows, and the right rows that come up to the last of them and are in no stretch before. Any thread goes
      through a stretch (`Sazanami/Joining`'s `LatestRows`). A left row whose match lies before its stretch gets it as the stretches are taken in their order, from the last row of each key so far. (One that asks for the next row gets it within its stretch, which is given the right row behind it too.)
    * Held are the batches of the stretches ahead, and of the right side the last row of each key: the batches those lie in, or a copy of the rows once the batches hold more than a quarter of
      `EngineOptions.AheadBytes` and more than the copy (of those batches alone that have few of the rows). Where all `by` keys lead the order, one row. The keys are numbered by one table that all threads share (`KeyGroups.Shared`);
      each thread has a place for the last row of every key besides, of a million at most: of more keys only for those of its stretch.
    * Where the sources tell of more keys than a stretch has right rows (`MergedNearest.MostKeys`, a quarter million), and those do not all lead the order, the join is hashed: each stretch would have a last row for most
      of them, which one thread takes in. Of keys nothing is known of it is merged.
* **Keys** of two integer or decimal types are cast to one that holds both; others are the plan's to cast.
* **A join whose two sides come in the order of its keys is merged** instead (unless `EngineOptions.Merge` refuses it). Every such
  join, whatever the rows of its tables: no estimate is asked (but for which of two sides in opposite orders to turn) and nothing is weighed, for a merged join holds neither side, and
  where it is the slower way that is the merge's to be made faster. Neither side is held then: each is stages of its own, run as a stream while the merge needs its rows (`MergedRows`), so
  what a side is made of (filters, sorts, joins, another merge) runs as ever, a bare scan hands on the source's batches, and so does
  a filter the morsels it keeps whole. What a side's thread made of a morsel is a batch of the side as it is from
  `EngineOptions.PassRows` rows on (half a batch's, where that is fewer), and put together with its neighbours below that: the merge takes batches of any size, and the
  thread that would copy them once more is the one that reads for all (the same of a grouping's input). The rows
  are paired forwards (`Sazanami/Joining`'s `MergePairs`); the pairs enter the stage of whoever reads the join, whose threads take the
  columns they read by them, the left rows as they lie where each has one match. Memory is a few batches of each side (what its threads
  and its reader are ahead by), what the items hold ahead, and of the right side the rows of one key, which are copied together where
  they go on over the end of a batch: a key with a million right rows holds a million rows.
  * **The threads pair items: a left batch with the right batches its rows can have a match in.** The thread that reads the pairs
    reads both sides and tells by the end rows of the batches which those are: a right batch whose last row sorts before the first
    left row is behind every left row to come, and the first one whose last row sorts after the last left row is the last needed.
    Any thread pairs an item, from the first right row that does not sort before its first left row (`MergeKeys.Reach`, by
    halving: the one search), and the items' pairs are read in the order of the left rows (`OrderedQueue`,
    `EngineOptions.MergeAhead` items ahead, helpers of its own). Each left row is in one item with every right row of its key:
    nothing of two threads is ever put together. An item that would write more pairs than it has rows (many rows of a key on both
    sides) writes that many ahead, and the rest as they are read.
  * **Many rows of a key on both sides are not written as pairs.** From `EngineOptions.RunPairs` pairs on, of a run of sixteen
    right rows or more, they are handed on as so many left rows by so many right rows (`MergeStop.Product`): the threads that read
    them number the rows of each block they take themselves (`BlockKernels.Repeated`, `Cycled`), so no thread writes what all
    others wait for, and such rows hold nothing but their two batches. Fewer pairs of a key are written as ever, by one thread
    once an item is past what it may write ahead.
  * **A left batch whose right batches hold too much is one thread's.** Where they hold more than may be held ahead
    (`EngineOptions.AheadBytes`) before one ends behind the batch, or where rows of one key fill whole right batches that hold
    more than a thread's share of it (an item copies such rows together, and so would each item beside it), the reading thread
    pairs the batch alone once the items before it are read, reading the right side on as it goes; items begin again once no
    rows of one key are at hand. With one thread, unless it is given a number of items ahead, there are no items.
  * **The bytes held ahead are counted** (`Sazanami/Concurrency`'s `ByteBudget`): the batches read while anyone holds them, the
    pairs made. No item is begun while more than `EngineOptions.AheadBytes` are held, but for the one the reader waits for; the
    grouping done as the rows come counts its batches and groups the same way. What the threads of a side's own stream hold
    ahead of the merge (the pieces they made that it has not read; a bare scan holds none) has a count of its own, a quarter as
    many bytes (`ResultStream.Ahead`): a morsel of the side is counted from when it is begun, by what a row of the last one came
    to, and none is begun while more is held, but for the one the merge waits for. The same of a grouping's input.
  * **Keys are read by the addresses of their buffers**, found once a batch (`MergeKeys`, `ArrowOrder.Columns`): the batch's
    blocks hold buffers of memory that is not the pool's in place, and the keys are made once those are open.
  * **Which joins:** inner, left, semi and anti joins whose keys are columns both sides are known to be sorted by, in the same order of
    the same pairs, the same direction and nulls place (Samidare's `RowOrders.Merge`). A key is the column as it is, or an integer
    column cast to a wider integer type, by the engine (keys of two types) or by the plan (as SQL writes them): the cast keeps every
    value, so the key is in the column's order. Any other cast (to fewer values, to a decimal as an unsigned 64-bit key beside a
    signed one needs, of decimals to another scale, of floats) may make a null among the rows or is not known to keep the order: such
    a join, one with a side that holds a subplan others read too, a full or a cross join are hashed. That is a choice, never a refusal.
  * **Sides in opposite orders** (`a` by `k`, `b` by `k` descending, the nulls at the other end too) are merged as well: one is read
    from its end, as for a sort by its order the other way round (`PlanBinder.Facing`, `RowOrders.Facing`, `TurnedInput`), also where only the
    first keys are opposite. It is the side of fewer rows, for turning copies them; but a left side whose rows must stay in order (all of
    LINQ's joins) is never turned: the right one is then, however many rows it has. With the left side turned nothing is told of the order the rows
    come in.
  * **The rows come as the plan's order says** whether it asks for it or not: left rows in their order, the matches of each in the right
    side's. The binder tells Samidare so (`RowOrders.Keeps`, once the join is certain to be merged), and the joins above follow: a
    merge over a merge needs no order stated between them.
  * **A key equal to the one the rows come by is as good:** the key columns of an inner join that matches no null with a null are equal
    in every row (Samidare's `KnownOrder.equalColumns`), so a join above may be written by the second table's column as by the first
    one's (`a.k = b.k`, then `b.k = c.k`). Not by the right key of a left join, which is null in rows without a match. The order itself
    is still known by the column it came by: a projection between the joins that drops that column drops the order.
  * **The order is leaned on as the source says it is to be** (`DeclaredOrder`): the slots of the sources a merge leans on are read in
    order as those a Sort was left out for (`CompiledQuery.LeansOn`), and where such a source has its order checked the merge checks the
    keys it reads as well, between a file's row groups too (on the thread that reads the sides, before a batch's end rows tell
    anything). A trusted source is never checked: rows out of order then miss matches, without a word, and which ones follows the
    threads and the batches too (the end rows tell wrong, the search finds another row); the merge still ends and reads no row
    outside a batch, for the pairing only ever moves forward. An order that is the plan's own (a Sort beneath) leans on no source.
  * **A side that ends early ends the other** where no row of that one can come out (an inner or semi join; the right side of the others):
    what its remaining rows would have failed with is not met, as beneath a limit. A side's failure comes after the pairs of the
    left batches read before it; of the left batch at hand when the right side fails an item gives no pair, and the reading
    thread, where it pairs that batch itself, those it made before the read that failed.
* **A grouping whose rows come group after group is done as they come** instead (unless `EngineOptions.Group` refuses it; every such
  grouping, as every join that can be is merged). Neither the rows nor all the groups are held then: the input is stages of its own, run as a stream (`GroupedRows`,
  an entry of the reader's stage as a merged join is), and the rows are put into tables of groups, each handed on to the reader where
  a group ends, once it holds enough (`EngineOptions.GroupRows`), and another one begun.
  * **The threads group items of rows, cut where a group ends.** The thread that reads the groups reads the input and cuts it: an
    item is the rows of a batch from where the item before ended, and the first rows of the next batch that go on with its last group
    (`MergeKeys.EqualPrefix` by the last row read: a look at neighbouring rows, which leans on no order and searches nothing). Any
    thread groups an item, into lots of its own, and the lots are read in the order of the rows (`OrderedQueue`,
    `EngineOptions.GroupAhead` items ahead, helpers of its own). No two items share a group: nothing of two threads is ever merged,
    so first and last values, distinct counts and the kind of a table need nothing more than one thread does.
  * **A group too long for an item is one thread's.** Where the rows not cut off yet are twice `EngineOptions.MorselRows` or more and
    the next batch goes on with their last group whole, the reading thread groups them alone, and that group batch by batch, once
    the items before them are read; items begin again where the group ends. So what is held follows the threads and the rows of a
    batch (the batches of the items ahead, and their lots, counted against `EngineOptions.AheadBytes` as a merged join's are),
    never the rows of a group or of the table. With one thread, unless it is given a number of items ahead, there are no items: it
    groups batch by batch and holds two batches.
  * **A failure comes in the order of the rows:** an item's when its lots are read; the input's (a row that breaks the order checked)
    after the items of the rows before it. The order of a checked source is checked by the reading thread, before a row is in an item.
  * **A group starts where a row has not the key of the row above it** (`MergeKeys.RunStarts`, the first row of a batch against the
    last of the batch before): no key is hashed or looked up. The groups are numbered as they start and their keys listed
    (`AggregateTable.AppendRuns`, `KeyGroups.Append`). A block of long groups (`EngineOptions.RunRows` rows a group on average) is cut
    where they start, and each group's aggregates are made of its values at once; a block of short ones is added row by row, by
    the groups' numbers. A table gets room for as many groups as the one before it had (`AggregateTable.Expect`). Where the keys' kind
    has its rows compared by a call for each pair (`MergeKeys.TiesAtOnce` false: 16-bit floats), a table finds its groups by
    hashing the keys instead, as the other grouping does; a table is of one kind for its life.
  * **When:** the keys are all columns, and exactly they lead the order the rows are known to come in, in any order of them and
    whichever way each is sorted (Samidare's `RowOrders.Grouping`; a column of the order may be one its key is known to equal). The
    rows of a group then stand together, and a group is never in two tables: every aggregate is of all its rows.
  * **What stays as it is, all groups made first:** a grouping without keys, by a computed key or by levels of keys
    (`GroupingSets`), a `Distinct`, one whose input holds a subplan others read too, the groups of such a subplan itself (kept whole
    anyway), and rows that go through a stage of windows first.
  * **The groups come in the order of the rows,** whether the plan asks for an order or not. The binder tells Samidare so
    (`RowOrders.Keeps`), and what is above follows: a join merges by the keys, and a sort of the groups by their keys is left out
    (`RowOrders.Sorted`: unless `Group` and `Merge` are both refused, a sort of rows that come in its order is no stage; it would hold
    them all again). It only helps where the reader does not hold the groups itself (a sort by something else, a join's built side, a result
    kept).
  * **What differs from the same grouping hashed:** groups are given as they are done, so a query that fails later (a row of the
    input, a sum too large) may have given rows before; a sum of floating values is added up in another order, and may differ in its
    last bits; and the order is leaned on as a merge leans on it: checked where the source says so (the grouping checks the keys it
    reads too), else trusted, and a trusted source whose rows do not come in the order it says gives a group more than once.
* **What a few joined rows hold:** long strings of the built side are copied until an eighth of its rows were taken.
* **Sorts** keep their rows as they came and find out the order (`Sazanami/Ordering`'s `RowSort`); whoever reads the result takes
  the rows by number, on its own thread. Many rows of several columns are first laid out side by side (`Sazanami/Blocks`' `InterleavedRows`), straight from the
  pieces the threads put together, of which only the keys become one batch: a value taken from a column costs a cache line, a whole row then little more. Rows that come in order are found to be so, and stay. Under a limit of few rows, the first or the last (`TopGathering`), each thread keeps the first of its own alone, and
  drops what is behind the last of them before it is kept; where the first key is a number, behind the last of those all threads saw.
* **Windows** end a stage (`WindowSink`), which keeps its rows as they came and gives them with a column more for each function; what
  is around the functions is computed behind it. A window that reads another one's values comes a stage later; all others share one. Functions with the same partitions and order
  share the sorted row numbers, and those with the same distances the ends of their frames (`Sazanami/Windowing`). What takes a whole partition alike uses any order of the same partitions that is
  there, or one of larger ones that is by the further columns first, of which each partition is a stretch (`RowPartitions.Finer`); where none is, it is a grouping's aggregates read by the group of each row, or, of many groups, by sorted rows too: each thread looks at its first rows to tell.
  A distinct count is always a grouping's.
* **A filter that bounds a rank** (`LeadingStep`): rows with as many of their partition before them never reach the windows. Only where every function of the
  windows counts rows up to the row's own, nobody else reads them, and nothing between them and the filter looks at every row (a limit, a check that may fail). The threads share the bounds of
  the partitions (`LeadingBounds`): what one saw leaves out rows of the others. A thread that finds another one telling its rows goes on, and tells its own later.
* **Row numbers** are places: those of a row among the rows that enter a pipeline. Behind a filter the rows are kept
  first. A row that enters without a number of 32 bits fails the query, also in the block a limit ends in. **A distinct** is a grouping (`PlanBinder.Distinct`), merged by partitions as one is: by its columns, with the
  first value of each other column, and of the floating keys, which a grouping gives as they are compared (`0.0` for `-0.0`): the first row of each group as it came.
* **Memory:** what a stage gathers is one batch, whose columns hold at most 2 GB each; more is refused by name. A thread takes
  fewer rows at a time where a join has many matches for each, on average; the pairs of those it took are held at once.
* **Aggregates** are taken out of the expressions around them, equal ones once; the expression itself and the having are
  steps of the next stage. The states (`AggregateTable`) are few in kind: rows of each group, nulls of each input, sums
  in 128 bits, 64 bits and doubles, extremes, and for variances how many values, their mean and the squares of their distances from it (for covariances, correlations and regressions the same of pairs). A count is rows less nulls, a mean a sum by that count, and no values are
  told by it too. A count of distinct values keeps every pair of a group and a value once, null as a value. A median and the
  quantiles of an input keep every value of it with its group (`Collected`), nulls left out, until a group has all its rows:
  each is the value at a place among its group's, were they in order, or lies between two. The few of a small group are sorted; among
  many the place alone is looked for, by several threads (`Sazanami/Blocks`' `PlaceSelect`). A table put aside has them group after
  group, and tables that are merged share the many of a group (`ValueStore`), which stay where they were written; few are copied.
  Nothing is spilled: they are held until the groups are done (a grouping done as the rows come lets go of them lot
  by lot), and where the process's data pass what .NET says it may use meanwhile (`HeldValues`) the query fails, naming
  the aggregate.
* **Groupings by several sets of keys** (`GroupingSetsSink`): the rows are grouped once for each set that is no part of
  another; at the end every other level is made of the groups of a finer one, that with the fewest, by merging their states
  (`AggregateTable.MergeFiner`), never what is made of them: so a mean and a distinct count can be too. Where a coarser level has many groups and none of
  them large, told by a run's first rows, its keys alone tell the partitions (`Sazanami/Grouping`'s `KeyLead`): of the levels that have those keys one thread makes all of a partition's, and
  nothing is merged again. Of the others each thread puts groups
  together in tables of its own, merged by partitions as those of the rows are. The levels are read one behind another as they lie,
  in pieces no block spans (`IRowBlocks.EndOfPiece`); a key a level does not group by is a block of nulls. How the IR says levels
  may be merged (`LevelMerges`) is for backends without states.
* **First and last values** go by places, as groups in order do: that of a row is the number of its morsel and its own in it
  (`Sazanami/Blocks`' `RowPlaces`). A group keeps the value of its row and whether it is null (`ValueSlots`); its strings
  are copied, for one of them should not hold a batch.
  Groups come in order of first appearance where the plan asks for it, else in any.
* **Group keys** are given back as they were compared: 0.0 for -0.0, one NaN for all.

* **Registers.** Every source column and computed value is a register: a `ColumnBlock` (`Sazanami/Blocks`) of the rows at
  hand. Projections and renames only say which register a name is; an expression computed twice is computed once; steps
  and source columns no one reads are dropped.
* **Expressions are lowered by the IR's own lowering** (`FilterLowering`, the one the file readers filter with) into
  `FilterProgram`s and `ValueProgram`s, the largest parts first. What that does not know is computed into a register of
  its own, which the part around it reads as a column. A new expression belongs in that lowering when a reader could use
  it, and in a step here when only an engine can.
* **A function of whole columns** (the IR's `UdfInvoker.SingleBatch` and `MultiBatch`) is a step (`BatchCallStep`): it is called once a block, on the threads of the query, with arrays of the
  rows that are asked for alone (kept by the filters before it, and of the branch it stands in), and gives one array. OPTIMIZE ... ZORDER BY makes the keys it sorts by so.
* **Decimals and casts that may fail** are steps of their own (`CheckedSteps`), never programs: whether a row fails the
  query depends on the rows an expression is computed for. The kernels name the rows without a value; the step looks at
  them only then: a row filtered out before, or of a branch its conditional does not take, does not count. What is
  computed for a branch alone is not known outside of it (`Guard` in `ExpressionBinder.Decimals`).
* **Decimals are of 128 bits.** A table gives its decimals of 32 and 64 bits, those inside lists, maps and structs too, in 128
  (`ArrowTypes.WithWideDecimals`); a scan of a source that does not is refused, as one of Decimal256 is.
* **Those of at most 18 digits are carried in 64 bits** where the source can give them so (`INarrowDecimals`: Parquet files). Such a column has two
  registers: the one that holds it, and the one it is named by, of 128 bits, which a `WidenStep` fills before the first step that reads it
  (`Pipeline.Widened`). Binding a name gives the wide one, so a part that knows nothing of this is slower, never wrong. What knows of it asks for the other
  (`ExpressionBinder.Narrow`, `Held`): filters, sums (added up in 64 bits while these hold whatever so many values may come to, then in 128), counts, the least and the greatest, `CASE` and `COALESCE` between such
  values, the keys of groupings, joins, sorts and windows (`KeyOf`; of a join where both sides have them so at one scale), and whatever goes on to another stage or pipeline as it is. Where nobody asks for it the source gives 128 bits. Plans, schemas, results and messages have 128 bits alone.
* **Digits are proved when the plan is bound** where they can be: each decimal register knows how many digits its values
  have at most. A cast that changes no value is left out, so a product widened to the places of both operands is the
  product of the unscaled values, and a step that cannot fail needs no guard.
* **Decimals are computed with the places they need**, not with those the plan gives them (18 for .NET's): sums, differences and products of
  numbers with fewer, the sums of a group too, are the same numbers with the zeros left out, and fail where those would have had no room.
* **A count that is checked** (`CountCheckStep`) fails with the check's own error. That of a subquery's one row is checked
  whenever the plan runs: its pipeline is not spared where a join on its way has no rows to match (`Pipeline.ChecksOneRow`).
* **Constants** (`0.06 - 0.01`, a cast literal, a date moved by an interval) are computed when the plan is bound
  (`Constants`), so that a filter compares with a literal.
* **Selections.** A filter's rows are compacted at once when that saves work: when values are computed from them next and
  few enough are kept (`EngineOptions.CompactBelow`), or when the filters after it cost more on the rows left out than
  copying the columns read later (`SelectingStep.CompactBeforeFilter` weighs `FilterProgram.Cost` against them, for the encodings of the block at hand).
  Else the block goes on whole, with the rows kept as a mask; rows that go to the result or to a sort are copied there
  straight from it (`ISelectingBlockSink`), once. A comparison of numbers is not worth a copy; a search in
  strings nearly always is, unless they come as a dictionary, whose entries are tested once.
* **A pipeline is immutable; all that changes is a `Worker`'s**, or the run's where threads know something together (`Worker.State`, `Worker.Shared`), so a query may run many times at once.
* **Threads** (`EngineOptions.Threads`, the reader of the result among them) each take a run of rows, a `Morsel`, of a
  batch they share (`SharedRows`: the last one done frees it) and work through it ahead of the reader:
  * Rows that must stay in order (the result, a sort's) come as a batch per morsel, taken in the order of the rows.
  * What a stage before gathered is cut by how many rows there are, those the joins on the way make of them counted: into two runs a thread,
    of 8192 rows at least (`StageInput.ShareRows`), but for the result's stage, whose small pieces its reader would copy together. A hundred
    thousand rows are otherwise two threads' work.
  * Morsels of few rows (a source whose batches are small) are one item of work together, up to the rows of a morsel
    (`StageRun.Fork`): a thread is given some thousands of rows at least, whatever the batches, and what it copies of them is one
    piece. Only a source's morsels are (what a stage gathered or an entry makes comes cut as it is to be worked on), and only those of
    fewer rows than an eighth of a morsel's (a file's row group of some ten thousand rows is given at once: held back for the next
    read it would lie idle), no more than 32
    an item (each is a batch held, with its objects, until the item is done), the first of all at once, and so is one that took
    long to read (a tenth of a millisecond: a hundred reads from memory): rows of a slow source are not held back. A batch's reader
    (`ArrowBlocks`) is used for one batch after another (`BatchReaders`).
  * Where a step on the way looks into lists or maps, their items are what a row costs: a morsel ends before its rows' lists hold more than
    `EngineOptions.MorselItems` (one row at least; `IRowBlocks.Items` tells them from the offsets; out of a sort or a merged join by the average of the batch), its items count as rows where
    morsels of few rows are put together (`Morsel.Weight`), and a few rows a stage gathered are given to threads where their lists
    hold many. A piece of few rows and many items (`EngineOptions.PassItems`) is handed on as it is.
  * Rows that are a source's as they come (a result of the source's columns alone, nothing computed, left out or numbered by the
    engine: `Stage.Passes`) are given to no thread: the reader of the result hands pieces of the source's batches on, cut at the
    morsels, which share the source's memory (`ArrowBatches.SliceShared`). Strings and binaries the source has with 32-bit offsets
    are views in the result: a piece gets views of its own over the same bytes (`ArrowBatches.ViewsShared`, `SharedRows.Piece`),
    and those are a thread's work, a morsel each, never the reader's. A batch of fewer rows than `EngineOptions.PassRows` (or half a
    batch of the result, where that is fewer) is copied by the threads, with its neighbours: its pieces would be copied by the
    reader, one thread for all. A batch of another type than the result's (a null array, a
    decimal of fewer digits, strings with 64-bit offsets or in a dictionary), or whose memory a slice cannot hold alive
    (`ArrowBatches.HoldsItsMemory`), is copied by the threads as ever, in its place among the others.
  * Rows of a source behind steps that only leave some out (filters and what they compute, nothing else computed for the result,
    no limit: `Stage.PassesKept`) go to the threads, and a morsel of which none is left out is handed on as such a piece instead of
    a copy (`KeptMorsel`): its blocks are remembered while every row is kept, and copied as they would have been once one is not.
    A morsel is one piece or all copied, never cut where rows are left out, and one of fewer rows than `EngineOptions.PassRows` is
    copied: batches of a few thousand rows cost whoever reads them more than the copy. So a filter by a range of the order's key
    copies the rows at its two ends alone, and one that keeps rows here and there copies as ever. The columns no step reads are
    not read as a block begins but when its rows are appended or compacted (`Worker`): of a morsel kept whole they never are.
  * Aggregates are gathered by each thread in a table of its own, no larger than its cache (`EngineOptions.RowsApart`). A
    full one is put in order of partitions, by the hash of the keys, and set aside, and another one begun; at the end the
    threads merge them a range of partitions each, and what they made is read piece by piece (laid side by side only where the groups must come in order). Few groups in all are merged two and two.
  * What is set aside is merged before the end too, once there is much of it (`EngineOptions.MostApart`) and a few of its partitions show
    that at least half of it would go (else it is looked at again when it has doubled): memory follows the
    groups, not the rows.
  * Where a full table is hardly smaller than its rows were, the next ones are not grouped but only partitioned
    (`PartitionedRows`); after a while a table is tried again. One thread sets aside only then: a table that shrinks its
    rows goes on growing.
  * **Aggregates of the rows of one value each** (a PIVOT, `SUM(x) FILTER (WHERE m = 1), SUM(x) FILTER (WHERE m = 2)`, the same by
    `CASE` or by a LINQ `Where`; several equalities joined by AND) are not tested for on every row: `m` is numbered once (`PlaceStep`),
    and a row finds its one state, that of its group and number (`Aggregation.Cells`). From two values of the same expressions on
    (`PlanBinder.CellTests`), for all aggregates but lists. A group has a cell for each value and one for all other rows; a table is full by its cells.
    What may fail on a row of another value (a product of decimals, a checked cast) fails on the rows of the cells that ask for it alone: their numbers are its one test.
    With a constant for the other rows (`SUM(CASE WHEN m = 1 THEN x ELSE 0 END)`, `MAX(CASE .. THEN 1 ELSE 0 END)`, `COUNT` too) it is the same, the constant put in at the end
    where the group has more rows than the cell; not for means, for sums of another constant than 0, nor for the extremes of floating values.
  * Groups that must come in order of first appearance are put in it at the end: each thread knows the place of the first row of its
    groups, and a merge keeps the lesser. Rows only partitioned keep their places too.
  * One thread runs a stage over a few rows. Its groups come in order of first appearance as its one table numbers them: where that order is asked for they are not partitioned.
  * **A limit counts rows in order**, and the threads work ahead of it: before any step that leaves rows out it is the window of the
    rows that are given out at all (`Pipeline.Window`); as the last such step, before rows that go on in order, each thread stops at
    as many as are wanted of all, and the reader counts their pieces. With more behind it (a filter, a join, the items of lists,
    another limit, groups) what is up to it is cut off as stages of its own (`PlanBinder.CutLimits`), whose rows enter the stage
    (`LimitedInput`), no more than `EngineOptions.AheadBytes` of them ahead. Not where others read what is before the limit too: one thread then runs it.
  * The failure of the rows that come first is the query's, whichever thread failed first. Rows of the item of work a failure lies in
    (a morsel, or some of few rows) are not given before it where an item is taken at a time (by the threads; by one thread where pieces of the source are handed on).
  * It is `Sazanami/Concurrency`'s `OrderedQueue`: the pool's threads are help, never waited for, in either mode.
* **Strings come out shared** with the source (`Sazanami/Blocks`' README): a result then holds the source's batch until
  it is disposed. **Whole columns do too** where the rows are the source's as they come, and where a filter kept a whole morsel of
  them: a batch of the result then holds the whole buffers of the source's batch it was cut from, however few its rows (a file's
  reader gives batches of its own; of a table in memory it is the caller's batch). A piece of fewer rows than `EngineOptions.PassRows` is copied and put together with its neighbours. Long ones that a function makes lie in memory made to be shared too (`TextRoom`, one for each such step of a worker). Behind a filter or a limit they are copied until an eighth of the batch (or of a morsel) was kept, so
  that a few rows never hold a whole batch, wherever in it they lie; a morsel kept whole is no few rows.
* **Blocks are small** because every value computed takes memory of its own: what a thread touches for a block must stay
  in its share of the cache, or threads wait for memory.
* **A sort by the order a table is stored in, the other way round** (`ORDER BY t DESC` of rows by `t`) reads the table from its end
  (`PlanBinder.TurnedKeys`, `TurnedInput`), also where only the first keys are asked for turned round and the next as they are. Rows equal
  in the turned keys must come as they are stored, so each run of them is turned back: the runs whole in a batch by any thread, a batch
  each; one that goes on over batches once its end is read. What is held is the rows ahead of the reader and one run, and no more of a run than
  a limit asks for; a run as long as the table is held whole (or read whole, up to a limit). Not where the rows are a join's, a grouping's, or read by others too.
* **Sources** are `IBatchSource`s: batches of the columns asked for, opened once per run, and not read past a limit. A source may
  filter its rows itself (`Filters` says which parts of a filter it applies to the row): the engine then has no step for them. As it is
  opened it is also told the keys that joins on the way of its rows look for, a few of them or their range (where no number in it is missing the range alone; where there are gaps in it and it spans most of what the source has, neither); of keys of several columns the few values of one (beside what is told already where they leave fewer rows). Keys that are more than that are
  handed in as tests of rows (`JoinKeyTest`): the one that leaves the fewest rows, by how many of the source's values its keys are, says that it comes first, and of a key of several columns
  one column may be asked by itself (`KeyMarks`, a bit a value; a key that is one whole number is asked so too): the Parquet reader then reads the other columns, the whole key's and the filter's, of the rows it leaves.
* **The first rows by a column of a source** (`ORDER BY t LIMIT 10`): the source is handed a test of its rows (`FirstRowsTest`), by the last of as many first ones as the threads have seen
  together. The Parquet reader asks it before a filter of strings: where no row of a row group is left, nothing else of it is read. It stops where nearly every row passes.
* **Late columns** (`SELECT * … ORDER BY x LIMIT 10` of Parquet files, `Binding/LateColumns`): which rows are the first is found by the columns of the order and the filter alone, with the rows'
  numbers, and the other columns, and what is computed of them, are read of those rows alone (`LateRowsSource`). Only where the rows asked for are few beside the row groups, and not where
  an expression left for later could fail or is random; `EngineOptions.LateColumns` turns it off.
* **Of structs the fields a query reads are read alone**, where the source can (`ReadsFields`: Parquet), and of lists of structs, however deep
  they lie, the fields read of their items (`UNNEST(o.items)`, `list_transform(items, x -> x.price)`, `items[1].price`; `len(items)` and
  `x IS NULL`: one narrow field). `StructFieldsRead` finds what the scan's own steps read; Samidare's pass `FieldReads`, run over the finished
  plan, brings to the scan what is read behind joins, sorts, windows and UNION, whether a struct is null among it.
* **A state led through the items of a list** (`ListFold`: LINQ's `Aggregate(seed, f)`, SQL's `list_reduce`; `FoldStep`): the program of the next state runs over the first item of every list of a block, then over
  the second of those that have one, and so on, the longest lists first, so that those left are always the first ones. It is as wide as there are lists: a stage's rows are cut into few pieces for it.
* **A series of numbers** (Samidare's `SeriesSource`: SQL's `range` and `generate_series` over constants) is a source like any other,
  `SeriesBatchSource`, which makes a batch as it is read: a long one takes no memory, and the optimizer knows its order, its range and its rows.
  An `Unpivot` ends its pipeline too (`UnpivotEnd`): the next one takes each row as many times as there are cells, a block of them at a time.
  Over the values of rows (`range(t.n)`) a series is an `Explode` of lists of indices that are never made: the pipeline ends in how many
  each row has (`ExplodeEnd.Counts`), and the next one takes them a block at a time. As a value it is a list, of which a block holds 2^27 numbers.
  A series of dates is one of whole numbers with a projection on it (SEMANTICS.md, `ListIndices`).
* **A recursive query** (Samidare's `RecursiveTable`: SQL's `WITH RECURSIVE`) is a source too, `RecursiveBatchSource`: its seed and its step are plans of their own, compiled with it, and no pass looks into them from
  outside. The step reads the last round's rows as a source that has others each time it is run; the stages that do not hang on that one (`LastingStages`: a table read, a join's build side) are run by the first round and kept, and
  a join builds the side that lasts. A round of few rows is one thread's. `UNION` keeps the keys of all rows given (`KeyGroups`). Rows are handed on as they are found, few at first, so that a limit ends the rounds.
  While it runs, the data in memory may take half of what the process may have (`EngineOptions.MostHeld`, looked at between blocks of rows and before each piece of a megabyte or more); past it the query fails, saying how far it got.
* **A source may say the order of its rows** (Samidare's `ISourceOrdering`: `ParquetBatchSource` whose files declare one and follow each other in it, `MemoryBatchSource` where its
  caller says one), of a key without a null (as the files' footers or the batches count them) in order with the nulls at either end. The optimizer takes a Sort out by it (`SqlFrontend.Plan`, for a backend that
  `ChecksSourceOrder`) and gives, with the plan, the slots of the sources it leaned on; `CompiledQuery.Create` takes them, and every run
  opens those sources with `SourceRead.InOrder`. What a table makes of a declared order is its `DeclaredOrder`: `Trust` it without a
  check (the default, as readers of such declarations do: a wrong one then gives wrong rows without a word), `Check` it, or `Ignore` it
  and say none, which is how a table with a wrong declaration is read. A source that checks does so as it reads and fails the query,
  naming the row, before it gives a row that a later one sorts before, so the rows a limit stops at are the first ones. A plan and its slots hold for the sources
  the plan was made with: a slot whose source says no order is refused, one whose source says another order is not told apart. What order a node's rows are known to come in is the optimizer's to tell, here as there
  (`RowOrders`, Samidare's rules with what the sources say): whoever leans on one has its source read so.
* **A join tells a source which rows it keeps.** Where the keys are many, or of several columns, or no numbers, a source of many rows is
  handed the join's own table to ask (`JoinKeyTest`, an `IRowTest` of `Sazanami/Filters`): a file's reader decodes the key columns
  first, or after those of its filter for the rows that keeps, and the others for the rows with a match. The join still looks for
  every row it gets: the test is no promise, and stops asking once most rows pass. A source is told only of joins that leave out the
  rows without a match, before any limit and where rows are not numbered; beside a filter of the plan and beside the keys of another
  join as well; but not of a join whose keys are every value it has (a range without a gap, around all of its own; nulls aside). The table is
  held by whoever asks it: a source may ask on threads of its own, after the stage that read it is done.
* **What has no room in memory goes to temporary files** (`QueryMemory`: a limit on what the process holds, its data, the memory kept for more of them and the managed heap; a run has a part of it whatever others
  hold). The files are buffers behind each other (`Sazanami/Arrow/Spilling`), as they are in memory or, once they are more than the system has room to keep, compressed with LZ4, without a name once they are open, so nothing is left behind a process that ends in any way. Rows are written where what is held for one purpose,
  and what is made of it at its end, no longer fit together; until then everything runs as ever. What a stage gathered so is `SpilledRows`: the stage that reads it gets it some rows at a time (`StageInput`), as it
  gets those of a merged join.
  * **A sort** (`SortedRuns`): as many rows as have room are sorted and written, a run. The first row of every batch written stays in memory: these, sorted, cut all runs into ranges of the order that have room, also between
    rows of one key (tied rows stay as they came: by run, then by place). A range is read from all runs and sorted once more. There may be more rows than one batch or one number of 32 bits holds.
  * **A grouping** (`StageRun.Spill`, `GroupedSpill`): what the tables made at the end will take is told by grouping some of the partitions once it might have no room. Tables of the same groups are first made one, where that
    helps; where that itself finds no room they are left as they were. Then the tables made so far stay; the rows to come are only put in order of the partitions of their keys and written by them (`PartitionedRuns`), no more tables made of them. At
    the end a thread each makes the groups of some partitions, of the tables and of the file. The rows of partitions that have far more than others, as of a key that very many rows have, are grouped all the same, and not written
    (`PartitionedRows.Hot`). The distinct values of a group that most rows are of are shared among the threads, by their hashes (`AggregateTable.Shared`, in memory too), and where they have no room the rows are written once more by the
    values, of which some are counted at a time and not kept (`AggregateTable.ByValues`). Groups in the order of their first rows are sorted by those rows' places.
  * **A join** (`SpilledJoin`): the build side is written by the partitions of its keys. The stage that looks for rows in it is cut there as it is run: what comes before is a stage of its own, whose rows are written the same way,
    and then the partitions are joined, some at a time, by the very stages of a join in memory. Some partitions of the build side are read back at once, those that most of the first rows look in: rows of these are joined as they
    come (`ResidentPartitions`). The rest of the stage reads what that gives. Of every kind, also as-of joins with keys, semi and anti joins, and those that give rows of the
    build side without a match. Rows whose order is asked for are numbered, and sorted by that behind the join. A source is told nothing of the keys of such a build side.
  * **Windows** with keys are worked out some partitions at a time, and put back in the order of the rows by their numbers; those partitioned by keys without one in common in rounds, one after another
    (`WindowSink.Rounds`). A partition that has no room itself, and a window over all rows, is gone through in its order (`WindowSink.Walk`): the rows are sorted in a file, and worked out some at a time. A rank or
    a running total goes on from its state (`Carried`); what reads rows some places away has those beside it; what takes the whole partition alike is grouped before.
    The columns no window reads take no part in this: they lie in a file as they came, and what was worked out, put back in the rows' order, stands beside them as they are read (`BesideSpill`).
    Where only a grouping reads the rows that does not go by their order, they are given as the last window has them (`WindowSink.OrderAsked`).
  * **Several ways to group the same rows** (`WaysSink`: GROUPING SETS, ROLLUP, CUBE; the distinct counts of all rows, each a grouping by the values counted): each way's rows are written by its own keys. Levels whose
    keys tell the partitions come with them, the others are put together until the end (`LevelsSpill`).
  * **What a stage reads and no later one does** is given back once it has all its rows, before anything is made of them (`ResultStream.LeaveInputs`), and until then counts as room for that
    (`QueryMemory.Leaving`): a build side does not lie beside the windows worked out behind its join.
  * **Rows kept as they are**, for several readers or to be numbered, are written and read as they lie (`KeptSpill`).
  * **Not written:** the values of one group that a median or a list keeps, the rows of one key of an as-of join, those of one partition that a frame without a start or an end holds (but for running totals), recursions. They are held, and past most of what the process may use the query fails and says which of these it was,
    before the system ends the process (`QueryMemory.End`). What writes rows to a file, or reads a lot of them back, may go a little beyond that: it is what makes room.

## Rules

* **Kernels live in Sazanami.** Look there first (its folders' READMEs); a missing one is added there.
* **No reflection and no code made at run time** (`BannedSymbols.Inazuma.txt`): dispatch over types is
  `ValueTypes.Visit`.
* **Refuse, never approximate:** a part without an exact implementation is refused by name.
* The conformance suite (`tests/Polars.NET.Linq.Conformance.Tests`) runs every plan on this engine too; the plans it
  refuses are listed in `inazuma-refused.tsv`, which only gets shorter.
