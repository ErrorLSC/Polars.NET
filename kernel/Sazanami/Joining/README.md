# Kaminari.Sazanami.Joining

The two ways to find the rows of an equality join. The hash table: the rows of one side by their key, built once by
several threads, then searched by any number. The merge: for two sides that come in the order of the keys, the pairs of
rows that join, read off both sides in one pass with nothing built. Look here before writing a probe or a merge of your
own; to number the distinct keys themselves (a grouping, a partitioned write) use `Grouping/KeyGroups`.

| You need | Use |
|---|---|
| How keys of some column types are hashed and compared, with nulls equal or not | `JoinKeys` |
| The array by key behind some of its tables | `JoinPlaces` (through `JoinTable` alone) |
| The table over a side's key columns (flat blocks, which must outlive it) | `new JoinTable(keys, columns, length, threads)` |
| For each row of a block how many rows of the table have its key, and where | `JoinTable.Find`, with a `JoinTable.Memory` per thread |
| The rows of the table that some row found, from a byte per key found | `JoinTable.Marked` |
| Which values one column of the keys has, to leave out rows by it alone: a bit for each number between the least and the greatest | `JoinTable.MarksOf` → `KeyMarks.Keep`, `Values`, `Distinct` |
| Whether no key has two rows, the rows that have a key at all, the distinct keys | `IsUnique`, `Rows`, `Distinct` |
| The rows of each key that has several, key by key (to put them in an order of your own) | `JoinTable.KeysWithSeveralRows`, by `KeyChunks` |
| For each row of a block the one row of its key whose value (a time, say) is nearest to its own: an as-of join, with keys or without | `NearestRows`, with a `NearestRule` |
| The same where both sides come in the order of the value, alone or behind some of the keys, and the last row up to it is asked for: nothing built, a stretch of both sides at a time | `LatestRows` |
| The rows found taken from a column | `Blocks/BlockKernels.Take` |
| The pairs of rows (left, right) of two sides sorted by the keys, a buffer at a time | `MergePairs.Next`, with a `MergeKeys` per batch and one `MergeState` per join |
| The left rows that are left once the right side has ended | `MergePairs.Rest` |
| Many left rows of a key by its many right rows without their pairs written (the caller takes them as rows by rows) | `MergePairs.Next` with `runPairs` → `MergeStop.Product`, `MergeState.LeftEnd`, `Took` |
| How far a run of equal keys goes on in the next batch | `MergeKeys.EqualPrefix` |
| The first row of a batch that does not sort before a row of the other side, by halving (where a batch may be entered: the one search of the merge) | `MergeKeys.Reach`; with `behindTies` the first behind that row |
| Where the rows of a key end, from any row on (rows that come group after group, grouped as they come): the first rows compared one by one, a run that goes on by its neighbouring pairs, many at a time | `MergeKeys.RunEnd` |
| Which rows of a batch start a run of equal keys, a bit a row (the groups of rows that come group after group) | `MergeKeys.RunStarts`; `MergeKeys.TiesAtOnce` says whether every key is compared many rows at a time |

## How it works

* **Keys** are equal as grouping keys are (`Grouping/README.md`); lists, maps and structs are hashed where they lie
  (`Grouping/NestedKeys`) and compared where they lie on both sides (`Blocks/NestedBlocks.Same`). With nulls not equal a row with a null key is in no
  table and finds nothing. Keys of up to 64 bits in all are hashed by a bijection: equal hashes are equal keys, and no key
  is read again. Wider ones, and those of several columns where nulls are equal, are compared once found.
* **One whole number, date or time of a small range** is no hash at all: `JoinPlaces`, an array with a place for each number
  between the least and the greatest. `JoinTable` builds it where the range allows, and answers alike.
* **A slot per key** (16 bytes: the hash, the first row or where the rows start, how many): two keys of one hash have
  a slot each, so counts and uniqueness are a key's own. Slots are at most three quarters full.
* **Building.** The rows are scattered by the top bits of the hash into partitions of some 16K rows, in order, then each
  partition fills a range of the slots, without locks: the table is the same whatever the threads. A range that fills up
  doubles the table. The rows of a key keep their order.
* **Searching** goes 256 rows at a time, loading in one loop and choosing in the next: a loop that does both waits for
  each load in turn. A small Bloom filter in front is asked while less than 70 % of a thread's last rows were found.
* **The nearest row of a key** (`NearestRows`): the rows of each key in the order of their values, which lie beside them as numbers that sort as
  they do, and a search that halves them, 256 rows at a time without a branch. Rows that ascend within their key as they come are not
  sorted; without a key there is no table. Where the rows looked for ascend too, each search starts from the place of the one before.
* **The latest row of a key** (`LatestRows`): both sides are read forwards once, and each key's last right row is written down as it comes. Keys are numbered
  by a table all threads share (`KeyGroups.Shared`), unless all of them lead the order: then the last row that came is enough. The left rows are read block by block as the right ones
  come to them (`ILeftRows`). Whoever cuts the stretches looks after the rows that find none in their own (`Open`), by the last rows of the stretches before (`PutLast`).
* **Rows are given by number**, never values: whoever joins takes the columns it needs.

## How the merge works

* **One left batch and one right window at a time**, both read forwards only, a row at a time. A left row that sorts
  before the right row has no match; a right row that sorts before the left row is passed; at a tie the right rows of
  that key (a run) are paired with every left row of it. Pairs come in the order of the left rows, each row's matches in
  the order of the right rows. Inner, left, semi and anti joins are one loop: they differ in what is written.
* **The loop leans on no order.** No search, no skipping by steps: rows that are not in the order they are said to have
  give wrong pairs, never a read outside a batch, and every call moves a row on or stops with a reason. Keep it so:
  whether the order is checked is the source's setting, not the merge's. The one search is apart, and the caller's to use:
  `MergeKeys.Reach` halves the rows of a batch for the first that does not sort before a row; among rows out of order it
  gives some row of the batch, in as many steps.
* **The keys of a batch are read by many threads at once** (compared, their runs' ends found): nothing of them is written
  after they are made.
* **Keys are compared by `Ordering/ArrowOrder`** (the columns made once per batch, which read rows by the addresses of their
  buffers: `MergeKeys` takes the `Pins` that hold memory that is not native in place), and tie as they sort. One key of 32 or 64 bit whole
  numbers without nulls is compared as plain numbers, in a loop of its own for each direction, runs of several right rows too: up to a
  run that may go on behind the window, or that has more rows than the buffers have room for.
* **With nulls not equal** a left row with a null at any key has no match, whatever it ties with, and only the left row
  moves on: a null of a later key lies inside its group, not at an end of the side.
* **A run at the end of a window** that more rows may follow is reported, not paired (`RunAtEnd`): the caller copies it
  together with what follows of it and gives that window as the whole run (`RunDone` at the first left row of another
  key). Semi and anti joins need no run: one right row of the key decides.
* **A run of many right rows with many left rows of its key is reported, not written**, where the caller asks for it
  (`runPairs`, from `runRows` right rows on): `Product`, with the left rows of the key from the state's left row to `LeftEnd`
  (found by `MergeKeys.RunEnd`, which leans on no order) and the run at the state's right row. The caller takes some of those
  left rows with all of the run (`Took`) and calls again. One look at the left row that many pairs further on says whether a
  run is worth the closer look; the plain loop makes that look with a shift (about the left rows needed: those of the power of
  two below the run's rows), for a division or a call inside it costs every key. Pairs written before the stop are in the buffers.
* **A call stops where the buffers are full**, inside a run if need be; the state holds the left row, the right row, the
  run's end and how much of it the left row has. A new batch or window is told to the state (`NextLeft`, `NextRight`).
