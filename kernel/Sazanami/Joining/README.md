# Kaminari.Sazanami.Joining

The hash table of an equality join: the rows of one side by their key, built once by several threads, then searched by
any number. Look here before writing a probe of your own; to number the distinct keys themselves (a grouping, a
partitioned write) use `Grouping/KeyGroups`.

| You need | Use |
|---|---|
| How keys of some column types are hashed and compared, with nulls equal or not | `JoinKeys` |
| The array by key behind some of its tables | `JoinPlaces` (through `JoinTable` alone) |
| The table over a side's key columns (flat blocks, which must outlive it) | `new JoinTable(keys, columns, length, threads)` |
| For each row of a block how many rows of the table have its key, and where | `JoinTable.Find`, with a `JoinTable.Memory` per thread |
| The rows of the table that some row found, from a byte per key found | `JoinTable.Marked` |
| Whether no key has two rows, the rows that have a key at all, the distinct keys | `IsUnique`, `Rows`, `Distinct` |
| The rows found taken from a column | `Blocks/BlockKernels.Take` |

## How it works

* **Keys** are equal as grouping keys are (`Grouping/README.md`). With nulls not equal a row with a null key is in no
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
* **Rows are given by number**, never values: whoever joins takes the columns it needs.
