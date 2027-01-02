# Kaminari.Sazanami.Grouping

The distinct keys of a few key columns over a run of Arrow batches, each numbered once: what a partitioned write
groups rows by, and what a probe (an equality delete, a join's build side) looks keys up in. Look here before writing a
hash table of composite keys, or serializing keys per row to group them, of your own.

## Which one to use

| You need | Use |
|---|---|
| Each row's group within its batch, and each group's id across all batches (new keys numbered in order of first appearance) | `KeyGroups.Assign` |
| The group of each row of another batch, without adding keys (a probe, an anti-join's membership test) | `KeyGroups.Find(keys, nullsEqual, groups)` |
| A batch's rows put in group order, from the ids `Assign` gives | `Ordering.CountingSort.Permutation`, then `Arrow.Compute.ArrowTake` |
| Each row's group by columns given as column blocks, over all blocks (an aggregation); the keys of the groups as blocks | `KeyGroups.Assign(keys, types, groups, scratch)` / `KeyGroups.Keys` |
| The keys of groups someone else found (rows that come group after group: the row each group starts at), listed and read back, never looked up | `KeyGroups.Append(keys, types, rows, scratch)` / `KeyGroups.Keys` |
| The keys of two tables put together (each filled by a thread), or a range of one's groups | `KeyGroups.Merge` |
| Groups, or rows that are not grouped yet, by partitions of their keys' hashes; a table put in that order | `KeyGroups.Partition`, `KeyGroups.Seal` |
| Partitions told by some of the keys' columns, so that groups by those columns (and others with them) lie in one each | `KeyLead`, given to the tables as `KeyGroups.Lead` |
| Keys of several whole numbers, dates or booleans held as one number each, in all tables of a grouping | `KeyPacking`, given to the tables as `KeyGroups.Packing` |
| Tables without a key in common laid side by side | `KeyGroups.Concatenate` |
| One table that several threads number their rows by at once | `KeyGroups.Shared`, and for each thread a `KeyGroups.Over` of it |
| The number of distinct keys seen; forgetting them | `Count` / `Clear()` |

| A list, map or struct hashed where it lies in a block, written as bytes that compare as the values do, compared with such bytes, and read back from them | `NestedKeys` (`Hash`, `Encode`, `Matches`, `Decode`) |
| An array of lists, maps or structs as binaries a sort takes in its place | `NestedKeys.Encoded` |

The other types of the folder (`KeyKind`, `BatchKey`, `StoredKeys`, `KeyImage`, `KeyCodes`, the key readers) are how `KeyGroups`
reads and stores keys.

## KeyGroups

`new KeyGroups(keyCount, emptyIsNull)` groups by `keyCount` columns (at least one).

* **`Assign(keys, ids, groups, firstRows)`** takes one batch's key columns (all of one length) and fills, for that
  batch:
  * `ids`: each row's group within the batch, `0..`, in order of first appearance in the batch (dense, as
    `CountingSort` wants them);
  * `groups`: each batch group's global id (keys not seen before are added and numbered on);
  * `firstRows`: the row where each batch group first appears.

  It returns the batch's group count. Each span must hold at least the batch's rows.
* **`Find(keys, nullsEqual, groups)`** gives each row's global group, or -1 for a key never assigned, and returns how
  many rows were found. With `nullsEqual`, a null key value equals a null (as `Assign` groups them); without, a row
  with a null key value finds nothing (SQL equality). The caller always says which.
* **`Assign(keys, types, groups, scratch)`** takes column blocks and gives each row's global group at once. Keys of a few
  bytes in all are looked up by a 64-bit code first (`KeyCodes`, which turns itself off for longer or many keys), a single whole number (or date, or time) by an
  array over the range of the keys where that takes no more room than the table's slots (`KeyPlaces`). The others are hashed, and a block's rows looked up together: first the slots of all, then the keys. A
  table takes blocks alone or arrays alone. **`Keys`** gives a column of the groups' keys as they were compared.
* **`Packing`** (a `KeyPacking` shared by all tables that are merged with one another; keys of two or more columns, as blocks) holds a key as one number of 64 bits, and no hash beside
  it: 8 bytes a group where three columns of 64 bits take 35. The layout (`KeyLayout`) is made once, of the first 512 keys of whichever table has them first, the bits left over shared out as
  room for values to come. A table that meets a key without a place in it holds its keys by columns from then on: the groups are the same, only slower. A key that has a code is hashed by
  it in every table, however that holds it, so it is in one partition in all.
* **`Merge(other, groups)`** takes in another table's keys by the hashes it kept, and tells each of its groups' id here.
* **`Append(keys, types, rows, scratch)`** lists the keys of the given rows as new groups without looking whether a key is there
  already, stored as `Assign` stores them (normalized). Such a table has no hashes and no slots: its keys are only read back, and
  every lookup (`Assign`, `Find`, `Merge`, `Partition`) throws `InvalidOperationException`; a table that assigned keys lists none.
  `Reserve(groups)` makes the room before the first key.
* **Columns keep their first batch's kind and type.** A later batch may change a string or binary column's layout
  (plain, large, view) or send a dictionary of the same value type; another type throws `ArgumentException`. Lists,
  maps and structs are keys of blocks alone (see below); as arrays they are not (`NotSupportedException`).
* **Memory:** the keys seen live in native memory, column by column; `Clear()` forgets them and keeps the memory,
  `Dispose()` frees it. `ScratchBytes` is what it holds.
* **Not thread-safe**, `Find` included: a probe shared by threads reading side by side takes a lock. The exception is a table made by `Shared`: each
  thread assigns through its own `Over(table)`, which reads the keys there side by side with others and adds new ones alone.

## Key equality

Keys are equal as the IR's grouping takes them (`kernel/Samidare/IR/SEMANTICS.md`, Grouping keys):

* null equals null, column by column;
* every floating NaN is one value, and -0.0 equals 0.0;
* strings and binaries by their bytes, whatever their layout;
* dictionary arrays by the values their entries stand for;
* other values by what they store.

Lists, maps and structs (column blocks alone) are equal as the IR's rule of such values says (SEMANTICS.md, "Lists,
structs and maps as values"): item by item, field by field, entry by entry, a null inside equal to a null. One walk of a
value serves three ends (`NestedKeys`): its hash where it lies, bytes that compare as the values do, and the comparison of
a row with such bytes. A row is hashed in place and compared in place with the bytes of the key found; only a new key is
written, into the bytes the table holds, and the keys read back (`Keys`) are made of those: normalized inside too. The
same bytes are what a sort takes for such a column (`NestedKeys.Encoded`): direction and whole nulls stay the sort's.

`emptyIsNull` (per column, off by default) takes an empty string or binary as null, as Hive partition values do.

Keys are hashed and compared column by column, never serialized per row: a value of up to 64 bits is its own
normalized image, a 128-bit value is itself, and a string or binary is imaged by its length and first 12 bytes (the
layout of an inline Arrow view), its whole bytes compared only when the images agree and it is longer than that.
