# Kaminari.Seseragi.Files.Parquet.Pruning

Pruning by statistics: a row filter of the query compiler's IR (Samidare `ScalarExpr`, semantics in Samidare's
`IR/SEMANTICS.md`) compiled into a tree that bounds the outcomes the filter may give on the rows of a unit, from the
unit's statistics. A unit whose outcomes lack true holds no row the filter keeps and is not read. The Parquet reader
prunes row groups (by their statistics, then their Bloom filters) and pages (by column indexes); ORC stripes and row
groups (`Orc/OrcStripePruning`), Delta files (Lakehouse `FileSkipping`) and Iceberg files (Lakehouse
`DataFileSkipping`) compile their filters here too, each giving its own statistics. Also here: the row orders a
footer declares and proves. Internal.

## Which one to use

| You need | Use |
|---|---|
| A filter compiled for pruning | `new FilterCompiler(tree, meta, options).Compile(filter)` (null: it can rule nothing out); `Leaves` and `EqualityLeaves` tell which leaves it tests |
| A unit's outcomes | `PruneNode.Evaluate` with an `IUnitStatistics` (`RowGroupStatistics` for a row group, with its Bloom filters when loaded) |
| The rows of a row group its pages' column indexes keep | `PagePruning.Keep` |
| A leaf's statistics rules, its stored bounds decoded, a literal in its stored form | `LeafDomain` (`Create`, `TryConvert`, `TryCompareBounds`, `BloomKeys`) |
| The order a row group declares, by leaf path | `SortOrders.Declared` |
| The order the footer proves for the whole file | `SortOrders.Proven` (`ParquetMetadata.FileOrder`) |

## What is modelled

* **Outcomes** are sets of true, false and null (Kleene logic, as the IR defines it), each an over-approximation: an
  outcome is left out only when it is impossible, and whatever is not modelled may give anything (`UnknownNode`),
  which only makes pruning weaker.
* **Leaves**: top-level columns and struct fields reached by `StructFieldByName`, with no repeated ancestor, seen
  through casts that keep every value's order. Integers (signed and unsigned), decimals, dates, times, timestamps
  and booleans compare as exact integers; FLOAT, DOUBLE and FLOAT16 as doubles, NaN above every number; strings byte by
  byte (code point order). INT96, intervals, binary and unsigned decimals are not compared.
* **Predicates**: comparisons with a literal (on either side), null-safe equality, `IN` lists (SQL's and .NET's
  `Contains` null rules), `IS NULL` / `IS NOT NULL` / `IS NAN` of a leaf or of a predicate, `StartsWith`, `NOT`,
  Kleene `AND` / `OR`, `Coalesce` with a literal fallback; integer arithmetic (`+ - * / %` and casts between integer
  types, interval arithmetic that gives up wherever a value might wrap) compared with a literal or another such
  value; two floating or two string leaves compared.
* **Literals** convert into a leaf's stored form by Samidare's `LiteralConversion`, the rules the late
  materialization's lowering shares: a literal finer than the stored unit (2.5 against integers) lies between two
  stored values; one that does not convert keeps every unit.
* **NaN guards**: a conjunct keeping a floating leaf away from NaN (as the C# front end guards `>`, `>=` and `!=`) lets
  the other conjuncts of its conjunction ignore NaN there.

## Statistics rules

As pyarrow and Arrow C++ read them (probed): with column orders, only `min_value` / `max_value`, and only under an
order that fits the type (`TYPE_DEFINED_ORDER`, or `IEEE_754_TOTAL_ORDER` for floating leaves); without, only the
deprecated `min` / `max` of signed fixed-width physical types. A leaf whose value count is not the row group's rows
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
| `FilterCompiler.cs` | `FilterCompiler`, `RowGroupStatistics` |
| `PruneNodes.cs` | `Outcomes`, `LeafStatistics`, `IUnitStatistics`, `PruneNode` and its kinds (`UnknownNode`, `ConstantNode`, `AndNode`, `OrNode`, `NotNode`, `NullTestNode`, `CoalesceNode`, `LeafNode`), `LeafTest`, `Signs` |
| `ExpressionPruning.cs` | `Interval`, `IntegerRange` and its kinds (`LeafRange`, `ConstantRange`, `ArithmeticRange`, `NegateRange`, `CastRange`), `RangeCompareNode`, `LeafPairNode`, `ComparePruning` |
| `LeafDomain.cs` | `LeafDomain`, `DomainKind`, `LiteralShape`, `Bound` |
| `PagePruning.cs` | `PagePruning` |
| `SortOrders.cs` | `SortOrders` |
