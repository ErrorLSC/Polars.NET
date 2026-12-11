# Kaminari.Seseragi.Files.Pruning

Pruning by statistics, for every format: a row filter of the query compiler's IR (Samidare `ScalarExpr`, semantics
in Samidare's `IR/SEMANTICS.md`) compiled into a tree that bounds the outcomes the filter may give on the rows of a
unit, from the unit's statistics. A unit whose outcomes lack true holds no row the filter keeps and is not read.
Each format names its columns and gives its own units: Parquet row groups and pages
([Parquet/Pruning](../Parquet/Pruning/README.md)), ORC stripes and row groups (`Orc/OrcStripePruning`), Delta files
(Lakehouse `FileSkipping`) and Iceberg files (Lakehouse `DataFileSkipping`). Internal.

## Which one to use

| You need | Use |
|---|---|
| A filter compiled for pruning | `new FilterCompiler(columns).Compile(filter)` (null: it can rule nothing out); `Leaves` and `EqualityLeaves` tell which leaves it tests |
| The columns of a schema a format describes in its own types | `PruneTree` (`AddStruct`, `AddLeaf`: a leaf's `LeafColumn`, its Arrow type and how its bounds are stored, or null for one numbered but not compared) |
| The columns of a schema with its own tree | a `PruneColumns` of the format's (`Find` a column or struct field by name, `Leaf` what a leaf holds), as Parquet's `ParquetPruneColumns` |
| A unit's outcomes | `PruneNode.Evaluate` with the format's `IUnitStatistics` (`TryGet` a leaf's `LeafStatistics`, `MightContain` from a Bloom filter) |
| A leaf's rules: its stored bounds decoded, a literal in its stored form, a Bloom filter's keys | `LeafDomain` (`Create`, `TryConvert`, `TryCompareBounds`, `BloomKeys`) |

## What is modelled

* **Outcomes** are sets of true, false and null (Kleene logic, as the IR defines it), each an over-approximation: an
  outcome is left out only when it is impossible, and whatever is not modelled may give anything (`UnknownNode`),
  which only makes pruning weaker.
* **Leaves**: top-level columns and struct fields reached by `StructFieldByName`, those the format's columns describe,
  seen through casts that keep every value's order (the cast checked against the leaf's Arrow type). Integers (signed and unsigned), decimals, dates, times, timestamps
  and booleans compare as exact integers; FLOAT, DOUBLE and FLOAT16 as doubles, NaN above every number; strings byte by
  byte (code point order). Bounds are stored as `StoredBounds` says (little-endian
  numbers of 1, 2, 4 or 8 bytes, big-endian decimals of a fixed or any length, UTF-8); a type and storage that do not
  fit (binaries, INT96, intervals) are not compared.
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

## The files

| File | What it holds |
|---|---|
| `FilterCompiler.cs` | `FilterCompiler` |
| `PruneColumns.cs` | `PruneColumns`, `PruneColumn`, `PruneTree` |
| `PruneNodes.cs` | `Outcomes`, `LeafStatistics`, `IUnitStatistics`, `PruneNode` and its kinds (`UnknownNode`, `ConstantNode`, `AndNode`, `OrNode`, `NotNode`, `NullTestNode`, `CoalesceNode`, `LeafNode`), `LeafTest`, `Signs` |
| `ExpressionPruning.cs` | `Interval`, `IntegerRange` and its kinds (`LeafRange`, `ConstantRange`, `ArithmeticRange`, `NegateRange`, `CastRange`), `RangeCompareNode`, `LeafPairNode`, `ComparePruning` |
| `LeafDomain.cs` | `LeafDomain`, `LeafColumn`, `StoredBounds`, `DomainKind`, `LiteralShape`, `Bound` |
