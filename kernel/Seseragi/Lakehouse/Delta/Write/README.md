# Delta/Write

What every engine that writes a Delta table shares, whoever reads and writes the rows: the files' schema, names and
add actions, the definition of a new table, the expressions a table keeps, the plan and the commit of an operation.
Internal; the types are in the namespace `Kaminari.Seseragi.Lakehouse.Delta`, as the entry points they commit through
(`Transaction`, `Checkpoints`). The engines are `Polars.NET.Core` (its `Delta/` folder) and `Inazuma.Lakehouse`.

## Which one to use

| You need | Use |
|---|---|
| CREATE, REPLACE TABLE, or a write that creates: protocol, metadata, mapped schema and the transaction | `TableDefinition.Of`, with the properties as they were given and the table that is replaced; then `BeginDescribed`, or `Begin` for an operation with parameters of its own |
| CHECK constraints, generated columns and defaults bound over the table's columns | `TableExpressions` (`Checks`, `Generated`, `Defaults`; one about to be added: `BindNewCheck`, `StorableDefault`) |
| A column change refused because an expression reads the column | `TableExpressions.RefuseDependents`, which `AlterTable` asks itself |
| The path, size and Arrow schema of a data file | `DataFiles` (`PathOf`, `TargetFileSize`, `WriterSchema`, `InFile`) |
| The values of a partition as the log writes them, from a sink's `PartitionRow` | `DataFiles.PartitionValues` |
| A null where a struct's field, a struct, a list or a map may have none | `DataFiles.NullInside`, batch by batch |
| The actions of files just written | `DataFiles.Added`, and `Changes` for change data, from each one's `WrittenFile` |
| The rows an operation touches, by file | `RowsByFile`, collected with `RowsByFile.Builder` |
| The files an OPTIMIZE puts together, the partitions it is asked for, and its commit | `Compaction`; of a clustered table `Cubes` |
| The files a REORG writes again, and its commit | `Reorg`, its partitions chosen by `Compaction` |
| The actions of a DELETE, UPDATE or MERGE | `DmlPlan`: `Touch` for each file with rows of it, `MarkAsync`, the new files into `Adds` and `ChangeFiles`, then `AddTo` or `AddMergeTo` |
| A commit, with the checkpoint and log cleanup that are due after it | `TableCommits.CommitAsync` |
| An operation run again after a commit conflict | `ConflictRetry.RunAsync` |

## Files

| File | What it holds |
|---|---|
| `DataFiles.cs` | `DataFiles`, `WrittenFile`: the files' schema (field ids, physical names, map columns), names, target size, add actions with statistics, NOT NULL inside structs, a partition value as the log writes it. |
| `TableDefinitions.cs` | `TableDefinition`: a table made or replaced, and its transaction. `TableDefinitions`, what it is made of: columns checked, protocol and metadata from columns and properties, both checked, what a replaced table keeps and what it refuses. |
| `TableExpressions.cs` | `TableExpressions`: the table's Spark SQL expressions bound to the query compiler's IR, the columns they read, values as a violation shows them. |
| `DmlPlan.cs` | `DmlPlan`, `RowsByFile`: an operation's actions, collected file by file; deletion vectors merged and written. |
| `Compaction.cs` | `Compaction`: files grouped by partition and packed into bins, partitions chosen by their values, Z-order columns checked, the commit of an OPTIMIZE and its metrics. |
| `Reorg.cs` | `Reorg`: the files that hold deleted rows, dropped columns or a column's older type; the commit of a REORG. |
| `Cubes.cs` | `Cubes`, `CubeSizes`: the files of a clustered table an OPTIMIZE takes, put into cubes; their tags and commit. |
| `TableCommits.cs` | `TableCommits`: commit, then the checkpoint when one is due; a table loaded if there is one. |
| `ConflictRetry.cs` | `ConflictRetry`: an operation tried again, with a growing wait, when another writer's commit conflicts. |

## Rules

* **Nothing here reads or writes data files** (`DmlPlan` reads and writes deletion vectors, `Reorg` reads footers). The engine writes them
  through a `TrackingFileSystem` and hands over paths, sizes and footers.
* **An attempt reads the table anew.** `ConflictRetry` runs the whole operation again: a plan made from one snapshot is
  never committed onto another.
* **A failed checkpoint is not a failed write.** `TableCommits` runs after the commit, is not cancelled and only traces
  what goes wrong.
* **`DataFiles.Added` and `Changes` dispose the footers they are given**, also when they throw.
* **Rows moved are not rows changed.** Files an OPTIMIZE writes go through `Compaction.Rearranged`, and the files they
  replace are removed with `dataChange: false`.
* **Names in the log are physical, names here logical.** Partition values are keyed by logical names until
  `DataFiles.Logged` keys them for an action.
