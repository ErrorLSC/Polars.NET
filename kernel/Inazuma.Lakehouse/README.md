# Kaminari.Inazuma.Lakehouse

Delta tables in directories of this machine as tables of the managed query engine (`kernel/Inazuma`): read by queries, and made,
written, changed and kept by SQL. What the log says and how it is committed is Seseragi's (`kernel/Seseragi/Lakehouse/Delta`);
this project runs the queries whose rows go in and out. Everything is internal: `api/Kaminari` reaches it through
`Query.ScanDelta`, `delta_scan(...)` and `Lakehouse.Delta`.

## Which one to use

| You need | Use |
|---|---|
| The table in a directory, the newest version at each run or a named one | `DeltaTable.OpenAsync`, over a row type's members with a type argument |
| One version as a source of the engine | `DeltaBatchSource`, over Seseragi's `DeltaScan` |
| Tables by name in a directory and its folders, each one object however it is named | `DeltaDirectory`, whose tables are `LakeTable`s |
| The table a statement writes to: its columns with their defaults, its rows with their places | `DeltaTarget` |
| CREATE TABLE, CREATE OR REPLACE TABLE | `DeltaDefinition.Of`, given to `DeltaWrite` |
| Rows added, or a new table filled by a query | `DeltaWrite.Plan`, then `RunAsync` |
| UPDATE, DELETE, TRUNCATE, MERGE | `DeltaWrite.Plan` for the new values, then `ChangeAsync` |
| OPTIMIZE: small files put together, ZORDER BY, clustering | `DeltaWrite.OptimizeAsync`, after `DeltaUpkeep.EnsureLaidOut` |
| RESTORE, VACUUM | `DeltaUpkeep.RestoreAsync`, `VacuumAsync` |
| ALTER TABLE | `DeltaAlteration.RunAsync` |
| The commits of a table as rows | `DeltaHistory.ReadAsync` |
| A statement run again when another writer came first | `DeltaWrite.RetriedAsync` |

## Files

| File | What it holds |
|---|---|
| `DeltaTable.cs` | `DeltaTable`: an `OutsideTable` that looks for the newest version each time it is looked up, and reads the log again only where there is another. |
| `DeltaBatchSource.cs` | `DeltaBatchSource`: a version as a `DatasetBatchSource`; the files the log does not rule out, and its row counts and bounds for the optimizer. |
| `DeltaDirectory.cs`, `LakeTable.cs` | The tables of a directory: found by name in any case, listed, known as missing while there is none. |
| `DeltaTarget.cs` | `DeltaTarget`: a directory and the version a statement reads, its columns as SQL sees them, its rows with the file and number of each. |
| `DeltaDefinition.cs` | `DeltaDefinition`: metadata, protocol and clustering of a table that is made, and the transaction that makes it or puts it in the place of another. |
| `DeltaDefaults.cs` | `DeltaDefaults`: a default that is declared, worked out once to see that its column can hold it. |
| `DeltaWrite.cs` | `DeltaWrite`: a query's rows planned in the table's types, with generated columns and a column for each check; written and committed. |
| `DeltaWrite.Changes.cs` | `DeltaChange`, and the files of an update, a delete or a merge: removed, marked in deletion vectors, or written again; change data. |
| `DeltaWrite.Optimize.cs` | The bins of Seseragi's `Compaction` and the cubes of its `Cubes` read, laid out by the engine and written. |
| `DeltaFiles.cs` | `DeltaFiles`: batches into Parquet files split by partition, size, rows or bucket, on Seseragi's `DatasetSink`. |
| `DeltaUpkeep.cs` | Versions opened and brought back, old files deleted, what an OPTIMIZE may say of a table. |
| `DeltaAlteration.cs` | The changes of columns, constraints, clustering and properties, by Seseragi's `AlterTable`. |
| `DeltaHistory.cs` | The commits as a table under Spark's names. |

## Rules

* **A statement reads one version.** Its rows are worked out over the snapshot of its `DeltaTarget`. A conflicting commit runs the whole statement again over what the table is then, from planning on.
* **Nothing of a failed write stays.** Files are made through a `TrackingFileSystem`, which deletes them again unless the commit landed; batches of a query are the reader's to dispose.
* **A row's place** is its file's index in the snapshot and its number in the file, deleted rows counted (`SqlChanges.File`, `SqlChanges.Row`): always the last two columns. What a query gives for a write has the table's columns first, in its order, then the checks, then the mark of a MERGE and the places.
* **Plans are made here, queries by the caller.** A method that reads rows of the table takes a `compile` function, so that they run with the caller's settings.
* **Refusals of a table** are Seseragi's `DeltaException` family. Where a statement can say what to do instead, it is a `SqlTableUnreadable` with a hint, which the catalog puts at its place in the text.
* **One body for both modes:** every method that waits takes `async`; false, it is done when it returns, on the calling thread.
* **No directory is named but by its own name:** a part of a name with a separator in it is refused before this project sees it, and `DeltaDirectory.Find` looks among the names there are.
* Tables whose rows have ids (row tracking) are added to, but their rows are not updated, deleted, merged or optimized; identity columns take no new rows.

## Testing

`tests/Kaminari.Tests`: `DeltaScanTests.cs` (reading), `LakehouseTests.cs` (names, versions, lookups), `LakehouseWriteTests.cs` (statements that write).
