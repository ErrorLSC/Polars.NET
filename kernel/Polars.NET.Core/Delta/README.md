# Polars.NET.Core.Delta

The engine side of Delta Lake: everything a Delta operation does with rows. The managed kernel
(`Kaminari.Seseragi.Lakehouse.Delta`) reads and commits the log; this folder turns a snapshot into a lazy frame,
streams frames into data files, plans row-level changes in the engine and hands the kernel the actions to commit.
The public C# and F# APIs reach it through `Wrappers/Wrappers.Delta.cs` and `Wrappers/Wrappers.Catalog.cs`.

## Which one to use

| You need | Use |
|---|---|
| A table (a version or a time, or a change-feed range) as a lazy frame | `DeltaKernelScan.ScanPath` / `ScanPathAsync`, `ReadChangeFeed` / `ReadChangeFeedAsync` |
| Rows written to a table (append, overwrite, create) | `DeltaKernelWrite.Write` / `WriteAsync` |
| CREATE / REPLACE / CREATE OR REPLACE TABLE | `DeltaKernelCreate` |
| DELETE, UPDATE, MERGE | `DeltaKernelDelete`, `DeltaKernelUpdate`, `DeltaKernelMerge` (clauses from `Merging/`) |
| OPTIMIZE (compaction, Z-order, clustering), REORG … APPLY (PURGE) | `DeltaKernelOptimize` |
| ALTER TABLE (properties, features, columns, constraints, defaults, UniForm upgrade), DESCRIBE DETAIL | `DeltaKernelAlter` |
| SHALLOW CLONE, CONVERT TO DELTA | `DeltaKernelClone`, `DeltaKernelConvert` |
| VACUUM, RESTORE, DESCRIBE HISTORY | `DeltaKernelVacuum`, `DeltaKernelHistory` |
| A table's storage (local or object store, catalog-managed when a catalog scope is active) | `TableStorage.Open` |
| Cloud settings, and the kernel's file system on an object store | `CloudArgs`, `ObjectStoreFileSystem` |
| Data files streamed into files split by keys, size and rows (Delta and Iceberg) | `ManagedSink.Sink` / `SinkKeyed` |
| A commit followed by a checkpoint when one is due | `DeltaKernelWrite.CommitAsync` |

## Rules

* **The kernel commits, this folder computes.** Every commit is a kernel `Transaction`; files are written first and
  deleted again when the commit does not land (`TrackingFileSystem`, through `DmlTable`).
* **Engine work off the caller's thread.** An operation's engine part runs through `EngineWork` (a thread of its own
  for asynchronous callers); its storage calls are awaited.
* **Retried on conflicts.** DML and OPTIMIZE run again from a fresh snapshot when a concurrent commit conflicts
  (`ConflictRetry`, jittered doubling waits).
* **Spark's semantics.** Partition text, statistics, protocol upgrades, metrics, refusals and expression binding
  (constraints, generated columns, defaults: `SqlFrontend.BindSparkExpression`) follow delta-spark. Names written
  to an existing table match its columns without regard to case.
* **Refusals are the kernel's `DeltaException` family**, never rewrapped.

## Files

| File | What it holds |
|---|---|
| `DeltaKernelScan.cs` | `KernelScanOptions`, `DeltaKernelScan`: a snapshot (or a change-feed range) as one lazy frame: partition values as constants, deletion vectors applied, logical names under column mapping, widened columns cast up, row-tracking ids, variant tables through the managed Parquet reader. Shared helpers DML, merge and write use (`ScanFile`, `FileScanContext`, `RowIsListed`, `EngineType`, `CastTo`, `Combine`). |
| `DeltaScanOrigin.cs` | How a scan was made (version and a re-scan callback), so the LINQ/SQL compiler can scan again with a row filter that skips files. |
| `VariantColumns.cs` | `variantAsJson`: every variant column, at any depth, as Spark's `to_json` text. |
| `DeltaKernelWrite.cs` | `KernelWriteOptions`, `KernelWriteMode`, `DeltaKernelWrite`: writes (modes, schema evolution, identity, defaults, generated columns, constraints, names in the table's spelling); `WriteFiles` / `WriteChangeFiles` for DML and OPTIMIZE; engine → Delta types; partition values; a new table's metadata and protocol (`NewTableMetadata`, `ProtocolFor`); `CommitAsync`, `TryCheckpointAsync`. |
| `ManagedSink.cs` | Engine batches streamed into data files through Seseragi's `DatasetSink`, split by keys, size and rows, with field ids and Parquet maps (Delta and Iceberg). |
| `DeltaKernelCreate.cs` | CREATE / REPLACE / CREATE OR REPLACE TABLE with identity, generated and default columns and clustering; a catalog-managed table's version 0. |
| `DeltaKernelClone.cs` | Shallow CLONE (the source's files by absolute path) and CONVERT TO DELTA of a Parquet directory. |
| `DeltaKernelVacuum.cs` | VACUUM (full or lite, dry run, retention check). |
| `DeltaKernelHistory.cs` | RESTORE (by version or time) and DESCRIBE HISTORY (entries or flattened JSON). |
| `DeltaKernelDml.cs` | `ConflictRetry`; `DmlTable` (the opened table: rollback tracking, feature flags, candidate scans, matching rows, live rows); `RowsByFile` (touched rows per file as roaring bitmaps); `DmlPlan` (removes, adds, change files, deletion-vector marking, `DropRows`). |
| `DeltaKernelDelete.cs`, `DeltaKernelUpdate.cs` | DELETE and UPDATE: per file, removed, marked in a deletion vector or rewritten; change data for the feed. |
| `DeltaKernelMerge.cs` | MERGE: names in the table's spelling (source columns and struct fields, keys, assignments, the columns clauses read: Spark's case-insensitive matching); candidate files pruned by the source's key range, a full join, the first clause that holds per row; two passes (actions, then new rows streamed); schema evolution, identity, defaults, generated columns; Spark's metrics and cardinality rule. |
| `DeltaKernelIdentity.cs` | Identity values for written rows, new high water marks, Spark's identity refusals. |
| `DeltaKernelOptimize.cs` | OPTIMIZE (compaction bins, Z-order, liquid clustering incl. FULL), REORG … APPLY (PURGE) and the generic `ReorgAsync` that drop-feature and UniForm-upgrade rewrites use. |
| `DeltaKernelAlter.cs`, `.Table.cs`, `.Constraints.cs` | ALTER TABLE: properties, features, clustering, column rename/drop/widen/move, comments, DROP NOT NULL, UniForm upgrade (`EngineRewriter` for drop-feature rewrites); ADD COLUMNS, UNSET TBLPROPERTIES, DESCRIBE DETAIL; CHECK constraints (checked against the rows first) and column defaults. Columns a constraint or generated column reads are not dropped, renamed or retyped. |
| `DeltaConstraintCheck.cs` | CHECK constraints and invariants bound with Spark's semantics and enforced on written rows (first violating row reported as Spark prints it); the binder's view of a schema (`Columns`, `Bind`, `ColumnValue`); `RefuseDependents`. |
| `DeltaColumnDefaults.cs` | Column defaults as engine constants for rows that lack the column; a default checked when declared. |
| `DeltaGeneratedColumns.cs` | Generated columns as engine expressions: computed where rows lack them, recomputed where an update or merge changes a row. |
| `TableStorage.cs` | `TableStorage.Open` (local or object store, wrapped as catalog-managed inside a `CatalogScope`), `RootOf`. |
| `ObjectStoreFileSystem.cs` | `CloudArgs` (provider from the URL scheme) and the kernel's `IWritableFileSystem` on object stores: the managed `CloudStorage` clients when they serve the location, else the engine's native store. |
| `ManagedStores.cs` | The store for URL file lists (one per bucket behind a `RoutingFileStore`), `IsUrl`. |
| `HostCredentials.cs` | Renewable credential sources by id, and the native credential callback. |

## Testing

`tests/Polars.CSharp.Tests/IO/Delta*.cs` and `tests/Polars.FSharp.Tests/Seseragi*.fs` / `DeltaTests.fs` run the
operations end to end; `Polars.Config.Tests` holds the ones that change process-wide settings; the Spark comparisons
and object-store tests live in `Polars.Integration.Tests/Delta`.
