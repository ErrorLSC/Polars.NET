# Polars.NET.Core.Iceberg

The Polars side of Apache Iceberg: everything an Iceberg operation does with rows. Seseragi's kernel
(`kernel/Seseragi/Lakehouse/Iceberg`) reads metadata and manifests and commits snapshots; this folder hands a snapshot to
Polars as a lazy frame, streams frames into data files, finds the rows a change touches and gives the kernel the files to
commit. Tables are found at a path or through a REST catalog. The C# and F# APIs call it directly.

## Which one to use

| You need | Use |
|---|---|
| A table (a snapshot, a branch or tag, a time) as a lazy frame | `IcebergKernelScan.Scan` / `ScanAsync` |
| A table made, rows appended or overwritten, DELETE, UPDATE, MERGE, at a path | `IcebergKernelWrite` |
| The same, and every other operation, on a catalog's table | `IcebergRestCatalogHandle` |
| ALTER TABLE, branches, tags, rollback | `IcebergAlter`: its factories make `IcebergAlteration`s, any number go into one commit |
| Snapshots expired, orphan files removed, data files compacted or Z-ordered, manifests rewritten, a staged snapshot published | `IcebergMaintenance` |
| What a table is, its snapshots, refs and history | `IcebergKernelDetail` |
| Rows into data files of a table, without a commit | `IcebergKernelWrite.WriteDataFiles` |
| The files a predicate may match, or the rows of chosen files with their positions | `PlannedScans`, `IcebergRowLevel.Find` |

## Files

| File | What it holds |
|---|---|
| `IcebergKernelScan.cs` | The managed scan: planned when the frame is made, manifests and files read as it runs, Polars' filter used to leave files and rows out; row lineage columns. `ScanHooks`: what a row-level change asks of a scan. |
| `IcebergKernelWrite.cs` | Tables at a path opened, made and written; `CommitAsync` (the save modes) and `WriteDataFiles`, which the catalog handle shares; a new table's properties checked. |
| `IcebergWriteColumns.cs` | Rows and a table's columns: aligned by name and cast where no value changes, types of Polars and Iceberg each way, the schema files are written with, write defaults. |
| `IcebergWriteSettings.cs` | The table properties that say how files are written: format, codec, sizes, delete files. |
| `IcebergSortKeys.cs` | The table's sort order, or a Z-order curve, as a sort of Polars. |
| `IcebergRowLevel.cs` | Which mode a change is made in, the candidates of a predicate; `PlannedScans`: the scans of one snapshot, planned once. |
| `IcebergCopyOnWrite.cs` | Files whose rows all match removed, those with some written again without them; `overwriteWhere`. |
| `IcebergMergeOnRead.cs` | Deleted rows as position delete files (format version 2) or deletion vectors (3). |
| `IcebergUpdate.cs`, `IcebergMerge.cs` | UPDATE and MERGE in either mode; MERGE by the clauses and the join of [`Merging/`](../Merging/README.md). |
| `IcebergRowLineage.cs` | The row ids and sequence numbers that rows written again carry. |
| `IcebergMaintenance.cs` | Maintenance at a path, and its bodies over any commit target. |
| `IcebergAlter.cs` | `IcebergKernelSortField`, `IcebergAlteration`, `IcebergAlter`. |
| `IcebergKernelDetail.cs` | The detail of a table, and its `snapshots`, `refs` and `history` as frames, as Spark's metadata tables have them. |
| `IcebergTableFiles.cs` | A table's storage: its own, and the others its properties send files to, opened when first needed. |
| `IcebergRestCatalogHandle.cs` | A REST catalog's namespaces and tables, and every operation above on them, with the credentials it vends. |

## Rules

* **One body for paths and catalogs.** An operation takes the storage (`IcebergTableFiles`) and the table it commits to
  (`ICommitTarget`: a `PathTarget` or a `RestTarget`). What opens them differs, the rest does not.
* **Plan, then commit.** Row-level changes and compaction find rows and write files as `EngineWork`, and give back one
  operation to commit. A conflict deletes those files and plans again over the table as it is then. Commits without a conflict are repeated by the kernel.
* **`IcebergCommitStateUnknownException` leaves the files**: the commit may have landed. Any other failure deletes them.
* **Names match exactly**, columns of a source and of an assignment too, unlike in Delta. Columns the table lacks are refused, not added, unless the schema may evolve.
* **Values are never changed on the way in**: a type is cast only where each value stays what it is, the rest is refused by column. UPDATE and MERGE cast what they assign, and fail on a value that does not fit.
* **Row lineage** (format version 3) goes along wherever rows are written again: rows that move keep both columns, updated ones their id.
* **A branch is read by the table's current schema**, and named branches, tags and write-audit-publish ids are checked before any row is written.
* **Expressions and frames are consumed** where a parameter says so; the operations below the entry points borrow theirs, since an attempt may come again.
* Data files go through `ManagedSink` of the [`Delta/`](../Delta/README.md) folder, whatever their format.

## Testing

`tests/Polars.CSharp.Tests/IO/Iceberg*.cs` and `tests/Polars.FSharp.Tests/Iceberg*.fs` run the operations end to end;
comparisons with Spark and the catalogs in containers are in `tests/Polars.Integration.Tests/Iceberg`.
