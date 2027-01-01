# Kaminari.Seseragi.Lakehouse.Iceberg

A managed Iceberg kernel, for tables of format versions 1 to 3 (read) and 2 and 3 (written): it reads a table's
metadata and manifests into the data files of a scan with the deletes that apply to them, commits snapshots and schema,
partitioning, property and ref changes, and plans the table's maintenance, as Iceberg's Java library does. Rows are
written by its caller (`Polars.NET.Core`'s `Iceberg/` folder, on the Seseragi writers), which hands it the files to
commit. Storage is any `IFileSystem` / `IWritableFileSystem` of the Lakehouse engine; the catalog client is in
`Catalog/IcebergRest`.

The root namespace holds the exceptions only; everything else is internal, in the folders below.

## Which one to use

| You need | Use |
|---|---|
| A table's metadata (schemas, specs, snapshots, refs, properties) | `Metadata/MetadataFiles.Load`; `Metadata/MetadataParser.Parse` for JSON at hand |
| The data files of a snapshot, a branch, a tag or a time, with their deletes | `Scan/TableScan.Plan`, then `TasksFor` and `DatasetFiles` |
| The files a filter may match | `Scan/DataFileSkipping.Create`, given to `TableScan.TasksFor` |
| A new table at a path | `Writing/NewTables`, then `Writing/PathTables.Create` (or `StageAsync`, made by its first commit) |
| Rows' partition values and directories | `Transforms/PartitionKeys` |
| The manifest entry of a file written | `Writing/DataFileMetrics` (Parquet), `OrcDataFiles`, `AvroDataFiles` |
| Files appended, replaced or deleted from, as one snapshot | a `Writing/SnapshotOperation` (`AppendFiles`, `OverwriteFiles`, `DeleteFiles`, `ReplacePartitions`, `RowDelta`) |
| Rows deleted, updated or merged, or data files compacted: planned on the rows there are, and again on a conflict | `Writing/PlannedCommit`, with the operations of a `Writing/RowLevelChange` |
| A change of schema, partitioning, sort order, properties, format version or refs | `Evolution/AlterTable.RunAsync` with `TableEdit`s |
| A staged or branched snapshot applied to `main` | `Writing/CherryPick.RunAsync` |
| Old snapshots expired, orphan files found, data files compacted or Z-ordered, manifests rewritten | `Maintenance/` |
| What went wrong | `IcebergException`; `IcebergTableNotFoundException` when there is no table |

## Folders

| Folder | What it holds |
|---|---|
| [`Metadata/`](Metadata/README.md) | The model of a table and its types, its JSON read, the current metadata file found. |
| [`Manifests/`](Manifests/README.md) | Manifest lists and manifests read: the files a snapshot holds. |
| [`Transforms/`](Transforms/README.md) | The partition transforms over columns: buckets, partition keys, partition directories. |
| [`Scan/`](Scan/README.md) | A snapshot as datasets to read: planning, file skipping, deletes, defaults, row lineage. |
| [`Writing/`](Writing/README.md) | Metadata JSON, manifests, delete files and the entries of data files written; snapshots made and committed. |
| [`Evolution/`](Evolution/README.md) | Changes without data: schema, partitioning, sort order, properties, branches and tags. |
| [`Maintenance/`](Maintenance/README.md) | Snapshot expiry, orphan files, compaction, Z-order, manifest rewriting. |

## Rules

* **Each folder knows only those above it in the table**: `Metadata`, `Manifests`, `Transforms`, `Scan`, `Writing`, then
  `Evolution` and `Maintenance`. What two of them need goes into the upper one.
* **Java is the reference.** File layouts, field ids, summaries, defaults and refusals follow Iceberg's Java library, and
  Spark's procedures where they add to it. A comment says where this kernel differs on purpose.
* **Columns are ids.** Files are matched to the schema by field id; names are for messages and for what a user types.
* **Two ways to name a file.** Metadata names every file by its full location. Writers take a storage rooted at
  `TableLocations.Root` and paths made by `TableLocations.Relative`; readers of a scan, of an expiry and of an orphan
  search take a storage that is asked by the full location.
* **A commit is a `TableChange` given to an `ICommitTarget`** (a path, a REST catalog, the conversion of a Delta table):
  nothing else writes table metadata. Lost to another writer, it is made again on the table as it is then.
* **`IcebergCommitStateUnknownException` means keep the files**: the commit may have landed. Every other failure deletes
  what the attempt wrote.
* **Sync and async in one body**: an `…Async(…, bool async, CancellationToken)` member; where there is a blocking twin,
  it runs the same body through `DualMode.Sync`.

## Testing

`tests/Seseragi.Lakehouse.Tests/Iceberg` tests the kernel directly, on a corpus of tables that Spark and pyiceberg wrote
(`IcebergCorpus`). Writing through the engine is tested in `tests/Polars.CSharp.Tests/IO`, Spark interop in
`tests/Polars.Integration.Tests/Iceberg`.
