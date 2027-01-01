# Kaminari.Seseragi.Lakehouse.Iceberg.Writing

Everything written of a table but its rows: metadata JSON, manifests and manifest lists, delete files, the manifest
entries of data files; and the commit that makes them the table's.

## Which one to use

| You need | Use |
|---|---|
| A new table's schema ids, partition spec, format version and properties | `NewTables.AssignIds`, `Spec`, `FormatVersion`, `Properties`; its sort order by `SortOrders.New` |
| A table at a path made, staged or loaded to commit to | `PathTables.Create`, `StageAsync`, `Load`; then a `PathTarget` |
| Where a new file goes | `TableLocations.DataFile`, `TableLocations.MetadataFile` |
| The columns a data file holds and the schema it is written by | `WriterSchema.Columns`, `WriterSchema.Of`; for Avro and ORC `IcebergAvroSchema`, `IcebergOrcSchema` too |
| Whether rows go into a table's columns; batches converted to them | `ColumnFit.CheckNames`, `CheckFits`, `NeedsReshape`; `ColumnFit.Reshaper` |
| The names of a write's data files, and the entry of each with its metrics | `NewDataFiles`, by the table's `MetricsConfig`; one format's by `DataFileMetrics.Of`, `OrcDataFiles.Of`, `AvroDataFiles.Of` |
| Format, codec and sizes of a table's files | `WriteSettings` |
| Rows deleted by position, as the table takes them | `DeletedRowFiles.WriteAsync`, from `DeletedRowsByFile`; one file by `PositionDeleteFiles.Write` (format version 2), `DeletionVectorFiles.WriteAsync` (3) |
| The snapshot of a delete, an update or a merge; whether it is merge-on-read | `RowLevelChange`: `Append`, `Overwrite`, `Remove`, `Delta`; `IsMergeOnRead` |
| A change whose files are made from rows read: planned, committed, planned again on a conflict | `PlannedCommit.RunAsync` |
| A snapshot of an operation Java's library has | a `SnapshotOperation`, then its `CommitAsync` |
| A snapshot with rules of its own | a `SnapshotChange`, then `SnapshotProducer.CommitAsync` |
| A snapshot applied to `main` | `CherryPick.RunAsync` |
| A change of metadata without a snapshot | a `TableChange` given to `ICommitTarget.TryCommitAsync` (edits by users: `Evolution/`) |

## Files

| File | What it holds |
|---|---|
| `SnapshotProducer.cs` | `SnapshotProducer`: a snapshot made and committed, again when another writer was first; `SnapshotChange`: what it adds and removes, and what conflicts with it. |
| `SnapshotOperations.cs` | `SnapshotOperation` and its kinds: `AppendFiles`, `OverwriteFiles`, `DeleteFiles`, `ReplacePartitions`, `RowDelta`; `IsolationLevel`. |
| `RowLevelChange.cs` | `RowLevelChange`: the operations a row-level change may end in, with its isolation level, filter, branch and id; the mode its command is made in. |
| `PlannedCommit.cs` | `PlannedCommit`: the loop around a plan and its commit, and the removal of files that did not become the table's. |
| `CommitValidation.cs` | `CommitValidation`: whether what other writers committed meanwhile conflicts with a change. |
| `CherryPick.cs` | `CherryPick`; `Wap`: the summary members of write-audit-publish. |
| `TableChange.cs` | `TableChange`: a commit as `TableUpdate`s and the `TableRequirement`s it was made for, in the REST catalog's terms. |
| `CommitTarget.cs` | `ICommitTarget`: the table a change is committed to. |
| `PathTarget.cs`, `PathTables.cs` | `PathTarget`, `PathTable`, `PathTables`: tables at a path, a commit the creation of the next metadata file. |
| `RetryPolicy.cs` | `RetryPolicy`: `commit.retry.*`, the wait after a lost commit. |
| `CommitExceptions.cs` | `IcebergCommitConflictException`, `IcebergCommitStateUnknownException`. |
| `MetadataJson.cs` | `MetadataJson`: the first metadata file of a table, and the parts of every one. |
| `MetadataJson.Commit.cs` | The same class: a change made to a metadata file. |
| `ManifestWriter.cs` | `ManifestWriter`: manifests and manifest lists; the types of partition fields. |
| `PartitionSummaries.cs` | `PartitionSummaries`: a manifest's bounds per partition field; values in the single-value serialization. |
| `SnapshotSummary.cs` | `SnapshotSummary`: a snapshot's summary and the table's totals. |
| `RowIds.cs` | `RowIds`: the first row ids of a snapshot and its manifests. |
| `NewDataFiles.cs` | `NewDataFiles`: the data files of one write, named and then entered by their format. |
| `DataFileMetrics.cs` | `DataFileMetrics`: an entry from a Parquet footer; `MetricsConfig`, `MetricsMode`: which columns get metrics; `AvroDataFiles`. |
| `OrcDataFiles.cs` | `OrcDataFiles`: an entry from an ORC file's statistics. |
| `DeletedRowFiles.cs` | `DeletedRowFiles`: the delete files of the rows a change deletes, by the table's format version and granularity, and those they replace. |
| `PositionDeleteFiles.cs` | `PositionDeleteFiles`, `DeletedRows`, `DeletedRowsByFile`: position delete files, and which data file one is of. |
| `DeletionVectorFiles.cs` | `DeletionVectorFiles`: deletion vectors in Puffin files. |
| `NewTables.cs` | `NewTables`, `NewPartitionField`: ids, partition spec, format version and properties of a new table; whether a table that is there is the one defined; which transforms apply to which types. |
| `PartitionFields.cs` | `PartitionFields`: whether a spec can take a partition field, of a new table and of one that is there. |
| `SortOrders.cs` | `SortOrders`, `NewSortField`: sort orders checked, compared, numbered; whether this kernel sorts by one. |
| `FormatVersionTypes.cs` | `FormatVersionTypes`: types and defaults a format version lacks, refused. |
| `TableLocations.cs` | `TableLocations`: where new files go, the root of the storage that holds them. |
| `RowFilter.cs` | `RowFilter`: whether a predicate takes the whole partition of a file. |
| `WriteSettings.cs` | `WriteSettings`: the table properties that say how data and delete files are written. |
| `WriterSchema.cs` | `WriterSchema`: the Arrow schema of data files, with field ids, required-ness and extension types. |
| `ColumnFit.cs` | `ColumnFit`: what a column takes without a value changed, its Arrow type, write defaults, and the conversion of batches (`ReshapedBatch`). |
| `IcebergAvroSchema.cs`, `IcebergOrcSchema.cs` | The schemas of Avro and ORC data files, with Iceberg's attributes. |

## Rules

* **Files are never replaced.** Manifests, lists and delete files are created only where no file is; each attempt names
  its own.
* **What is chosen is chosen again.** `SnapshotChange.Removes` is a question asked of the table as each attempt finds it, not
  a list; `Required` and `RequiredDeletes` make a file that is gone a conflict.
* **Lost is not a conflict.** A lost commit is made again here, up to the table's retries. A conflict
  (`IcebergCommitConflictException`) is thrown to the caller, whose files were made from rows that changed: `PlannedCommit` plans
  them again. Each has the table's retries for itself.
* **Entries carry no sequence number when added**: readers take the manifest's. A rewrite that must keep an older one sets
  `SnapshotChange.AddedDataSequenceNumber`.
* **A file keeps its own partition spec**: one manifest per spec, also for the files of one commit.
* **Metadata this kernel does not model is copied.** `MetadataJson.Commit` rewrites the members a change touches and leaves
  the others as the file has them. A member a change may touch is a row of its `Members`, which says too whether it is added
  to a file without it (`Adds`) or only changed where it is (`Edits`).
* **After the commit nothing may fail it**: the hint, and old metadata files deleted, come after the file that decides.
