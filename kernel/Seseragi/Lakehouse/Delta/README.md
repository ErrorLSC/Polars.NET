# Kaminari.Seseragi.Lakehouse.Delta

A managed Delta Lake kernel: it reads a table's transaction log into a snapshot, commits new versions, and runs the
table operations (DDL, table features, checkpoints, log cleanup, vacuum, restore, change data feed, conversion, shallow clone), with
delta-spark's semantics. It reads and writes the log only: data files are read and written by its callers
(`Polars.NET.Core`'s `Delta/` folder and `Inazuma.Lakehouse`, on the Seseragi Parquet reader and writer), which hand it the
actions to commit.
Storage is any `IFileSystem` / `IWritableFileSystem` of the Lakehouse engine (local disk, object stores, a catalog's
storage).

The root namespace holds the entry points; the log's pieces live in the folders below.

## Which one to use

| You need | Use |
|---|---|
| A table's state at a version or a time: protocol, metadata, schema, files, app transactions, domains | `Snapshot.Load` / `LoadAsync` / `LoadAsOf` |
| The files that may hold rows matching a predicate or an IR filter | `Snapshot.FilesMatching` (or `Skipping/FileFilter`) |
| A new version (or a new table) committed from actions | `Transaction.Start` / `Create` / `CreateCatalogManaged`, then its `Add…` / `Set…` members and `Commit` / `CommitAsync` |
| Table properties, features, clustering | `AlterTable.SetProperties`, `UnsetProperties`, `AddFeatures`, `ClusterBy` |
| Column DDL (add, rename, drop, change type, NOT NULL, comment, position) | `AlterTable.AddColumns`, `RenameColumn`, `DropColumns`, `ChangeColumnType`, `DropNotNull`, `SetComment`, `MoveColumn` (rename, drop and change type take a `dependents` check of the expressions that read the column) |
| CHECK constraints and column defaults | `AlterTable.AddConstraint` / `DropConstraint`, `SetColumnDefault` / `DropColumnDefault`; read them back with `Constraints` |
| A table feature dropped (with or without TRUNCATE HISTORY) | `DropFeature.Run`, with an `IFeatureRewriter` for the data rewrites a feature needs |
| A checkpoint, or old log files removed | `Checkpoints.IsDue` / `Write`; `LogCleanup.Run` / `Truncate` |
| Unreferenced data files removed | `Vacuum.Run` (`VacuumMode.Lite` or `Full`) |
| The table brought back to an older version | `Restore.Run` |
| The commits of a table; DESCRIBE DETAIL | `History.Read`; `TableDetail.Of` |
| The files of row-level changes between versions or times | `ChangeFeed.ReadRange` / `ReadRangeBetween` |
| A directory of Parquet files made a table | `ConvertToDelta.Convert` |
| A table that refers to another's files | `ShallowClone.CloneAsync` (internal) |
| A data file's `stats` JSON from its Parquet footer | `FileStatistics` |
| A table whose commits a catalog ratifies (catalogManaged) | `CatalogManaged`, `ICatalogCommitter`, `CatalogManagedFileSystem` |
| The files a write created deleted again when its commit did not land (kept when the commit's fate is unknown) | `TrackingFileSystem` around the write's storage |
| What went wrong | `DeltaException` and its subtypes (below), `DeltaCommitConflictException`, `CatalogCommitRejectedException`, `CatalogCommitOutcomeUnknownException` |

## Rules

* **Sync and async in one body.** Every operation that touches storage has a blocking member and an `…Async(…, bool
  async, CancellationToken)` twin; the blocking one runs the same body through `DualMode.Sync`.
* **Spark's semantics.** Operation names and parameters in `commitInfo`, refusals, protocol upgrades and the files a
  commit writes follow delta-spark.
* **Refusals are `DeltaException`.** `DeltaTableNotFoundException` (no log), `DeltaProtocolException` (a protocol or
  metadata this kernel cannot honour), `DeltaInvariantViolationException` with `DeltaConstraintViolationException`
  (CHECK) and `DeltaNotNullViolationException` (NOT NULL) for rows a write may not hold.
* **Every commit goes through `Transaction`**: it checks the protocol and the table's rules, assigns row ids and
  in-commit timestamps, converts the commit for UniForm Iceberg when that is on, and retries past concurrent commits
  that do not conflict. A catalog-managed table commits through its catalog.

## Files

| File | What it holds |
|---|---|
| `Transaction.cs` | `Transaction`: a set of actions committed as the next version, or not at all (checks, row tracking, in-commit timestamps, UniForm, conflict detection and retries, catalog commits); `DeltaCommitConflictException`, `DeltaIsolationLevel`. |
| `TrackingFileSystem.cs` | `TrackingFileSystem`: the storage of one write, remembering the files it creates so that a failed or refused commit deletes them again; a commit file (`LogFile.IsCommitPath`) marks the write committed, or its fate unknown. |
| `Snapshot.cs` | `Snapshot`: a table at one version (protocol, metadata, files, app transactions, domains, tombstones), by version or time; file skipping by predicate or IR filter; logical partition values. `TableHead` (internal): protocol and metadata only. |
| `Checkpoints.cs` | Writes checkpoints (classic Parquet, or V2 under the v2 policy) and `_last_checkpoint`; when one is due; tombstone retention; the classic checkpoint schema. |
| `CheckpointBatches.cs` | A classic checkpoint's rows appended action by action into native Arrow builders, found once in the checkpoint's schema by name. |
| `PartitionText.cs` | `PartitionText`: a file's partition value read from the log's text as its column's type, the one reading every reader shares (scans, file skipping, checkpoints, UniForm, CONVERT); text with one meaning reads, text that would need a guess is refused; `PartitionValue`, and the value as Spark writes it. |
| `CheckpointStatistics.cs`, `CheckpointStatistics.Native.cs` | The typed `stats_parsed` and `partitionValues_parsed` columns: their schema, and the writer that reads each file's statistics and partition text into native builders. |
| `LogCleanup.cs` | Expired log files deleted (metadata cleanup), TRUNCATE HISTORY's cleanup; checkpoint protection; unreferenced V2 sidecars. |
| `History.cs` | `History`, `HistoryEntry`: the commits newest first, with timestamp and `commitInfo`. |
| `TableDetail.cs` | `TableDetail`: what DESCRIBE DETAIL reports. |
| `CatalogManaged.cs` | The catalogManaged feature: the catalog's contract (`ICatalogCommitter`, `CatalogCommit`, `RatifiedCommit`, `CatalogLog`, outcomes), the storage wrapper that carries the catalog (`CatalogManagedFileSystem`, `ICatalogManagedStorage`), staged commit paths. |
| `TableFeatures.cs` | Feature names, the features this kernel reads and writes, `EnsureReadable` / `EnsureWritable`, the features a protocol puts in force (legacy versions included), protocol algebra (`WithFeatures`, `WithoutFeature`, `WithVersions`, `Union`, `Normalized`); `ColumnMappingMode`. |
| `DropFeature.cs` | `ALTER TABLE … DROP FEATURE`: the feature's traces removed, then the feature, under checkpoint protection or with TRUNCATE HISTORY; `IFeatureRewriter` for data rewrites. |
| `RowTracking.cs` | Row tracking: properties, enabled or suspended, materialized column names, the high-water-mark domain, fresh row ids and commit versions for new files (`AssignFresh`). |
| `IdentityColumns.cs` | `IdentityColumn`, `IdentityColumns`: identity columns read and checked from field metadata, declared, advanced with overflow checks, high-water marks written or kept. |
| `FileStatistics.cs` | `FileStatistics`: a data file's `stats` JSON (row count; null count, min and max per leaf) from its Parquet footer, and its top-level null counts: the entry to the files below. |
| `StatisticsColumns.cs` | The columns that get statistics (`delta.dataSkippingStatsColumns`, `delta.dataSkippingNumIndexedCols`). |
| `StatisticsLeaves.cs`, `LeafPlacement.cs` | Those columns' leaves prepared once for the files of a write; where they are in a file's schema, kept for the next file. |
| `FooterStatistics.cs` | The leaves' statistics gathered from a footer, parsed or read in place (trusted and folded as Files' `FooterBounds` and `LeafBoundsFold` do), and which bounds are written. |
| `StatisticsText.cs` | Gathered statistics as JSON text, nested as Spark nests them. |
| `DeltaProperties.cs` | `DeltaProperties`: the table properties Delta defines, for a table that is made as for one that is altered: their spelling (given in any case), the values they take, the features they bring. |
| `AlterTable.cs` | `AlterTable` (one partial class, a file per family): table properties and protocol (enabling properties bring their features), a new table's protocol properties (`WithProtocolProperties`: `delta.feature.*`, `delta.minReader/WriterVersion`), `AddFeatures`, `UpgradeUniformProperties`, `ClusterBy`. |
| `AlterTable.Columns.cs` | Column DDL that changes metadata only: rename, drop (both need column mapping), change type (type widening), drop NOT NULL, comment, move; the column-path resolver the others share. |
| `AlterTable.AddColumns.cs` | `ADD COLUMNS` (`NewColumn`), nested fields included; ids under column mapping; timestampNtz brought in when needed. |
| `AlterTable.Constraints.cs` | CHECK constraints added and dropped; column defaults set and dropped. |
| `AlterTable.Unset.cs` | `UNSET TBLPROPERTIES`, refusing properties only another operation may change (and naming it). |
| `Constraints.cs` | A table's CHECK constraints, column invariants, generated columns and defaults (`DeltaConstraint`, `DeltaGeneratedColumn`, `DeltaColumnDefault`), as the checks a write passes. |
| `Clustering.cs` | Liquid clustering: the `delta.clustering` domain read and written, clustering columns resolved and checked, cube tags. |
| `ChangeFeed.cs` | `ChangeFeed`, `ChangeRange`, `ChangeFile`: the files of row-level changes between versions or times (CDC files, or added and removed files and changed deletion vectors), the snapshot whose schema reads them. |
| `IcebergCompat.cs` | The writer side of UniForm (IcebergCompat V2 and V3): the checks every commit passes, a new table's properties, nested element/key/value ids, row-tracking field ids. The conversion itself is in `Uniform/`. |
| `ConvertToDelta.cs` | `CONVERT TO DELTA` in place: Parquet files listed, schema from their footers, partition values from Hive directories (written as Spark writes them), version 0 with footer statistics. |
| `ShallowClone.cs` | `SHALLOW CLONE`: a new table whose version 0 refers to another table's data and deletion-vector files by their absolute paths. |
| `Vacuum.cs` | `Vacuum`, `VacuumMode`, `VacuumResult`: unreferenced data and deletion-vector files past the retention deleted (Lite from the commits made before the retention since the last vacuum, Full from a listing that passes over hidden names and UniForm's Iceberg metadata), VACUUM START / END commits, `_last_vacuum_info`. |
| `Restore.cs` | `Restore`, `RestoreResult`: `RESTORE` as a new commit (files added back and removed, metadata brought back, identity high-water marks and checkpoint protection kept). |
| `FilePrefixes.cs` | `delta.randomizeFilePrefixes` / `delta.randomPrefixLength`: random prefixes for data and deletion-vector files. |
| `FileTypes.cs` | Footer checks for REORG: a file holding a column in an older type, or data of a dropped column. |
| `Intervals.cs` | Spark interval properties (retentions): parsed, read, checked. |
| `DeltaException.cs` | The exception hierarchy. |
| `DeltaSession.cs` | `DeltaSession.TimeZone`: the zone in which times without an offset in the log and in partition text are read. |

## Folders

| Folder | What it holds |
|---|---|
| `Actions/` | The log's action model, its JSON reader and writer, checkpoint rows as actions, file statistics text, deletion vectors. See [Actions/README.md](Actions/README.md). |
| `Log/` | The log's files: naming, the segment that rebuilds a version, checkpoint reading, replay, commit times. See [Log/README.md](Log/README.md). |
| `Schema/` | The schema model and schema evolution. See [Schema/README.md](Schema/README.md). |
| `Scan/` | A table at one version as one dataset of Parquet files, for the managed query engine (`kernel/Inazuma.Lakehouse`). See [Scan/README.md](Scan/README.md). |
| `Write/` | What every engine that writes a table shares: files, definitions, expressions, the plan and the commit of an operation. See [Write/README.md](Write/README.md). |
| `Skipping/` | File skipping by statistics and partition values. See [Skipping/README.md](Skipping/README.md). |
| `Uniform/` | Delta commits converted to Iceberg metadata (UniForm). See [Uniform/README.md](Uniform/README.md). |

## Testing

`tests/Seseragi.Lakehouse.Tests` tests the kernel directly, with differential oracles for the hand-written readers
(`ActionParserDifferentialTests` against `JsonDocumentActionParser`, `FileSkippingDifferentialTests` against
`JsonDocumentFileSkipping`, `ParsedStatsTextDifferentialTests` against `JsonWriterParsedStatsText`,
`CheckpointOracleTests`). Spark interop (tables written by one side, read by the other) is in
`tests/Polars.Integration.Tests/Delta`, behind the Spark attributes.
