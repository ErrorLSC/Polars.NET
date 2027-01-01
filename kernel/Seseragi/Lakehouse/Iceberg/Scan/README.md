# Kaminari.Seseragi.Lakehouse.Iceberg.Scan

A table at one snapshot, as datasets for the Seseragi readers: which data files, which deletes apply to each, which files a
filter leaves out, and what a column reads as where a file lacks it.

## Which one to use

| You need | Use |
|---|---|
| A snapshot's scan (the current one, one by id, a branch, a tag, a time) | `TableScan.Plan` with a `SnapshotSelector` |
| The data files with their deletes | `TableScan.Tasks`; `TableScan.TasksFor` for those a filter may match |
| Those files to read, with partition values, deletes and defaults applied | `TableScan.DatasetFiles`, with the options of `DatasetOptions`, `AvroDatasetOptions` or `OrcDatasetOptions` |
| Whether a file or a manifest may hold a row a filter keeps | `DataFileSkipping.MightMatch` |
| The rows a task's position deletes and deletion vector leave | `PositionDeletes.Kept` |
| The rows its equality deletes take | `EqualityDeletes.For` |
| A schema in Arrow types | `IcebergArrow.Schema` |
| The defaults of a schema's fields | `IcebergDefaults.Initial` (reading), `IcebergDefaults.Write` (writing) |
| A scan planned by a REST catalog | `IRemotePlanner`, its answer read by `PlannedTasks`, its filter written by `IcebergExpressions` |

## Files

| File | What it holds |
|---|---|
| `TableScan.cs` | `TableScan`, `SnapshotSelector`, `ScanTask`, `IRemotePlanner`: planning, and deletes assigned to data files; `ScanFiles` and `ScanFileSet`: the data files as dataset files, made when first asked for. |
| `DataFileSkipping.cs` | `DataFileSkipping`: a filter compiled by the shared pruning of `Seseragi.Files`, over a file's metrics, its partition values and a manifest's summaries. |
| `PositionDeletes.cs` | `PositionDeletes`: position delete files and deletion vectors read, as row ranges. |
| `EqualityDeletes.cs` | `EqualityDeletes`: the keys of equality delete files, probed by the data rows. |
| `IcebergArrow.cs` | `IcebergArrow`: schemas in Arrow types, with field ids. |
| `IcebergDefaults.cs` | `IcebergDefaults`: identity partition values and column defaults, as dataset defaults. |
| `RowLineage.cs` | `RowLineage`: the columns `_row_id` and `_last_updated_sequence_number`, and the constants a scan makes them from. |
| `PlannedTasks.cs` | `PlannedTasks`: a catalog's scan tasks as the tasks this kernel plans. |
| `IcebergExpressions.cs` | `IcebergExpressions`: a filter as Iceberg's JSON expression. |

## Rules

* **Skipping may keep too much, never too little.** What a metric does not tell for certain counts as "may match"; a filter
  sent to a catalog is a superset of the one given.
* **Which schema reads the rows** depends on what was asked: a snapshot, a tag or a time in the snapshot's own schema, the
  current snapshot and branches in the table's, unless `SnapshotSelector.CurrentSchema` says so. A filter's columns are
  those of `TableScan.Schema`.
* **Planning reads the manifest list; manifests are read when tasks are asked for**, each once.
* **Delete files name data files as the manifests do**, by full location. Map a location to a path with the `resolve`
  function for opening a file only, never before comparing.
* **`ScanFiles` holds native memory** (the equality delete keys): dispose it after the reads, not after the planning.
* **The three formats give one schema**: Avro and ORC files are read with the string layout the Parquet ones have.
