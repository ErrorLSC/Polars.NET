# Kaminari.Seseragi.Lakehouse.Delta.Scan

A Delta table at one version as one dataset of Parquet files, for a query engine that reads files itself
(`kernel/Inazuma.Lakehouse`): the table's names and types over the files' own, partition values and deletion vectors
from the log, and what the log tells a planner of the rows. Internal.

## Which one to use

| You need | Use |
|---|---|
| A table's files as one dataset | `DeltaScan.Of`; its `Dataset` is read as any `ParquetDataset` |
| The files that may hold a row a filter keeps | `DeltaScan.Matching` |
| Each row with the file it is in and its number there (to delete, update or merge it) | the `places` of `DeltaScan.Of` |
| Some rows of some files, or all the others of those files | `DeltaScan.Part`, from a `RowsByFile` (in `../Write`) |
| The dataset read in wider types than the table's | `DeltaScan.Retyped` |
| How many rows a table has, a column's bounds and its share of nulls, without opening a file | `LogStatistics` (`Rows`, `Of`) |
| How many live rows one file has | `DeltaScan.LiveRowsAsync` (from the log, else from the file) |
| The version a query reads at each run | `DeltaVersions.LookAsync` |
| A partition value as datasets take it | `PartitionObjects.Of` |

## Files

| File | What it holds |
|---|---|
| `DeltaScan.cs` | `DeltaScan`: the dataset of a snapshot (columns found by name, or by ids and physical names under column mapping; partition columns from the log; the rows deletion vectors leave), and the views made of it. |
| `LogStatistics.cs` | `LogStatistics`, `LoggedColumn`: what the statistics in the log say of the whole table. |
| `DeltaVersions.cs` | `DeltaVersions`: the newest version, or the one a number or a time names, looked for again at each run. |
| `PartitionObjects.cs` | `PartitionObjects`: partition values read by `PartitionText` and handed on as objects. |

## Rules

* **The dataset has the partition columns behind the others**, and behind them the columns of `places`.
  `DeltaScan.Columns` has the table's columns in the table's order and types.
* **A file is known by its index among `Snapshot.Files`**: in `places`, in `RowsByFile`, in `LiveRowsAsync`. Such an
  index means nothing for another snapshot.
* **Row numbers count deleted rows**, as deletion vectors do: a number is the row's place in the file.
* **Making a scan reads nothing.** A file's deletion vector is read when that file is opened.
* **What the log says holds in the table's own types only.** `Matching` keeps every file when its filter compares a
  column the dataset reads in another type.
* **Statistics are bounds, not values.** `LogStatistics` says "no value is less", and gives null where a file does not
  tell; a scan of a `Part` has none.
