# Kaminari.Seseragi.Lakehouse

Delta Lake and Iceberg tables without an engine: their logs and metadata read, kept and committed, on local disks and object
stores, with or without a catalog. What goes into a table's files and out of them is an engine's work: `Inazuma.Lakehouse` and
`Polars.NET.Core` are the two that call this.

## Folders

| Folder | What it holds |
|---|---|
| [Delta](Delta/README.md) | Delta tables: snapshots, transactions, checkpoints, table features, upkeep, UniForm. |
| [Iceberg](Iceberg/README.md) | Iceberg tables: metadata, manifests, scans, snapshots made and committed, upkeep. |
| [Catalog](Catalog/README.md) | Unity Catalog and Iceberg REST catalogs: tables found, credentials vended, commits sent. |
| [Storage](Storage/README.md) | Amazon S3, Azure Blob Storage and Google Cloud Storage as file systems. |
| [Engine](Engine/README.md) | The file system interfaces everything here stands on, and the local one. |
| [Parquet](Parquet/README.md) | The footers of data files, read for both table formats. |
| [Skipping](Skipping/README.md) | What the two formats share to leave out files by their statistics. |

## Rules

* **No code here names an engine**, its comments neither: what both engines need alike belongs here, what one of them does stays with it.
* **Sync and async in one body:** a method that waits takes `bool async`; false, it is done when it returns, on the calling thread.
* **Nothing of a failed operation stays**: files are written through a file system that deletes them again unless the commit landed, and a commit whose end is not known deletes nothing.
* Data files themselves are read and written by `Kaminari.Seseragi.Files` (`kernel/Seseragi/Files`).
