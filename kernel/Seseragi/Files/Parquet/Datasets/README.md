# Kaminari.Seseragi.Files.Parquet (datasets)

Parquet files read and written as one table. The types here are public and live in the parent namespace
`Kaminari.Seseragi.Files.Parquet`; what every format's datasets share (listing files, stores, partitions, the shape of a
file's batches against the dataset's, kept footers, how far readers read ahead, dataset writing) is the package's
`Datasets` folder.

## The files

| File | What it holds |
|---|---|
| `ParquetDataset.cs` | `ParquetDataset`: the files (paths, directories, globs, or a list known beforehand; a store), their columns (the first file's, united by name, or given, in the layout a reader returns), the partition columns, the file path and file row index columns, files opened with their footers given, kept or shared (`FooterCache`), `OpenReader` / `OpenReader<T>` / `ReadList<T>` |
| `ParquetDatasetOptions.cs` | `ParquetDatasetOptions` (decryption, field matching, name mapping), `ParquetFieldMatching`, `ParquetDatasetFile` (a file known beforehand: size, partition values, rows to read, footer, defaults) |
| `ParquetDatasetReader.cs` | `ParquetDatasetReader`: each file's reader planned per schema shape, the filter split per file, the row groups of several files decoded side by side (the window) or the files read one after another, rows numbered across files, `CountRows` |
| `ParquetDatasetReaderOfT.cs` | `ParquetDatasetReader<T>`: the rows as a type, the predicate pushed into the read |
| `FileProjection.cs` | `FileProjection`: a file's schema elements (and stored Arrow schema) renamed to the dataset's names, once per file shape, so that everything after works by the dataset's names |
| `FieldIdProjection.cs` | `FieldIdProjection`: fields matched by field id at every depth, files without ids through the name mapping |
| `NameProjection.cs` | `NameProjection`: fields matched by name ignoring case (`CaseInsensitiveNames`) |
| `ParquetDatasetWriter.cs` | `ParquetDatasetWriter`, `ParquetDatasetWriteOptions`, `ParquetWrittenFile`: record batches written as files, partitioned; in one call `Write` / `WriteAsync` (batches) and `WriteRows<T>` / `WriteRowsAsync<T>` (rows) |
| `ParquetDatasetWriterOfT.cs` | `ParquetDatasetWriter<T>`: rows of a type written as a dataset |
| `ParquetFileFormat.cs` | The Parquet file format of a dataset write (`DatasetFileFormat`): a `ParquetWriter` per file, files side by side sharing one write plan and budget, a file written alone taking batches of its own |

## Opening

* **Columns.** Given (`DatasetOptions.Schema`; no file read to open), the first file's (its footer kept: reading it
  opens it without a request), or every file's united by name (`UnionByName`: every footer read when the dataset opens,
  several at once). Every column is nullable. Strings and binaries come in the layout the reader's options say (views,
  or plain offsets; a dictionary's values plain), large lists as lists. `UnifyDictionaries` gives a dictionary column
  one dictionary across the files.
* **Batches** hold the columns from files in the dataset's order (a partition column of the same name in its place,
  holding the path's value), then the other partition columns, the file path column and the file row index column.
  Inferred partition strings and the file path are string views (plain strings with `ViewTypes` off).
* **Matching a file's fields to the dataset's.** By name (the default); by name ignoring case
  (`CaseInsensitiveNames`: an exact name first, else the one equal ignoring case; two of a file's names matching one
  that way are refused); or by field id (`ParquetFieldMatching.ByFieldId`, with a given schema whose fields carry
  `PARQUET:field_id`), as Iceberg tables match them: renamed, reordered, dropped and re-added columns read right at any
  depth, through lists and maps, under the schema's names; a file field without a matching id is not read; files
  written without ids take theirs from a `NameMapping`. A file's schema elements are renamed once per file shape, so
  that selection, conversion, filters, statistics, page indexes and Bloom filters all work by the dataset's names.
* **Encrypted files** read with one `ParquetDecryptionOptions` for the dataset; files that are not encrypted read as
  they are.
* **Footers on stores.** A file opens with one read of its tail; a large file's footer is kept between reads with the
  version it was read at (opened again without a request), and shared between scans through `DatasetOptions.FooterCache`.
  A `ParquetDatasetFile` may carry its footer, read before.

## Reading

* Each file is read as `ParquetFile.OpenReader` reads a file, with the options given (`RowGroups` and `Rows` are
  refused: rows are selected per file by `ParquetDatasetFile.Rows`); batches never span files. A file's column converts
  to the dataset's type by a lossless widening (by an approximating one with `AllowLossyCasts`; else the read fails
  naming the file and the column); a column or struct field a file lacks is an error, nulls (`AllowMissingColumns`,
  always when united by name) or its default (`Defaults`, the file's own first). Errors name their file and surface
  after the rows of the files before it.
* **Planned per shape.** Files of one schema shape share what their readers select and how their columns convert,
  made by the first of them; a file whose own defaults apply plans for itself.
* **Side by side** (`MaxDegreeOfParallelism` above 1, or any store that is not local files or memory). The row groups of
  several files are decoded ahead of the consumer in one window (Sazanami `OrderedUnits`) within one reader's in-flight
  bytes, on one budget of threads shared by the files' column decodes (`ReadBudget`), each row group's columns side by
  side and converted on those threads; files are opened and planned ahead in order (`MaxFilesInFlight`), a file's row
  numbers following the earlier files' counts from their footers; requests to a remote store are bounded apart
  (`MaxRequestsInFlight`, those of the files read first let in first). Without a row filter, planning stops once the
  row groups planned hold the rows `MaxRows` asks for. Blocking, the opens, plans and decodes are work items (a helper
  of the pool, else the thread that needs one); asynchronously, and over a remote store, tasks.
* **One thread, local files or memory:** file after file on the calling thread, the next files opened ahead.
* **Filters.** Conjuncts over partition columns and the file path decide which files are read (exactly, on a table
  of one row per file); the others prune each file read, partition columns replaced by the file's values (folded) and
  columns it lacks by nulls or defaults; conjuncts over a column converted lossily, or over struct fields a file lacks,
  do not prune it. With `FilterRows`, where a file's own filtering is not exact the dataset filters its rows after
  converting them, so that `FiltersExactly` holds for every file. Files that leave rows out by key (Iceberg equality
  deletes) are filtered after converting too, their keys read with them.
* **Row numbers.** `RowIndexColumn` numbers rows across the files in the order listed (files left out are counted from
  their footers) and comes first; `FileRowIndexColumn` numbers each file's rows from 0 (before filters and the rows a
  file's selection leaves out) and comes last: conjuncts over it alone select a file's rows before they are read where
  their shapes allow. `MaxRows` counts the rows delivered across the files.
* **Counting** (`CountRows` / `CountRowsAsync`): from the footers (row groups' counts, rows selected, `MaxRows`; with a
  limit, footers read only until it is reached) when no filter over the files' columns is given and no file leaves
  rows out by key; else by reading one column the filter reads, and counting.
* **Typed rows** (`ParquetDatasetReader<T>`): members map the dataset's columns, partition columns and the file path
  column included; the predicate's conjuncts over partition members and the file path prune files, the others filter
  rows as read or, where the reader cannot, run on the rows as the client evaluation policy allows.

## Writing

* **Files** under a path (a directory, or a prefix of a store), written by `ParquetWriter` with the options of
  `ParquetDatasetWriteOptions.Writer` (compression, row groups, encodings, statistics, metadata); Hive partitions by
  `PartitionBy`; files cut by rows and size, named apart from any other write's, published whole. Files there already
  are refused, kept or replaced (`ExistingData`); a failed write deletes what it published. The result lists each file
  with its partition's values, rows, size and footer (`ParquetWrittenFile`).
* **Record batches.** The batches stay the caller's (`Writer.BatchOwnership` must stay `Caller`). Files written side by
  side (the partitions' files) share one write plan and one budget of threads and encode the caller's rows at once; a
  file written alone, not cut by size, takes its rows as batches of its own over the caller's memory and encodes
  several row groups side by side. A declared sort order keeps only the keys on columns the files hold (partition
  columns are constant in each file).
* **Typed rows** (`ParquetDatasetWriter<T>`): rows gathered into batches in native memory, laid out as
  `ParquetWriter<T>` lays them out (dictionaries as MAP groups); the files depend on the rows alone, not on how they
  were passed nor on the threads. `PartitionSchema` gives the partition columns' types for reading the dataset back.
