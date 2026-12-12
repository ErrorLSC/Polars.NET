# Kaminari.Seseragi.Files.Json (datasets)

JSON files read and written as one table. The types here are public and live in the parent namespace
`Kaminari.Seseragi.Files.Json`; what every format's datasets share (listing files, partitions, the shape of a file's
batches against the dataset's, dataset writing) is the package's `Datasets` folder.

## The files

| File | What it holds |
|---|---|
| `JsonDataset.cs` | `JsonDataset`: the files (paths, directories, globs, or a list known beforehand; a store), their columns given or inferred, the partition columns, `OpenReader` / `OpenReader<T>` / `ReadList<T>` |
| `JsonDatasetOptions.cs` | `JsonDatasetOptions` (the files' layout, inference) and `JsonDatasetFile` (a file known beforehand: size, partition values) |
| `JsonDatasetReader.cs` | `JsonDatasetReader`: the files read in order, their units decoded side by side into the dataset's batches |
| `JsonDatasetReaderOfT.cs` | `JsonDatasetReader<T>`: the rows as a type, the predicate pushed into the read |
| `JsonDatasetWriter.cs` | `JsonDatasetWriter` and `JsonDatasetWriteOptions`: record batches written as files, partitioned; in one call `Write` / `WriteAsync` (batches) and `WriteRows<T>` / `WriteRowsAsync<T>` (rows) |
| `JsonDatasetWriterOfT.cs` | `JsonDatasetWriter<T>`: rows of a type written as a dataset |
| `JsonFileFormat.cs` | The JSON file format of a dataset write (`DatasetSink`): a `JsonWriter` per file, runs of the caller's batches |

## Opening

* **Every file has one layout**: `JsonDatasetOptions.Format`, lines or documents; gzip, zlib and zstd files are
  decompressed as they are read.
* **Columns.** Given (`DatasetOptions.Schema`, made nullable), or inferred: from the first records of the first file
  that holds any (`FirstFile`), or from every file's first records, read side by side and merged in file order by the
  rules that merge records (`UnionByName`); `CaseInsensitiveNames` takes fields equal ignoring case as one.
  `SchemaOverrides` then type some inferred columns. Fields the inference did not see are passed over in lines and
  errors in documents, as in one file. A failure names the file and the line.
* **Every file decodes straight into the dataset's types**: a field a record lacks is null, a value its column cannot
  hold an error (or a null with `IgnoreErrors`). There is nothing to convert, unify or default: `AllowLossyCasts`,
  `UnifyDictionaries` and `Defaults` are refused.
* **Batches** hold the columns from files in the dataset's order (a partition column of the same name in its place,
  holding the path's value), then the other partition columns, the file path column and the file row index column.
  Partition strings and the file path are string views.

## Reading

* Each file is read as `JsonReader` reads a file, into batches of one schema; batches never span files.
* **Side by side.** The files' units (blocks of lines; a compressed file or a document found as it is read, a document
  cut in parallel) are decoded ahead of the consumer in one window, files opened ahead (`MaxFilesInFlight`), requests to
  a remote store bounded apart (`MaxRequestsInFlight`, those of the files read first let in first). Files with the same
  filter share one plan.
* **What the read options decide**: the columns (the dataset's, partition columns included), the filter, the rows, the
  row index, batches and threads. What describes the files is the dataset's options: the read options' `Schema` and
  `SchemaOverrides` must be null, their `Format`, `InferSchemaLength` and `ViewTypes` are not used.
* **Filters.** Conjuncts over partition columns decide which files are read (the others are not opened); with
  `FilterRows` the rest filter each file's rows as they are decoded, partition columns replaced by the file's values. A
  file whose own filtering is not exact is filtered again once its partition values are added.
* **Row numbers.** `RowIndexColumn` numbers rows across the files as if they were one (files left out are still read
  and counted); `FileRowIndexColumn` numbers each file's rows from 0. `MaxRows` counts the rows delivered, and a failure
  past them is not raised.
* **Typed rows** (`JsonDatasetReader<T>`): the columns from files are the members' (as `JsonReader<T>` reads a file),
  matched ignoring case; members a partition column names take the paths' values; the predicate's conjuncts over
  partition members prune files, the others filter rows as decoded or, when the reader cannot, run on the rows as the
  client evaluation policy allows.

## Writing

* **Files** under a path (a directory, or a prefix of a store): `.jsonl` or `.json` as
  `JsonDatasetWriteOptions.Writer` lays them out, `.gz` / `.zst` when it compresses them; Hive partitions by
  `PartitionBy` (`key=value` directories, the columns kept in the files unless `IncludePartitionColumns` is turned off);
  files cut by rows and size, named apart from any other write's, published whole. Files there already are refused,
  kept or replaced (`ExistingData`); a failed write deletes what it published.
* **Encoding.** Each file is written as `JsonWriter` writes; the dataset decides the threads, shared by the files written
  side by side (`EncodeBudget`), and the batches stay the caller's. Long runs of a batch's rows are written as they are;
  short runs (a partition's few rows of each batch) are encoded at once into the file's piece being filled. What the
  encoding reads of a batch is made once per batch for every file. The files' columns are the declared schema's fields,
  whose metadata says how some are written (GUIDs, objects).
* **Typed rows** (`JsonDatasetWriter<T>`): rows gathered into batches in native memory, laid out as `JsonWriter<T>`
  lays them out; the files depend on the rows alone, not on how they were passed nor on the threads.
  `PartitionSchema` gives the partition columns' types for reading the dataset back.
