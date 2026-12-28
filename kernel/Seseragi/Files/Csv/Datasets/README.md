# Kaminari.Seseragi.Files.Csv (datasets)

CSV files read and written as one table. The types here are public and live in the parent namespace
`Kaminari.Seseragi.Files.Csv`; what every format's datasets share (listing files, partitions, the shape of a file's
batches against the dataset's, dataset writing) is the package's `Datasets` folder.

## The files

| File | What it holds |
|---|---|
| `CsvDataset.cs` | `CsvDataset`: the files (paths, directories, globs, or a list known beforehand; a store), their columns given or inferred and united by name, the partition columns, `OpenReader` / `OpenReader<T>` / `ReadList<T>` |
| `CsvDatasetOptions.cs` | `CsvDatasetOptions` (how every file is written, inference, extra columns) and `CsvDatasetFile` (a file known beforehand: size, partition values, defaults) |
| `CsvDatasetReader.cs` | `CsvDatasetReader`: the files read in order, their units decoded side by side, converted to the dataset's batches |
| `CsvDatasetReaderOfT.cs` | `CsvDatasetReader<T>`: the rows as a type, the predicate pushed into the read |
| `CsvDatasetWriter.cs` | `CsvDatasetWriter` and `CsvDatasetWriteOptions`: record batches written as files, partitioned; in one call `Write` / `WriteAsync` (batches) and `WriteRows<T>` / `WriteRowsAsync<T>` (rows) |
| `CsvDatasetWriterOfT.cs` | `CsvDatasetWriter<T>`: rows of a type written as a dataset |
| `CsvFileFormat.cs` | The CSV file format of a dataset write (`DatasetSink`): a `CsvWriter` per file, runs of the caller's batches |

## Opening

* **Every file is written alike**: `CsvDatasetOptions` says how (separator, quote, null values, …: the names and defaults of
  `CsvReadOptions`, kept together by `ICsvFormat`), header, skips and comments being each file's own. With `IgnoreErrors` a value
  its column cannot hold is a null.
* **Columns.** Given, or inferred from the first records of the first `InferSchemaFiles` files (every file with
  `UnionByName`), their heads read side by side and united as if the files were one: integers with floats are floats,
  dates with datetimes datetimes, other mixes strings; `SchemaOverrides` then apply. A file's columns are matched by name
  (their order is free; numbered without a header). A dataset's column a file lacks is an error unless
  `AllowMissingColumns` (nulls), a file's column the dataset lacks an error unless `IgnoreExtraColumns`;
  `CaseInsensitiveNames` matches them ignoring case. A failure names the file.
* **Batches** hold the columns from files in the dataset's order (a partition column of the same name in its place,
  holding the path's value), then the other partition columns, the file path column and the file row index column.
  `AllowLossyCasts` and `UnifyDictionaries` are refused: values are decoded into the dataset's types, there is nothing
  to convert or unify.

## Reading

* Each file is read as `CsvReader` reads a file, into batches of one schema; batches never span files.
* **Side by side.** The files' units are decoded ahead of the consumer, files opened ahead (their headers read:
  `MaxFilesInFlight`), requests to a remote store bounded apart (`MaxRequestsInFlight`, those of the files read first let
  in first). A compressed file is read in order, its units found as it is read.
* **What the read options decide**: the columns (the dataset's, partition columns included), the filter, the rows, the
  row index, batches and threads. What describes the files is the dataset's options; the read options' `Schema` and
  `SchemaOverrides` must be null.
* **Filters.** Conjuncts over partition columns decide which files are read (the others are not opened); with
  `FilterRows` the rest filter each file's rows as they are decoded, partition columns replaced by the file's values.
* **Row numbers.** `RowIndexColumn` numbers rows across the files as if they were one (files left out are still read
  and counted); `FileRowIndexColumn` numbers each file's rows from 0. `MaxRows` counts the rows delivered.
* **Typed rows** (`CsvDatasetReader<T>`): the columns from files are the members', matched to each file's header in any
  case; members a partition column names take the paths' values; the predicate's conjuncts over partition members
  prune files, the others filter rows as decoded or, when the reader cannot, run on the rows as the client evaluation
  policy allows.

## Writing

* **Files** under a path (a directory, or a prefix of a store): `.csv`, or `.csv.gz` / `.csv.zst` as
  `CsvDatasetWriteOptions.Writer` compresses them, each with its own header; Hive partitions by `PartitionBy`
  (`key=value` directories, the columns kept in the files unless `IncludePartitionColumns` is off); files cut by rows and
  size, named apart from any other write's, published whole. Files there already are refused, kept or replaced
  (`ExistingData`); a failed write deletes what it published.
* **Encoding.** Each file is written as `CsvWriter` writes; the dataset decides the threads, shared by the files written
  side by side (`EncodeBudget`). Long runs of a batch's rows are written as they are; short runs (a partition's few rows
  of each batch) are encoded at once into the file's piece being filled. What the encoding reads of a batch is made
  once per batch for every file.
* **Typed rows** (`CsvDatasetWriter<T>`): rows gathered into batches in native memory, laid out as `CsvWriter<T>` lays
  them out; the files depend on the rows alone, not on how they were passed nor on the threads.
