# Kaminari.Seseragi.Files.Avro (datasets)

Avro object container files read and written as one table. The types here are public and live in the parent namespace
`Kaminari.Seseragi.Files.Avro`; what every format's datasets share (listing files, partitions, the shape of a file's
batches against the dataset's, field-id renaming, dataset writing) is the package's `Datasets` folder.

## The files

| File | What it holds |
|---|---|
| `AvroDataset.cs` | `AvroDataset`: the files (paths, directories, globs, or a list known beforehand; a store), their columns (the first file's, united by name, or given), the partition columns, files' headers read and their writer schemas parsed (or taken from `AvroDatasetOptions.Cache`), `OpenReader` / `OpenReader<T>` / `ReadList<T>` |
| `AvroDatasetOptions.cs` | `AvroDatasetOptions` (field matching, name mapping, the schema cache) and `AvroDatasetFile` (a file known beforehand: size, partition values, the rows to read, defaults) |
| `AvroDatasetReader.cs` | `AvroDatasetReader`: the files' units of whole blocks found front to back, decompressed and decoded side by side across files (the window), converted to the dataset's types, rows numbered across files; a plan per writer schema, codec and filter, shared by the files that have them |
| `AvroDatasetReaderOfT.cs` | `AvroDatasetReader<T>`: the rows as a type, the predicate pushed into the read |
| `AvroDatasetWriter.cs` | `AvroDatasetWriter` and `AvroDatasetWriteOptions`: record batches written as files, partitioned; in one call `Write` / `WriteAsync` (batches) and `WriteRows<T>` / `WriteRowsAsync<T>` (rows) |
| `AvroDatasetWriterOfT.cs` | `AvroDatasetWriter<T>`: rows of a type written as a dataset |
| `AvroFileFormat.cs` | The Avro file format of a dataset write (`DatasetFileFormat`): an `AvroWriter` per file, the caller's batches encoded as they come, a file's size measured once its block being gathered is written |

## Opening

* **Columns.** Given (`DatasetOptions.Schema`; no file read), the first file's, or every file's united by name
  (`UnionByName`: headers read several at once). A file's columns are its writer schema's top-level fields as Arrow
  reads them (`AvroSchema.ToArrowSchema`, ids kept). Columns sharing a name are refused; every column is made nullable.
* **Matching.** Files' columns match the dataset's by name (ignoring case with `CaseInsensitiveNames`), or by Iceberg
  field id (`FieldMatching = ByFieldId`, the dataset's schema given with its ids): top-level columns and struct fields
  level by level, list elements and map keys and values gone through, a file's fields whose id the schema lacks left
  out. Files written without ids take theirs from `NameMapping` (Iceberg's `schema.name-mapping.default`), else fail.
* **Batches** hold the columns from files in the dataset's order (a partition column of the same name in its place,
  holding the path's value), then the other partition columns, the file path column and the file row index column.
  Partition strings and the file path are string views.
* **The schema cache** (`AvroDatasetOptions.Cache`): files of one writer schema parse it once.

## Reading

* Each file is read as `AvroReader` reads a file (no reader schema: the dataset's options decide the columns), into
  batches of one schema; batches never span files. A file's column converts to the dataset's type as it is when the
  types agree, else by a lossless widening (as Avro promotes: int into long, float and double; float into double;
  strings and bytes into each other; decimals of no fewer digits; struct fields matched by name; the elements of lists
  and maps); by an approximating one with `AllowLossyCasts`; else the read fails naming the file and the column. A
  column or struct field a file lacks is an error, or nulls (`AllowMissingColumns`, always when united by name), or its
  default (`DatasetOptions.Defaults`, `DatasetFile.Defaults`).
* **Side by side.** Each file is read front to back in units of whole blocks (a larger block is a unit of its own),
  found as reading goes; the units of several files are decompressed and decoded ahead of the consumer in one window
  within a byte budget (`MaxDegreeOfParallelism` threads), files opened and their headers read ahead
  (`MaxFilesInFlight`), requests to a remote store bounded apart (`MaxRequestsInFlight`, those of the files read first
  let in first). Decoding contexts are pooled per plan.
* **Rows of a file** (`AvroDatasetFile.Rows`, a deletion vector's complement): the records outside them are passed over
  without being decoded, and blocks holding none of them are not decompressed.
* **Filters.** Conjuncts over partition columns decide which files are read (the others are not opened); with
  `FilterRows` the rest filter each file's rows as it decodes them, partition columns replaced by the file's values and
  columns it lacks by nulls. A file whose own filtering is not exact, or whose values convert lossily, is filtered again
  after its columns convert, so that `FiltersExactly` holds for every file.
* **Row numbers.** `RowIndexColumn` numbers rows across the files as if they were one (files left out are counted: their
  blocks are read); `FileRowIndexColumn` numbers each file's rows from 0, and conjuncts over it alone select the rows
  decoded. `MaxRows` counts the rows delivered.
* **Errors** name the file; they surface after the rows of the files before it.
* **Typed rows** (`AvroDatasetReader<T>`): members map the dataset's columns, partition columns and the file path column
  included; the predicate's conjuncts over partition members prune files, the others filter rows as decoded or, when the
  reader cannot, run on the rows as the client evaluation policy allows.

## Writing

* **Files** under a path (a directory, or a prefix of a store): `.avro` files written with `AvroDatasetWriteOptions.Writer`
  (compression, block size, record name, metadata, a given writer schema); Hive partitions by `PartitionBy`; files cut
  by rows and size, named apart from any other write's, published whole. Files there already are refused, kept or
  replaced (`ExistingData`); a failed write deletes what it published.
* **Record batches** stay the caller's: the rows a file takes are encoded into its blocks as they come (Avro is a row
  format: runs need no gathering). The asynchronous methods run the work on the thread pool.
* **Typed rows** (`AvroDatasetWriter<T>`): rows gathered into batches of 32 Ki rows in native memory, laid out as
  `AvroWriter<T>` lays them out; the files depend on the rows alone, not on how they were passed nor on the threads.
  `PartitionSchema` gives the partition columns' types for reading the dataset back.
