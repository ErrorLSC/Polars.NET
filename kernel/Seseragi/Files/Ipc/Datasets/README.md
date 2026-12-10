# Kaminari.Seseragi.Files.Ipc (datasets)

Arrow IPC files read and written as one table. The types here are public and live in the parent namespace
`Kaminari.Seseragi.Files.Ipc`; what every format's datasets share (listing files, partitions, the shape of a file's
batches against the dataset's, kept footers, dataset writing) is the package's `Datasets` folder.

## The files

| File | What it holds |
|---|---|
| `IpcDataset.cs` | `IpcDataset`: the files (paths, directories, globs, or a list known beforehand; a store), their columns (the first file's, united by name, or given), the partition columns, files opened with their footers kept or shared (`FooterCache`), `OpenReader` / `OpenReader<T>` / `ReadList<T>` |
| `IpcDatasetOptions.cs` | `IpcDatasetOptions` and `IpcDatasetFile` (a file known beforehand: size, partition values, defaults) |
| `IpcDatasetTypes.cs` | How the columns of several files unite: layouts kept as the first file has them, dictionaries kept with indices holding both |
| `IpcDatasetReader.cs` | `IpcDatasetReader`: the files read in order (one thread, local files) or their record batches read and decoded side by side across files (the window), converted to the dataset's types, rows numbered across files |
| `IpcDatasetReaderOfT.cs` | `IpcDatasetReader<T>`: the rows as a type, the predicate pushed into the read |
| `IpcDatasetWriter.cs` | `IpcDatasetWriter` and `IpcDatasetWriteOptions`: record batches written as files, partitioned; in one call `Write` / `WriteAsync` (batches) and `WriteRows<T>` / `WriteRowsAsync<T>` (rows) |
| `IpcDatasetWriterOfT.cs` | `IpcDatasetWriter<T>`: rows of a type written as a dataset |
| `IpcFileFormat.cs` | The IPC file format of a dataset write (`DatasetFileFormat`): an `IpcWriter` per file, long runs of the caller's batches written as they are, short runs gathered |

## Opening

* **Files in either format.** A file in the stream format joins any dataset beside files in the file format, told
  apart by its content.
* **Columns.** Given (`DatasetOptions.Schema`; no file read), the first file's, or every file's united by name
  (`UnionByName`: footers read several at once). Columns sharing a name are refused; every column is made nullable.
* **United types.** As `ArrowWidening.Common` unites them, except that strings, binaries and lists in several layouts
  (plain, large, view) keep the layout of the file that had the column first, at any depth (IPC files keep the layout
  their writer chose), and dictionaries stay dictionaries, their indices widened to a type holding both (a dictionary
  beside plain values gives plain values). `UnifyDictionaries` gives a column one dictionary across the files.
* **Batches** hold the columns from files in the dataset's order (a partition column of the same name in its place,
  holding the path's value), then the other partition columns, the file path column and the file row index column.
  Partition strings and the file path are string views.
* **Footers on stores.** A file opens with one read of its tail; a large file's footer (a stream-format file's whole
  scan) is kept between reads, with the version it was read at, and shared between scans through
  `DatasetOptions.FooterCache`.

## Reading

* Each file is read as `IpcFile.OpenReader` reads a file, into batches of one schema; batches never span files. A
  file's column converts to the dataset's type by a lossless widening (by an approximating one with `AllowLossyCasts`;
  else the read fails naming the file and the column); a column a file lacks is an error, or nulls
  (`AllowMissingColumns`, always when united by name). `CaseInsensitiveNames` reads a file's fields under the dataset's
  spellings.
* **Side by side.** The record batches of several files are read and decoded ahead of the consumer in one window within
  a byte budget, files opened and their dictionaries read ahead (`MaxFilesInFlight`), requests to a remote store bounded
  apart (`MaxRequestsInFlight`, those of the files read first let in first). A stream-format file is scanned in the
  background once opened, a chunk at a time, its batches joining the window as they are found (a read that stops early
  stops its scan). With one thread, local files are read file after file on the calling thread.
* **Filters.** Conjuncts over partition columns decide which files are read; with `FilterRows` the rest filter each
  file's rows as it decodes them, partition columns replaced by the file's values and columns it lacks by nulls. A file
  whose own filtering is not exact, or whose values convert lossily, is filtered again after its columns convert, so
  that `FiltersExactly` holds for every file.
* **Row numbers.** `RowIndexColumn` numbers rows across the files as if they were one (files left out are counted: their
  batches' messages are read, or a stream's scan); `FileRowIndexColumn` numbers each file's rows from 0. `MaxRows`
  counts the rows delivered; a value that cannot be converted past the rows wanted is never met (a batch converted
  ahead and failing is read again for the rows still wanted).
* **Typed rows** (`IpcDatasetReader<T>`): members map the dataset's columns, partition columns and the file path column
  included; the predicate's conjuncts over partition members prune files, the others filter rows as decoded or, when the
  reader cannot, run on the rows as the client evaluation policy allows.

## Writing

* **Files** under a path (a directory, or a prefix of a store): the file format (`.arrow`) or the stream format
  (`.arrows`) as `IpcDatasetWriteOptions.Writer` says, with its compression and metadata; Hive partitions by
  `PartitionBy`; files cut by rows and size, named apart from any other write's, published whole. Files there already
  are refused, kept or replaced (`ExistingData`); a failed write deletes what it published.
* **Record batches.** The batches stay the caller's (`Writer.BatchOwnership` must stay `Caller`). A long run of a
  batch's rows is written as a record batch of its own (a slice of the batch); short runs (a partition's few rows of
  each batch) are gathered into larger record batches, which read back faster. Files written side by side compress
  on one thread each; a file written alone uses the dataset's threads.
* **Typed rows** (`IpcDatasetWriter<T>`): rows gathered into batches in native memory, laid out as `IpcWriter<T>` lays
  them out; the files depend on the rows alone, not on how they were passed nor on the threads. `PartitionSchema` gives
  the partition columns' types for reading the dataset back.
