# Kaminari.Seseragi.Files.Orc (datasets)

ORC files read as one table, and the ORC file format of a dataset write (Iceberg tables in ORC). The public types here
live in the parent namespace `Kaminari.Seseragi.Files.Orc`; what every format's datasets share (listing files,
partitions, the shape of a file's batches against the dataset's, field-id renaming, dataset writing) is the package's
`Datasets` folder.

## The files

| File | What it holds |
|---|---|
| `OrcDataset.cs` | `OrcDataset`: the files (paths, directories, globs, or a list known beforehand; a store), their columns (the first file's, united by name, or given), the partition columns, `OpenReader` |
| `OrcDatasetOptions.cs` | `OrcDatasetOptions` (field matching, name mapping), `OrcFieldMatching`, and `OrcDatasetFile` (a file known beforehand: size, partition values, the rows to read, defaults) |
| `OrcDatasetReader.cs` | `OrcDatasetReader`: the files' stripes read and decoded side by side across files (the window), stripes of many rows in slices, converted to the dataset's types, rows numbered across files |
| `OrcFileFormat.cs` | The ORC file format of a dataset write (`DatasetFileFormat`, internal): an `OrcWriter` per file, a file's size measured as the bytes written and the stripe being gathered, its `OrcWriteResult` handed to the caller on completion |

## Opening

* **Columns.** Given (`DatasetOptions.Schema`; no file read), the first file's, or every file's united by name
  (`UnionByName`: footers read 16 at once). A file's columns are its footer's types as `OrcReader` maps them (Iceberg's
  `iceberg.id` attributes as field ids). Columns sharing a name are refused; every column is made nullable.
* **Matching.** Files' columns match the dataset's by name (ignoring case with `CaseInsensitiveNames`), or by Iceberg
  field id (`FieldMatching = ByFieldId`, the dataset's schema given with its ids): top-level columns and struct fields
  level by level, the elements of lists (of any layout) and the keys and values of maps gone through, a file's fields
  whose id the schema lacks left out. Files written without ids take theirs from `NameMapping` (Iceberg's
  `schema.name-mapping.default`), else fail.
* **Batches** hold the columns from files in the dataset's order (a partition column of the same name in its place,
  holding the path's value), then the other partition columns, the file path column and the file row index column.
  Partition strings and the file path are string views.

## Reading

* Each file is read as `OrcReader` reads a file, into batches of one schema; batches never span files. A file's column
  is decoded straight into the dataset's type where its values go into it (a timestamp's unit, a wider decimal, a BINARY
  as a fixed-size binary, a LONG as a time of day in microseconds, strings and binaries as views); else it converts by a
  lossless widening (integers into wider ones and floats, floats into doubles, strings and binaries into views and each
  other, decimals of no fewer digits, struct fields matched by name, the elements of lists and maps); by an
  approximating one with `AllowLossyCasts`; else the read fails naming the file and the column. A column or struct
  field a file lacks is an error, or nulls (`AllowMissingColumns`, always when united by name), or its default
  (`DatasetOptions.Defaults`, `DatasetFile.Defaults`).
* **Side by side.** The stripes of several files are read and decoded ahead of the consumer in one window
  (`MaxDegreeOfParallelism` threads, one budget for the stripes and the columns they decode), files opened and their
  footers read ahead (`MaxFilesInFlight`), requests to a remote store bounded apart (`MaxRequestsInFlight`, those of the
  files read first let in first). A stripe counts towards the window's bytes with its index, its footer and the share of
  its data the columns read take (all of it when the file's statistics do not tell the columns' bytes). Each stripe's
  columns decode side by side; the decodes of the stripes the consumer takes first run first. Over local files and
  memory a blocking read runs its work items as blocking ones (a helper of the pool, else the consumer); over a remote
  store the window runs asynchronously. Decoding contexts are pooled per file.
* **Stripes in slices.** With more than one thread, a stripe whose rows read span two slices or more (262,144 rows
  each, in whole row groups) and whose row index positions its groups decodes its columns in slices side by side, a
  batch each; its dictionaries are loaded once, before the slices that read them. A stripe read as runs of row groups
  (groups ruled out, or holding no row selected) is sliced run by run. Positions in doubt: the stripe decodes whole. A
  stripe whose decode from positions falls short of its bytes is read again whole.
* **Rows of a file** (`OrcDatasetFile.Rows`, a deletion vector's complement): stripes holding none of them are not read,
  row groups holding none are neither read nor decoded (the groups holding them decoded as runs from their positions,
  when the file has a row index and they are not the stripe's first groups on); the rows outside them are left out of
  the batches, a stripe in slices cutting each slice's rows as its own work item, side by side.
* **Filters.** Conjuncts over partition columns decide which files are read (the others are not opened); the rest rule
  out stripes by their statistics and row groups by their row index and Bloom filters, filtering or not; with
  `FilterRows` they filter each file's rows as it decodes them, partition columns replaced by the file's values and
  columns it lacks by nulls. A file whose own filtering is not exact, or whose values convert lossily, is filtered again
  after its columns convert, so that `FiltersExactly` holds for every file. Rows left out by key
  (`DatasetFile.Exclude`, internal: Iceberg's equality deletes) are left out after the columns convert, their keys
  read with them.
* **Row numbers.** `RowIndexColumn` numbers rows across the files as if they were one (files left out are counted: their
  footers are read); `FileRowIndexColumn` numbers each file's rows from 0, and conjuncts over it alone select the rows
  decoded. `MaxRows` counts the rows delivered.
* **Errors** name the file; they surface after the rows of the files before it.

## Writing

`OrcFileFormat` is the ORC format of the package's dataset writing (`DatasetSink`), which Seseragi.Lakehouse uses to
write Iceberg tables in ORC; there is no public ORC dataset writer. A file written alone has its columns written side by
side on the sink's threads; files written side by side (partitions) each write their columns one after another. The
files' schema is the batches', or what the caller makes of it (field metadata that become ORC type attributes).
