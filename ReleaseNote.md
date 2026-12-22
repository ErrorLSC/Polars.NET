# Polars.NET 1.3.0 Release Note (draft)

## Apache Iceberg

### New

* `ScanIceberg`, `ScanIcebergAsync`, `ReadIceberg` and a REST catalog's `ScanTable`, `ScanTableAsync` and `ReadTable` (C# and F#) take `useCurrentSchema`: a snapshot id, a tag or a time is read in the table's current schema, as a branch is, instead of its snapshot's. A column renamed since comes back under its new name, a widened one in its wide type, one added since as its initial default or null; one dropped since is not read. Filters name the columns as they are today. The default is unchanged.

### Changed

* The new optional parameter changes the signatures of these methods: code compiles as before (a `cancellationToken` passed by position needs its name), assemblies built against 1.2 must be rebuilt.

## Seseragi.Files

### New

* `DisposeEach()` on a sequence of record batches (`IEnumerable`, `IAsyncEnumerable`) disposes each one when the next is asked for: `ParquetWriter.Write(path, csv.Schema, csv.ReadBatches().DisposeEach())` converts a file while holding a batch or so. Without it the batches read stay in memory until the garbage collector finds them: the one-call writes leave the batches to their caller, as before.

## CSV and JSON

### Changed

* The error of a value that does not fit its inferred type, from `ReadCsv` and `ScanCsv`, suggests their own parameters (`dtypeOverride`, `inferSchemaLength`); it named the options of `Kaminari.Seseragi.Files`.
* JSON columns inferred from many records (`ReadJson` with a large `inferSchemaLen`, `ScanNdjson` with a large `inferSchemaLength`, or `null` for the whole input) are inferred on several threads, as CSV's are since 1.2.1. The columns, their order and the errors are the same. Files of about 100 MB inferred from every record open in 25–80 ms instead of 100–320 ms on an 8-core desktop (warm); files whose records keep bringing new fields gain less. It takes about twice the CPU time. The default of 100 records is not affected.

### Fixed

* `CsvWriter.Write` / `WriteAsync` and `JsonWriter.Write` / `WriteAsync` to a path (`Kaminari.Seseragi.Files`) delete the partial file when writing fails, as the other formats do. They left the rows written so far, which read as a complete file.

# Polars.NET 1.2.1 Release Note

![icon](assets/icon_lite.png)

For full architectural guides, API references, and benchmarks, please visit the documentation site:
**[Polars.NET Documentation Site](https://errorlsc.github.io/Polars.NET)**

1.2.1 fixes how long CSV reads take when the column types are inferred from many rows. No API changes: update the packages.

## CSV

### Fixed

* `ReadCsv` / `ScanCsv` (and `CsvReader`, `CsvDataset` of `Kaminari.Seseragi.Files`) with a large `inferSchemaLength`, or `null` for the whole file, took time that grew with the square of the rows in each chunk of the file: a file of a million rows inferred from all of them took over 20 seconds to open. The line number an error would name was counted for every row; it is now counted only when a row fails. Error messages are unchanged.

### Changed

* Inference from many rows runs on several threads (`nThreads`), and dates and times in the usual formats are recognized without trying every pattern. The inferred types are the same. A million rows with timestamps, inferred from all of them, open and read in about 60 ms on an 8-core desktop (warm); the default of 100 rows takes about 20 ms.

## Packaging

* The native libraries are built from the same sources as those of 1.2.0: only the managed code changed.
