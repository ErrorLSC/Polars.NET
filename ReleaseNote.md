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
