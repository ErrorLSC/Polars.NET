# Polars.NET 1.3.0 Release Note (draft)

## Apache Iceberg

### New

* `ScanIceberg`, `ScanIcebergAsync`, `ReadIceberg` and a REST catalog's `ScanTable`, `ScanTableAsync` and `ReadTable` (C# and F#) take `useCurrentSchema`: a snapshot id, a tag or a time is read in the table's current schema, as a branch is, instead of its snapshot's. A column renamed since comes back under its new name, a widened one in its wide type, one added since as its initial default or null; one dropped since is not read. Filters name the columns as they are today. The default is unchanged.

### Changed

* The new optional parameter changes the signatures of these methods: code compiles as before (a `cancellationToken` passed by position needs its name), assemblies built against 1.2 must be rebuilt.

## Excel

### New

* `ReadExcel` and `ScanExcel` (C# and F#) take `skipRows`: the rows above the header, such as a title, are passed over. `skipRows: 4` reads a header in row 5.
* They take `ignoreErrors` too: a value that does not fit its column's type (`n/a` among numbers) is a null instead of an error.

### Changed

* The new optional parameters change the signatures of these methods: code compiles as before, assemblies built against 1.2 must be rebuilt.

## Rows of your types

### New

* `[FrameRow]` (namespace `Kaminari.Sazanami`) on a C# record, class or struct has the code that writes and reads its rows generated at compile time, for `DataFrame.From`, `Rows<T>` and the typed readers and writers of `Kaminari.Seseragi.Files`. Columns, values and errors stay the same. The first row of each further type written and read takes about a sixth of the time. Types within the marked one are followed; a type or member that is not supported is a compile error saying what to do. Types without the mark work as before.
* Marked types work under Native AOT, in `DataFrame.From` and `Rows<T>` and the typed readers and writers of `Kaminari.Seseragi.Files`; writing typed rows failed there. Unmarked ones that cannot be handled there are refused with an error asking for the mark.
* In a project built for Native AOT, the warning `KFR003` points at each call given rows of an unmarked type, with a quick fix that adds the mark. Projects without `PublishAot` or `IsAotCompatible` see nothing of it.

### Changed

* A `decimal` of a `Decimal(38, 18)` column, as the decimals of rows in memory have it, is read without the zeros at its end: `77.28`, not `77.280000000000000000`. The value is the same, its text is not. Columns that declare other places are read with all of them, as before (`77.50` of a `Decimal(10, 2)`).
* Rows with lists are read faster, marked or not: a `List<T>` of two records takes about half the time and a fifth less memory.

### Fixed

* A member of an enum based on `long` or `ulong` whose value is beyond 32 bits was read wrongly from a column of numbers (`1L << 40` as 0).
* A null within a list or a map read as a type that holds none (`int[]`, `List<double>`, `Dictionary<string, int>`) fails with an error that names the column and the row, as a null in a plain column does. It was read as 0 without a word. Read the values as nullable (`int?[]`) to receive nulls.
* The row named for a null in an object within a list is the row of the frame; it was the place of the object among those of all lists.
* Arrow columns of decimal32 and decimal64 are read as decimals by the typed readers and by `ArrowToDbStream`: they were taken for binaries, or read as nulls. A fixed-size binary column of another width than 16 bytes is given as `byte[]`; it was taken for a `Guid`, and reading it failed.
* `[Geometry]` without a CRS on a member of a row type threw a `NullReferenceException`.
* Typed CSV and JSON readers and writers threw a `TypeInitializationException` for a row type that cannot be laid out (one that contains itself); they throw the `NotSupportedException` that names the reason.

## DataFrame and LazyFrame

### New

* `PivotAgg.Single` (C# and F#): `Pivot` takes the one value of each cell, null where there is none, and fails where there are several, as Polars does without an aggregate. The default stays `First`, which takes the first of several without a word.

## Seseragi.Files

### New

* `DisposeEach()` on a sequence of record batches (`IEnumerable`, `IAsyncEnumerable`) disposes each one when the next is asked for: `ParquetWriter.Write(path, csv.Schema, csv.ReadBatches().DisposeEach())` converts a file while holding a batch or so. Without it the batches read stay in memory until the garbage collector finds them: the one-call writes leave the batches to their caller, as before.
* `ExistingData.ReplaceAll`: a dataset write deletes everything under its path once the new files are published, partitions it has no rows for included. A failed write leaves what was there.
* gzip compression takes level 0 (stored) for Parquet too.

### Changed

The options of the writers were put in order; code that writes files with `Kaminari.Seseragi.Files` needs these edits:

* A dataset write takes the options of its files and those of the dataset side by side: `CsvDatasetWriter.Write(path, schema, batches, new() { Separator = ';' }, new() { PartitionBy = ["Year"] })`. `DatasetWriteOptions` is one type for every format; `CsvDatasetWriteOptions` and its like, with their nested `Writer`, are gone. The threads of the write are the file options' `MaxDegreeOfParallelism`. `IncludePartitionColumns` is a `bool?`: null is the format's default, as before (on for CSV and JSON).
* A compression is said the same way everywhere: `Compression = Compression.Zstd(9)`, `Compression.Gzip()`, `Compression.Snappy`, `Compression.None`. `CsvCompression`, `JsonCompression` and `CompressionLevel` are gone for CSV and JSON.
* CSV and JSON files are compressed as their names end (`.gz`, `.zst`) when the options name no compression; `a.csv.gz` was written as plain text. A compression that is named wins, `Compression.None` too.
* `LeaveOpen` and `BatchOwnership` are parameters of the writers' `Create` instead of options: `ParquetWriter.Create(stream, schema, options, leaveOpen: true)`. The one-call writes (`Write`, `WriteRows` and their asynchronous forms) never close the caller's stream or text writer; they closed it unless told not to, so a stream made in the call itself now needs a `using`.
* `IpcWriteOptions.FileMetadata` is `Metadata`, as Parquet's and Avro's.

### Fixed

* `OrcWriter` wrote columns of Arrow's decimal32, decimal64 and decimal256 types as binary columns holding their raw bytes. It refuses them by name now, as it does other types that ORC files do not hold; cast them to decimal128, which is written as a decimal.
* `AvroWriter` with a given schema (`WriterSchema`) that has a decimal column as plain `bytes` wrote the value's bytes lowest first. It writes them highest first, as Avro's decimals are.

## CSV and JSON

### Changed

* The errors of `CsvWriter` and `JsonWriter` (`Kaminari.Seseragi.Files`), and `CsvWriteException.Row`, count rows from 1, as those of the readers do; they counted from 0.
* A text that is not UTF-8 is refused with the code pages to try; a sign that Shift_JIS has under another character (`〜` U+301C, which is `～` U+FF5E there) is refused with the one to write.
* The error of a value that does not fit its inferred type, from `ReadCsv` and `ScanCsv`, suggests their own parameters (`dtypeOverride`, `inferSchemaLength`); it named the options of `Kaminari.Seseragi.Files`.
* Reading CSV under Native AOT is about 8% faster on a file of numbers, dates and text (record batches, `CsvReader.ReadBatches`): the date, time and floating-point parsers are now inlined there, as the JIT's profile already did. Speed under the JIT is unchanged.
* JSON columns inferred from many records (`ReadJson` with a large `inferSchemaLen`, `ScanNdjson` with a large `inferSchemaLength`, or `null` for the whole input) are inferred on several threads, as CSV's are since 1.2.1. The columns, their order and the errors are the same. Files of about 100 MB inferred from every record open in about a quarter of the time on an 8-core desktop (warm); files whose records keep bringing new fields gain less. It takes about twice the CPU time. The default of 100 records is not affected.
* The CSV readers of `Kaminari.Seseragi.Files` take a date only with a year of four digits: `26-6-3` and a version, `1.2.3`, were days of the year 3. Inferred they are texts, and in a date column they are refused.
* The JSON readers of `Kaminari.Seseragi.Files` read dates and times of a declared type with parts of one digit too (`2026-6-3 9:5`).

### Fixed

* Reading CSV in a legacy code page stops at a byte the page does not define, or reads it as U+FFFD where the encoding is lossy: 0xFF of GBK, Big5 and Korean, 0xA0 and 0xFD to 0xFF of Shift_JIS, and those of some single-byte pages. .NET turns such a byte into a private use character, and a damaged file read without a word. Characters of two bytes in the users' own area of Shift_JIS (gaiji) are read and written as before.
* `CsvWriter.Write` / `WriteAsync` and `JsonWriter.Write` / `WriteAsync` to a path (`Kaminari.Seseragi.Files`) delete the partial file when writing fails, as the other formats do. They left the rows written so far, which read as a complete file.

## LINQ

### New

* `TensorPrimitives.Distance`, `CosineSimilarity` and `Dot` (`System.Numerics.Tensors`) over `float[]` and `double[]` members are computed by the engine: `docs.OrderBy(x => TensorPrimitives.Distance<float>(x.Embedding, query)).Take(10)`. Two vectors of different lengths, and one with a null item, fail the query with an error that says so.
* `MD5.HashData`, `SHA1.HashData` and `SHA256.HashData` of a `byte[]`, and `Encoding.UTF8.GetBytes` of a text, are translated: `Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(x.Email)))` stays part of the query.

### Changed

* `x.Name.Substring(7)`, `x.Name.Substring(7, 1)` and `x.Name[7]` of a text that ends before that place are null, where .NET throws. They gave the empty text. A part that starts within the text and asks for more than is left still gives what is left.
* `IndexOf`, `LastIndexOf` and `IndexOfAny` of a text that is null, or for one that is, give null. They gave -1, as for a text that was searched and has it not. .NET throws there; `(int?)x.Note.IndexOf("a")` receives the null.
* `Math.Max(a, b)` and `Math.Min(a, b)` with a null on either side (the missing side of a left join) give null. One in the first place was passed over.
* `First(predicate)`, `Last(predicate)`, `Single` and `SingleOrDefault` of a list column are computed by the engine. Where .NET throws for a row (no such item, or several), the row is null, as with `First()`; the whole query failed.
* `SelectMany` over an array of a row's values (`x => new[] { new { M = "Q1", V = x.Q1 }, new { M = "Q2", V = x.Q2 } }`) gives its rows as LINQ to Objects does: those made of one row one behind the other. They came column by column. The items may now be computed (`x.Q1 * 2`), be values alone, have several members that differ, and be made of a whole group (`g => new[] { g.Count(), g.Max(x => x.V) }`), of the matches of a `GroupJoin` and of subqueries.
* `Sum()` of an `int[]` or `long[]` member (a list column) throws `OverflowException` where the total leaves its type, as .NET's `Sum` does and as a group's `Sum` did already. It wrapped around.
* An index below 0 into a list column (`x.Items[i]` with a negative `i`) gives null, as an index past the list does. It counted from the end.
* `string.Join(separator, g.Select(...))` over a group is computed by the engine. The query read every group into memory first and joined the texts there.
* `Union`, `Intersect` and `Except` of a list column and a collection the query captures (`x.Tags.Intersect(wanted)`), and `FirstOrDefault`, `LastOrDefault` and `ElementAtOrDefault` of a list column, are computed by the engine. They ran on the client.
* Rows of a group or of a `GroupJoin` that a result holds without a `ToList` (`new { c.Name, Orders = os }`, `new { g.Key, Ids = g.Select(x => x.Id) }`), and lists of whole objects in a correlated subquery (`orders.Where(o => o.CustomerId == c.Id).ToList()`), are computed by the engine. They were made on the client.
* `Over` with no window function in front of it throws: `x.T.Over(x.City).Average()` was the average of all rows, not of each city. Write `x.T.Average().Over(x.City)`.

### Fixed

* A query that writes or reads numbers and dates as text kept its plan by the name of the current culture: two cultures of one name with settings of their own (a clone with another decimal point) got each other's texts.
* `SelectMany` over an array of objects with a constant member (`Month = "January", Sales = x.Jan`) gives that constant. It gave the name of the column read beside it (`Jan`).
* `TextInfo.ToTitleCase` gives .NET's text: a word all in capitals stays (`HELLO`; it became `Hello`). A culture with capitals of its own (Turkish, Azerbaijani, Lithuanian, Dutch) runs in .NET.
* `Except` of two list columns could give the items left in another order than the first list has them. They keep it, as in LINQ to Objects.
* `OrderDescending()` of a list column with null items put the nulls first. They come last, as in LINQ to Objects.
* Two sorts in a row (`OrderBy(a).OrderBy(b)`) by conditions on long lists (`list.Contains(x.Id)`) that are the same in their first 100 values lost one of the two keys: rows equal in the other came back in the wrong order.
* `JoinAsOf` with group selectors: a result that read the group of the matched row (`(t, q) => new { t.Id, q.Symbol }`) failed with a column not found.
* A struct on the side of a `JoinAsOf` that has no match is its default, as in a `LeftJoin`, and so is a `ValueTuple` in `LeftJoin`, `RightJoin`, `FullJoin` and `JoinAsOf`. Reading a member of one that is not nullable (`(t, c) => c.Value`) failed on the null.
* `ReferenceEquals(x, null)` over a joined row (`obj.ReferenceEquals(k, null)` in F#) is computed by the engine, as `x == null` is. It was not translated.
* The order given to `Over` counts wherever the expression in front of it has a `Shift`, a `Diff` or a running function: `(x.T - x.T.Shift(1)).Over(x.City, x.Day)` took the day for a second key of the partition and gave nulls.
