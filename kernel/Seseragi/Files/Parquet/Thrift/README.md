# Kaminari.Seseragi.Files.Parquet.Thrift

The Thrift compact protocol, which Parquet's footer, page headers, page indexes and Bloom filter headers are written
in. Only the protocol is here; the structs it carries are in `Metadata/`. Everything here is internal.

## Which one to use

| You need | Use |
|---|---|
| A struct read from a span (a footer, a page header, an index) | `ThriftCompactReader` (a `ref struct`), through the struct's `Read` in `Metadata/` |
| A struct written | `ThriftCompactWriter`, through the struct's `Write` / `WriteBody` in `Metadata/` |
| A writer for code that copies the bytes out before it returns | `ThriftCompactWriter.ThreadScratch()` (one per thread, cleared) |

## Reading

* **A struct** is read as `EnterStruct()`, then `NextField(ref last, out id, out type)` until it returns false, each
  field read with the method of its wire type or passed over with `Skip(type)`, then `ExitStruct()`. A bool field's
  value is in its header (`BoolField()`).
* **Every length and count is checked** against the bytes left, so damaged input fails with `ParquetFormatException`
  and never reads out of range or allocates a count the bytes cannot hold. Structs nest at most 64 deep; values out of
  their type's range and unknown wire types are refused.
* **Integer lists** take any varint element type, as the reference readers' generated code reads them by the declared
  type. Bool list elements are 1 for true (writers differ on false).
* **Sharing across footers.** With an `Interner` (`Schema/FooterInterner`), the footer's schema, key-value metadata,
  column paths and `created_by` text are compared by their bytes (`Position` and `Since` give them) and read once for
  the files of a dataset that hold the same. `SkipPageStatistics` passes over the statistics of data page headers,
  which readers of pages do not use.

## Writing

* **A struct** is `BeginStruct()` (or `BeginStructField(id)` inside another), its fields in id order, then
  `EndStruct()`; a list is `BeginListField(id, type, count)` and exactly `count` elements.
* **Fields encoded apart** (a footer's column metadata, built before the Bloom filter is placed) are spliced in with
  `WriteFields`; `LastField` and `AfterField` keep the field-id deltas right across the splice.
* Bool list elements are written as 1 and 2, as the Java and C++ Thrift libraries write them.

## The files

| File | What it holds |
|---|---|
| `ThriftCompactReader.cs` | `ThriftCompactReader`, `ThriftType` (the wire type nibbles), `ThriftElementReader<T>` (a list's element reader) |
| `ThriftCompactWriter.cs` | `ThriftCompactWriter` |
