# Kaminari.Seseragi.Files.Parquet.Metadata

The structs of `parquet.thrift` (apache/parquet-format): the footer and everything in it, page headers, the page index
and Bloom filter headers, each read from and written to the Thrift compact protocol (`Thrift/`). The public view of a
footer is `ParquetMetadata`, in the parent folder; everything here is internal.

## Rules the structs share

* **Field ids follow `parquet.thrift`.** Unknown fields are passed over when read (and so not written back), as is a
  field of an unexpected wire type, as the generated Thrift code of the reference readers does. A missing required
  field is a `ParquetFormatException` naming it (`ThriftModel.Missing`).
* **Enums keep any value.** A value a newer writer may add (a type, an encoding, a codec, a logical type) is kept as it
  is: the code that reads the data refuses what it does not know, not this model.
* **Unions** are read as the id of their first member: `LogicalType.Kind` with the member's fields,
  `UnionOfEmptyStructs` for unions whose members have no fields (`ColumnOrder`, a time unit, the Bloom filter's
  algorithm, hash and compression); `ColumnCryptoMetaData` and `EncryptionAlgorithm` by their members.
* **Writing**: `Write` writes a whole struct, `WriteBody` the fields of one the caller opens and closes. A writer's data
  page header is written straight from its fields (`PageHeader.WriteDataPage` with `DataPageFields`), without making
  the header objects.

## The files

| File | What it holds |
|---|---|
| `FileMetaData.cs` | The footer and its parts: `FileMetaData` (with the `SchemaShape` it shares with a dataset's files when read with an interner), `SchemaElement`, `LogicalType`, `KeyValue`, `RowGroup`, `SortingColumn`, `ColumnChunk`, `ColumnMetaData` (written in two parts around the Bloom filter's fields; `WithoutStatistics` for the plaintext footer of an encrypted column), `PageEncodingStats`, `Statistics`, `SizeStatistics`, `GeospatialStatistics` with `BoundingBox`, and the encryption structs `ColumnCryptoMetaData`, `EncryptionAlgorithm`, `FileCryptoMetaData`; `UnionOfEmptyStructs` |
| `Pages.cs` | `PageHeader` (with `DataPageHeader`, `DictionaryPageHeader`, `DataPageHeaderV2`; `Parse` gives the header's length), `DataPageFields`, `BloomFilterHeader`, the page index: `OffsetIndex` of `PageLocation`s (written with offsets shifted once a writer lays out the chunk) and `ColumnIndex` |
| `Enums.cs` | The enums of `parquet.thrift`: physical and converted types, repetition, encodings, codecs, page types, boundary order, edge interpolation; the members of the `LogicalType` and `ColumnOrder` unions by field id |
| `SchemaTree.cs` | `SchemaTree`: what a leaf is, and the check that a depth-first element list makes exactly one tree (`CountLeaves`) |
| `ThriftModel.cs` | The error for a missing required field |
