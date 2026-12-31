# Kaminari.Sazanami.Data

.NET objects and Arrow data, both ways: typed rows into record batches and back, database readers into batches and
batches into readers, and managed UDFs run over Arrow arrays. Look here before writing a .NET ↔ Arrow type mapping, a
row hydrator or an `IDataReader` adapter of your own.

| Folder | What it is for | Main types |
|---|---|---|
| [Building](Building/README.md) | .NET values into Arrow arrays and record batches, in native memory | `ArrowRowBuilder<T>`, `ArrowColumnBuilder<T>`, `ArrowColumnBufferFactory`, `WideIntegers` |
| [Database](Database/README.md) | ADO.NET readers into Arrow batches, and Arrow batches as a `DbDataReader` | `DbToArrowStream`, `DataReaderExtensions`, `ArrowToDbStream`, `ArrowDataReader` |
| [Generated](Generated) | What the code generated for a type marked `[FrameRow]`, or given by a query of Kaminari's (anonymous types and tuples too), calls: its members and typed calls, over the same layout, name and null rules as reflection. Not for code of your own | `FrameRows`, `RowModel<T>`, `RowValue<T>`, `RowWriter`, `RowReader` |
| [Mapping](Mapping/README.md) | Arrow columns and rows read as .NET values and objects | `ArrowRowMapper<T>`, `ArrowBatchCursor<T>`, `ColumnAccessorFactory`, `ArrowReader`, `ArrowExtensions` |
| [Udf](Udf/README.md) | Users' methods called on the rows of blocks, and managed functions called by the engine on Arrow arrays (maps and group aggregations) | `UserFunctions`, `ArrowUdfBatchAdapter` |

`Building` and `Mapping` are mirrors: `ArrowRowBuilder<T>` writes rows of a type as columns, `ArrowRowMapper<T>` reads
columns back as rows of a type.
