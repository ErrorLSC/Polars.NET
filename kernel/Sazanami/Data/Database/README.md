# Kaminari.Sazanami.Data.Database

ADO.NET and Arrow, both ways: an `IDataReader` read into Arrow record batches (loading a query's result), and a stream of
record batches read as a `DbDataReader` (bulk copy into a database). Look here before writing a reader-to-Arrow loop or
a `DbDataReader` over Arrow of your own.

## Which one to use

| You need | Use |
|---|---|
| A reader's rows as record batches | `reader.ToArrowBatches(batchSize)` (`DataReaderExtensions`) / `DbToArrowStream.ToArrowBatches` |
| The same, read asynchronously from a `DbDataReader` | `reader.ToArrowBatchesAsync(batchSize, cancellationToken)` / `DbToArrowStream.ToArrowBatchesAsync` |
| The Arrow schema a reader's rows get | `reader.GetArrowSchema()` |
| Record batches as a `DbDataReader` (`SqlBulkCopy` and the like) | `ArrowToDbStream` |
| The same over batches a producer task fills, stopped when the reader is disposed | `ArrowDataReader` |

## Reader into batches

* **Schema**: one nullable field per column, its name from `GetName` and its Arrow type from the column's .NET type
  (`GetFieldType`, through `ArrowTypeResolver`). A decimal column has the precision and scale the reader declares
  (`DeclaredDecimals`: in the type name or the schema table), decimal(38, 18) without one.
* **SQLite** (Microsoft.Data.Sqlite) types values, not columns, and its typed getters convert without an error: the
  column types come from the first 10 000 rows together (`SqliteValues`), and a later value is taken only when the
  column's type holds it exactly. `GetArrowSchema` reads no row, so it gives SQLite's columns the type of their first
  row: where the schema is needed before the batches, use `DatabaseRows` (internal), which has both.
* **System.Data.SQLite** goes by the declared type and refuses most other values; `SystemDataSqlite` reads its
  integers as 64 bits, since it wraps an `INT` beyond 32. A blob in a text column comes decoded, which cannot be told.
* Each column gets a builder of its Arrow type that reads the reader's typed getters (`GetInt32`, `GetString`, ...)
  without boxing where the type allows; a column of nested or other object values goes through `ArrowColumnBuilder<T>`
  of the values' runtime type, and a type without a builder is written as text (`ToString()`).
* Batches hold `batchSize` rows (50 000 by default), the last one the rest. Builders are reused from batch to batch,
  so memory stays bounded by one batch.
* The arrays are built with `PooledArrowAllocator.Instance`.

## Batches into a reader

`ArrowToDbStream(stream, typeOverrides)` is a forward-only `DbDataReader` over an `IEnumerable<RecordBatch>`,
enumerated lazily, once:

* **Ownership**: it takes every batch it pulls. A batch is disposed when the reader moves to the next one, and the last
  one when the stream ends or the reader is closed or disposed. Do not use a batch after handing it over, nor share one
  batch between readers.
* **Types**: each column is read through a `ColumnAccessor` (`Data/Mapping`) of its .NET type: time64 as `TimeOnly`,
  date32 as `DateOnly`, timestamps as `DateTime`, other types as `ArrowTypeResolver` maps them. `typeOverrides` gives
  another .NET type per column name.
* `GetFieldValue<T>` reads a value typed; `GetValue` boxes it (`DBNull.Value` for a null). `GetBytesSpan(ordinal)`
  gives a binary value as a span over the batch, without copying; `GetBytes` and `GetChars` are not supported.
* `GetSchemaTable()` describes the columns (name, ordinal, .NET type, nullability, decimal precision and scale).
* One result set: `NextResult()` is false; empty batches are skipped.

`ArrowDataReader(innerReader, cts, producerTask)` forwards every call to an `ArrowToDbStream` whose batches a producer
task writes. Disposing it cancels the producer through `cts`, disposes the inner reader, waits briefly for the producer
and disposes `cts`.
