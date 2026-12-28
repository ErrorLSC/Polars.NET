# Kaminari.Sazanami.Data.Building

.NET values into Arrow: rows of a type into record batches, one column of values into an array, and boxed values of a
type known only at run time (UDF results, database cells) into a column. The layout is the engine's;
`ArrowRowBuilder<T>` and `ArrowColumnBuilder<T>` write straight into native memory. Look here before writing a
.NET → Arrow type mapping or a builder loop of your own.

## Which one to use

| You need | Use |
|---|---|
| Rows of a record, class or struct (or F# record) as record batches | `ArrowRowBuilder<T>` (`Append`, `AppendRange`, `ExportBatch`; static `Schema`, `MapColumns`) |
| One array of values of a .NET type, laid out as a column of that type | `ArrowColumnBuilder<T>` (`Append`, `AppendNull`, `ExportArray`, `Field`) |
| A column of boxed values (`object?`) of a type given as a `Type` | `ArrowColumnBufferFactory.Create(type, length)` → `IArrowColumnBuffer` (`Add`, `BuildArray`) |
| The Arrow type of an `Int128` / `UInt128` column, or whether a field is one | `WideIntegers` (`Type`, `KindOf`, `MetadataKey`, `Signed`, `Unsigned`) |

`ColumnBuilderFactory` (internal) makes the per-column builders behind `ArrowColumnBufferFactory` and
`Database/DbToArrowStream`; they are built with `PooledArrowAllocator.Instance`.

## ArrowRowBuilder&lt;T&gt;

* **Columns**: a record, class or struct gives one column per public readable property, in declaration order; any other
  `T` (a number, a string, a list) gives one column named `value`. `RowsAreRecords` says which.
* The append code is compiled once per type and calls each member's writer directly, without boxing; for a type marked
  `[FrameRow]` it was generated at compile time instead. Both lay rows out by the node factories of `RowLayout`: a new
  kind of value is added there, once, and to the generator (`RowTypes`, `RowEmitter`).
* `OfColumns(columns)` (internal) builds some of the columns alone: the other members are not read.
* `Reserve(rows)` grows the top-level buffers once; `Count` is the rows appended since the last export.
* **`ExportBatch()`** gives those rows as a `RecordBatch` over native memory, freed when the batch is disposed; the
  builder starts the next batch empty. Dispose the builder when done.
* **Refusals**: a null row when rows are records (`ArgumentException`); a decimal that does not fit decimal(38, 18)
  exactly (`OverflowException`); a type that contains itself (`NotSupportedException`). A row that fails to append
  leaves the builder unusable: every later call throws `InvalidOperationException`.
* `MapColumns` lists the dictionary columns by path (struct members joined by `.`, a list's item as `[]`, a map's key
  and value as `.key` / `.value`), as the Parquet writer names columns.

## Type mapping

| .NET | Arrow |
|---|---|
| `sbyte` … `ulong`, `Half`, `float`, `double` | the integer or float type of the same width |
| `decimal` | decimal(38, 18) |
| `Int128`, `UInt128`, `BigInteger` | decimal(38, 0), marked by the field metadata `WideIntegers.MetadataKey` (`i128` / `u128`); a `BigInteger` is `i128`, refused beyond its range |
| `bool` | boolean |
| `string`, `char` | string view |
| `byte[]`, `Guid` | binary view (a `Guid` as the 16 bytes `Guid.TryWriteBytes` writes) |
| `DateTime` | timestamp in microseconds without time zone (its wall clock; `Kind` ignored) |
| `DateTimeOffset` | timestamp in microseconds, UTC |
| `TimeSpan` | duration in microseconds |
| `TimeOnly` | time64 in nanoseconds |
| `DateOnly` | date32 |
| an enum | a dictionary of its member names with the engine's Enum metadata (`EnumCategories`); a `[Flags]` enum as its underlying integer |
| `Variant` | a struct of `metadata` and `value` binary views, tagged `arrow.parquet.variant` |
| `Wkb` | binary view tagged `geoarrow.wkb`; `[Geometry]` / `[Geography]` on the member give its CRS and edges |
| a dictionary (`IDictionary<,>`, `IReadOnlyDictionary<,>`) | map: entries of a non-null `key` and a nullable `value` |
| any other collection | large list |
| a nested record or class | struct |
| anything else (`object`, a class without readable properties) | string view of its `ToString()` |

Nullability: value types are non-nullable columns; reference types, `Nullable<T>`, F# options and value options are
nullable. List items and every member of a nested record are nullable fields. A `default` `Wkb` holds no geometry and
is refused: declare the member `Wkb?` to write nulls.

## ArrowColumnBufferFactory

For values that arrive boxed, one at a time (a UDF's results): `Create(type, length)` resolves the column's Arrow type
from the .NET type (`ArrowTypeResolver`), `Add(value)` takes each value (`null` for a missing one) and `BuildArray()`
gives the array. An enum column (or `Nullable` / F# option of one) is built as its member names, a `[Flags]` enum as
its underlying integers. Nested types, and reference types other than `string` and `byte[]`, go through
`ArrowColumnBuilder<T>` of the first non-null value's runtime type.
