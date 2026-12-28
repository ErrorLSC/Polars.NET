# Kaminari.Sazanami.Data.Mapping

Arrow read as .NET: a record batch's rows as objects of a type, one column's values as a .NET type, and single values
as text or numbers. Rows are hydrated by code compiled once per type and schema, reading the Arrow buffers directly
without boxing. Look here before writing a row hydrator, a column reader or an Arrow → .NET type conversion of your own.

## Which one to use

| You need | Use |
|---|---|
| A batch's rows as objects of `T` (records, classes, F# records, tuples, anonymous types, scalars) | `ArrowRowMapper<T>.CreateCursor(batch)` → `ArrowBatchCursor<T>` (`ReadRow`, `Length`) |
| The mapper of a schema, its accessors bound to each batch in turn | `ArrowRowMapper<T>.GetOrCreate(schema)` → `CompiledArrowRowMapper<T>` (`CreateAccessors`, `BindBatch`, `HydrateRow`) |
| The column names a type of rows reads | `ArrowRowMapper<T>.ColumnNames` |
| One column's values as a .NET type, typed and unboxed | `ColumnAccessorFactory.Create(field, type)` → `ColumnAccessor` (`SetBatch`, `IsNull`, `GetValue`), cast to `ITypedAccessor<T>` (`GetTypedValue`) |
| A binary value as a span over the batch | `IBinarySpanAccessor` (`GetBytesSpan`) |
| An array's values as boxed objects, by index (UDF arguments, a series as a sequence) | `ArrowReader.CreateAccessor` / `GetSeriesAccessor<T>` / `ReadItem<T>` |
| A whole array as `T[]` | `ArrowReader.ReadColumn<T>` (a null-free primitive array copied at once) / `TryGetSpan<T>` (a span over a null-free primitive array) |
| A batch's rows set through writable properties of `T` | `ArrowReader.ReadRecordBatch<T>` |
| One value as display text, or as a nullable number, string, decimal or temporal value | `ArrowExtensions` (`FormatValue`, `GetInt64Value`, `GetDoubleValue`, `GetStringValue`, `GetDecimalValue`, `GetDateTime`, `GetTimeSpan`, `GetDateOnly`, `GetTimeOnly`, `GetDateTimeOffsetOptimized`) |

## Rows: ArrowRowMapper&lt;T&gt;

* **Members find their columns by name**, ignoring case, or by their `[JsonPropertyName]`. The elements of a tuple
  (a join's result) look first for `name_left` / `name_first`, `name_second` / `name_right`, `name_third`.
* Records and classes are built through their constructor (matched by parameter name) or their settable properties;
  F# records through their record constructor. An F# record's field without a column is left empty if it takes nulls
  (below) and refused if not; a record none of whose fields names a column is read by position. A member of an anonymous type that finds no column is refused
  (`InvalidOperationException`) rather than read as a default.
* **Nulls**: `Nullable<T>`, F# options and value options read a null as null / `None`. A null in a non-nullable value
  type member, or in an F# record field that takes none (not an option, a list, an array, or declared `| null`), is
  refused with an `InvalidOperationException` naming the member, the column and the row. `MissingElementErrors` explains one
  that a query's outer join left there by what the query reads (`k.Id`).
* **`foldNulls`** (`GetOrCreate`, `CreateCursor`): an object whose mapped columns are all null is read as null (a
  query's outer join leaves a missing side); without it, as an object of nulls (data read as rows). Under
  `NullFolding.All`, rows with a `RowPresence.Column` are missing exactly where it is null (an object whose members
  may all be null, which an all-null row cannot tell); that column is never a member.
* A type marked `[FrameRow]` is read by code generated at compile time (`Generated/RowModel`), with the same columns,
  values and errors. What decides them is shared: `ColumnsByName` finds a member's column, and the choice of the
  constructor and of the settable members (`ArrowRowMapperHelpers`) is mirrored in the generator's `RowEmitter`.
* Without dynamic code (Native AOT) a type without generated code may fail to compile its mapper: the failure is a
  `NotSupportedException` asking for the mark (`FrameRows.Unmarked`). `tests/Kaminari.Aot.Tests` publishes an app and
  checks both.
* Mappers are cached by schema signature; `CreateCursor` binds one to a batch. With `ownsBatch`, disposing the cursor
  disposes the batch.
* **Values that point into the batch** (`Variant`, `Wkb`): `Borrows` says a cursor has them. Disposing the cursor copies
  them once per column so rows read stay readable (`KeepValues` does it earlier); after `LendValues()` nothing is
  copied and reading them once the cursor is disposed throws `ObjectDisposedException`.

## Columns: ColumnAccessorFactory

`Create(field, targetType, foldNulls)` picks the accessor of the field's Arrow type read as `targetType`:

* `SetBatch(array)` binds an array (a batch's column); `IsNull(i)`, `GetValue(i)` (boxed, `DBNull.Value` for a null)
  and `ITypedAccessor<T>.GetTypedValue(i)` read row `i`. Most accessors implement `ITypedAccessor<T>` for several
  targets (a decimal as `decimal`, `double`, `long`, ...; their `Nullable` forms too). Dispose an accessor when done.
* Integers, floats and booleans as themselves; int64 also as `DateTime`, `TimeSpan` or `TimeOnly`.
* Timestamps as `DateTime` (UTC kind when the column has a time zone, unspecified otherwise) or `DateTimeOffset` (at
  the zone's offset); date32 as `DateOnly` or `DateTime`, date64 as `DateTime`; time32 / time64 as `TimeOnly`;
  durations as `TimeSpan`.
* Strings and string views as `string`; a dictionary (categorical) column as `string`; binary, binary views and
  fixed-size binary as `byte[]` or `Guid`; a null-typed column as all nulls.
* An enum from a dictionary or a column of member names (`EnumCategories`), or from its underlying integers.
* Decimal(38, 0) as `Int128` / `UInt128` / `BigInteger` (`WideIntegers`).
* Lists as arrays, `List<T>`, the collection interfaces or F# lists; structs as records or classes, or as arrays and
  lists of their fields; maps (or lists of two-field structs) as `Dictionary<,>`, `IDictionary<,>`,
  `IReadOnlyDictionary<,>` or F# `Map` (a null key, or a nested one, is refused).
* `Variant` and `Wkb` over their binary layouts; a variant column also as JSON text (`string`).
