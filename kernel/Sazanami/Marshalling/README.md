# Kaminari.Sazanami.Marshalling

.NET arrays turned into the buffers the native engine takes: values and an Arrow validity bitmap out of nullable values
and F# options, bit-packed booleans, decimals as 128-bit unscaled integers with one scale, temporal values as integers
of the engine's units, strings as Arrow string views; plus the .NET type knowledge (optional wrappers, F# records,
enums) the kernel's mapping code shares, and the row-to-column transposers that build frames from objects and
dictionaries. `Polars.NET.Core` (`SeriesFactory`, `DataFrameBuilder`) is the packers' main caller. Look here before
writing an unzip, a bit packer or an optional-type check of your own.

## Which one to use

| You need | Use |
|---|---|
| `T?` values as `T[]` and a validity bitmap (integers, floats, `Half`, `Int128` / `UInt128`, any other struct) | `ArrayHelper.UnzipNullable<T>` |
| `Guid?` values as 16 bytes each and a validity bitmap | `ArrayHelper.UnzipGuid` |
| Temporal values (or their `Nullable` forms) in the engine's units | `ArrayHelper.UnzipDateTimeToUs`, `UnzipDateTimeOffsetToUs`, `UnzipTimeSpanToUs`, `UnzipTimeOnlyToNs`, `UnzipDateOnlyToInt32` |
| F# options and value options of the same | `FSharpHelper` (`UnzipOption<T>` / `UnzipValueOption<T>`, `PackOptionBool` / `PackValueOptionBool`, `UnzipOptionDateTimeToUs` and its kin per temporal type, `UnwrapOptionString` / `UnwrapOptionDecimal` / `UnwrapOptionGuid` and their value-option forms) |
| Booleans as an Arrow bitmap; `bool?` as values and validity bitmaps | `BoolPacker` (`Pack`, `PackNullable`) |
| Decimals as unscaled `Int128` values at one scale | `DecimalPacker.Pack` (`decimal`, `decimal?`, or a pointer and length) |
| Strings as Arrow string views | `StringPacker.PackStringView` → `ArrowStringView[]`, data buffer, validity |
| The payload type and wrapper of `Nullable<T>`, F# option or value option; a boxed optional's value | `ClrTypeHelper` (`GetOptionalInfo` → `OptionalKind`, `UnwrapCoreType`, `UnwrapOptionalValue`, `BuildUnwrapExpression`) |
| A type's properties as columns (F# records in field order), its element type, scalar / struct / tuple tests, type promotion, the `[JsonPropertyName]` of a member | `ClrTypeHelper` (`GetModelProperties`, `TryGetEnumerableElementType`, `IsScalarType`, `IsStructType`, `IsTupleOrAnonymousType`, `PromoteType`, `GetSerializedName`) |
| How an enum maps to an engine Enum: categories, metadata, member by name | `EnumCategories` (`UsesEnumDataType`, `GetCategories`, `TryGetArrowFieldMetadata`, `TryGetMember`, `GetCategory`) |
| The categories of an Enum's field metadata (written by the engine or by `TryGetArrowFieldMetadata`) | `EnumCategories.DecodeCategories` (keys `EnumMetadataKey`, `LegacyEnumMetadataKey`) |
| Enum members found from UTF-8 text by name, any case or number (typed row readers) | `EnumNameLookup` (internal; `Members`, `Find`, `Name`) |
| A LINQ query that asks for its elements as object, an interface or a base class, rewritten over the type they are | `ElementUpcast` (internal; `TryStrip`, `TryStripTerminal`) |
| Columns of a container of sequences (one property per column) | `SoAColumnExtractor<T, TColumn>.GetFactories()` with an `IColumnSink<TColumn>` |
| Columns of row dictionaries, their types inferred | `DictSchemaTransposer.Transpose` with an `IColumnSink<TColumn>` |

## Unzipping values

* Every unzip returns managed arrays the caller passes on: `values` holds one slot per input (a placeholder under a
  null: `defaultValue` where the method takes one) and `validity` is an Arrow bitmap, one bit per row, least
  significant bit first, set for a value.
* **`validity` is null when there is no null**: the bitmap is made at the first null.
* `UnzipNullable<T>` reads `T?` in its in-memory layout (checked once when the type loads) for 1-, 2-, 4-, 8- and
  16-byte values, and value by value for any other struct.
* Units: `DateTime` as microseconds since the Unix epoch of its ticks (`Kind` ignored), `DateTimeOffset` as UTC
  microseconds, `TimeSpan` as microseconds, `TimeOnly` as nanoseconds, `DateOnly` as days since 1970-01-01.

## Packing

* **`BoolPacker.Pack`** gives the bitmap of the values; **`PackNullable`** a values bitmap and a validity bitmap (null
  when there is no null).
* **`DecimalPacker.Pack`** finds the largest scale among the values and rescales every value to it; the result is the
  unscaled values and that scale. A value that cannot be rescaled within 38 digits throws `OverflowException` naming
  its index.
* **`StringPacker.PackStringView`** gives 16-byte views (`ArrowStringView`: length, then the bytes inline up to 12, or
  a 4-byte prefix, buffer index 0 and offset), one data buffer of the UTF-8 bytes of the longer strings (null when
  every string is inline) and the validity bitmap (null when no string is null).

## Optional types and enums

* `OptionalKind` names the wrapper: `None`, `Nullable`, `FSharpOption`, `FSharpValueOption`. `GetOptionalInfo` gives the
  payload type and the kind (cached per type); `AcceptsNull` is true for those wrappers and for reference types.
* `EnumCategories`: an enum is an engine Enum whose categories are its member names ordered by underlying value (one
  name per value); a `[Flags]` enum is its underlying integer instead. A column of names holds member names exactly,
  compared ordinally (aliases too).

## Transposers

`IColumnSink<TColumn>` is implemented by the engine side (Core's `SeriesHandleSink`) to build its own column type from
a span (`CreateFromSpan`), a sequence (`CreateGeneric`) or struct fields (`CreateStruct`).
`DictSchemaTransposer.Transpose` infers each key's type from the first `inferSchemaLength` rows (promoting numbers,
`ClrTypeHelper.PromoteType`: numbers to a wider number, other mixes to text), with `strict` refusing values of another
type rather than reading them as null. Nested dictionaries of string keys and object values become struct columns of
their keys, or maps for the columns named in `mapColumns`; dictionaries of typed values are maps either way.
