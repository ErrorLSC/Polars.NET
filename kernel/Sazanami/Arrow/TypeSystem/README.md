# Kaminari.Sazanami.Arrow.TypeSystem

Arrow types and fields as the kernel compares, names and maps them: whether two types hold values the same way, a type
as messages show it, field ids in field metadata, names matched ignoring case, and .NET types mapped to Arrow types and
back. Look here before writing a type comparison, a type description, a field-id lookup or a CLR-to-Arrow type mapping
of your own.

## Which one to use

| You need | Use |
|---|---|
| Whether two Arrow types hold their values the same way | `ArrowTypes.SameType` |
| A type as messages show it (`int32`, `decimal128(10, 2)`, `timestamp[us, UTC]`) | `ArrowTypes.Describe` |
| What a value of a number type must be, as the readers' refusals word it (`an Int32 integer`, `a Float64 number`) | `ArrowTypes.ValueLabel` |
| The precision and scale of any decimal type | `ArrowTypes.DecimalParameters` |
| Nanoseconds in a time unit; how many of a unit make a second | `ArrowTypes.NanosPerUnit` / `ArrowTypes.UnitsPerSecond` |
| The item field of a list of any layout (list, large, view, large view, fixed size) | `ArrowTypes.ListItem` |
| A field's id from its metadata, or a field with another id | `ArrowFieldIds` (`Of`, `With`, `MetadataKey`) |
| A field with another type, or with a metadata entry set (a mark), the rest kept | `ArrowFields` (`Retyped`, `Marked`) |
| A file's field names matched to a table's ignoring case | `ArrowNames` (`Match`, `Respell`, `CaseTwins`) |
| The Arrow type of a .NET type | `ArrowTypeResolver.GetArrowTypeFromNetType` / `TryGetArrowTypeFromNetType` (strict) |
| An Arrow field of a .NET type, a schema of an `IDataReader` | `ArrowTypeResolver.ResolveField` / `GetSchemaFromDataReader` |
| The .NET type an Arrow type reads as | `ArrowTypeResolver.GetNetTypeFromArrowType` |

## ArrowTypes

* **`SameType(a, b)`** compares a type and its parameters (units, time zones, precision and scale, widths, list sizes),
  struct fields by name and order, children and dictionaries at any depth. The nullability of nested fields is not
  compared; a time zone of null and an empty one are the same.
* **`Describe(type)`** writes the type for error messages, nested types included (`struct<a: int64>`,
  `list<int64>`, `dictionary<int32, ...>`).
* **`ListItem(type)`** gives the item field of a list in any of its five layouts, null for any other type (maps
  included): code that goes through lists whatever their layout takes it from here.

## ArrowFieldIds

Field ids live in Arrow field metadata under `MetadataKey` (`PARQUET:field_id`, the key pyarrow, pyiceberg and Parquet
writers use). The readers attach it to fields whose source carries an id; the writers turn it back into the format's
id attribute.

* **`Of(field)`** gives the id or null; `Of(field, key)` reads another key. A value that is not an integer throws
  `FormatException`.
* **`With(field, id)`** gives the field with that id (none when null), its other metadata kept.

## ArrowNames

Names matched ignoring case, as readers that resolve columns case-insensitively match a file's fields to a table's:

* **`Match(sources, targets, twice)`** gives each source the target of its own name; else the only target equal to it
  ignoring case that no source names exactly (none when two targets are). Two sources matching one target, neither
  exactly, is the error `twice` makes.
* **`Respell(source, target, twice)`** renames a schema's fields to the target's they match, level by level (struct
  fields within the matched struct; lists' elements and maps' keys and values gone through). Types and metadata are
  kept; fields matching none keep their names.
* **`CaseTwins(fields)`** finds the first level holding two names equal ignoring case.

## ArrowTypeResolver

Maps .NET types to Arrow types by reflection:

* `Nullable<T>` and F# `option` map as their value type.
* Integers, `Half`, `float`, `double` and `bool` map to their Arrow types; `decimal` to Decimal128(38, 18); `Int128`,
  `UInt128` and `BigInteger` to Decimal128(38, 0), their fields marked (`WideIntegers`), and to none when strict.
* `string` and `char` map to string views; `Guid` and `byte[]` to binary views.
* `DateOnly` maps to Date32, `TimeOnly` to Time64 in nanoseconds, `TimeSpan` to a duration in microseconds,
  `DateTime` to a timestamp in microseconds without a zone, `DateTimeOffset` to one in UTC.
* Dictionaries map to Map, other enumerables to LargeList (element `item`), and classes and structs with readable
  members (`GetReadableMembers`) to Struct.

A type without an Arrow representation (`object`, enums, types without readable members) maps to a string view with
`GetArrowTypeFromNetType` and `TryGetArrowType`, and to null with `TryGetArrowTypeFromNetType`, which also makes every
enclosing type null. `TryGetArrowType` also returns null for a null type or one the mapping throws on.

`GetNetTypeFromArrowType` maps back: lists to arrays, a map to `Dictionary<,>`, a struct to `object[]`, a timestamp
with a zone to `DateTimeOffset` (else `DateTime`), a fixed-size binary to `Guid`, a type it does not know to `object`.
