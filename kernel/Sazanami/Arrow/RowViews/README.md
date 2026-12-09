# Kaminari.Sazanami.Arrow.RowViews

Rows of Apache.Arrow data read one at a time: a typed view over a `RecordBatch` or a `StructArray`, by ordinal, by name
or by field id, with nested structs, lists and maps, and no allocation per row. Look here before writing per-row casts
over Apache.Arrow arrays of your own.

## Which one to use

| You need | Use |
|---|---|
| A row view over a batch, or over a struct array (a null struct is a null row) | `ArrowRows.Over` |
| A row, its rows enumerated | `ArrowRows[index]`, `foreach` over `ArrowRows` |
| A value of a row, typed | `ArrowRow.Get<T>` (by ordinal or name); `IsNull` |
| A value whose type is known only at run time | `ArrowRow.GetValue` (boxed; allocates) |
| The bytes of a binary, string, fixed-size binary or decimal value, without copying | `ArrowRow.GetBytes` |
| A field's ordinal, resolved once | `ArrowRows.Ordinal` / `TryGetOrdinal` |
| A field by its id (`PARQUET:field_id` in the field metadata) | `ArrowRows.OrdinalOfId` / `TryGetOrdinalOfId` / `FieldId`, on a view built with a `fieldIdKey` |
| A nested struct | `ArrowRow.GetStruct` / `TryGetStruct` |
| A list value | `ArrowRow.GetList<T>` / `TryGetList<T>`: `ArrowList<T>` (indexer, `Count`, `IsNull`, `ToArray`, `Contains`; nested items with `GetBytes`, `TryGetStruct`, `TryGetList`, `TryGetMap`) |
| A map value | `ArrowRow.GetMap<TKey, TValue>` / `TryGetMap`: `ArrowMap<TKey, TValue>` (indexer, `TryGetValue`, `ContainsKey`, `IndexOf`, `Keys`, `Values`) |

## The view

* **One `ArrowRows` per batch** (or struct array). The layouts of nested structs, lists, maps and dictionaries are
  built on first use and cached, so reading rows allocates nothing beyond the values that are objects themselves
  (`string`, `byte[]`).
* **`ArrowRow`, `ArrowList<T>` and `ArrowMap<TKey, TValue>` are small structs** over the batch, valid while it is
  alive. They are not `ref struct`s: async methods can hold them.
* **Ordinals are cheaper than names.** Resolve them once and read with the ordinal overloads. Nested layouts are shared
  by all rows, so an ordinal resolved on one nested row (`row.GetStruct(x).Rows.Ordinal("y")`) holds for the same
  struct in every row.
* **A name that more than one field has** cannot be looked up by name (`Ordinal` throws `KeyNotFoundException`); read
  it by ordinal.
* **Field ids**: built with a `fieldIdKey` (`ArrowFieldIds.MetadataKey` in `Kaminari.Sazanami.Arrow.TypeSystem`), the
  integer under that key in each field's metadata is its id. Looking up an id on a view built without a key throws
  `InvalidOperationException`, as do two fields of one id.
* **One reader at a time**: nested layouts are created lazily without locks.

## Reading values

* **Types**: `Get<T>` reads `bool`, the integer types, `Half`, `float`, `double`, `decimal`, `SqlDecimal`, `DateOnly`,
  `DateTime`, `DateTimeOffset`, `Guid`, `string`, `byte[]` and `ArrowRow`, each also as its nullable form.
* **Widening only**: integers and floating-point values widen without loss (an `int` column reads as `long`, a `float`
  one as `double`); a narrowing or another kind of value throws `InvalidCastException` naming the field.
* **Nulls** read as null for nullable value types and reference types, and throw `InvalidOperationException` for the
  others (`GetStruct`, `GetList`, `GetMap` too; their `TryGet` forms return false). Every field of a null row is null.
* **Temporal values**: temporal columns read as their stored integer too (days, or units since the epoch). A zoned
  timestamp reads as `DateTimeOffset` or as a UTC `DateTime`; a zone-less one is a wall-clock time, read as `DateTime`
  with `DateTimeKind.Unspecified` only. Nanoseconds that are not a whole number of ticks throw `OverflowException`.
* **Decimals** of up to 28 digits read as `decimal`. A decimal128 of more reads as `decimal` only when it holds the
  value exactly (else `OverflowException`), and always as `SqlDecimal`; a decimal256 of more is read by its bytes
  (`GetBytes`: the unscaled value, little-endian two's complement).
* **`Guid`** reads a 16-byte fixed-size binary (big-endian byte order, RFC 4122) or its text form.
* **Dictionary-encoded** strings and binaries read as their values.
* **Map lookups are linear**, which suits the small maps of file metadata; string keys are compared as UTF-8 without
  decoding the keys.

```csharp
ArrowRows rows = ArrowRows.Over(batch);
int path = rows.Ordinal("path"), size = rows.Ordinal("size");
foreach (ArrowRow row in rows)
{
    string file = row.Get<string>(path);
    long bytes = row.Get<long>(size);
    if (row.TryGetMap("tags", out ArrowMap<string, string> tags) && tags.TryGetValue("owner", out string owner))
        Console.WriteLine($"{file}: {bytes} bytes, {owner}");
}
```
