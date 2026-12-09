# Kaminari.Sazanami.Variants

Values in the Parquet Variant binary encoding (Delta's `variantType`, Iceberg v3's `variant`): read in place, built,
checked, rendered as JSON and parsed from it as Spark does, shredded into typed columns and put back together, and
looked up by path as Spark's `variant_get` does. Look here before decoding Variant bytes, writing Variant metadata, or
formatting numbers and dates as Java prints them, of your own.

## Which one to use

| You need | Use |
|---|---|
| A Variant (metadata and value bytes) as a member of a typed row | `Variant` (`Metadata`, `Value`, `Kind`, `AsValue`, `TryGet`, `Copy`, `ToJson`, `Validate`) |
| One encoded value read in place: its kind, primitives, fields and elements | `VariantValue` (`Kind`, `GetInt64`, `GetDouble`, `GetDecimal`, `GetBytes`, …, `Count`, `this[i]`, `TryGetField`), `VariantKind` |
| The dictionary of field names, read in place | `VariantMetadata` (`Count`, `Name`, `Find`, `IsSorted`) |
| A value and its metadata checked whole | `VariantValue.Validate(metadata, value)` |
| Values written into native memory: primitives, objects and arrays, encoded values copied | `VariantBuilder` |
| Metadata written from a list of names | `VariantMetadataWriter.Write` |
| A value as JSON text, as Spark's `to_json` renders it | `VariantJson` (`ToJson`, `Write` into an `IBufferWriter<byte>`) |
| JSON text as a Variant, as Spark's `parse_json` encodes it (one text, or a column of them) | `VariantJsonParser` (`Parse`, `ParseColumn`) |
| A path in Spark's syntax (`$.a.b[0]`, `$['a b']`) | `VariantPath.Parse` → `Steps` (`VariantPathStep`) |
| The values at a path of a Variant column, as variants or converted to a type (`try_variant_get`) | `VariantGet` (`Variants`, `As`, `CheckType`, `TryGet` for one value) |
| A shredded Variant column put back together | `VariantShredding.Unshred` / `UnshredValues` (`CheckLayout`, `IsUnshredded`) |
| Variant values shredded into a layout of typed columns | `VariantShredder.Shred` |
| A double or float as Java's `Double.toString` / `Float.toString` prints it | `JavaNumbers` (`Double`, `Float`) |
| Dates, times and timestamps as Java's ISO formats print them, any year | `JavaTime` (`Date`, `DateTime`, `DateTimeNanos`, `Time`) |
| Date and timestamp text as Spark's casts read it | `SparkDates` (`TryParseDate`, `TryParseTimestamp`) |

`VariantCast` holds the conversions `VariantGet.As` makes, as Spark's `try_variant_get` makes them.

## Reading

* **`VariantValue`** is a `ref struct` view of the bytes: nothing is copied or decoded beforehand. Every read checks
  the bounds it needs and throws `InvalidDataException` for bytes that do not follow the encoding. Nesting deeper than
  `MaxDepth` (500) is refused.
* **Objects** list their fields in the order of their names' UTF-8 bytes, so `TryGetField` is a binary search;
  `FieldName` / `FieldValue` / `FieldId` read field `i`. Arrays index their elements.
* **Integers** of any width read widened (`GetInt64`); decimals as an unscaled `Int128` and a scale; dates as days
  since 1970-01-01; timestamps and times as counts (`GetTemporal`: microseconds, or nanoseconds for the nanosecond
  kinds); UUIDs as stored big-endian.
* **`Validate`** checks everything at once: exact lengths, UTF-8 names and strings, sorted names strictly increasing,
  known primitive types, decimal scales and times in range, objects naming known fields in order, entries of objects
  and arrays tiling their values exactly.
* **`Variant`** carries the two byte arrays of a row. Rows read with a typed reader's `ReadRows` point into their
  batch (nothing copied per row) and are readable until the reader moves past that batch (then reading throws
  `ObjectDisposedException`); `Copy()` keeps one, and rows read with `ReadList` stay readable. `new Variant(metadata,
  value)` copies; `default` is the Variant null. The bytes are checked when read, not when a `Variant` is made.

## Writing

`VariantBuilder` writes against metadata the caller holds (field names by id), into native memory. Not thread-safe;
reused (`Clear()` between values), it allocates nothing once its buffers have grown; `Dispose()` returns them.

* `BeginObject()` returns a mark; give each field with `Field(id)`, then its value, in any order; `EndObject(mark,
  metadata)` lists the fields in the order of their names. `BeginArray()` / `EndArray(mark)` take elements in order.
* `Value(encoded)` copies a value encoded against the same metadata as it is (not checked).
* `Written` is the value since the last `Clear()`.
* `VariantMetadataWriter.Write(names, output, declareSorted)` writes ids in the names' order, declared sorted when the
  names are strictly increasing (unless `declareSorted` is false).

```csharp
using var names = new NativeBufferWriter();
VariantMetadataWriter.Write(["city", "count"], names);
using var builder = new VariantBuilder();
int obj = builder.BeginObject();
builder.Field(1); builder.Int64(42);
builder.Field(0); builder.String("Tokyo"u8);
builder.EndObject(obj, new VariantMetadata(names.WrittenSpan));
var city = new Variant(names.WrittenSpan, builder.Written); // {"city":"Tokyo","count":42}
```

## JSON

* **`VariantJson`** renders byte for byte as Spark's `to_json`: compact, fields in their stored order, integers and
  decimals as plain numbers, doubles and floats as Java prints them (non-finite ones quoted), dates, timestamps,
  binaries (base64) and UUIDs as strings, timestamps with a zone in UTC. Times and nanosecond timestamps, which Spark
  does not have, are rendered in the same style. The value is checked whole first.
* **`VariantJsonParser`** encodes as Spark's `parse_json`: the metadata lists object keys in order of first appearance
  (never declared sorted); integers in the narrowest of int8 to int64, then a decimal of up to 38 digits, then a
  double; numbers with a fraction and no exponent as decimals; numbers with an exponent as doubles. It refuses what
  Spark refuses (`FormatException`): text that is not one JSON value, an object with a key twice, text after the
  value. `Metadata` and `Value` hold the last value parsed; `ParseColumn` turns a string column into a
  `struct<metadata, value>`, null where the text is null. Not thread-safe; reused, it keeps its buffers.

## Paths and shredding

* **`VariantPath.Parse`** takes `$`, then `.name` (up to the next `.` or `[`), `['name']` or `["name"]`, and `[n]`
  (a non-negative position); anything else throws `FormatException` saying where.
* **`VariantGet`** follows a shredded column through its typed fields as far as the path goes into them, and decodes
  bytes only where the path leaves them. `Variants` gives `struct<metadata, value>` (a Variant null found is a
  variant), `As` converts to a type (boolean, integers, float, double, decimal, string, binary, date, timestamp);
  both give null where the path finds nothing or the value does not convert.
* **Shredding** follows the Parquet Variant shredding specification: a struct of `metadata`, an optional `value` and
  an optional `typed_value` (a primitive, a list of element groups, or a struct of field groups).
  * `VariantShredder.Shred(variants, layout)` puts a value in a primitive `typed_value` only when it is of exactly
    that type, an object's unshredded fields in `value` as an object of their own, anything else in `value` as it is.
  * `VariantShredding.Unshred` puts it back. A missing value where one is required reads as Variant null; a field
    missing from an object is left out. What the specification forbids is refused (`InvalidDataException` naming the
    row): a `value` beside a primitive or array `typed_value`, a field both shredded and in `value`, a name the
    metadata lacks.
