# Kaminari.Seseragi.Files.Json.Writing

How `JsonWriter` writes the values of Arrow arrays as JSON. The writer itself (outputs, the layout of objects and lines,
a document's array, errors at their row) is in the parent folder; the pipeline that cuts rows into pieces, encodes them
side by side and writes them in order is `Files/IO/Writing` (`RowWriter`, `BatchCells`, `ArrayCell`, `TextOut`).
Everything here is internal.

## The files

| File | What it holds |
|---|---|
| `JsonCells.cs` | `JsonCell` (one array's values written row by row over its pinned buffers, on `Files/IO/Writing`'s `ArrayCell`: `IsNull`, `Write`, `WriteOrNull`; `Check`: a type JSON cannot hold, refused before anything is written; `For`: the cell of a type) and a cell per type: `NullCell`, `BooleanCell`, `IntegerCell<T>`, `FloatCell<T>`, `DecimalCell`, `BytesCell`, `ViewCell`, `FixedBinaryCell`, `DateCell`, `TimestampCell`, `TimeCell`, `DurationCell`, `ListCell`, `FixedListCell`, `StructCell`, `MapCell`, `DictionaryCell` |
| `JsonText.cs` | `JsonText`: floats as the engine writes them, strings escaped in quotes, a field's name as its quoted string and a colon |

## Rules

* **A cell's row is the array's own index** (its offset added inside the cell); nested cells write their children's
  rows. A value that cannot be written is a `JsonValueException`; the writer adds the row among all.
* **Numbers.** Integers of every width with .NET's formatting; floats as `FloatText.Shortest` lays them out, NaN and
  infinities `null`; decimals (32, 64 and 128 bits) as strings with every digit of their scale (`DecimalText`);
  128-bit integers (decimal(38, 0) marked as such) as numbers.
* **Strings** in quotes, quotes, backslashes and control characters escaped (`\b \t \n \f \r` by name, the others as
  `\u00xx`), every other byte as it is: Arrow strings are UTF-8 by the format's rule, and are not checked. Binaries
  (and fixed-size binaries) are base64 strings; GUIDs (binaries marked `JsonColumn.GuidKey`) their hyphenated text, a
  value of another length than 16 bytes refused.
* **Temporal values.** Dates `yyyy-MM-dd` (`IsoTemporal`); times and naive timestamps (`yyyy-MM-dd HH:mm:ss`) with the
  shortest of 3, 6 or 9 fraction digits; zoned timestamps in the zone's local time with its offset at that instant
  (`TimeZoneOffsets`), `T` between date and time; durations `PT…S` (zero `P0D`). A time of day out of its range is refused.
* **Nested values.** Lists, large lists, list views and fixed-size lists as arrays; structs as objects of every field,
  nulls included; maps with string keys as objects (a null key refused), maps marked `JsonColumn.EntriesKey` as arrays
  of `{"Key": …, "Value": …}` objects; dictionaries as their values.
* **Names** are encoded once (`JsonText.Name`): the writer's columns with the `{` or `,` before each, a struct's fields
  when its cell is made.
