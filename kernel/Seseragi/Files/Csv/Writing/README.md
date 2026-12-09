# Kaminari.Seseragi.Files.Csv.Writing

How `CsvWriter` writes the values of Arrow arrays as CSV fields. The writer itself (outputs, encodings, the header,
errors) is in the parent folder; the pipeline that cuts rows into pieces, encodes them side by side and writes them in
order is `Files/IO/Writing` (`RowWriter`, `BatchCells`, `TextOut`). Everything here is internal.

## The file

`CsvCells.cs` holds:

| Type | What it is |
|---|---|
| `CsvSyntax` | The bytes fields are written with (separator, quote, null, line terminator, decimal mark, thousands group), the float layout, the date / time / timestamp formats compiled once, and which fields are quoted |
| `CsvCell` | Writes one array's values as fields, row by row, over its pinned buffers (`Pins`): `IsNull`, `Write`; `Refusal` (a type CSV cannot hold) and `FormatRefusal` (a format that does not fit a column), checked before anything is written; `For` (the cell of a type) |
| `FormattedCell`, `NumberCell` | Values written by format into room of a known size, quoted as the column says; numbers grouped by three and given the writer's decimal mark |
| A cell per type | `NullCell`, `BooleanCell`, `IntegerCell<T>`, `FloatCell<T>`, `DecimalCell`, `BytesCell`, `ViewCell`, `DictionaryCell`, `DateCell`, `TimestampCell`, `TimeCell`, `DurationCell`, `GuidCell` |
| `CsvTemporal` | Pieces of temporal text: `HH:mm:ss`, a fixed number of digits, an offset as `±HHMM` |
| `CsvQuoting`, `CsvValueKind`, `FloatLayout` | Which fields of a formatted column are quoted, what such a column holds, how floats are laid out |

## Rules

* **A cell's row is the array's own index** (its offset added inside the cell). A value that cannot be written is a
  `CsvWriteException`; the writer adds the row among all.
* **Quoting.** Text is quoted as the style says (`Necessary`: when it holds the separator, the quote, CR or LF, or is
  empty), a quote inside doubled. Formatted values are quoted per column: always with `Always`, non-numbers with
  `NonNumeric`, floats and decimals when the decimal comma is the separator, every number when the thousands group
  holds a byte that needs quotes. A null is the null text, quoted only with `Always`.
* **Fast paths.** Integers and floats with no quotes, a '.' point and no groups are written in one call; string views of
  up to twelve bytes are checked for bytes that need quotes with one vector compare and written by two stores.
* **Numbers.** Floats as `FloatText` lays them out (shortest digits by default; `NaN`, `inf`, `-inf`); decimals with
  every digit of their scale (the fewest digits for typed rows' decimals, marked `CsvRowColumns.ShortestKey`);
  128-bit integers (decimal(38, 0) marked as such) as integers.
* **Temporal values.** Dates `yyyy-MM-dd` (`IsoTemporal`), times `HH:mm:ss.fffffffff`, timestamps with the digits of
  their unit and, zoned, their local time and offset (`TimeZoneOffsets`), durations `PT…S` (zero `P0D`). A format given
  goes through `TemporalFormat`; a zoned timestamp's `%Z` needs the zone's abbreviations.
* **GUIDs** (binary views marked `CsvRowColumns.GuidKey`) are written as their hyphenated text; a value of another
  length than 16 bytes is refused.
