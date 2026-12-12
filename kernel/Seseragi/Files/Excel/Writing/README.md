# Kaminari.Seseragi.Files.Excel.Writing

How `ExcelWriter` turns Arrow values into the cells of an xlsx sheet, and the parts of the package around the sheet.
The writer itself (options, streaming the sheet into its zip entry, the parts written on completion, autofit) is in
the parent folder. Everything here is internal.

## Rules

* **Encoders and sinks are apart.** A `CellEncoder` knows an Arrow type and Excel's rules for its values (what is a
  number, what becomes text, what is refused); a `CellSink` knows how one workbook format stores a number, a boolean,
  an error or a string at the current row and column. `XlsxCellSink` is the xlsx form.
* **An encoder binds each batch's array once**, then writes one value per call and returns the width it shows at, for
  autofit (-1 for a null, which writes nothing).
* **Refusals name the column and the row** (`CellSink.Refuse`) and are `NotSupportedException`s: nothing is changed
  silently.
* **Temporal values are serial numbers** with the cell format of their kind (`ExcelStyles`: one per kind, custom number
  format ids from 164); whole days are written as integers.
* **Text is escaped once, where it is written** (`XmlOut.Text`): the markup characters as entities; control
  characters, U+FFFE and U+FFFF as `_xHHHH_`; a literal `_xHHHH_` with its underscore escaped, so that it reads back
  as written.
* **All output is in native memory**: the sheet's XML until it is flushed into the zip entry, the shared strings
  (Sazanami's `ByteArrayDictionary`: each distinct string once, indexes in order of first use) until the end.
* **Widths are measured only while autofit measures**, in UTF-16 characters.

## The files

| File | What it holds |
|---|---|
| `CellEncoders.cs` | `CellEncoder` (`Bind`, `Encode`; `Create`: the encoder of an Arrow type, null when Excel cannot hold it) and one per type: `NullEncoder`, `BooleanEncoder`, `SmallIntegerEncoder<T>`, `Int64Encoder`, `UInt64Encoder`, `SingleEncoder<T>` (Float16, Float32), `DoubleEncoder`, `DecimalEncoder`, `StringEncoder`, `LargeStringEncoder`, `StringViewEncoder`, `DictionaryEncoder<TIndex>`, `DateEncoder`, `TimestampEncoder`, `TimeEncoder`, `DurationEncoder` |
| `CellSink.cs` | `CellSink`: the current row and column, one method per cell kind, the string length limit, refusals |
| `XlsxCellSink.cs` | `XlsxCellSink`: cells as SpreadsheetML (`<c r s t><v>`), strings shared (counting the cells that refer to them) or inline, column letters and the row number made once |
| `XmlOut.cs` | `XmlOut`: UTF-8 XML in native memory (markup, integers, shortest-form numbers, escaped text) |
| `XlsxParts.cs` | `ExcelStyle`, `ExcelStyles` (`styles.xml`: a cell format per temporal kind) and `XlsxParts` (the fixed parts of a one-sheet package: workbook, relationships, content types, the worksheet's start, a frozen header) |
