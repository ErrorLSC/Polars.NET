# Kaminari.Seseragi.Files.Json.Reading

How `JsonReader` turns JSON into record batches: the input cut into units (of lines, or of a document's array
elements), a unit decoded into columns, the decoder of each Arrow type, and the inference of the columns. Everything here
is internal; the public API is in the parent folder.

## The path of a read

1. **`JsonReader.InputAsync`** (parent folder) opens the input: its first bytes tell compression, then it becomes units
   (`TextUnits` from `Files/IO`) by one of these paths:
   * *Lines*: blocks of a source read at offsets, each unit the lines that start in its block (`BlockInput`, cut by
     `JsonLinesCut`), in place for memory and mapped files; compressed input or a stream read in order
     (`StreamInput`), the rest of a line carried into the next unit.
   * *A document*: cut between the array's elements (`JsonDocumentInput`), in parallel for a source read at offsets, in
     order for a stream or compressed input.
2. **The columns** are given, or inferred (`JsonReader.ObserveAsync`: the first records of the units in input order
   taken into a `JsonShape`), then overridden or projected; `JsonReader.Prepare` makes the decode settings and the row
   filter.
3. **`JsonDecode`** decodes each unit on the thread pool (`OrderedWindow`): the records into the builders of the
   columns, cut into batches; then the unit's batches are filtered and numbered on the same thread.
4. **`JsonReader.ReadBatches`** takes the units in order: a failure is placed at its line (and array index) in the whole
   input; a unit that failed past the rows asked is decoded again up to them.

## The files

| File | What it holds |
|---|---|
| `JsonLinesCut.cs` | `JsonLinesCut`: units of lines end at newlines; an over-long line and damaged compressed input are `JsonFormatException`s |
| `JsonDocumentInput.cs` | `JsonDocumentInput`: a document cut into units of whole top-level array elements, in parallel (in place, or over segments read at offsets) or in order (a stream) |
| `JsonDecode.cs` | `JsonDecode` (a unit of lines or of document elements into batches; the inference's walk over a document's unit), `JsonDecodeSettings` (the columns, batch size, strictness, columns passed over, the builders), `JsonElements` (a document's start, commas and end checked), `JsonUnit`, `UnitError`, `JsonLines` |
| `JsonColumns.cs` | `JsonColumn` (`For`: the decoder of a type; mismatches, refusals, unescaped text) and a decoder per type; `JsonColumnContext` (errors ignored, strictness, names ignoring case, the unit's scratch), `JsonScratch` (the native block a unit's decoders unescape into), `JsonNames` (field names looked up by their bytes, shared by threads); the metadata keys of typed rows' columns (`GuidKey`, `EntriesKey`, `EnumKey`) |
| `JsonSample.cs` | `JsonSample`: a unit's records taken in apart, for an inference from many units side by side |
| `JsonInference.cs` | `JsonShape`: what the values of a column, a struct field or a list's items held, merged and resolved to Arrow types |
| `JsonTexts.cs` | `JsonTexts`: the values of a file one after another, each as it is written there (lines, the items of an array, or one behind another), for whoever keeps JSON as a text |

## Decoding a unit

* **Lines** (`Decode`): one `JsonTokenReader` pass over the unit's lines; each record must be one object. The builders
  take the rows a batch is expected to hold: with many leaf columns the unit's newlines are counted first and the rows
  reserved exactly; otherwise they are estimated from the records read so far, in a few steps.
* **Document elements** (`DecodeDocument`): the unit is checked to be UTF-8 first (the first invalid byte fails its
  element, in input order); `JsonElements` walks the document's start, the commas between elements and its end; each
  element is read by a `JsonTokenReader` of its own. The builders take the rows the cut counted, or as many as the
  first element's size makes the unit hold.
* **Records into columns**: the root `StructColumn` reads each object into its children; batches are cut at
  `BatchSize`. Without columns, objects are passed over (strictly: their fields must be columns left out) and the
  batches count the rows.
* **Failures** stop the unit at the record that fails, as a `UnitError` at its line counted from the unit's start (and
  its element in a document); a line that is not UTF-8 fails as such. The reader adds the lines and elements before.

## Decoders

`JsonColumn.For` picks the decoder of a field's type (a type without one is refused when the reader opens); a field that
is not nullable gets a `RequiredColumn` around it, which refuses nulls and missing fields.

* **Escaped text** (strings, numbers' text, names, base64) is unescaped into the unit's `JsonScratch`, one block of native
  memory reused for every value; text without escapes is read where it is. The names of columns left out of a read,
  which a strict read passes over, are looked up by their bytes (`JsonNames`): no string is made per field.

* **Numbers.** Integers of every width are whole JSON numbers in range (no fractions, no exponents); 128-bit integers
  (`WideIntegers` columns) beyond `long` are parsed from the number's text. Floats are finite and rounded to the type.
  Decimals take numbers or strings of decimal text, exact at the scale (`DecimalText`).
* **Strings** take JSON strings unescaped, and any other value as its text in the input (objects and arrays as their
  source text). **Binaries** take base64 strings, **GUIDs** (`GuidKey`) their hyphenated text, **enum names**
  (`EnumKey`) a member's name in any case or its number, written as the member's name.
* **Temporal values** read through `IsoTemporal`: dates `yyyy-MM-dd`; timestamps in ISO 8601 (with an offset the
  instant, else the wall clock as UTC); times of day; durations in ISO 8601 or .NET's time span text. A value finer than
  the column's unit, or out of its range, is refused.
* **Dictionary-encoded strings** build each batch's dictionary in order of first appearance.
* **Lists** read arrays (a fixed-size list's of exactly its size); **maps** read objects, the names their (string) keys.
* **Structs** match an object's fields by name: the field after the one just read is tried first, then the others (a
  hash of the names for wide structs); the first of repeated names is kept, fields the struct lacks are passed over (or,
  strictly, refused unless they are columns left out of the read), fields the object lacks are null. Ignoring case,
  names are matched folded and the names met are remembered.
* **Mismatches** name the column (its path through struct fields), the value (its kind and its text, shortened) and the
  type, with the reason when there is one; with `IgnoreErrors` the value becomes a null.

## Inference

`JsonShape` takes each record in input order. A place (a column, a struct field, a list's items) gathers the kinds of
its values: nulls, booleans, integers, integers beyond Int64, floats, strings, objects (their fields, in order of first
appearance: an object with more fields than known so far gives its order, the fields it lacks after them), arrays (their
items). The kinds resolve as the engine resolves them: integers with floats Float64, anything with strings String,
nulls alone Null, objects a struct of every field, arrays a list; other mixes are refused, naming the column and what it
held. A number beyond Int128, or beyond Float64, is refused as it is read.

A sample of many units is taken in side by side: the first unit into the columns' shape, each one after it into a shape
of its own (`JsonSample`), merged in input order. Only a new field can change the fields' order, so a unit is merged when
the columns' shape knows every field it holds, at any depth (`JsonShape.Covers`). A unit that brings a field, holds a
failure or the sample's end is walked in order instead: the columns, their order and the failures are those of the
records taken in one by one. Units are started only as far as the sample surely reaches, and after several units in a row
that bring fields the rest is walked in order.

A dataset merges its files' shapes (`Merge`) as if they were read one after another, and can take fields equal ignoring
case as one.

## Documents cut into units

`JsonDocumentInput` finds where the top-level array can be cut, with Sazanami's `JsonArrayScanner`: a unit ends before a
comma between elements; the first unit holds the document's start, the last its end; a document that is not an array
is one unit. The scan only picks the cuts: the decoder checks everything.

* **In parallel** (a source read at offsets): the input is split into segments of a unit's size; the threads that ask
  for units summarize segments (their quotes and depth), a bounded number ahead, and the summaries, taken in order, give
  the state at each segment's start, from which its first cut is found. Memory and mapped files are summarized and
  sliced in place. Another source has each segment read by the thread that claims it; a unit is lent its first segment
  (the next segment's first bytes up to the cut copied after it), or is copied from the segments it spans. A segment is
  freed once no unit is lent or built from it; a unit asked for again is read again by its range.
* **In order** (a stream, compressed input): read into native memory as units are asked for, scanned as read; a unit
  is kept until it is released.
