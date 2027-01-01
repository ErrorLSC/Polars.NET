# Kaminari.Sazanami.Json

JSON as the readers and the lakehouse clients read it: a token reader over UTF-8 held whole in a span, objects read by
field name without copying, where a top-level array can be cut for parallel reads, and the unescaping and escaping of
strings. A
few helpers serve the public API's JSON entry points (normalizing documents, writing dictionaries). Look here before
writing a JSON tokenizer, a field-by-field document reader or a string unescaper of your own.

## Which one to use

| You need | Use |
|---|---|
| The tokens of UTF-8 JSON in one span, as `Utf8JsonReader` gives them (newline-delimited records, or one value) | `JsonTokenReader` (`Lines`, `Value`, `NextRecord`, `Read`, `Skip`, `TryGetInt64` / `TryGetDouble`, `CopyString`, `GetString`) |
| A document's fields read by name (table metadata, catalog responses, statistics), nothing copied | `JsonFields` (`Names`, `Object` / `TryObject`, `Root`, `Collect`, `Member`, `IndexOfName`, `Items`, `Members`, `Values`, `String`, `Utf8`, `Int64`, `Int32`, `Double`, `Single`, `Boolean`, `Text`, `WriteRaw`) over `JsonSlot`s |
| JSON text held in a string, read as UTF-8 (on the stack when short, else in native memory) | `JsonFields.ReadText` |
| One value out of a JSON text by a path (`$.a[0]`), the text checked to its end, no exception for one that is no JSON | `JsonPath` (`Parse`, `TryFind`) |
| The values of several such paths in one pass over the text | `JsonPaths` (`TryFind`) |
| Whether a text is JSON; the end of a value, without an exception; what is wrong with a text; what a number is | `JsonScan` (`IsValid`, `Value`, `Nested`, `Failure`, `NumberOf`) |
| Where a document of one top-level array can be cut between elements, in order or in parallel | `JsonArrayScanner` (`Scan`, `Summarize`, `Resume`, `EscapedAfter`) |
| Where a run of plain string bytes stops; a string's content unescaped into UTF-8; a byte escaped for writing (`\u00xx` in either case) | `JsonStrings` (`Stop`, `StopNarrow`, `Unescape`, `Escape`) |
| A read failure at a byte offset | `JsonSyntaxException` (`Position`) |
| One text read whole to be changed or compared: its values in order, its members found by name, itself without blanks | `JsonTape` (`TryRead`, `TextOf`, `Find`, `At`) |
| A JSON text changed: without blanks, over lines, sorted, without nulls, merged with another, a value put at a path or taken away; the types in it; whether another is in it | `JsonEditor` (`Write`, `Contains`) |
| Strings and numbers written as JSON, and those of a text in the one form equal ones share | `JsonValueText` (`String`, `Float`, `Canonical`, `Number`, `Name`) over `Buffers`' `TextOut` |
| A .NET value (scalars, dates, `Guid`, `byte[]`, `JsonElement`, dictionaries, sequences) as JSON text | `JsonValueEncoder.Encode` |
| JSON text as .NET objects (`Dictionary<string, object?>`, `List<object?>`, `long`, `double`, `string`, `bool`), in one pass | `JsonNormalizeHelper.Parse` |
| Nested dictionaries flattened into one level of joined keys, to a maximum depth | `JsonNormalizeHelper.SimpleJsonNormalize` |

`JsonValueEncoder` writes JSON-shaped values with `Utf8JsonWriter`, matching `JsonSerializer.Serialize(object)` with
default options; only other objects (POCOs, enums, `TimeSpan`) fall back to reflection-based `JsonSerializer`, which is
why it carries `RequiresUnreferencedCode` / `RequiresDynamicCode`. Kernel code writes JSON with `Utf8JsonWriter`.

## JsonTokenReader

A `ref struct` with `Utf8JsonReader`'s surface and meaning (the same tokens, positions, values and refusals, under its
default options) for the parts a reader of records uses, made for whole inputs: one pass, no segments, no options.

* **Two framings:** `JsonTokenReader.Lines(bytes)` reads newline-delimited records, one value per line (`NextRecord`
  moves to the next, passing blank lines; a newline inside a value, or anything after it on its line, is an error);
  `JsonTokenReader.Value(bytes)` reads the one value at the start and nothing after it.
* **Strict grammar:** strict numbers and literals, escapes, no control bytes in strings, no comments or trailing
  commas, nesting at most `MaxDepth` (512). UTF-8 is checked inside strings that hold non-ASCII bytes.
* **Failures** are `JsonSyntaxException`s at a byte offset (`Position`); in `Lines`, `Line` gives the line.
* **Strings:** `ValueSpan` is a string's content as written; when `ValueIsEscaped`, `CopyString` (into a span at least
  as long) or `GetString` unescapes it. An escaped surrogate without its pair is refused when the string is
  unescaped, as `Utf8JsonReader` does.

## JsonFields

For documents read field by field. `JsonFields.Names("a", "b")` makes the UTF-8 names to look up; `Collect` finds
the fields asked for in one pass into `JsonSlot`s (type, start, length, escaped) of the source text, nothing copied;
the typed readers then read a slot.

* `Object` / `TryObject` read a document's root object in one pass (the whole text checked, nothing but whitespace
  after it): the fast way in. `Root` then `Collect` reads the text twice.
* A field named twice keeps its last value, as a JSON document reader does.
* A slot of a field not there is `default` (`IsPresent` false); `HasValue` is also false for JSON `null`. The typed
  readers return null (`Utf8`: empty) for both.
* A value of the wrong type throws `FormatException` naming `what` (the caller's description of the field).
* Nested objects and arrays are slots too: `Collect(source, slot, ...)`, `Items` and `Members` take them apart the
  same way.
* `Collect` and `Skip` refuse nesting deeper than `maxDepth` (by default the tokenizer's limit), so a reader that
  holds a format to a shallower depth says so.
* `Member` finds one member by a name known only at run time (a column path), without making a name set.
* `Single` reads a float from the number's text, as `Utf8JsonReader.GetSingle` does (not through a double).
* `WriteRaw` copies a value into a `Utf8JsonWriter` as it is written in the source (escapes and spacing kept).
* `IndexOfName` matches the property name a `JsonTokenReader` stands on against a set of names (escaped names
  unescaped first), for readers that walk the tokens themselves.

## JsonArrayScanner

Finds the commas between the elements of one top-level array, reading the bytes once in order (the state carries over
between pieces): strings and their escapes passed over, brackets and braces counted. It does not validate: a document
that is not an array, or breaks the structure, gives no cuts past that point and is left whole to a real parser,
which reports its errors.

* **In order:** `Scan(data, ref position, cutFrom, final, fileStart, ref elements)` returns the next cut at or after
  `cutFrom`, or -1; unless `final`, the last bytes too few for a vector block are left for the next call. `InArray`
  and `Done` tell the state.
* **In parallel:** `Summarize` tells, for a piece and either starting state, whether its unescaped quotes are odd and
  how its depth changes; taken in order, the summaries give the state at each piece's start (`EscapedAfter` for an
  escape across the boundary), from which `Resume` scans to the piece's first cut.
