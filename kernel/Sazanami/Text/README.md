# Kaminari.Sazanami.Text

Text as the file formats read and write it: encodings into and out of UTF-8, where CSV records start, numbers and
temporal values as text, and the inference of what a text value holds. Look here before writing a parser, a formatter,
a decoder or a record splitter of your own.

## Which one to use

| You need | Use |
|---|---|
| The encoding of a code page, a name or a byte order mark; the decoder that reads it into UTF-8 | `TextEncodings` (`Resolve`, `DetectBom`, `TryChoose`, `Decoder`) |
| Where UTF-8 stops being valid; its byte order mark; a value shortened for an error message (60 bytes, whole characters, "…") | `Utf8Text` (`FirstInvalid`, `ValidPrefix`, `ByteOrderMark`, `Shown`) |
| Whether texts beyond ASCII are UTF-8, 32 bytes at a time (Cyrillic, CJK), where three bytes in front of them can be read | `Utf8Check` |
| UTF-8 cut for statistics: the longest prefix within a length that ends on a character; the end of the first n characters (Iceberg cuts by characters); the end of the first n UTF-16 units (Delta and Spark cut by Java's string length); a short upper bound of a longer string (Parquet's, ORC's and Iceberg's max); the characters of a text counted | `Utf8Text` (`CharacterEnd`, `CodePoints`, `CodePointEnd`, `Utf16UnitEnd`, `UpperBound`) |
| Bytes of an encoding decoded into UTF-8 | `TextDecoder`: `Utf8TextDecoder`, `Utf16TextDecoder`, `LegacyText` (table code pages), `SequentialTextDecoder` (any other) |
| UTF-16 code units (either byte order) into UTF-8, fast outside ASCII; a string into UTF-8 in native memory, long ones in pieces side by side | `Utf16Utf8` (`Transcode`: `Utf8.FromUtf16`'s results exactly; `TryToUtf8`) |
| UTF-8 encoded into another encoding | `TextEncoder`: `Utf16TextEncoder`, `TableTextEncoder`, `NetTextEncoder` |
| A stream of any encoding read as UTF-8 | `TextDecodingStream` (in order) / `ParallelTextDecodingStream` (blocks side by side, or a whole input at once with `DecodeAll`) |
| Where CSV records start, to cut an input into units read side by side | `QuoteSegments` (`Cut`, `CommentCut`, `InOrder`, `Scan`, `LastRecordStart`) / `LazyCut<T>` (found as units are asked for), with `RecordRules` |
| Decimal text to `double` / `float`, correctly rounded | `FastDouble`; JSON's grammar first through `JsonNumbers` |
| `double` / `float` as text, as the engine writes it, or as JSON writers of the web do (`Json`) | `FloatText` (layouts) over `ShortestDouble` (the shortest round-trip digits) |
| Decimals as plain text and back | `DecimalText` |
| Eight ASCII digits at once | `AsciiDigits` |
| Date and timestamp text as Spark's casts read it, in a session time zone (variant casts; Delta's partition values and statistics); a UTC instant as Delta writes a partition value | `SparkDates` (`TryParseDate`, `TryParseTimestamp`, `TryParseTimestampNtz`, `FormatUtcPartition`) |
| ISO 8601 dates, times, timestamps and durations (JSON) | `IsoTemporal` (read exactly to the nanosecond, and written as the engine writes them; .NET's TimeSpan text read too) |
| Pieces of temporal text for other layouts (CSV): a clock, a fixed number of digits, an offset as `±HHMM` | `IsoTemporal` (`FormatClock`, `FormatDigits`, `FormatOffset(compact: true)`) |
| A timestamp of a unit split into whole seconds and the rest, seconds into days and the second of the day, a Date64 into days (all floored) | `IsoTemporal` (`FloorSeconds`, `FloorDays`, `DaysOfMillis`; `DaysOf`: of any unit, the day alone) |
| A day as year, month, day and day of the year, and the day months from it: in a loop over dates, any day | `CivilDay` (32-bit, the days it `Holds`), `IsoTemporal` (`CivilFromDays`, `DaysFromCivil`) |
| A `DateTime` / `DateTimeOffset` as microseconds since the epoch, nanoseconds as ticks (floored, as .NET reads an instant before 1970; every writer and reader of instant columns goes through it) | `EpochUnits` (`MicrosOfTicks`, `TicksOfNanos`, `FloorTicks`, `FloorDivide`) |
| Temporal values in the engine's CSV patterns | `TemporalPatterns` (inferred per column group, then parsed) |
| A regular expression known when a query is compiled, over UTF-8: a text it needs looked for first, then its units read by .NET | `TextPattern` (`Reader`) |
| A regular expression that is one class of characters, repeated or not (`[^0-9]`, `[aeiou]{3}`), over bytes | `CharacterRuns` (`TextPattern.Runs`) |
| The plainer regular expressions over bytes, with their groups: texts, classes repeated without a choice, groups that may be missing | `BytePattern` (`TextPattern.Bytes`) |
| LIKE over bytes, with any one character in it | `LikePattern` |
| A date / time format compiled once (a .NET format, or chrono's with '%') | `TemporalFormat` |
| UTC offsets of a time zone at any instant; the instant a wall-clock time stands for | `TimeZoneOffsets` (`For`, `OffsetAt`, `TryUtcOf`) |
| The kind of value a CSV field holds | `ValueInference` (the CSV reader's rules) / `TextValues` (CSV fields and Hive partition values) |
| A glob over '/'-separated paths | `GlobPattern` |
| XML in memory without `System.Xml` (workbook parts, object stores' answers): tokens, attributes, entities decoded | [`Xml`](Xml/README.md) (`XmlSpanScanner<TRefusal>`, `XmlText`) |
| Sizes in bytes as people write them (`512MiB`, `1.5GB`) | `ByteSizes` (`TryParseSpark`: as Spark reads a setting, `128mb` = 128 MiB; `TryParseNamed`: as DuckDB does, `128mb` = 128,000,000), and written so (`Write`) |
| A number by a format: places, exponent, groups of digits, signs of a culture, a width | `NumberFormat` (`Write`, `WriteFloating`, `WriteDecimal`) |
| Bytes as hexadecimal digits in UTF-8, and back | `HexText` (`Write`, `TryRead`) |
| Bytes written in binary digits | `BinaryText` (`TryRead`) |
| Text in title case, as .NET's `TextInfo.ToTitleCase` | `TitleCase` (`Most`, `Write`) |
| How many characters two texts are apart (Levenshtein) | `EditDistance` (`Of`) |
| How alike two texts are, or how far apart: Damerau-Levenshtein, Hamming, Jaccard, Jaro, Jaro-Winkler | `TextSimilarity` (`TryOf`) |
| The characters a reader sees (grapheme clusters): one after another, how many, a range of them | `TextElements` (`Next`, `Count`, `Range`) |
| Text without accents, without ICU | `Accents` (`Most`, `Strip`) |
| Percent-encoding of URLs, and back | `UrlText` (`Encode`, `Decode`) |
| Parts and names of a path, paths joined, over UTF-8 | `PathText` (`PartOf`, `NextName`, `Join`) |

## Encodings

Every reader cuts and tokenizes UTF-8. Text of another encoding gets there one of three ways, by its decoder's
`TextLayout`:

* **`AsciiCompatible`** (UTF-8, the table code pages): bytes below 0x80 are ASCII wherever they are, so the input is
  cut and tokenized on its own bytes, and only fields holding other bytes are decoded.
* **`Utf16`**: cut on its code units in place (`QuoteSegments` over `ushort`, see below), each unit then decoded into
  UTF-8; a stream is decoded first.
* **`InOrder`** (EBCDIC, stateful pages, four-byte forms): decoded from the start, in order.

Rules every decoder and encoder follows:

* **Strict or lossy, chosen by the caller**, never by the encoding's own fallback. A strict decoder stops at an invalid
  unit (`OperationStatus.InvalidData`); a lossy one writes U+FFFD for it and goes on.
* **Invalid units keep their place.** The decoding streams and `TextDecoder.DecodeWhole` write
  `TextDecodingStream.InvalidMark` (0xFF, never in UTF-8) for a strict decoder's invalid unit and go on, so the UTF-8
  check downstream fails the record that holds it, at its row and line.
* **Byte order marks decide** when no encoding is given or UTF-8 is; a mark of another encoding than the one given is
  an error naming both (`TextEncodings.TryChoose`).
* **Encoders never "best fit"**: a character the encoding cannot write is an error (strict) or '?' (lossy), never a
  look-alike that could change a record's shape.
* `Utf16TextDecoder` transcodes through `Utf16Utf8` in either byte order, with `Utf8.FromUtf16`'s results.
* `LegacyText` decodes a code page of its allow-list by tables built from .NET's own decoding of it; other pages go
  through .NET's decoder (`SequentialTextDecoder`).
* Code pages come from `CodePagesEncodingProvider`, asked directly: it is never registered (that is process-wide).

## CSV record starts

`QuoteSegments` finds where CSV records start, so an input can be cut into units decoded side by side exactly as a
sequential reader reads it:

* A record starts at the first code unit and after every line end outside quotes; every quote toggles "inside quotes";
  a comment line (its prefix at a record start) runs to its line end, its quotes ignored.
* **`RecordRules`** (quote, line end, comment prefix) describes the bytes. `RecordRules<T>` is the same on the code
  units cut: `.Bytes` for UTF-8, `.Utf16(swapped)` for UTF-16 read in place (swapped: text of the other byte order,
  whose code units are matched with their bytes reversed).
* **Every cut is generic over the code unit** (`byte`, `ushort`); positions and sizes count code units.
* **Without comment lines the cut is parallel**: each segment's quote parity is counted side by side, the states follow
  by prefix XOR, then each segment scans to its first record start. `LazyCut<T>` does the same on demand, as units are
  asked for, so the pass runs while units are decoded.
* **With comment lines** (`CommentCut`) the cut is in order up to the last comment line, parallel after it.
* **Streams** read in order use `LastRecordStart` (no comment prefix) or `Scan` on each buffer.

## Numbers

* **`FastDouble`** parses what the runtime's `double.Parse` / `float.Parse` would return, bit for bit (Clinger's fast
  path, then Eisel–Lemire, then the runtime's parser for the rare cases it cannot decide). A float is rounded once,
  from the decimal.
* **`ShortestDouble`** gives the shortest digits that read back as the value (Schubfach); **`FloatText`** lays them out
  as the engine's writers do (default, scientific, decimal, or rounded to a number of decimals).
* **`DecimalText`** writes an unscaled value and a scale as plain text (as Java's `toPlainString`, optionally without
  trailing zeros) and reads exact decimal text back to a Decimal128 unscaled value: UTF-8 or UTF-16, an exponent
  allowed, refused when finer than the scale or beyond the precision (no rounding, no cutting, no spaces). Read
  decimal text with it rather than by hand.

## Temporal values

* **`SparkDates`** is Spark's cast grammar, not ISO's: unpadded fields, a zone only after the seconds, Java's zone
  ids (short ids, regions through the system's time zones); text without a zone is a wall time in the session time
  zone given (UTC by default). It refuses a time without a date and a region zone before 1973 (where .NET's offsets
  lose Java's seconds) unless the caller takes .NET's offsets; its tests compare it with Spark's casts of a generated
  corpus, under UTC and under region session time zones.
* **`IsoTemporal`** reads ISO 8601 text exactly, leaving a unit coarser than the text to the caller, and writes it as
  the engine writes JSON: durations as ISO 8601 seconds (`PT1.5S`, zero `P0D`). The CSV writer builds its own layouts
  from the same pieces. Writers split a timestamp before formatting it with `FloorSeconds` (a constant divisor per
  unit) and `FloorDays`, so that instants before 1970 land on the right second and day.
* **`TemporalPatterns`** reads temporal text as the engine's CSV reader does: its pattern lists run through an
  interpreter of the chrono rules they rely on. A column infers one pattern group; its values are parsed by that group.
* **`TemporalFormat`** compiles a format once for many values: a .NET format (written as `DateTime.ToString` writes it
  with the invariant culture) or a chrono format (one holding '%'); a specifier that does not fit what is formatted is
  refused when compiling.
* **`TimeZoneOffsets`** gives a zone's offset at any instant, to the second, from the system's time zone database, and
  through `TimeZoneInfo` past it. `TryUtcOf` goes the other way, from a wall-clock time to its instant: a time the
  clocks skip is refused, a time they show twice is read in standard time, as `TimeZoneInfo` reads it.

## Inferring values

* **`ValueInference`** infers the kind of a CSV field's UTF-8 text as the reference CSV reader does (booleans, floats,
  integers by size, temporal patterns, strings), Unicode-aware as its regexes are.
* **`TextValues`** infers and parses values written as text the way dataframe engines' CSV readers do, for CSV fields
  and Hive partition values alike.
