# Kaminari.Seseragi.Files.Excel.Xml

The XML the xlsx and OpenDocument readers parse, read without `System.Xml`: a forward-only tokenizer over complete
UTF-8 text in memory, and the decoding of the text and attribute values it hands out. Everything here is internal.

## Rules

* **Names come without their prefix.** OOXML parts may be written with any namespace prefix, and strict OOXML uses
  other namespace URIs than transitional, so elements and attributes are matched by local name; namespace
  declarations are passed over.
* **Nothing is allocated.** Tokens, names, attribute values and text are spans of the input.
* **The input is whole markup.** Callers hand the scanner text that ends between tokens (a row, a shared string, the
  buffer up to its last `<`); a tag or text cut short is malformed.
* **Values are raw until decoded.** The scanner never expands entities; `XmlText` decodes the five predefined entities
  and character references, and OOXML's `_xHHHH_` escapes (UTF-16 code units, unpaired surrogates as U+FFFD).
  CDATA sections are text tokens marked as such (nothing to decode). Comments, processing instructions and a DOCTYPE
  are skipped.

## The files

| File | What it holds |
|---|---|
| `XmlSpanScanner.cs` | `XmlToken`, `XmlSpanScanner` (start and end elements, text, `SkipElement`, attributes by local name; `TokenStart` and `Position` for callers that consume what was parsed) and `XmlAttributeEnumerator` (a start tag's attributes in one walk) |
| `XmlText.cs` | `XmlText`: attribute lookup, where a part's UTF-8 starts (byte order marks), character data decoded (`Decode`: CDATA or entities), `_xHHHH_` escapes, small values as strings, xsd booleans (lenient for attributes, strict for values), integers and doubles (`INF`, `-INF`, `NaN` too; plain integers of up to 15 digits converted directly) |
