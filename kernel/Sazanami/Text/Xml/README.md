# Kaminari.Sazanami.Text.Xml

XML read without `System.Xml`: a forward-only tokenizer over complete UTF-8 text in memory, and the decoding of the
text and attribute values it hands out. The workbook readers (xlsx, OpenDocument) and the object stores' answers
(listings, error documents, credentials) read their XML here. Everything here is internal.

## Rules

* **Names come without their prefix.** Elements and attributes are matched by local name (OOXML parts may be written
  with any namespace prefix; stores answer in their own namespace); namespace declarations are passed over.
* **Nothing is allocated.** Tokens, names, attribute values and text are spans of the input.
* **The input is whole markup.** Callers hand the scanner text that ends between tokens; a tag or text cut short is
  malformed. Markup cut *between* tokens is not seen by the scanner: a caller whose document must be whole checks
  that its root element ended.
* **Values are raw until decoded.** The scanner never expands entities; `XmlText` decodes the five predefined
  entities and character references (an unknown entity is malformed). CDATA sections are text tokens marked as such
  (nothing to decode). Comments, processing instructions and a DOCTYPE are skipped, never interpreted.
* **Each reader refuses with its own exception.** The scanner and the decoders take the refusal as a type argument
  (`IXmlRefusal`, a struct: the call is direct): a workbook's malformed XML is an `ExcelFormatException`, a store
  answer's a `FormatException` (`XmlFormatRefusal`) that the store turns into its error naming the request.

## The files

| File | What it holds |
|---|---|
| `XmlSpanScanner.cs` | `IXmlRefusal`, `XmlFormatRefusal`, `XmlToken`, `XmlSpanScanner<TRefusal>` (start and end elements, text, `SkipElement`, attributes by local name; `TokenStart` and `Position` for callers that consume what was parsed) and `XmlAttributeEnumerator` (a start tag's attributes in one walk) |
| `XmlText.cs` | `XmlText`: where a document's UTF-8 starts (byte order marks), attribute lookup, character data decoded (`Decode`: CDATA or entities; `DecodeEntities`; `DecodeString` for small values), ASCII trimming |
