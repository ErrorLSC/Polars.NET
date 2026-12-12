# Kaminari.Seseragi.Files.Excel.Xml

The workbook side of the XML the xlsx and OpenDocument readers parse. The tokenizer and the decoding of entities are
Sazanami's (`Kaminari.Sazanami.Text.Xml`: `XmlSpanScanner<ExcelXml>`, `XmlText`); what is particular to workbooks
lives here. Everything here is internal.

## Rules

* **Malformed XML is an `ExcelFormatException`.** `ExcelXml` is the refusal the scanner and the decoders are given.
* **Names come without their prefix.** OOXML parts may be written with any namespace prefix, and strict OOXML uses
  other namespace URIs than transitional, so elements and attributes are matched by local name.
* **Callers hand the scanner whole markup**: a row, a shared string, the buffer up to its last `<`.
* **OOXML's `_xHHHH_` escapes** (UTF-16 code units, for characters XML cannot carry) are decoded after the entities;
  unpaired surrogates become U+FFFD.

## The files

| File | What it holds |
|---|---|
| `ExcelXml.cs` | `ExcelXml`: the refusal (`ExcelFormatException`), the refusal of a UTF-16 part, `_xHHHH_` escapes, small values as strings (entities, then escapes), xsd booleans (lenient for attributes, strict for values), integers and doubles (`INF`, `-INF`, `NaN` too; plain integers of up to 15 digits converted directly) |
