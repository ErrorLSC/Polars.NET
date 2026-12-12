# Kaminari.Seseragi.Files.Excel.Packaging

The containers workbooks come in: zip packages (Open Packaging Conventions: xlsx, xlsb; OpenDocument packages use the
same zip reading) and OLE2 compound files ([MS-CFB]: xls, and encrypted xlsx and xlsb). The sources they read from
(`RandomAccessSource`, `RandomAccessStream`) are in `Files/IO`. Everything here is internal.

## Rules

* **Part names are case-insensitive** and relationship targets are resolved against their source part's folder (or
  the package root); external targets are passed over. Small parts (workbook, styles, relationships, tables) are read
  whole; sheets and shared strings are streamed from their entries.
* **A compound file is checked before anything is allocated from it.** Counts and sector numbers are checked against
  the file's length; every chain is followed once, bounded by the allocation table (a cycle, or a link the table does
  not cover, is an `ExcelFormatException`); a file cut short fails only when a missing sector is read. Versions 3 and
  4, the DIFAT and the mini stream are read; only the streams and storages at the root are opened.
* **Compound file streams read at absolute offsets**, so several streams over one file (the shared strings and a
  sheet) do not disturb each other; runs of consecutive sectors are read at once.
* **A corrupt zip entry is an `ExcelFormatException` naming its part**, whether it fails when opened, read whole or
  streamed. Small parts are read whole into native memory (`PartBytes`).

## The files

| File | What it holds |
|---|---|
| `OpcPackage.cs` | `OpcRelationship` (id, type, resolved target; `IsType` by the type URI's last segment, transitional or strict), `OpcPackage` (part lookup, parts opened or read whole, relationships of a part) and `PartBytes` (a part read whole) |
| `OpcWorkbook.cs` | `OpcWorkbook`: what xlsx and xlsb workbooks share (sheets by relationship, styles part, shared strings loaded with the first sheet, tables on first use); each reads its parts' content |
| `CompoundFile.cs` | `CompoundFile`: the header, DIFAT, FAT and directory read at open; the root's children by name; streams opened by name (the mini FAT and mini stream read when a small stream is first opened), as `RandomAccessStream`s over chains |
| `CompoundFileChain.cs` | `CompoundFileChain`: a stream of a compound file as data read at offsets, a chain of sectors (of the file, or mini sectors of the mini stream) |
