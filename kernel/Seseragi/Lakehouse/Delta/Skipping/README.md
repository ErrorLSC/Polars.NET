# Kaminari.Seseragi.Lakehouse.Delta.Skipping

File skipping: the files of a table that may hold rows a filter keeps, judged from each add's partition values and
statistics, on the shared pruning of `Seseragi.Files` (`Kaminari.Seseragi.Files.Pruning`).

## Which one to use

| You need | Use |
|---|---|
| The files of a snapshot that may match | `Snapshot.FilesMatching` (in the folder above) |
| A filter prepared once and judged per file or over a list | `FileFilter` (from a kernel `Predicate` or a query compiler IR `ScalarExpr`): `MightMatch`, `Matching` |

## Files

| File | What it holds |
|---|---|
| `FileFilter.cs` | The public entry: a predicate or IR filter prepared for a table's schema and partition columns; a kernel predicate as IR. |
| `FileSkipping.cs` | The engine: the table's columns laid out as statistics leaves of the shared pruning tree, the filter compiled over them; per file the partition values, and only the tested leaves of the statistics JSON read token by token; long lists judged on several threads. |

`tests/Seseragi.Lakehouse.Tests/JsonDocumentFileSkipping.cs` is the test oracle of `FileSkipping` (the same rules over
`JsonDocument`): a change to one is made to both.
