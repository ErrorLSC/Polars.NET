# Kaminari.Seseragi.Lakehouse.Parquet

The footers of a table's Parquet files, read through the table's storage (`IFileSystem`) for what the log needs of
them: schema, row count, statistics. Reading rows is the work of `Seseragi.Files`.

## Which one to use

| You need | Use |
|---|---|
| The footers of files whose sizes are known (a listing, the log's add actions) | `ParquetFooters.ReadAsync` of paths with sizes |
| The sizes and footers of files known by path only | `ParquetFooters.Read` / `ReadAsync` of paths |
| One footer, the size known | `ParquetFooters.ReadFooter` / `ReadFooterAsync` |
| One footer from a file's end that was read already | `ParquetFooters.FooterFromTail` / `FooterFromTailAsync` |
| The footer of a file just written by this process | the writer's own `ParquetFooter` (`Seseragi.Files`), no read |

## Files

| File | What it holds |
|---|---|
| `ParquetFooters.cs` | `ParquetFooters`: several files at once, each footer in at most two ranged reads. |

## Rules

* **Give the sizes when you have them.** Without them a store that cannot read a file's end (`ITailReadable`) is listed,
  directory by directory.
* **Results are in the order of the files given.**
* **A file replaced between two reads fails** where the store tells versions: the second read asks for the version the
  first one saw, so a footer is never put together from two files.
* **The tail given to `FooterFromTail` stays the caller's** to dispose.
* **Errors name the file**: `FileNotFoundException` for one that is gone, `ParquetFormatException` for one that is no
  Parquet file, is damaged or encrypted.
