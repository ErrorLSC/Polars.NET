# Kaminari.Seseragi.Lakehouse.Skipping

The kernel's own small predicate: a condition on a table's rows, given without the query compiler, by which files that
cannot hold a matching row are left out and by which a transaction says what it read. It is public; the Delta kernel
takes it. How files are judged is in [Delta/Skipping](../Delta/Skipping/README.md).

## Which one to use

| You need | Use |
|---|---|
| A condition on a column | `Predicate.Eq`, `Ne`, `Lt`, `Le`, `Gt`, `Ge` (or `Compare` with a `CompareOp`), `IsNull`, `IsNotNull` |
| Conditions put together | `Predicate.And`, `Or`, `Not` |
| A nested column | `new ColumnPath("address", "zip")`; a plain string is a top-level column |
| The files of a Delta table that may match | `Snapshot.FilesMatching` |
| What a transaction read, for the conflict check | `Transaction.ReadPredicate` |
| A filter of a query | the query compiler's IR (`ScalarExpr`), which `Snapshot.FilesMatching` takes too |

## Files

| File | What it holds |
|---|---|
| `Predicate.cs` | `Predicate` and its internal kinds, `CompareOp`, `ColumnPath`. |

## Rules

* **Names are logical**, whatever the table's column mapping.
* **Nothing here evaluates a predicate.** `FileFilter` turns it into the compiler's IR, so both kinds of filter are
  judged by the same code; a new kind of predicate is added in `FileFilter.ToFilter` too.
* **SQL's nulls**: a comparison with a null value matches nothing; the value given may not itself be null
  (`IsNull` asks for nulls).
* **Values are of the column's type.** A value of a type the kernel does not take keeps every file.
