# Kaminari.Seseragi.Lakehouse.Iceberg.Evolution

Changes of a table that write no data: columns, partition fields, the sort order, properties, the format version, branches
and tags. Each is a `TableEdit`; any number are checked in turn and committed as one change.

## Which one to use

| You need | Use |
|---|---|
| Edits applied to a table and committed | `AlterTable.RunAsync` |
| The `TableChange` of edits, to commit with something else | `TableEditor.Apply` |
| The edits that let a table take rows of another shape | `WriteEvolution.Edits` |

## Files

| File | What it holds |
|---|---|
| `TableEdit.cs` | `TableEdit`: a record per kind of edit; `RefRetention`. |
| `TableEditor.cs` | `TableEditor`: edits of columns, partitioning, sort order, properties and format version, and the change they make together; whether two types are the same. |
| `TableEditor.Refs.cs` | The same class: branches, tags, rollbacks, fast-forwards. |
| `AlterTable.cs` | `AlterTable`: the commit, made again when another writer was first. |
| `WriteEvolution.cs` | `WriteEvolution`: columns added or widened for the rows of a write. |

## Rules

* **Each edit sees what the ones before it made**; the commit holds the difference to the table as it was, and nothing
  when there is none.
* **Ids are never reused.** A new column or partition field takes the next id after the table's last. A schema or spec equal
  to an earlier one of the table becomes current again, and a partition field the table once had keeps its id.
* **Columns are named by exact dotted paths**, through `element`, `key` and `value`. A name that differs from a sibling's only
  by case is refused: Spark could not tell the two apart.
* **A map's key never changes**, nor anything inside it.
* **A branch made on an empty table needs a snapshot** (`TableEditor.NeedsEmptySnapshot`): `AlterTable` writes an empty one, so
  it needs the table's storage for that edit only.
