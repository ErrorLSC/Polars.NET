# Kaminari.Seseragi.Lakehouse.Catalog.Unity

Unity Catalog: its REST API (catalogs, schemas, tables, temporary credentials), and its Delta API for managed tables whose
commits the catalog ratifies.

## Which one to use

| You need | Use |
|---|---|
| Catalogs, schemas and tables listed, created, deleted | `UnityCatalogClient.ListCatalogs`, `CreateSchema`, `CreateTable`, … (each with an `Async` form) |
| A table's location with credentials for it | `ResolveTableAccess`, or `TryResolveTableAccess` (null when there is no such table) → `TableAccess` |
| Credentials alone | `GetTableCredentials` → `TemporaryCredentials` (`ToStorageOptions` gives the keys a store takes) |
| A column type in the three forms the API asks for | `UnityDataType` (`TypeName`, `TypeText`, `ToTypeJson`) |
| A catalog-managed Delta table: its version and ratified commits | `LoadDeltaTable` → `UnityDeltaTable` |
| The catalog as the committer of such a table | `UnityCatalogCommitter` (the Delta kernel's `ICatalogCommitter`) |
| A new managed table | `CreateStagingTable`, version 0 written at its location, then `CreateDeltaTable` with `UnityManagedTables.CreateRequest` |

## Files

| File | What it holds |
|---|---|
| `UnityCatalogClient.cs` | `UnityCatalogClient`: the REST API, and its answers read. |
| `UnityDeltaTables.cs` | The client's Delta API: tables loaded and updated; `UnityCatalogCommitter`: a commit as the update that ratifies it. |
| `UnityManagedTables.cs` | `UnityStagingTable`, the client's calls that stage and create managed tables; `UnityManagedTables`: the create request, and what the catalog requires of a table's properties. |
| `UnityDataType.cs` | `UnityDataType`, `UnityField`, `UnityTypeKind`. |
| `TemporaryCredentials.cs` | `TemporaryCredentials`, `CredentialKind`, `TableAccess`. |
| `Models.cs` | `CatalogInfo`, `SchemaInfo`, `TableInfo`, `ColumnInfo`, and the well-known table types and data formats. |

## Rules

* **A managed table is made in three steps**: staged by the catalog, its version 0 written where the catalog says, then created.
  Until the last step the catalog has no such table.
* **What the catalog requires is checked here before a commit is sent** (`UnityManagedTables.BrokenRequirement`): the catalog takes
  some commits that break its own rules, and refuses the table's later ones.
* **A commit has four ends**: ratified, a conflict (another writer's version), refused, or unknown. Unknown is an exception of its own,
  since the files written must then be kept.
* **A commit without an answer, or one the catalog was too busy for, is sent again as it was**: the catalog takes the same commit twice as once.
* **Requests follow Delta Spark's**: the same updates, in the same form.
* **A table on local storage has no credentials** (`CredentialKind.None`); anywhere else an answer without usable ones is an error.
