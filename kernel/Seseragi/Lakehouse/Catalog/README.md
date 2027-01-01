# Kaminari.Seseragi.Lakehouse.Catalog

Clients of the services that keep tables by name: Unity Catalog and Iceberg REST catalogs. They find tables, create, commit
and drop them, and vend credentials for their files. The data is read and written by others, with what the client returns.

## Which one to use

| You need | Use |
|---|---|
| Unity Catalog (catalogs, schemas, tables, credentials, catalog-managed Delta tables) | `UnityCatalogClient` in `Unity/` |
| An Iceberg REST catalog (namespaces, tables, commits, scan planning) | `IcebergRestClient` in `IcebergRest/` |
| A client for another catalog | `CatalogTransport` and `CatalogJson` in `Http/` |
| Of several vended credentials, the one that serves a location | `CredentialPrefixes.Better` |
| What went wrong, with the status and the answer's body | `CatalogException`; `CatalogAuthorizationException` when no authorization could be had |

## Files

| File | What it holds |
|---|---|
| `CatalogException.cs` | `CatalogException` and `CatalogAuthorizationException`. |
| `CredentialPrefixes.cs` | The choice among credentials vended by location prefix: the longest that covers it, the first of equals. |

## Folders

| Folder | What it holds |
|---|---|
| `Http/` | Requests, authorization and JSON, as both clients use them. See [Http/README.md](Http/README.md). |
| `Unity/` | Unity Catalog. See [Unity/README.md](Unity/README.md). |
| `IcebergRest/` | Iceberg REST catalogs. See [IcebergRest/README.md](IcebergRest/README.md). |

## Rules

* **Every failure of a request is a `CatalogException`**: an error answer with its status and body, no answer without a status.
  A caller's cancellation is thrown as it is. `IcebergRestClient` tells two of them as the Iceberg kernel's exceptions: a table
  that is not there (`IcebergTableNotFoundException`) and a commit whose fate is unknown
  (`IcebergCommitStateUnknownException`).
* **A refused authorization says nothing about the table**: check for `CatalogAuthorizationException` before reading a 404 or a
  409 as an answer of the catalog, since it carries the token endpoint's status.
* **Vended credentials expire.** Work that may outlast them gives `RenewableCredentials` (in `Storage/`) a way to ask again.
* **Sync and async in one body**: the core of an operation takes `bool async`, and its blocking form runs it through
  `DualMode.Sync`.
