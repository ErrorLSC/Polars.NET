# Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest

Iceberg REST catalogs: the client of the REST catalog specification, its ways to authorize, a catalog's table as the target
of Iceberg commits, and scans the catalog plans itself.

## Which one to use

| You need | Use |
|---|---|
| Namespaces and tables listed, created, loaded, renamed, dropped | `IcebergRestClient` |
| Requests authorized by OAuth2 client credentials | `OAuth2ClientCredentials` |
| Requests signed for AWS (Glue, S3 Tables, an API Gateway) | `RestSigV4Auth.FromEnvironment` |
| Requests with a fixed token | `BearerAuth` (in `Catalog/Http/`) |
| The store settings and credentials of a loaded table | `IcebergFileIO.For` |
| A change committed to a table of the catalog | `RestTarget` (the Iceberg kernel's `ICommitTarget`) |
| A new table made by its first commit | `IcebergRestClient.CreateTable` staged, then `StagedTarget` |
| A scan the catalog plans | `IcebergRestPlanner` (the Iceberg kernel's `IRemotePlanner`), when `IcebergRestTable.PlansOnServer` |

## Files

| File | What it holds |
|---|---|
| `IcebergRestClient.cs` | `IcebergRestClient`: the configuration, namespaces, tables and commits; `IcebergRestTable`, `IcebergStorageCredential`, `IcebergNamespaceUpdate`. |
| `IcebergRestPlanning.cs` | The client's scan planning calls, `IcebergPlanAnswer`; `IcebergRestPlanner`: a plan asked for, waited for, and its tasks fetched. |
| `PlannedTasks.cs` | `PlannedTasks`: the scan tasks the catalog planned, as the tasks the Iceberg kernel plans. |
| `RestCommits.cs` | `RestTarget`, `StagedTarget`; `RestUpdates`: requirements and updates as JSON. |
| `IcebergFileIO.cs` | `IcebergFileIO`: Iceberg's FileIO properties as the configuration keys of `Storage/`. |
| `OAuth2ClientCredentials.cs` | A token asked for at the first request, and renewed. |
| `RestSigV4Auth.cs` | Signature Version 4 for requests to a catalog. |

## Rules

* **The configuration comes first**, asked for once: the server's defaults, the client's settings over them, the server's overrides
  over both. It may move the client to another URL.
* **Only endpoints the configuration lists are called.** One that is missing is an error that names it, or another way is taken where
  there is one (HEAD or a load; fresh credentials or a load).
* **Changes carry an idempotency key when the server takes them**, and only then are they retried. Scan tasks are fetched by a
  POST that changes nothing, and are.
* **A commit has three ends**: taken; lost to another writer (409: loaded again and tried anew); unknown, when the answer is a 5xx
  or none. Files written are kept when it is unknown.
* **A staged table does not exist** until its first commit, which asserts that no other was made and sends the whole definition.
* **A table with read restrictions is refused** (`IcebergRestTable.CheckReadable`): the specification forbids reading it without
  applying them, which this client does not do.
* **The vended credential with the longest matching prefix wins**, over the table's own settings. A catalog that wants to sign S3
  requests itself and vends no credentials is refused.
* **A plan given up is cancelled**, as it holds state on the server.
