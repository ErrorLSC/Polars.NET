# Polars.NET.Core.Storage

Where tables and files live: local paths and object stores, the settings that reach them, and the stores the managed
readers and writers use. Delta, Iceberg, the managed file formats (CSV, JSON, Avro, Parquet) and the IO plugin all open
their storage here.

## Which one to use

| You need | Use |
|---|---|
| A table's storage (local or object store, catalog-managed when a catalog scope is active) | `TableStorage.Open` |
| Cloud settings (provider from the URL scheme, keys and values, retries) | `CloudArgs` |
| The store a URL scheme names (one table with the managed clients; `gcs://` refused with the `gs://` spelling) | `CloudSchemes` (`Kaminari.Seseragi.Lakehouse.Storage`) |
| The kernel's file system on an object store | `ObjectStoreFileSystem` |
| The store for a list of file URLs (one per bucket), for the managed readers | `ManagedStores.Open`, `ManagedStorage.Open` |
| Whether a location is a URL; a file's location from a table root and a metadata path | `StoragePaths.IsUrl`, `StoragePaths.Combine` |
| A renewable credential source shared by the managed and native stores | `HostCredentials` |

## Files

| File | What it holds |
|---|---|
| `TableStorage.cs` | `TableStorage.Open` (local or object store, wrapped as catalog-managed inside a `CatalogScope`), `RootOf`; `CatalogScope`. |
| `ObjectStoreFileSystem.cs` | `CloudArgs` (provider from the URL scheme), `ObjectStoreBackend`, and the kernel's `IWritableFileSystem` on object stores: the managed `CloudStorage` clients when they serve the location, else the engine's native store. |
| `ManagedStores.cs` | `ManagedStores`: the store for URL file lists (one per bucket behind a `RoutingFileStore`), the settings of each bucket; `ManagedStorage`: the store a managed scan reads data files from (local, or the table's object store), with a hook for tests. |
| `StoragePaths.cs` | `IsUrl`; `Combine`: an absolute URL or path as it is, a decoded `file:` URI as its local path, a relative path joined to the root. |
| `HostCredentials.cs` | Renewable credential sources by id, and the native credential callback. |

## Testing

`tests/Polars.Integration.Tests/Cloud` (the file system contract on MinIO, Azurite and fake-gcs; cloud dataset writes)
and `Polars.Integration.Tests/Delta` (`DeltaKernelObjectStoreTests`, `DeltaKernelCloudTests`) run the stores against
emulators; `RealCloud` against real clouds (credentials needed).
