# Kaminari.Seseragi.Lakehouse.Storage

Tables on object stores, by managed clients: a location and its configuration keys become a file system of the
Lakehouse engine (`IWritableFileSystem`), over Amazon S3 and compatible stores, Azure Blob Storage and Google Cloud
Storage. The root namespace holds what the three share; each store has a folder of its own.

## Which one to use

| You need | Use |
|---|---|
| A file system rooted at a cloud location | `CloudStorage.TryOpen` (null, with the reason, when the managed clients cannot serve it) |
| The files of a bucket as a store datasets read and write | `CloudFileStore.Open` (in `Engine/`) |
| The kind of store a URL names | `CloudSchemes.KindOf` |
| A path of a table: local or a URL, joined to a root, compared, encoded for a Delta log | `StorageLocations` |
| Credentials a catalog vends, renewed before they expire | `RenewableCredentials` |
| A value of your own that expires, renewed by the same rule | `Renewing<T>` |
| Credentials a store fetches itself (a role, a managed identity) | `CachedCredential<T>`, shared by configuration with `SharedCredentials<T>.Get` |
| The name of a configuration key, in code that hands settings over | `StorageOptionKeys` |
| What went wrong, with the HTTP status and the store's error code | `StorageException` |

## Files

| File | What it holds |
|---|---|
| `CloudStorage.cs` | Opens a location: the store by its scheme, its settings, its client; Azure's `container@account` authority; the process's environment and `~/.aws`. |
| `CloudFileSystem.cs` | `CloudFileSystem`: a table on a store. Paths relative to the root; a file of another bucket read by its URL. |
| `CloudWriteStream.cs` | A file written as a stream: one request when it is small, else parts sent side by side. |
| `CloudSchemes.cs` | `CloudKind` and the URL schemes of each. |
| `ObjectStoreClient.cs` | `ObjectStoreClient`: the requests a file system needs of one bucket, and what the clients share (ranged and suffix answers, listing page by page, messages). |
| `ObjectUpload.cs` | `ObjectUpload`, `UploadedPart`: an object written in parts, visible when completed. |
| `Credentials.cs` | `CredentialSource<T>` and its kinds: `StaticCredential<T>`, `CachedCredential<T>`; `SharedCredentials<T>`. |
| `RenewableCredentials.cs` | `VendedCredentials`, `RenewableCredentials`, and how each store takes them. |
| `Renewing.cs` | The renewal rule of vended credentials and catalog tokens. |
| `TokenSources.cs` | What the credential sources share: OAuth answers and errors, token files, requests to a machine's credential service. |
| `ConfigValues.cs` | Configuration keys by all their spellings, booleans, the HTTP keys every store takes. |
| `StorageOptionKeys.cs` | One name of each key that code hands over. |
| `StorageLocations.cs` | The forms a table's paths come in. |
| `StorageException.cs` | The failure of a request. |

## Folders

| Folder | What it holds |
|---|---|
| `S3/` | The S3 client, its settings, signatures and credentials. See [S3/README.md](S3/README.md). |
| `Azure/` | The Azure Blob Storage client, its settings, signatures and credentials. See [Azure/README.md](Azure/README.md). |
| `Gcs/` | The Google Cloud Storage client, its settings and credentials. See [Gcs/README.md](Gcs/README.md). |
| `Http/` | Requests and their answers, as the clients and credential sources read them. See [Http/README.md](Http/README.md). |

## Rules

* **Settings mean what they mean to the Rust `object_store` library**: the same keys and aliases, environment variables
  below explicit keys, the same choice among credentials. A setting a client does not serve is a reason not to open the
  location (the caller may have another implementation); only those that change nothing here are passed over
  (`ConfigValues.HarmlessClientKeys`).
* **Paths and keys are plain text**, never percent-decoded. A client encodes a key for its protocol; a Delta log's encoded
  paths are decoded where the log is read.
* **Sync and async in one body.** A request takes `bool async`: false sends and reads it on the calling thread.
* **A create that is refused after a retry may be our own.** The first attempt can have landed with its answer lost, so the
  client looks whether the object is what it wrote before it says that another one exists.
* **Every part but the last has one size**, and the last bytes go with `ObjectUpload.CompleteAsync`: stores refuse small
  parts elsewhere. An upload given up is aborted, as its parts may stay on the store.
* **Credentials are asked for once per request**, before the retried part, and fetched at first need, never when a store is
  opened. `SharedCredentials<T>` lives as long as the process: its key names everything the source depends on.
* **Messages never hold a secret**: `CredentialSource<T>.Origin` names a kind and an address.
