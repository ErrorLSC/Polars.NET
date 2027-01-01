# Kaminari.Seseragi.Lakehouse.Engine

The storage a table lives on, as the Delta and Iceberg kernels see it: files listed, read, created and deleted by path below
a root. The interfaces are here, with the local disk, several buckets as one, and the ways from a file system to the file
stores and sources that `Kaminari.Seseragi.Files` reads. Object stores implement them in `Storage/`.

## Which one to use

| You need | Use |
|---|---|
| Storage a table is read from | implement `IFileSystem` |
| Storage a table is written to | implement `IWritableFileSystem` |
| The end of a file without knowing its size | `ITailReadable.ReadTailAsync` (when `CanReadTails`) → `FileTail` (dispose it) |
| A table on the local disk | `LocalFileSystem` |
| A table whose files go to several buckets | `RoutingFileSystem` |
| A storage around another that changes or watches some of its calls | derive from `ForwardingFileSystem` |
| A whole file in native memory, whether a file exists, or any member called blocking | `FileSystemReads` (extension methods) |
| A file read at offsets by a format's reader | `FileSystemRandomAccess` |
| A file system as a store datasets read and write | `FileSystemStore`; for a bucket, `CloudFileStore.Open` (in `Storage/`) |
| A path of a table: local or a URL, joined to a root, compared, encoded for a Delta log | `StorageLocations` |
| A table's file system as the target of a dataset sink | `TableFileStore` |

## Files

| File | What it holds |
|---|---|
| `IFileSystem.cs` | `IFileSystem`, `FileEntry`, `FileRead`: listing and reading. |
| `IWritableFileSystem.cs` | `IWritableFileSystem`: creating, replacing, streaming and deleting files; real directories, where there are any. |
| `ITailReadable.cs` | `ITailReadable`, `FileTail`. |
| `LocalFileSystem.cs` | `LocalFileSystem`: the local disk. |
| `RoutingFileSystem.cs` | `RoutingFileSystem`: paths are URLs, each handed to the file system of its bucket, opened when first needed. |
| `ForwardingFileSystem.cs` | `ForwardingFileSystem`: hands every call to the storage it wraps and owns. |
| `FileSystemReads.cs` | `FileBytes`, `FileSystemReads`. |
| `FileSystemRandomAccess.cs` | `FileSystemRandomAccess`: a file read by ranges at one version, its last bytes held. |
| `FileSystemStore.cs` | `FileSystemStore`: a file system as a store of files, named by URLs below its root. |
| `TableFileStore.cs` | `TableFileStore`: a table's file system as a store that only writes and deletes, named by paths relative to the table. |
| `StorageLocations.cs` | `StorageLocations`: the forms a table's paths come in. |

## Rules

* **Paths are plain text relative to the root**, with `/`, never percent-decoded. A file outside the root is read by its absolute
  path or URL; it is never listed, written or deleted there.
* **A file appears whole or not at all**, and of two writers that create one path exactly one succeeds: commits rest on both.
* **With `async: false` a call is complete when it returns**, all its work done on the calling thread. The local disk does so in
  both modes.
* **A read can require a version.** One that no longer matches fails with an `IOException` rather than mixing two files;
  storage without versions ignores it.
* **Listings are in ordinal order**, and a directory that does not exist lists as empty.
* **Object stores have no directories**: the directory members of `IWritableFileSystem` do nothing by default.
