# Kaminari.Sazanami.Arrow.Spilling

Record batches put into a temporary file to make room in memory, for whoever works on more rows than fit (the engine's sorts, groupings and joins).

* **`SpillFile`** is one file: `Write(batch)` gives a `SpilledBatch`, which says where the batch lies, and `Read(batch, schema)` gives it back in native memory of its own, all columns or some. Any number of threads write and read at once.
* **No format:** the buffers are written as they are, each from a multiple of 64 bytes on, and where they lie is kept in memory (`SpilledArray`), as only the process that wrote them reads them. Every Arrow type goes, nested ones and dictionaries too.
* **Whole arrays only:** an array that starts within its buffers (a slice) is refused, and buffers go in whole: write batches made for it, their strings copied (`BlockAppender` with `share: false`), not views into larger ones.
* **Nothing is left behind.** The file loses its name as it is opened (on Windows the system deletes it as it is closed): it is gone with its last handle, however the process ends.
* **Where:** a directory of the caller's; `SpillFile.DefaultDirectory` is one on a disk (`/var/tmp`, on Windows the user's), as the one for temporary files is often memory itself.
* A directory no file can be made in, and a disk that is full, fail with an `IOException` that names the directory.
