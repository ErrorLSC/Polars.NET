# Kaminari.Sazanami.Arrow.Spilling

Record batches put into a temporary file to make room in memory, for whoever works on more rows than fit (the engine's sorts, groupings and joins).

* **`SpillFile`** is one file: `Write(batch)` gives a `SpilledBatch`, which says where the batch lies, and `Read(batch, schema)` gives it back in native memory of its own, all columns or some. Any number of threads write and read at once.
* **No format:** the buffers are written one behind another (read back, each begins at a multiple of 64 bytes), and where they lie is kept in memory (`SpilledArray`), as only the process that wrote them reads them. Every Arrow type goes, nested ones and dictionaries too.
* **Whole arrays only:** an array that starts within its buffers (a slice) is refused, and buffers go in whole: write batches made for it, their strings copied (`BlockAppender` with `share: false`), not views into larger ones.
* **Nothing is left behind.** The file loses its name as it is opened (on Windows the system deletes it as it is closed): it is gone with its last handle, however the process ends.
* **Compressed or not:** the caller says up to how many bytes the files of the process hold buffers as they are; beyond, each that LZ4 makes an eighth shorter is compressed. `SpilledBatch.Bytes` is what a batch takes in memory either way, `Stored` what it takes in the file.
* **Where:** a directory of the caller's; `SpillFile.DefaultDirectory` is one on a disk (`/var/tmp`, on Windows the user's), as the one for temporary files is often memory itself.
* A directory no file can be made in, and a disk that is full, fail with an `IOException` that names the directory.
