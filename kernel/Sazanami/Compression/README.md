# Kaminari.Sazanami.Compression

The block codecs the file formats share: LZ4 (blocks and frames), Zstandard, Snappy, LZO, raw DEFLATE and gzip, each over
spans, written straight into the destination. All are managed code: no native library. Look here before writing a
codec, a decompression loop or a checksum of a compressed format of your own.

## Which one to use

| You need | Use |
|---|---|
| LZ4 blocks (Parquet's `LZ4_RAW`), both ways | `Lz4Block` (`Decompress`, `DecompressPrefix`, `Compress`, `MaxCompressedLength`) |
| The LZ4 frame format (Arrow IPC's `LZ4_FRAME`), both ways | `Lz4Frame` (`Decompress`, `Compress`, `MaxCompressedLength`) |
| Zstandard frames, both ways | `ZstdBlock` (`Decompress`, `DecompressPrefix`, `Compress`, `MaxCompressedLength`, `DeclaredLength`) |
| Raw Snappy (Parquet pages, ORC chunks, Avro blocks), decompression | `SnappyBlock` (`Decompress`, `DecompressPrefix`, `UncompressedLength`) |
| The same of one large block, by the threads that are free | `SnappyParts.TryDecompress` (false: decode it whole) |
| LZO1X (ORC's and Hadoop's LZO), decompression | `LzoBlock` (`Decompress`) |
| Raw DEFLATE, no zlib or gzip framing (ORC's ZLIB chunks), both ways | `DeflateBlock` (`Decompress`, `Compress`, `MaxCompressedLength`) |
| Gzip members (Parquet's `GZIP` pages), both ways | `GzipBlock` (`Decompress`, `DecompressPrefix`, `Compress`, `MaxCompressedLength`, `Level`) |
| XXH32 over data appended piece by piece (the LZ4 frame's content checksum) | `XxHash32Stream` (`Append`, `Hash`) |

## Rules they share

* **Spans in, spans out.** `Decompress(source, destination)` returns the bytes written; `Compress(source,
  destination)` returns the compressed length and needs a destination of `MaxCompressedLength` bytes.
* **Damaged data is an `InvalidDataException`**, as is data that does not fit the destination. The decoders never
  read or write outside their spans, whatever the input.
* **`DecompressPrefix(source, destination, minimum)`** (LZ4 blocks, Snappy, Zstandard, gzip) decodes at least the first
  `minimum` bytes, perhaps a little more, and returns the bytes written: the leading bytes of what `Decompress` writes.
  Only the part decoded is checked.
* **Per-thread state.** `ZstdBlock` keeps its decompression and compression contexts per thread (a compression context
  per level), and `Lz4Block.Compress` its hash tables. The codec classes are static and safe from any thread.

## Codec notes

* **`Lz4Block.Decompress(source, window, start)`** decodes into a window from `start`, matches reaching back into the
  bytes before it (the frame format's linked blocks). The compressor's output depends on the input alone.
* **`Lz4Frame.Decompress`** reads concatenated and skippable frames in order, verifies the checksums present and refuses
  frames that use a dictionary. **`Lz4Frame.Compress`** writes one frame as Arrow C++ writes them: independent blocks of
  up to 64 KiB, no checksums, no content size, a block that does not shrink stored.
* **`ZstdBlock`** runs over ZstdSharp, a managed port. `Decompress(source, output, maxLength)` grows a
  `NativeByteBuffer` to fit, for frames that declare no size (streaming writers); `DeclaredLength` is the size the first
  frame declares, -1 when none. `DecompressPrefix` refuses a frame whose window is larger than the destination and
  than a streaming compressor's at its default level. `DefaultLevel` is Zstandard's own.
* **`SnappyBlock.Decompress`** requires a destination exactly the length the data declares (`UncompressedLength`). The
  decoder is our own (Snappier only compresses). Its fast loop is shaped by where the next tag is found, the one
  chain every tag waits on: read the class's summary before changing it, time a change with
  `scripts/measure/run.sh time snappy` (pages of several writers and made-up shapes; on the JIT beside
  the decoder of another commit, then alone under Native AOT), and keep the tests that bracket `FastMargin`
  (`SnappyAfter`, the short literal run into a copy) around what a step of the loop reads and writes.
* **`SnappyParts`** rests on how compressors write, not on the format: each 64 KB of the output by themselves. It checks that as it goes and returns false
  where it is not so. It works nearly twice as long in all as one thread does, so it only takes threads its `WorkBudget` has free.
* **`DeflateBlock`** decompresses one complete DEFLATE stream through the BCL's inflater and compresses one through its
  deflater, at a zlib-style level as `GzipBlock.Level` maps it.
* **`GzipBlock`** runs over the BCL's `GZipStream`: `Decompress` reads every member of concatenated data (empty data
  writes nothing); `Compress` writes one member at a zlib-style level, which `Level` maps onto the runtime's coarser
  steps (0 stores, 1–3 fastest, 4–6 optimal, 7–9 smallest, negative the default).
* **`XxHash32Stream`** is a struct (seed 0), equal to `System.IO.Hashing.XxHash32`: a decoder hashes each block right
  after writing it, with no allocation.
