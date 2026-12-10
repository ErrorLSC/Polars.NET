# Kaminari.Seseragi.Files.Parquet.Codecs

The page compression codecs of Parquet, both ways, over spans. The block codecs themselves are Sazanami's
(`Compression/`) or the BCL's; this folder maps Parquet's codec ids onto them and adds Parquet's rules. Internal.

## Codecs

| Codec | Read | Written | Through |
|---|---|---|---|
| UNCOMPRESSED | yes | yes | a copy |
| SNAPPY | yes | yes | Sazanami `SnappyBlock` reads; Snappier writes |
| GZIP | yes (every member of a page) | yes | the BCL's `GZipStream` |
| BROTLI | yes | yes | the BCL's `BrotliDecoder` / `BrotliEncoder` |
| ZSTD | yes | yes | Sazanami `ZstdBlock` |
| LZ4_RAW | yes | yes | Sazanami `Lz4Block` |
| LZ4 (deprecated) | yes: Hadoop's framing, else a bare LZ4 block as old parquet-cpp wrote it | no | Sazanami `Lz4Block` |
| LZO | no (refused by name) | no | |

## Rules

* **A page decompresses into exactly its uncompressed size** (`Decompress`): the destination is as long as the header
  says and must be filled; more or fewer bytes, or damaged data, is a `ParquetFormatException` naming the codec.
* **The start of a page alone** (`DecompressPrefix`, for codecs `CanDecompressPrefix` takes: uncompressed, Snappy, GZIP,
  Zstandard, LZ4_RAW) decodes at least the bytes asked for, so that a reader can count a page's rows from its levels
  without decompressing all of it. Brotli and the deprecated LZ4 are always decompressed whole.
* **Compression** (`Compress`) writes into a destination of `MaxCompressedLength` bytes at a level (Zstandard 1–22,
  Brotli 0–11, GZIP 1–9; negative takes the codec's default).

## The files

| File | What it holds |
|---|---|
| `PageCodecs.cs` | `PageCodecs`: `CanDecompress`, `Decompress`, `CanDecompressPrefix`, `DecompressPrefix`, `MaxCompressedLength`, `Compress`, `Name` |
