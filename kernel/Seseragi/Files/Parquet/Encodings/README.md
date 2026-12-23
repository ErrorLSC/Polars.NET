# Kaminari.Seseragi.Files.Parquet.Encodings

The value and level encodings of Parquet (Encodings.md) that are Parquet's own, both ways. What other formats share is
in Sazanami's `Encodings/`: bit packing and unpacking (`BitPacker`, `BitUnpacking`; most significant bit first
`BitUnpackingMsb`), varints (`Varint`), BYTE_STREAM_SPLIT
(`ByteStreamSplit`) and dictionaries (`FixedValueDictionary<T>`, `ByteArrayDictionary`). PLAIN values and dictionary
pages are read by the leaf readers in `Reading/` and written by the column writers in `Writing/`. Internal.

## Which one to use

| You need | Use |
|---|---|
| Levels, dictionary indices or booleans (the RLE / bit-packing hybrid) read | `RleBitPackedDecoder` (`Read`, `Skip`; `At` to go on later; `ReadBits` and `ReadAllBits` into a bitmap at bit width 1) |
| The same written | `RleBitPackedEncoder` (`Encode`, `MaxBytes`) |
| Levels in the deprecated BIT_PACKED encoding read | Sazanami `BitUnpackingMsb.Unpack` |
| DELTA_BINARY_PACKED read / written | `DeltaBinaryPacked.Decode` / `DeltaBinaryPackedEncoder.Encode` |
| DELTA_LENGTH_BYTE_ARRAY or DELTA_BYTE_ARRAY read | `DeltaByteArrays` (`Read` the length sections, then `WritePlain` as PLAIN, or `WriteValues` / `Starts` as values with starts and lengths) |
| DELTA_LENGTH_BYTE_ARRAY or DELTA_BYTE_ARRAY written | `DeltaByteArrayEncoder` (`EncodeLengths`, `EncodeIncremental`) |

## Reading

* **The hybrid** reads runs of one repeated value and bit-packed groups of 8 values, up to 32 bits wide. A last
  bit-packed run cut short holds what its bytes hold (some writers write only the bytes its values need); an RLE value
  wider than the bit width, or a run header cut short or beyond 64 bits, is a `ParquetFormatException`. `ReadAllBits` decodes
  bit-width-1 values from the start of the data into a bitmap in one pass and counts the ones (a flat column's
  definition levels as its validity).
* **DELTA_BINARY_PACKED**: blocks of a minimum delta, one bit width per miniblock and the miniblocks; arithmetic wraps
  and is done in 64 bits, so INT32 deltas wider than 32 bits (as DuckDB writes them) read as their writer meant. A
  header counting more values than the page holds reads the values wanted; one counting fewer is an error.
* **The delta byte arrays** are read section by section first (which sizes the output), every length and prefix checked
  against the page and the previous value, then written out: as PLAIN layout for the value readers that take it, or
  as values with starts and lengths for the string readers. A page starts afresh: its first value has no prefix.

## Writing

* **The hybrid** writes runs of 8 or more equal values as RLE runs (found 64 positions at a time with vector compares)
  and the rest as bit-packed groups of 8, the last padded with zeros; values are `byte` (levels) or `uint`.
* **DELTA_BINARY_PACKED** writes blocks of 128 values in four miniblocks of 32, as parquet-mr and Arrow write them;
  deltas wrap in the values' own width, so INT32 miniblocks are never wider than 32 bits.
* **DELTA_BYTE_ARRAY** finds each value's prefix shared with the one before 16 bytes at a time (Sazanami
  `AdjacentBytes`).

## The files

| File | What it holds |
|---|---|
| `RleBitPackedDecoder.cs` | `RleBitPackedDecoder` |
| `RleBitPackedEncoder.cs` | `RleBitPackedEncoder` |
| `DeltaBinaryPacked.cs` | `DeltaBinaryPacked` (reading) |
| `DeltaByteArrays.cs` | `DeltaByteArrays` (reading DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY) |
| `DeltaEncoders.cs` | `DeltaBinaryPackedEncoder`, `DeltaByteArrayEncoder` |
