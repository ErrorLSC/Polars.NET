# Kaminari.Sazanami.Encodings

Value encodings that more than one file format uses: bit packing, varints, byte stream split, Protocol Buffers,
dictionaries and Z85 text. Look here before writing a packer, a varint or a hash table of your own.

## Which one to use

| You need | Use |
|---|---|
| Values of 0–32 bits packed least significant bit first (Parquet's hybrid encoding, Arrow bitmaps) | `BitPacker` / `BitUnpacking` (`BitUnpack` is its fast path, whole groups of 8) |
| Values of 1–64 bits packed most significant bit first (ORC's run-length encodings) | `BitPackingMsb` / `BitUnpackingMsb` |
| A kernel generated per bit width (constant shifts and offsets) | `BitWidths` (widths 1–64 as types) |
| Base-128 varints, zigzag (Protocol Buffers, ORC, Avro, Parquet's Thrift and encodings) | `Varint` (`Read` / `Read128`: the value and the position after it, `EndsInside` to tell a cut-short varint from an overlong one, `Write`, `ZigZag`, `ToZigZag`) |
| Parquet's `BYTE_STREAM_SPLIT` | `ByteStreamSplit` |
| The Protocol Buffers wire format | `ProtobufReader` (a `ref struct` over a span) / `ProtobufWriter` (into a `NativeBufferWriter`) |
| Distinct values in order of first appearance, with the index of each (dictionary encoding) | `FixedValueDictionary<T>` (fixed-width values) / `ByteArrayDictionary` (byte strings) |
| A fast non-cryptographic hash of bytes | `ByteHash` (`Of`, `Mix`) |
| Z85 text (ZeroMQ's base-85: 4 bytes as 5 characters; Delta's inline deletion vectors and their file ids) | `Z85` (`Encode`, `Decode`, `DecodedLength`) |

## Varints

`Varint.Read(data, position)` returns the value with the position after it (-1 when the varint is cut short, overlong
or overflows), instead of taking the position by reference: a position passed by `ref` to the call that decodes the
longer varints keeps the caller's position in memory for the whole caller, and Avro reads through that shape were
11–12 % slower (inside one assembly as much as across two). Keep the shape when adding a reader of this kind.
`Write` stores up to 8 bytes at once when the destination has 8: give it only the room the varint may take when bytes
after it are already written (`ProtobufWriter.End`).

## Dictionaries

`FixedValueDictionary<T>` and `ByteArrayDictionary` keep their values, offsets, hashes and table in native memory
(`NativeArray<T>`), so a dictionary costs the managed heap one object and its arrays' shells:

* **`GetOrAdd(value)`** gives a value's index, adding it at the end when new; `ByteArrayDictionary.IndexOf` only looks.
* Values are equal when their bytes are: two NaNs of different payloads, or -0 and +0, are distinct.
* **`Clear()`** empties it and keeps its memory for the next values.
* **`Trim()`** empties it and gives its memory back but the small table a new one starts with (a writer kept open
  between row groups).
* **`Dispose()`** gives all of its memory back. **`Clear()` after it readies the dictionary again**, its memory taken
  anew as it fills: an object reused (a Parquet page's values taken again for a later page) rather than made again.
* `ScratchBytes` is the native memory it holds, for writers that count what they keep.
