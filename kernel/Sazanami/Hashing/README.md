# Kaminari.Sazanami.Hashing

Hashes that other systems define, computed bit for bit as they do: what a file or table format stores or compares
(buckets, bloom filters) must match the writers that made it. Look here before writing a format's hash function of your
own.

## Which one to use

| You need | Use |
|---|---|
| MurmurHash3 x86 32-bit (`MurmurHash3_x86_32`): Iceberg's bucket transform, Hive and Spark buckets, Guava's `murmur3_32` | `Murmur3.Hash32` (bytes, or a `long`'s 8 little-endian bytes) |
| Hive's and ORC's 64-bit MurmurHash3 (`Murmur3.hash64`; ORC's bloom filters) | `Murmur3.Hash64` (`HiveSeed` by default) |
| A fast hash of bytes that only this process reads (hash tables) | `ByteHash` (`Kaminari.Sazanami.Encodings`) |
| The LZ4 frame's XXH32 over data appended piece by piece | `XxHash32Stream` (`Kaminari.Sazanami.Compression`) |

## Murmur3

* **`Hash32(data, seed)`** is the x86 32-bit variant (seed 0 by default), returned as `int`. `Hash32(long, seed)` hashes
  the value's 8 little-endian bytes.
* **`Hash64(data, seed)`** is Hive's 64-bit hash: the x64 variant's mixing of 8-byte little-endian blocks into one
  64-bit state, not half of `MurmurHash3_x64_128`. Its default seed is `HiveSeed`.
* Pure functions over spans: no state, no allocation, safe from any thread.
