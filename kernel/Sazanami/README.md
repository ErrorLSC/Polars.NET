# Kaminari.Sazanami

The kernel's shared infrastructure: native memory, threading, Arrow, encodings, codecs, text and the compute kernels
that more than one module needs. The file formats and the lakehouse (`Seseragi.Files`, `Seseragi.Lakehouse`), the
query IR (`Samidare`) and the engine binding (`Polars.NET.Core`) all build on it; it depends on none of them.

## Rules

* **Reusable code lives here**, not in the module that first needs it: buffers, builders, codecs, encodings, hashes and
  kernels that another module can use. Before writing a small utility (a formatter, a parser, an encoding, a hash, a
  bit trick), search this folder by what it does, not only by the name you would give it; a copy that lives in a module
  moves here instead of being written again.
* **Data stays off the managed heap.** Buffers come from `Buffers/NativeMemoryPool`; Arrow arrays are built in native
  memory and cross the C data interface through `Arrow/Interop` (Apache.Arrow's own importer and exporter are banned).
* **Portable SIMD only**: `Vector128<T>`, `Vector256<T>`, `Vector<T>` and the span helpers, one code path for x64 and
  arm64, never platform intrinsics.
* **No native dependencies**: every codec and kernel is managed code.
* **The thread pool is help, never a dependency**: work a blocking caller waits for goes through
  `Concurrency/WorkGroup`.
* Namespaces follow folders: `Kaminari.Sazanami.<Folder>`.
* **The source generator of `[FrameRow]`** is a project of its own, [Sazanami.Generators](../Sazanami.Generators), packed
  into this package: the compiler loads it in every project that uses a package built on this one. Its analyzer
  (`KFR003`, in projects built for Native AOT) looks at the type parameters marked `[RowType]`: mark that of every new
  public API that reads or writes rows of a type. The quick fix is in [Sazanami.CodeFixes](../Sazanami.CodeFixes),
  apart because the command-line compiler lacks the editor's assemblies it needs.

## The folders

Each folder's README says what it holds, which type to use for what, and the rules its callers must know.

### Memory and threads

| Folder | What it holds |
|---|---|
| [Buffers](Buffers/README.md) | Native memory: the pool, growable arrays, byte buffers, buffer writers, streams, mapped files, the memory ledger |
| [Concurrency](Concurrency/README.md) | Work run side by side without depending on the thread pool: work groups, budgets, ordered windows, dual-mode helpers |
| [Platform](Platform/README.md) | What the machine offers: physical cores |

### Arrow and .NET data

| Folder | What it holds |
|---|---|
| [Arrow](Arrow/README.md) | Columns built in native memory, kernels over arrays (filter, take, concatenate, conversions), the C data interface, the IPC codec, row views, type comparison and mapping |
| [Data](Data/README.md) | .NET objects and Arrow, both ways: typed rows into batches and back, database readers, managed UDFs |
| [Marshalling](Marshalling/README.md) | .NET arrays into the buffers the engine takes: nullable values, booleans, decimals, temporal values, strings, row transposers |
| [TensorInterop](TensorInterop/README.md) | Arrow arrays seen as tensors, and tensors as Arrow arrays |
| [Display](Display/README.md) | Text safe for a terminal, HTML for LINQPad |

### Encodings, formats and text

| Folder | What it holds |
|---|---|
| [Encodings](Encodings/README.md) | Bit packing, varints, byte stream split, Protocol Buffers, dictionaries |
| [Compression](Compression/README.md) | LZ4, Zstandard, Snappy, LZO and DEFLATE over spans |
| [Text](Text/README.md) | Encodings into and out of UTF-8, CSV record starts, numbers and temporal values as text, instants as units since the epoch (floored), value inference, XML in memory |
| [Json](Json/README.md) | A token reader over UTF-8 in a span, documents read by field name, top-level arrays cut for parallel reads |
| [Variants](Variants/README.md) | The Parquet Variant encoding: read, built, rendered as JSON and parsed, shredded and put back, looked up by path |
| [Geo](Geo/README.md) | Well-known binary geometries, their bounds, GeoArrow metadata and CRS |
| [Hashing](Hashing/README.md) | Hashes other systems define (Murmur3 as Iceberg, Hive, Spark and ORC compute it) |
| [Crypto](Crypto/README.md) | AES in counter mode |
| [Identifiers](Identifiers/README.md) | UUID version 7 |

### Rows, predicates and order

| Folder | What it holds |
|---|---|
| [Kernels](Kernels/README.md) | Small loops shared by readers and writers: bit ranges, null expansion and compaction, min / max, adjacent strings |
| [Blocks](Blocks/README.md) | Columns of a few thousand rows as structs over native memory: read from Arrow batches, moved, compacted, gathered into batches |
| [Expressions](Expressions/README.md) | Arithmetic and casts over Arrow columns, compiled once and evaluated per batch |
| [Filters](Filters/README.md) | Row predicates in three-valued logic into row masks, comparison kernels, Parquet's and ORC's Bloom filters |
| [Rows](Rows/README.md) | Sets of row numbers as sorted ranges |
| [Bitmaps](Bitmaps/README.md) | Roaring bitmaps of row numbers (deletion vectors) |
| [Grouping](Grouping/README.md) | Distinct keys of key columns numbered across batches, and probes against them |
| [Windowing](Windowing/README.md) | Values of rows worked out over the rows of their partition: running and whole aggregates, ranks, shifts |
| [Joining](Joining/README.md) | The hash table of an equality join: the rows of one side by their key |
| [Ordering](Ordering/README.md) | The order of Arrow values: sort checks, order-preserving images, range boundaries, clustering keys, counting sorts |
| [Curves](Curves/README.md) | Z-order and Hilbert keys over k dimensions |

### Network

| Folder | What it holds |
|---|---|
| [Network](Network/README.md) | HTTP with retries, answers read into native memory, a gate bounding the requests in flight |
