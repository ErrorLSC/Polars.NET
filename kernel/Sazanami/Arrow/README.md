# Kaminari.Sazanami.Arrow

Sazanami's Arrow support, built on Apache.Arrow's array types but kept off the managed heap: columns are built in
native memory and handed to arrays without copying, kernels write their results into native memory of their own,
arrays cross the C data interface without reporting memory pressure to the GC, and the messages of the IPC formats are
decoded and encoded here. Look here before building, filtering, converting, exporting or encoding Arrow data of your own.

## The folders

| Folder | What it is for | Main types |
|---|---|---|
| [Builders](Builders/README.md) | Columns built in native memory and handed over without copying; constant columns; rows of many batches gathered into one; the allocator for Apache.Arrow builders | `NativeColumnBuilder` and its builders, `NativeStructBuilder`, `ConstantArrays`, `ArrowBatchAppender`, `PooledArrowAllocator` |
| [Compute](Compute/README.md) | Kernels over arrays and batches: filter, take, concatenate, type conversions, dictionary unification, sizes, row numbers | `ArrowFilter`, `ArrowTake`, `ArrowConcat`, `ArrowWidening` / `ArrowConversion`, `DictionaryUnifier`, `ArrowSizes`, `RowNumbers` |
| [Interop](Interop/README.md) | The Arrow C data interface: arrays and streams imported and exported without copying; one batch's native allocations turned into Apache.Arrow arrays | `ArrowCImport`, `ArrowCExport`, `ArrowCStreamReader`, `ArrowStreamExporter`, `NativeBatchExport` |
| [Ipc](Ipc/README.md) | The Arrow IPC stream and file formats: message framing, FlatBuffers metadata, record and dictionary batches decoded (and checked) and encoded (with compression) | `IpcFraming`, `IpcMetadata`, `IpcBatchDecoder`, `IpcMessageEncoder`, `IpcBatchEncoder` |
| [RowViews](RowViews/README.md) | Typed row-by-row reads of a record batch or struct array, with nested structs, lists and maps, without allocating per row | `ArrowRows`, `ArrowRow`, `ArrowList<T>`, `ArrowMap<TKey, TValue>` |
| [Spilling](Spilling/README.md) | Batches written to a temporary file to make room in memory, and read back whole or by columns | `SpillFile` |
| [TypeSystem](TypeSystem/README.md) | Arrow types compared and described, field ids in metadata, names matched ignoring case, .NET types mapped to Arrow types | `ArrowTypes`, `ArrowFieldIds`, `ArrowNames`, `ArrowTypeResolver` |

## Rules all of it follows

* **Arrow memory is native.** Buffers built here come from `NativeMemoryPool` and are freed when every array over
  them is disposed (or, as a safety net, collected). Results of builders and kernels own their memory; the caller
  disposes them.
* **No memory pressure reported to the GC.** Arrays cross the C data interface through `ArrowCImport` and
  `ArrowCExport`: Apache.Arrow's C importers and exporters are banned (`BannedSymbols.txt`). Every Apache.Arrow builder
  is built with `Build(PooledArrowAllocator.Instance)`, never the default allocator.
* **Shared, not copied, where the memory allows.** Kernels share the parts of their input that do not change (long
  view values, dictionaries) when the input's memory is a native batch's, so a result may keep its input's memory
  until it is disposed.
