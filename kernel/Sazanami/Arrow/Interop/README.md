# Kaminari.Sazanami.Arrow.Interop

Arrow arrays handed across without copying: the Arrow C data interface (arrays, record batches and streams to and from
the engine or any other producer and consumer), and the batch export that turns buffers built in native memory into
Apache.Arrow arrays. Look here before writing an importer, an exporter or a release callback of your own, and never
use Apache.Arrow's: `CArrowArrayImporter`, `CArrowArrayExporter` and their stream versions report native memory to the
GC as memory pressure and are banned (`BannedSymbols.txt`, `AGENTS.md`).

## Which one to use

| You need | Use |
|---|---|
| An array or a record batch from the C data interface, over the producer's memory | `ArrowCImport` (`ImportArray`, `ImportRecordBatch`) |
| An array or schema struct you own and will not import, released | `ArrowCImport.Release` |
| A C stream read batch by batch, or handed on to another consumer | `ArrowCStreamReader` (`ReadNextRecordBatchAsync`, `SchemaImporter`, `MoveTo`) |
| An array, or a record batch (all its columns or some, in a given order), exported through the C data interface | `ArrowCExport` (`ExportArray`, `ExportRecordBatch`) |
| A sequence of record batches exported as a C stream | `ArrowStreamExporter` (`Export`, `SchemaExported`, `SelectByName`) |
| Buffers built in native memory turned into Apache.Arrow arrays (builders, compute kernels) | `NativeBatchExport` (`Allocate`, `Own`, `NewArray`, `Import` / `ImportArray`, `FreeAll`) |
| A buffer of another natively held batch put into a new one without copying | `NativeBatchExport.TryShare` |
| One pool block that several arrays point into | `SharedBlock` (`Share`) |
| The addresses of an array's buffers while it is held (native memory as it is, managed memory pinned) | `Pins` (`Pin`, `ViewData`; `TryNative`: the address of native memory alone, which needs no holding) |
| The native memory behind arrays' buffers, freed with the last of them | `NativeMemoryOwner`; one buffer's view of it is `NativeBufferMemory` |
| The C structs themselves | `NativeCArray` (`ArrowArray`), `NativeCSchema` (`ArrowSchema`), `CArrowArrayStream` (`ArrowArrayStream`) |

`ArrowCStreamReader` and `ArrowStreamExporter` carry schemas through Apache.Arrow's `CArrowSchemaImporter` /
`CArrowSchemaExporter`, which are not banned.

## Importing

* **Import moves the array** (the interface's move semantics): the producer's struct is left released, and the import
  owns the array from then on.
* **The arrays are Apache.Arrow arrays over the producer's memory**, not copied. The producer's release callback runs
  once every buffer over that memory is disposed (or, as a safety net, when the arrays are collected): dispose the
  batches you import.
* **Buffer lengths come from the type's layout**, which the interface does not carry. An array without its type's
  layout (buffer or child counts, length, offset; a record batch with an offset) throws `InvalidDataException`; a type
  it cannot import throws `NotSupportedException`. A failed import lets the array go at once.
* Extension types are imported as their storage, under the extension type.
* `Release` releases a struct the caller owns and gives up on (the struct itself is not freed).

`ArrowCStreamReader` takes a C stream (moved in, the source left released):

* `Schema` is read on first use through Apache.Arrow's schema importer, or through `SchemaImporter` when set (one that
  knows types Apache.Arrow lacks, such as the engine's 128-bit integers).
* `ReadNextRecordBatchAsync` imports each batch with `ArrowCImport`; null marks the end. A failing stream throws
  `IOException` with the stream's last error.
* `MoveTo` hands the stream on to another consumer from where the reader is; the reader has nothing left to read.
* Disposing releases the stream (a finalizer does as a fallback). Not thread-safe.

## Exporting

* **One export is one native block** (every child struct, buffer pointer list and view size list in it) and one
  managed holder of what keeps the memory: a reference on the `NativeMemoryOwner` of buffers over native memory (built
  or imported here); any other buffer is retained and pinned.
* **The source arrays may be disposed as soon as the export returns.**
* **Every array of the export has its own release**, as the interface asks (a consumer may move children out and
  release them later); a release releases its children not moved out, and the last array released lets the whole
  export go.
* The destination struct is the caller's; the consumer releases it. Empty buffers go out as null pointers; view arrays
  get the variadic buffer sizes the interface wants last.

`ArrowStreamExporter(enumerator, schema)` serves a C stream (`Export` fills a `CArrowArrayStream`):

* The consumer pulls batches; each is exported with `ArrowCExport` and disposed (the export keeps what it needs).
* `SchemaExported` is called with the schema and the C schema just exported, before the consumer gets it (to put in a
  consumer's own type names). `SelectByName` exports each batch with the schema's columns only, found by name.
* An exception becomes a failing status, its message given by the stream's `get_last_error`.
* The stream's release disposes the exporter and its enumerator.

## Building batches in native memory

`NativeBatchExport` collects every native allocation of one batch and turns the batch into Apache.Arrow arrays over
that memory:

* **Buffers** come from `Allocate` (zeroed) or `AllocateUninitialized`, or are taken over with `Own` (a block detached
  from a `NativeGrowBuffer`; `Ptr` does both).
* **`NewArray`** describes an array (length, null count, buffers, children, dictionary) as a `NativeCArray` in scratch
  memory that goes once the batch is imported. A null buffer pointer is an absent buffer.
* **`Import(root, schema)`** (a struct array of the columns) or **`ImportArray(array, type)`** makes the arrays; from
  then on the allocations belong to them, freed once every buffer is disposed (a finalizer as the safety net).
* **`FreeAll`** frees what was collected when the batch is abandoned before import.
* **`TryShare`** puts a buffer of another batch into this one without copying when it lies over a `NativeMemoryOwner`'s
  memory (built here or imported by `ArrowCImport`); it returns false for any other buffer, which must be copied.
  `Hold` keeps an intermediate array alive until the import, then disposes it.

```csharp
var export = new NativeBatchExport();
try
{
    var values = (long*)export.AllocateUninitialized(rows * sizeof(long));
    // ... write the rows' values ...
    NativeCArray* column = export.NewArray(rows, 0, [0, (nint)values], []);
    return export.Import(export.NewArray(rows, 0, [], [(nint)column]), schema);
}
catch
{
    export.FreeAll();
    throw;
}
```

## Native memory owners

`NativeMemoryOwner` counts references: one per buffer over its memory (`NativeBufferMemory`), one per pin, and one for
the import until it calls `Sealed()`. The memory goes when the last is released, or by a finalizer when the arrays are
dropped undisposed. A pin (taken when a buffer is handed to another library) keeps the memory too, so a batch may be
disposed as soon as it is exported. Its kinds: `NativeBatchMemory` (a `NativeBatchExport` batch), an imported C array,
`SharedBlock`, and in `../Ipc` `IpcBodyMemory` (a message body) and `IpcZeros` (zero bytes that live for the process).
