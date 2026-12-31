# Kaminari.Sazanami.Arrow.Builders

Arrow columns built directly in native memory (`NativeMemoryPool`) and handed to Apache.Arrow arrays without copying:
the builders the kernel's readers and decoders fill, constant columns, rows of many batches gathered into one,
and the allocator Apache.Arrow's own builders must use. Look here before writing a column builder, a growable buffer,
a validity bitmap or a constant column of your own, and before calling an Apache.Arrow builder's `Build()`.

## Which one to use

| You need | Use |
|---|---|
| A builder for an Arrow type (any layout the kernel produces, nested ones with their children) | `NativeColumnBuilder.Create(type)`, cast to the builder below |
| Fixed-width values (integers, floats, decimals, dates, times, timestamps, durations, intervals) | `NativeFixedWidthBuilder<T>` (`Append`, `AppendSlots`, `AppendUninitializedSlots`, `AppendNulls`, `AppendRaw`, `AppendRows`) |
| Slots of Decimal256 and month-day-nanosecond intervals | `NativeFixedWidthBuilder<Int256Bits>` / `NativeFixedWidthBuilder<MonthDayNanos>` |
| Booleans | `NativeBooleanBuilder` (`Append`, `AppendValues`: a byte per value, `AppendBits`: bits of a bitmap) |
| The null type | `NativeNullBuilder` |
| Fixed-size binaries | `NativeFixedSizeBinaryBuilder` (`Append`, `AppendSlots`) |
| Strings or binaries with 32-bit offsets | `NativeBinaryBuilder` (`Append`, `AppendUtf8`, `AppendValues`, `AppendNulls`) |
| Strings or binaries with 64-bit offsets | `NativeLargeBinaryBuilder` (`Append`, `AppendUtf8`) |
| Strings or binaries as views | `NativeBinaryViewBuilder` (`Append`, `AppendUtf8`, `AppendValues`, `AppendViews`, `AddBuffer`, `AddShared`, `View`, `AppendViewSlots`) |
| A value written in place by a decoder, whatever the string layout | `IBytesBuilder` (`BeginValue`, `EndValue`, `CancelValue`) |
| Dictionary-encoded strings or binaries | `NativeDictionaryBuilder` (`Symbols` or `Entries`; `Append`, `AppendSlots`, `AppendIndices`) |
| Lists and maps / large lists / fixed-size lists | `NativeListBuilder` (`EndList`, `AppendLists`) / `NativeLargeListBuilder` / `NativeFixedSizeListBuilder` (`AppendSlots`) |
| Structs, and a whole record batch | `NativeStructBuilder` (`Children`, `EndStruct`, `EndStructs`, `ExportBatch`) |
| A growable, 64-byte aligned native buffer handed over without copying | `NativeGrowBuffer` (`Append`, `Reserve`, `EnsureAdditional`, `Detach`) |
| A column holding one value on every row (a file's path, a partition's value) | `ConstantArrays` (`String`, `Of`, `Repeat`) |
| Small runs of rows of many batches gathered into batches of a useful size | `ArrowBatchAppender` (`TryAppend`, `Take`) |
| Batches to be kept in memory: small ones put together, those that hold far more memory than their rows need copied | `BatchCollector` (`Add`, `Take`) |
| The allocator for an Apache.Arrow builder's `Build` | `PooledArrowAllocator.Instance` (`Adopt`: a pool block filled already) |

## Column builders

`NativeColumnBuilder` is the base of every builder: one Arrow column of one batch at a time.

* **`Create(type)`** makes the builder of a type, children included (a list's `Values`, a struct's `Children`). A type
  it has no builder for throws `NotSupportedException`.
* **Nulls.** The validity bitmap is made only when the first null arrives: an all-valid column carries none.
  `AppendNull()` appends a null slot; `AppendDefault()` a valid placeholder (zero, empty), for the non-nullable children
  of a null parent. A struct's `AppendNull()` gives each child a null when the field is nullable, else a default.
* **Masks.** Methods that take a mask append one slot per mask byte, null where the byte is zero. Where the slot
  count is given apart from the mask, an empty mask marks them all valid. Those taking a `Kernels.SlotMask` also take
  the bits of a validity bitmap as they come.
* **`Reserve(slots, dataBytes)`** grows the buffers once for the slots (and value bytes) expected in this batch.
* **Nested values.** A list's items go to `Values` first, then `EndList()` closes the list (or `AppendLists(lengths)`
  closes many). A struct's children each get their value, then `EndStruct()` marks the slot.
* **`AppendRows(source, rows, count)`** copies rows of an array of the builder's type; it returns false (nothing
  appended) for builders that do not take rows from arrays, and the caller appends them itself.

### Export and ownership

* **`ExportArray()`** (one column) and **`NativeStructBuilder.ExportBatch(schema)`** (a record batch, the struct as its
  root) hand the buffers to Apache.Arrow arrays without copying. The memory is freed when the array and every array
  sliced from it are disposed. The builder is left empty, ready for the next batch, and keeps its size hints.
* `Export(NativeBatchExport)` is the step under both: it detaches the buffers into one batch's export
  (`Interop/NativeArrayExport.cs`).
* **`Dispose()`** frees what is appended and not exported; a parent builder disposes its children. A finalizer frees
  them as a safety net.

```csharp
Schema schema = new([new Field("name", StringType.Default, true), new Field("size", Int64Type.Default, true)], null);
using var root = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
var names = (NativeBinaryBuilder)root.Children[0];
var sizes = (NativeFixedWidthBuilder<long>)root.Children[1];
foreach (var (name, size) in files)
{
    names.AppendUtf8(name);
    sizes.Append(size);
    root.EndStruct();
}
RecordBatch batch = root.ExportBatch(schema); // owns its memory: the caller disposes it
```

### Layout rules

* **Views.** Values of up to `NativeBinaryViewBuilder.MaxInline` bytes are stored inline in the view; longer ones go to
  a data buffer of the batch (a new one before an offset would pass 2 GB). `AddBuffer` copies bytes into a data buffer
  of the batch, `AddShared` makes a `SharedBlock`, or memory any `NativeMemoryOwner` holds, one without copying (the batch
  keeps the owner); views into them are
  made by `View(value, buffer, offset)` and written with `AppendViewSlots`. `AppendViews` takes views over other
  data buffers as they are, checked, and shares or copies the long values. `WritesPastCaches` makes `AppendValues`
  write views and long values in blocks stored non-temporally: it pays only when memory bandwidth is the limit.
* **Dictionaries** have Int32 or UInt32 indices over Utf8, Binary or view values. The dictionary is either fixed
  (`Symbols`, written again with every batch) or built per batch in `Entries` (exported with the batch, then emptied;
  Utf8 or Binary values only).
* **Lists** with 32-bit offsets throw `InvalidOperationException` past `int.MaxValue` items in one batch.

## ConstantArrays

* **`String(value, length, view)`**: in the view layout every view points at one copy of the bytes.
* **`Of(ArrowScalar, length)`**: nulls of any type; booleans, fixed-width values, strings and binaries of any layout,
  structs (their fields repeated) and dictionaries (every index 0). Other types that are not null throw
  `NotSupportedException`.
* **`Repeat(source, index, length)`**: the value at one row of a flat array, repeated.

Each returns an array over native memory of its own.

## ArrowBatchAppender

* **`TryAppend(batch, start, count)`** copies a range of rows; the input may be disposed once it returns. It returns
  false, appending nothing, when the rows cannot join those appended (a dictionary other than theirs, or more bytes than
  a buffer takes): `Take()` first, then append again.
* **`Take()`** returns the rows appended as a batch over memory of its own and starts empty again.
* **`Supports(schema)`** tells whether every column is of a type it takes: flat values, structs, lists, large lists,
  maps, fixed-size lists and dictionaries; not unions, run-end encoded arrays or list views.
* `Rows` and `Bytes` size what is held; `Dispose()` frees it.

## PooledArrowAllocator

Apache.Arrow's default allocator reports every allocation to the GC as memory pressure, which forces full collections.
Every Apache.Arrow builder is built with **`Build(PooledArrowAllocator.Instance)`** (`ArrowBuffer.Builder<T>` too); no
analyzer catches the default one. Its blocks are zeroed, 64-byte aligned blocks of `NativeMemoryPool`, freed when the
buffer is disposed (or, as a safety net, collected).
