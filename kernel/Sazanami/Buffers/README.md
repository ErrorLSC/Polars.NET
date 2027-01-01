# Kaminari.Sazanami.Buffers

Native memory for data: the pool every buffer of the kernel comes from, and the arrays, byte buffers, buffer writers,
streams and views built on it. Data buffers (Arrow columns, pages, upload parts, scratch) live here, off the managed
heap (`AGENTS.md`). Look here before writing a `byte[]` buffer, an `ArrayPool` rental, a growable array or a buffer
writer of your own.

## Which one to use

| You need | Use |
|---|---|
| A block of native memory, reused rather than mapped afresh | `NativeMemoryPool` (`Alloc` / `Free`, `UsableSize`) |
| A growable array of unmanaged values (values, levels, indices, hash tables an encoder fills and refills) | `NativeArray<T>` (`Grow`, `Reserve`, `At`) |
| The same as a struct, for objects made often that hold many buffers | `NativeScratch<T>` |
| A growable byte buffer handed out as `Memory<byte>` (file blocks, decompression output) | `NativeByteBuffer` (`EnsureCapacity`; `Detach` to hand the memory over) |
| An `IBufferWriter<byte>` (encoders, pages, an HTTP body read whole) | `NativeBufferWriter` |
| Text written piece by piece into one, in spans filled in place | `TextOut` (`Room`, `Advance`, `Bytes`, `Format`, `Back`, `Commit`) |
| An `IBufferWriter<byte>` that writes a large output to a stream through a small window (`Utf8JsonWriter`) | `NativeStreamWriter` (`Flush`) |
| A write-only `Stream` that appends to a native buffer | `NativeByteBufferStream` |
| A read-only `Stream` over memory wherever it lives | `ReadOnlyMemoryStream` |
| A few scratch buffers kept between units of work, shared by threads | `NativeBufferPool` (`Rent` / `Return`) |
| `Memory<byte>` over native bytes another owner keeps | `PointerMemory` (`Of`) |
| Bytes of a file held from an offset (its end, read on opening), copied out by several threads, released once | `HeldBytes` (`Holds`, `TryCopy`) |
| The address of a memory manager's bytes, without pinning | `INativeMemory` (`Pointer`) |
| A file mapped read-only, its ranges as memory without copying | `MappedFile` (`Open`, `TryAcquire` / `Release`, `Range`, `At`) |
| The bytes of a `MemoryStream`, read in place | `MemoryStreams.TryGetBytes` |
| Many small byte values that live as long as the objects holding them | `ByteArena` (`GetSpan` / `Take`, `Add`) |
| A large output written once, past the caches | `NonTemporal` (`Copy`, `Gather`) |
| Whole pages from the operating system | `OsPages` (the pool's large blocks) |
| How much native memory the process's data holds; an engine that hears it move | `NativeMemoryLedger` (`Bytes`, `Peak`, `SafePoint`, `Listener`) / `INativeMemoryListener` |
| Arrow columns built in native memory | `NativeColumnBuilder` and `PooledArrowAllocator` (`Kaminari.Sazanami.Arrow.Builders`) |
| A check that tests released every buffer | `NativeLeakTracking` |
| Blocks that fault on an over-read (fuzzing) | `GuardedMemory` |

## Rules every native buffer follows

`NativeArray<T>`, `NativeScratch<T>`, `NativeByteBuffer` and `NativeBufferWriter` share these:

* **The owner frees it.** `Dispose` (or `Release`) gives the memory back, and nothing else does: there is no finalizer,
  since spans taken from a buffer do not keep it reachable and a finalizer could free memory a span still reads.
* **Spans and memory taken from it are invalid** once it grows or is disposed. Take them again after growing.
* **Nothing is zeroed**, neither at first nor when it grows. Whoever relies on zeros clears them (the arrays'
  `Clear()`).
* **Not thread-safe**: one thread at a time. The pools (`NativeMemoryPool`, `NativeBufferPool`) are safe to share.

## NativeMemoryPool

The process's native memory for large buffers. Blocks freed here are kept and handed out again instead of going back to
the system allocator, which maps fresh pages (each faulting on first touch) for large sizes.

* **`Alloc(bytes)`** gives a block of at least that many bytes, 64-byte aligned (`Alignment`), contents undefined;
  `UsableSize(pointer)` tells what it holds. **`Free(pointer)`** frees any block from `Alloc`, wherever it ends up:
  every block starts with a header holding its size class. Null is ignored.
* Blocks of 64 KiB to 1 GiB are kept by size class (four per doubling); a request takes a kept block of its class,
  else of one of the next two. Smaller and larger blocks go straight to the system allocator. Where the system gives
  pages (`OsPages.Supported`), blocks of pooled sizes and larger are pages of their own, so memory given back leaves
  the process.
* **The bytes kept follow the bytes in use**: at most `RetainCap` (the most in use lately, at least `RetainFloor`, never
  beyond `RetainLimit`). A timer, running only while blocks are kept, frees the blocks that stayed unused through a
  whole tick. `Trim()` gives every kept block back at once.
* **`POLARS_NET_POOL_RETAIN`** (`RetainVariable`) sets `RetainLimit`: a size (`512MiB`, `2GiB`, `0` to keep nothing)
  or a share of the memory the process may use (`10%`). By default, and where a setting cannot be read, it is a quarter of that memory.
* Safe from any thread, finalizers included.
* Test hooks: `Poison` hands blocks out filled with 0xCC (code reading memory it never wrote fails instead of passing by
  luck); `TimerEnabled` off and `Tick()` drive the release by hand; `RetainedBytes` and `LiveBytes`.

## NativeArray<T> and NativeScratch<T>

Growable arrays of unmanaged values in pool memory. They hold no length of their own: the owner counts what it wrote.

* **`Grow(size, keep)`** grows to at least `size` values (doubling at least), keeping the first `keep`.
  **`Reserve(size)`** makes room keeping nothing (the old memory is freed first). Neither does anything when the
  capacity is enough already. `Capacity` may be more than asked: the pool's block sizes round up.
* The indexer is checked against the capacity, as an array's is; **`At(index)`** is checked only in Debug builds, for
  per-value hot paths that made room just before.
* `Span`, `AsSpan(start)`, `AsSpan(start, length)` cover the capacity. `Clear()` zeroes all of it.
* **`Dispose()`** returns the memory; it is safe to repeat, and the array may grow again after.
* **`NativeScratch<T>` is a mutable struct**: for objects made often that hold many buffers (a reader per column chunk),
  where an object per buffer would be a managed allocation of its own each time. Keep it in a field that is not
  `readonly`, use it in place and pass it by `ref`. Never copy it (a copy shares the memory: both disposed free it
  twice), and never hold it in a `using` or `readonly` variable (calls would grow a hidden copy). The default value is
  empty.

## NativeByteBuffer

A growable byte buffer that is a `MemoryManager<byte>` (so it hands out `Memory<byte>` for stream I/O) and an
`INativeMemory`: `Span`, `Memory`, `Pointer`, `Capacity`.

* **`pooled: true`** takes its memory from `NativeMemoryPool`: scratch reused across readers. The default,
  `pooled: false`, takes it from `NativeMemory.Alloc`.
* **`EnsureCapacity(size)`** grows to at least `size` bytes (doubling at least), keeping the contents; a buffer cannot
  exceed 2 GB.
* **`Detach()`** hands the allocation to the caller, who frees it with `NativeMemory.Free`, and leaves the buffer empty:
  for memory given to another owner. A pooled buffer cannot be detached.
* **`Release()`** (or `Dispose`) frees the memory. **`Empty()`** frees it and leaves the buffer usable, allocating again
  at the next `EnsureCapacity`: only for buffers that hand no memory out.

## NativeBufferWriter

An `IBufferWriter<byte>` in pool memory, shaped like `ArrayBufferWriter<byte>`: `GetSpan` / `GetMemory`, `Advance`,
`WrittenCount`, `WrittenSpan`, `WrittenMemory`. The memory is taken at the first write.

* **`Written`** gives the bytes written to change in place (a length filled in after the bytes it counts);
  **`Unwrite(count)`** takes back the last bytes; **`Reserve(bytes)`** makes room ahead; **`WriteUtf8(text)`** appends
  text as UTF-8.
* **`ReadFrom(stream)` / `ReadFromAsync`** append what a stream holds up to its end.
* **`OpenRead()`** is a read-only stream over the bytes written, in place: valid while nothing more is written and the
  writer is not disposed.
* **`ResetWrittenCount()`** forgets what was written and keeps the memory. **`Trim()`** returns the memory and keeps
  the writer, for scratch whose bytes are never handed out. **`Dispose()`** returns the memory; the writer may be
  written to again after.

## Streams and views

* **`NativeStreamWriter(stream, flushAt)`** holds up to `flushAt` bytes, then writes them to the stream. `Flush()`
  writes the rest; `Dispose()` frees the buffer **without** flushing. `BytesWritten` counts everything written.
* **`NativeByteBufferStream(buffer)`** is a write-only, non-seekable stream that appends to a `NativeByteBuffer`
  (`Buffer`), growing it; `Length` is the bytes written. The caller owns the buffer.
* **`ReadOnlyMemoryStream(memory)`** is a read-only, forward-only stream over any `ReadOnlyMemory<byte>`, for APIs that
  take a `Stream` (a decompressor's source); the memory must outlive the stream.
* **`PointerMemory.Of(pointer, length)`** is `Memory<byte>` over bytes another owner keeps (a mapping): valid only while
  that owner keeps them; disposing the manager frees nothing.
* **`INativeMemory`** marks a memory manager whose native memory never moves (`NativeByteBuffer`, `PointerMemory`,
  `GuardedMemory.Block`, the Arrow buffers of `PooledArrowAllocator`): a writer reading a batch's buffers gets the
  manager with `MemoryMarshal.TryGetMemoryManager` and takes `Pointer` without pinning, while the batch is held.
* **`MappedFile.Open(file)`** maps a file read-only (null when it is empty). The owner holds the mapping once; every
  other user calls `TryAcquire()` before reading ranges and `Release()` after, and the last release unmaps it.
  `Range(offset, length)` is `ReadOnlyMemory<byte>` (up to 2 GiB a range), `At(offset, length)` a pointer. Map only
  files that do not change while being read: touching pages another process truncated away ends the process.
* **`MemoryStreams.TryGetBytes(stream, out bytes)`** gives a `MemoryStream`'s bytes in place: its visible buffer, or the
  private buffer of a plain `MemoryStream` made over an array (through `UnsafeAccessor`, no reflection). Only for
  reading; false for subclasses.

## NativeBufferPool

`NativeBufferPool(capacity)` keeps up to `capacity` pooled `NativeByteBuffer`s between units of work (fetched file
ranges, decompressed blocks), so each unit does not allocate and touch fresh memory. Safe from several threads.

* **`Rent(bytes)`** gives the smallest kept buffer that fits, else one grown to fit (contents undefined).
* **`Return(buffer)`** keeps it, or releases it when the pool is full or disposed.
* **`Dispose()`** releases the buffers kept; buffers out at the time are released when they come back.

## NativeMemoryLedger

How much native memory the process's data holds: every block of `NativeMemoryPool` handed out and not freed yet,
whatever its size. Blocks the pool keeps unused are not counted, nor is memory taken outside the pool (an unpooled
`NativeByteBuffer`).

* `Bytes` is the count now, `Peak` the most at once (`ResetPeak()` starts it over).
* **`Listener`** (an `INativeMemoryListener`) is set once, at startup, by an engine that budgets memory (spilling to make
  room). It is told only of moves of `Granularity` or more from what it last said it accounts for.
* **`Rose`** is heard only at safe points: callers call **`SafePoint()`** before data is handed to an engine and before
  more is taken from one. The listener may block there while room is made.
* **`Fell`** is heard wherever memory is freed (any thread, finalizers and release callbacks included): the listener
  must not block there.

## ByteArena

Many small byte values kept as slices of shared chunks: no array, string or object per value.
Write a value into **`GetSpan(maxBytes)`**, then **`Take(written)`** it; **`Add(bytes)`** copies one in.

* The chunks are **managed arrays on purpose**: a value lives as long as the managed object holding its slice, which
  only the collector knows, and arrays of bytes hold no references, so keeping them costs it next to nothing. A chunk
  lives while any slice of it does.
* Chunks start small and double up to the largest size; a value larger than a quarter of the largest chunk gets an
  array of its own.
* Not thread-safe: one arena per writer.

## NonTemporal

Writes to large output buffers with non-temporal stores (portable vector APIs), which skip the read a normal store to
an uncached line makes first. Only for outputs larger than the caches that no one reads right away.

* **`Copy(source, destination)`**: the two must not overlap.
* **`Gather(dictionary, indices, destination)`** writes `dictionary[indices[i]]` for 4-, 8- or 16-byte values; the
  caller checks the indices first.
* A full fence ends each call, so other threads see the data as after normal stores. Without vector support
  (`IsSupported` false) they are plain writes.

## Test and fuzzing hooks

* **`NativeLeakTracking`**: with `Enabled` on, the memory each `NativeByteBuffer`, `NativeArray<T>` and
  `NativeScratch<T>` holds is recorded by address; `Live` lists what is still held at the end of a test. `Context`
  labels each allocation (the test running) and `Stacks` records where it was made. Off in production.
* **`GuardedMemory`**: with `Enabled` set (Linux only, at start-up, before any allocation), `NativeMemoryPool` puts a
  guard page after every block, so a read or write past its end faults at once. `GuardedMemory.Block` is a guarded copy
  of bytes as `Memory<byte>`.
* **`NativeMemoryPool.Poison`**: see above.
