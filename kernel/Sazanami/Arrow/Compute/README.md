# Kaminari.Sazanami.Arrow.Compute

Kernels over Apache.Arrow arrays and batches whose results live in native memory: rows kept by a mask or taken by
index, batches concatenated, arrays converted between types, dictionaries unified across a stream, and the sizes,
nulls and row numbers readers and writers need. Look here before writing a filter, a gather, a concatenation, a cast
between Arrow types or a size estimate of your own.

## Which one to use

| You need | Use |
|---|---|
| The rows of an array that a row mask selects (`Filters.Masks` layout) | `ArrowFilter.Filter(array, selected, shareViewData)` |
| The least and greatest value of a column of whole numbers or dates (statistics) | `ArrowBounds.Of` |
| Rows named by an index list, in any order, with repeats and null rows | `ArrowTake.Take` (an array, or every column of a batch; `NullRow`) |
| Batches of one schema as one batch | `ArrowConcat.Concatenate(batches, maxDegreeOfParallelism)` |
| Arrays of one Arrow type converted into another (files of a dataset written with other types) | `ArrowWidening.TryCompile` → `ArrowConversion.Convert`, under `ArrowConversionRules` |
| Whether a type converts, the narrowest type two types convert to | `ArrowWidening.CanConvert` / `ArrowWidening.Common` |
| The values of fields a source lacks (a table's defaults) | `ArrowDefaults` (`Declare`, `Below`, `Merge`), values as `ArrowScalar` |
| One dictionary for every batch of a stream | `DictionaryUnifier` (`For`, `Apply`; types: `Unified`, `Declared`) |
| An array of nulls of any type | `NullArrays.Of(type, length)` |
| A field below structs, null wherever a parent struct is null | `ArrowNulls.NullWhereAncestorsNull` |
| The bytes of one value of a string or binary array, any layout | `ArrowBytes.Of` (one value) / `ArrowByteValues` (a loop: the layout resolved once) |
| The bytes of a string or binary view over pinned buffers (writers' cells, accessors) | `ArrowBytes.OfView` |
| A row's index into its dictionary, any integer index type | `ArrowDictionaries.Index` |
| The bytes rows hold / the memory batches keep alive | `ArrowSizes.LogicalBytes` / `ArrowSizes.RetainedBytes` |
| A row index column (Int64), and numbers a step apart of any integer type (`SeriesOf`) | `RowNumbers` (`Range`, `Selected`, `Runs`, `Shifted`, `Shift`) |
| Rows of several batches marked by their numbers, as a boolean column of each batch that has one | `RowMarks` |
| The fields of a schema picked by name, in that order | `ArrowProjection.Select` |
| A field below a struct column, down a path of names (a filter's argument) | `ArrowProjection.Below` |
| A batch's first rows, without copying | `ArrowBatches.Head` |
| Some rows of arrays as a batch of its own that shares their memory; whether such a slice keeps that memory alive | `ArrowBatches.SliceShared` / `ArrowBatches.HoldsItsMemory` |
| Some rows of strings or binaries with 32-bit offsets as views over the same bytes (no value copied, any memory a slice can hold) | `ArrowBatches.ViewsShared` (the loop alone: `NativeBinaryViewBuilder.Views`) |

## Results and ownership

The kernels follow the rules of `NativeBatchExport` (`Interop`):

* **The result is a new array (or batch) over native memory of its own**, freed when it is disposed.
* **The input stays as it is**, and must stay alive while the kernel runs.
* **Parts that do not change are shared, not copied**, when the input's memory is a native batch's (built or imported
  here): long view values, dictionaries, buffers a conversion keeps. The result then keeps that memory until it is
  disposed. Other memory is copied.

## Filter, take, concatenate

* **`ArrowFilter.Filter`** keeps the rows whose bits are set (bits past the length are ignored): flat values, structs,
  lists, maps and fixed-size lists of them.
* **`ArrowTake.Take`** gathers rows by index; `ArrowTake.NullRow` takes a null row (outer-join and MERGE output). The
  indices are checked once, up front. Flat values, structs, lists, large lists, maps and fixed-size lists. The batch
  overload with `maxDegreeOfParallelism` above 1 takes the columns side by side (`WorkGroup.For`), each into memory of
  its own.
* **Long view values.** Both share the input's data buffers when enough rows are kept
  (`ArrowFilter.ShareViewDataFrom`), else copy the values kept: a few rows should not hold a whole batch's bytes.
  `shareViewData` forces sharing (true) or copying (false).
* **`ArrowConcat.Concatenate`** plans the output on the calling thread, then copies a piece per batch and buffer side
  by side on up to `maxDegreeOfParallelism` threads. Long view values are not copied value by value: the output shares
  the batches' data buffers when their memory is native, and copies other data buffers whole. Batches of other schemas
  throw `ArgumentException`, dictionary columns `NotSupportedException`.
* **Types without a native layout here** (list views, unions, run-end encoded) throw `NotSupportedException` in all
  three.

## Conversions

`ArrowWidening.TryCompile(from, to, rules, root, out conversion, out error, defaults)` compiles an `ArrowConversion`
once per pair of types; `Convert(array)` then applies it to every array.

* **Lossless by default**: integers into wider integers, or into floats and decimals that hold them; floats into wider
  floats; decimals into decimals of no fewer integer digits and no smaller scale; dates into wall-clock timestamps;
  times, timestamps and durations into finer units; timestamps of one zone into another; the null type into anything.
  Wall-clock timestamps and instants never convert into each other.
* **`ArrowConversionRules`**: `Lossy` (values approximated, never narrower integers nor other meanings),
  `InsertMissingFields` (missing struct fields become nulls), `FixedBytes` (binaries into fixed-size binaries) and
  `UuidPaths` (fixed-size binaries that hold UUIDs, taking their bytes or text).
* **Structs** match fields by name: order free, extra source fields left out. A missing field reads as its default
  when `ArrowDefaults` declares one, else as nulls under `InsertMissingFields`, else the conversion is refused.
* **Layouts**: lists, fixed-size lists and maps convert their elements; strings and binaries convert between plain and
  view layouts, and dictionaries to and from their values.
* **A refusal** is an `ArrowConversionError`: the field's path (`s.b`, `l[]`, `m{key}`), a message and an
  `ArrowConversionProblem` (`Incompatible`, `Lossy`, `MissingField`).
* **A value that does not convert** throws when converted: `OverflowException` (beyond the target's range) or
  `ArrowValueException` (a value of the wrong width for a fixed-size binary, or not a UUID), which names its `Path`.
* **`IsIdentity`**: `Convert` returns the source itself; do not dispose it twice.

## DictionaryUnifier

* **`For(schema)`** returns the unifier of a schema, or null when it holds no dictionary.
* **`Apply(batch)`** remaps every dictionary column, at any depth, into a global dictionary that only grows (values in
  the order first seen). Batches must come in order. The batch is consumed: disposed, or its unchanged columns moved
  over; a batch it fails on (more values than the index type reaches) is disposed too.
* The arrays made share the global dictionary's memory, which a batch keeps after the unifier is disposed.
* **`Unified`** gives the type with Int32 indices; **`Declared`** the type with the index types a given schema
  declares.
* Values are strings, binaries or fixed-width values; a dictionary of values holding dictionaries, or of booleans or
  nested values, throws `NotSupportedException`.

## Smaller kernels

* **`ArrowSizes.LogicalBytes`** counts what a compact copy of just the rows would take, the same for a slice as for its
  copy: for sizing work by rows (segments, row groups, files). **`AboutBytes`** is the same of a batch with the long
  values of a column of views taken from some of its rows: for whoever counts what is held ahead, batch after batch, on
  a thread that has other work. **`RetainedBytes`** counts every buffer the batches keep alive once, however many arrays
  share it: for memory budgets.
* **`ArrowNulls.NullWhereAncestorsNull`** returns the value itself when no ancestor nulls a valid slot (`owned` false);
  else a new array the caller disposes, keeping the value alive until then.
* **`RowNumbers`** arrays are Int64 (but `SeriesOf`, of the type asked for) in native memory of their own. `Shift` adds in place: only to an array made here
  that the caller alone holds.
* **`ArrowByteValues`** is a `ref struct`; a null slot reads as whatever bytes it holds.
