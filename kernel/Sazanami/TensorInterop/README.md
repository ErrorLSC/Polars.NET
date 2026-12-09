# Kaminari.Sazanami.TensorInterop

Arrow arrays seen as tensors (`System.Numerics.Tensors`) and tensors made into Arrow arrays: a numeric column, or a
column of lists or fixed-size lists of numbers, read as one flat buffer with a shape. Look here before flattening an
Arrow list column into a span, or building a fixed-size list array from a tensor, of your own.

## Which one to use

| You need | Use |
|---|---|
| The values of an array (lists flattened) as one span, without copying | `AsReadOnlySpan<T>()` |
| A 2-D view, a row per top-level value, without copying | `AsTensorSpan<T>()` |
| The same view transposed (columns as rows), without copying | `AsTransposedTensorSpan<T>()` |
| A view of any shape over the same values | `AsTensorSpan<T>(shape)` |
| A tensor that owns its values (copied into a managed array) | `AsTensor<T>()` / `AsTensor<T>(shape)` |
| The address of the values and a shape, for native code | `GetNativePointers<T>()` / `GetNativePointers<T>(shape)` |
| A tensor as an Arrow array (rank above 1: nested fixed-size lists) | `ArrowTensorInterop.ToArrowArray(tensor)` |
| A span of numbers as a primitive Arrow array | `ArrowTensorInterop.BuildRawPrimitiveArray(span)` |

All of them are members of the static class `ArrowTensorInterop`; the readers are extension methods on `IArrowArray`.

## Reading an array as a tensor

* **What flattens:** `ListArray` and `FixedSizeListArray` levels are followed down to their primitive values; the
  rows' values are one contiguous run of the leaf's buffer.
* **Refused:** a map column (`NotSupportedException`, naming how to get a list or columns out of it), values with
  nulls, and a `T` other than the .NET type the leaf's Arrow type maps to (`ArrowTypeResolver`): no conversion is
  made.
* **Shapes:** `AsTensorSpan<T>()` takes the rows as the first dimension and the values per row as the second; rows of
  unequal lengths throw. A shape given must hold exactly as many values as the array.
* **Lifetime:** the spans, tensor spans and pointers read the array's own buffers. Keep the array alive (and
  undisposed) while they are used. `AsTensor` copies, so its result outlives the array.

## Making an array from a tensor

* `ToArrowArray` copies the tensor's values into one Arrow buffer (`PooledArrowAllocator`) and wraps it in a
  `FixedSizeListArray` per dimension past the first: a tensor of shape `[n, m]` becomes `n` fixed-size lists of `m`
  values. No nulls.
* `BuildRawPrimitiveArray` copies a span into a primitive array of the Arrow type of `T`.
