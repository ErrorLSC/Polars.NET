# Kaminari.Sazanami.Data.Udf

Managed user functions run by the engine over Arrow arrays: a function of one or more .NET values turned into a
function of Arrow arrays, for element-wise maps and for group aggregations. The query translators (`Samidare`) wrap a
user's delegate here before handing it to the engine. Look here before writing an Arrow-to-.NET UDF bridge of your own.

## Which one to use

| You need | Use |
|---|---|
| A function of one value, run on every element of an array | `ArrowUdfBatchAdapter.CreateSingle(func, inputType, outputType)` → `Func<IArrowArray, IArrowArray>` |
| A function of several values, run on every row of several arrays | `ArrowUdfBatchAdapter.CreateMulti(func, inputTypes, outputType)` → `Func<IReadOnlyList<IArrowArray>, IArrowArray>` |
| A function of a group's values (one sequence), giving one result per group | `ArrowUdfBatchAdapter.CreateGroupAggregationSingle` |
| A function of several columns of a group, giving one result per group | `ArrowUdfBatchAdapter.CreateGroupAggregationMulti` |
| An array as a .NET sequence argument (`T[]`, `List<T>`, `HashSet<T>`, `IEnumerable<T>`, `IGrouping<,>`) | `ArrowUdfBatchAdapter.ConvertArrowToArgument` |
| A one-time warning that a managed callback runs inside a query | `ArrowUdfBatchAdapter.WarnUdfDetected` |

## Element-wise functions

* The delegate is untyped (`Func<object?, object?>` / `Func<object?[], object?>`); `inputType(s)` and `outputType` say
  which .NET types it takes and gives.
* Each input value is read through `ArrowReader.CreateAccessor` (`Data/Mapping`) as its input type; each result goes
  into an `ArrowColumnBufferFactory` buffer (`Data/Building`) of the output type, and the array built from it is the
  result, as long as the input.
* **Nulls**: a null input of a non-nullable value type is not passed to the function: that row's result is null (for
  several inputs, when any such input is null). Nullable and reference inputs are passed as null.

## Group aggregations

* Each input array (a group's values) is turned into the argument type by `ConvertArrowToArgument`: an `IArrowArray`
  parameter takes the array itself; a sequence type gets the values read by `ArrowReader.ReadColumn<T>` (as an array,
  a `List<T>`, a `HashSet<T>`, or an `IGrouping<,>` with the key type's default value as its key).
* The result is a one-element array of the output type; a function that returns an `IArrowArray` returns it as is.

## Warnings

`WarnUdfDetected(methodName, expressionText)` writes one warning per method and expression (to the console and
`Trace`): the callback runs row by row in managed code, and must be thread safe unless the engine runs on one thread.
