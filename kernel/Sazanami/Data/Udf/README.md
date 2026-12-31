# Kaminari.Sazanami.Data.Udf

Users' methods called on the rows of a query: by the managed engine in a loop over blocks, or as callbacks of a native
engine over Arrow arrays. Look here before calling a delegate for each row of a column.

## In a loop over blocks (`UserFunctions`)

| You need | Use |
|---|---|
| How a method is called, or why it is not | `UserFunctions.Find(method, isGiven, out refusal)`: the code generated for it (`Sazanami.Generators/UserCalls`), else a delegate (up to eight parameters, not under Native AOT). A delegate of the caller's is the `Invoke` of its type, itself the first parameter |
| One thread's calls of it, a block at a time | `UserFunction.Open` → `UserRun`: `Load` (the columns, or a constant, of each parameter), `Invoke` (once for each row wanted, in order), `Store` (the result as a block) |
| A method that goes from row to row with a state, `TResult Next(ref TState state, ...)`, or a lambda from a state to the next one | `UserFunctions.Find(.., scans: true)`, `FindScan` → `UserScan.OpenScan` → `UserScanRun.Next`: blocks of the rows of partitions one behind another, and which of them begin one. Without generated code its loop is compiled at run time |
| A type of parameters or results | `UserValue` (`Of<T>`, `OrNull<T>`; `Given<T>`: any type, the same value on every row; `Items<TItems, T>`: an array, a `List` or an interface of an array, read from lists, or made into one; `Row<T>`: an object of single values, by the readers and writers of rows; `StoredAs`); its values in and out of blocks: `ScalarBuffer<T>` |
| The items of each row's list as values of .NET, side by side, for whatever is made of them (an array for a method, a fold's state) | `ItemRanges<T>` |
| A value computed for each of some rows, by a struct the loop takes in | `RowValues.Write` over an `IRowValue<T>` |

A call is a struct (`IUserCall`), so that the JIT and the native compiler put the method's body in the loop: 1.5 to 3.6 ns
a row less than a delegate for small methods. Numbers are read where they lie; other values are made from the block first
(a dictionary's texts once each).

## As callbacks over Arrow arrays (`ArrowUdfBatchAdapter`)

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
