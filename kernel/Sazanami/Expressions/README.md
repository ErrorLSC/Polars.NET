# Kaminari.Sazanami.Expressions

Value expressions over Arrow columns, computed batch by batch: columns, scalars, arithmetic, negation and casts,
compiled once and evaluated into Arrow arrays in native memory. The filters' value comparisons
(`FilterNode.CompareValues`, `ValueInList`, `ValueIsNull`) run on these kernels too. Look here before writing
arithmetic over Arrow columns, or a mapping of Arrow types to their storage types, of your own.

## Which one to use

| You need | Use |
|---|---|
| An expression tree: a column, a scalar, `+ - * / %`, negation, a date moved by a duration, a cast | `ValueNode` (`Column`, `Scalar`, `Arithmetic`, `Negate`, `Moved`, `Cast`), `ArithmeticOp` |
| A literal in a column's stored representation | `StoredScalar` (`Integer`, `Float`, `Bytes`) |
| The expression checked and compiled once, then computed on each batch | `ValueProgram` (`Create`, `Evaluate`, `Type`, `Reads`) |
| A comparison operator of the filters and value comparisons | `CompareOp` |
| How an Arrow type is stored (a dictionary's values, fixed-width numbers, bytes) and whether two types are one | `ValueTypes` (`ValueType`, `IsNumeric`, `IsBytes`, `IsArithmetic`, `Same`) |
| Code generic over the storage type of a fixed-width Arrow type | `ValueTypes.Visit` with an `INumericVisitor<TResult>` |
| A scalar as a storage type, exactly or refused | `ValueTypes.Exact<T>` |

`ValueStep`, `ValueCompiler` and `ValueContext` are the compiled form and its evaluation state; the kernels compute on
`Blocks.ColumnBlock`s, and `ValueStep.EvaluateBlock` gives a program's values as one.

## Values and types

* **Stored representation only.** A program never converts a value: whoever builds the tree (the query compiler's
  lowering, `kernel/Samidare/IR/FilterLowering.fs`) maps literals onto the column first, and `Create` refuses a scalar
  the column's type cannot hold exactly.
* `StoredScalar.Integer` holds integers of every width, booleans (0 / 1), dates, times, timestamps and durations in
  the column's unit, and decimals unscaled at the column's scale; `Float` a floating value; `Bytes` the bytes of a
  string or binary.
* **Every value has one type:** a column its own (a dictionary's value type), a cast its target, arithmetic its
  operands' (which must agree), a scalar the type of the value it meets. A scalar alone has no type and is refused.
* **Arithmetic** takes integers of 8 to 64 bits, Float32 and Float64; negation signed integers and floats. A cast
  converts as .NET's unchecked conversion does (integers truncated, integers to floats rounded to nearest, Float64 to
  Float32 rounded); floating values to integers are not casts here.

## Semantics

They are the IR's (`kernel/Samidare/IR/SEMANTICS.md`, Arithmetic):

* integers wrap in their type (`+`, `-`, `*`, negation);
* an integer division or remainder by zero is null; `MinValue / -1` wraps to `MinValue`, `MinValue % -1` is 0;
* division truncates toward zero; the remainder takes the dividend's sign; floats divide as IEEE does;
* a null operand gives null.

## ValueProgram

* **`ValueProgram.Create(columnTypes, root)`** checks the tree against the columns' types (dictionaries of them allowed)
  and compiles it; a tree that is not well typed throws `ArgumentException`. `Type` is the result type (never a
  dictionary); `Reads` the columns it reads, ascending.
* **`Evaluate(columns, length)`** takes one array per column, each of `length` rows (an all-null `NullType` array
  stands in for any column), and returns an array of `Type`. Its buffers are native memory it owns: dispose it.
* **Immutable**: one program may be evaluated from several threads at once.
