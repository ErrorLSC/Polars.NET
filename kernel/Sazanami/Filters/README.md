# Kaminari.Sazanami.Filters

Row predicates over Arrow columns, evaluated batch by batch into row masks, and the pieces they are built of: the
mask algebra, column-against-scalar kernels, and the Bloom filters of Parquet and ORC. The file readers use them to
filter rows while decoding; the query compiler lowers its predicates into them. Look here before writing a row mask,
a vectorized comparison over a column, or a Bloom filter of your own.

## Which one to use

| You need | Use |
|---|---|
| A row predicate in three-valued logic: comparisons, IN lists, string tests, null and NaN tests, AND / OR / NOT / COALESCE | `FilterNode` over `FilterColumn`s |
| The predicate checked and compiled once, then evaluated on each batch into a mask of the rows where it is true | `FilterProgram` (`Create`, `Evaluate`, `Columns`, `TakesDictionaries`) |
| What a predicate costs a row, roughly, against copying a value (to decide what is done first) | `FilterProgram.Cost` |
| Row masks as 64-bit words, and their algebra | `Masks` (`Words`, `LastWord`, `Fill`, `SetRange`, `And`, `Or`, `AndNot`, `Not`, `Count`, `IsZero`, `IsFull`) |
| The first set bits of a mask kept, the rest cleared (a row limit after a filter) | `Masks.KeepFirst` |
| The next set or clear bit of a mask in a range (runs of set bits walked) | `Masks.NextSet` / `Masks.NextClear` |
| An Arrow bitmap at a bit offset as a mask; a mask as one byte per row (definition levels) | `Masks.Load` / `Masks.ToBytes` |
| A word of bits where 64 bytes or ints equal a value | `Masks.Equal` |
| A test of every value of a fixed-width column against a scalar, or of two columns pairwise, into a mask | `CompareKernels.Run` with a `ValueTests` test (`Eq`, `Lt`, `TotalLt`, `IsNaN`, …) |
| A test of every string or binary value, per Arrow layout (offsets, views, fixed width) | `BinaryKernels` with a `BytesTests` test (`Equal`, `Order`, `Prefix`, `Suffix`, `Substring`, `Member`) |
| The bytes of a long string view, out of its data buffer | `BinaryKernels.Long` (views up to `BytesTests.MaxInline` bytes hold theirs inline) |
| A test of rows that a reader is handed beside its filter, by whoever knows which rows are needed (a join, of its keys) | `IRowTest` (`Columns`, `Types`, `Asks`, `Keep`): it may leave out only rows no one needs, and a reader may apply it or not |
| Parquet's split block Bloom filter | `SplitBlockBloomFilter` (`Insert`, `MightContain`, `BlocksFor`, `Bitset`) |
| Hive's and ORC's Bloom filter | `HiveBloomFilter` (`AddLong` / `AddDouble` / `AddBytes`, `TestLong` / `TestDouble` / `TestBytes`, `Size`, `FromBytes`) |

`LeafTest`, `ValuePredicate` and their subclasses are the compiled form of a `FilterProgram`.

## Predicates

A `FilterNode` is true, false or null on each row (Kleene logic):

* **Leaves test one column**, by its index in the program's `FilterColumn`s (a path of field names and an Arrow type):
  `Compare`, `InList`, `StartsWith`, `EndsWith`, `Contains`, `Pieces` (LIKE with several pieces), `IsNull`, `IsNan`, `BooleanColumn`. A leaf on a null value
  is null, except `IsNull`, which is never null.
* **Values are in the column's stored representation** (`Expressions.StoredScalar`): the builder of the tree maps
  literals onto the column, and `Create` refuses a value the column cannot hold exactly, or a test that does not fit
  the column's type (a string test on a number, `IsNan` on an integer). Booleans compare with 0 and 1.
* **Floating values follow the IR's total order:** NaN equals NaN and is greater than every number; -0 equals 0.
* **Strings and binaries** compare by their bytes, unsigned (code point order for UTF-8). An empty `Contains` pattern
  holds for every value.
* **Computed values:** `CompareValues`, `ValueInList` and `ValueIsNull` compare `Expressions.ValueNode` expressions
  (arithmetic over columns). `CompareValues` with `NullsEqual` (with `Eq` only) takes two nulls as equal and a null as
  different from every value.
* `Constant(null)` is null on every row; `Coalesce` is the first operand that is not null on the row.

## FilterProgram

* **`FilterProgram.Create(columns, root)`** checks the tree against its columns and compiles it (`ArgumentException`
  naming the column and what does not fit).
* **`Evaluate(columns, length, selected)`** takes one array per column (in `Columns` order), each of `length` rows, and
  sets the bits of the rows where the predicate is true; bits past the last row are cleared. It returns the number of
  rows selected.
* **`Outcomes(columns, length, scratch, t, f, state)`** evaluates `Blocks.ColumnBlock`s and gives both masks: the rows
  where the predicate is true and those where it is false. A `FilterProgram.State` (one per thread and program; dispose
  it) keeps what the leaves gave on a dictionary's entries, tested once for all the blocks that share it.
* **Three-valued logic stays exact:** every node yields the rows where it is true and those where it is false (a row
  in neither is null), so `NOT` and `COALESCE` see nulls as nulls.
* **Dictionaries:** a column may come as a dictionary of its declared type; a leaf is then tested once per entry and
  looked up per row. `TakesDictionaries(column)` says whether a string or binary column may also come as a dictionary
  whose values are in another layout of the same kind.
* **Immutable**: one program may be evaluated from several threads at once.

## Masks

Row `i` is bit `i % 64` of word `i / 64` (Arrow's LSB-first order); a mask of `length` rows takes `Masks.Words(length)`
words and keeps the bits past its last row clear. `CompareKernels` and `BinaryKernels` write masks this way; the
binary kernels leave the bits of null slots clear, `CompareKernels.Run` tests every slot (a null slot holds some
value), so callers combine its result with the validity.

## Bloom filters

* **`SplitBlockBloomFilter`** is Parquet's (blocks of 256 bits in eight 32-bit words). The caller hashes: Parquet takes
  XXH64 with seed 0 of the value's PLAIN encoding. Its bitset is whole blocks of native memory (a copy of the bytes
  given, or `Empty(blocks)`): dispose it. `BlocksFor(distinct, falsePositiveRate)` sizes it (a power of two); the
  static `Insert(bitset, hash)` writes a bitset that lives elsewhere (a writer's).
* **`HiveBloomFilter`** is ORC's (`BloomFilter` / `BloomFilterUtf8`), sized as Java sizes it (`Size`): longs hash by
  Thomas Wang's mix (`LongHash`), doubles by their bits with every NaN as one (`DoubleBits`), bytes by Hive's 64-bit
  Murmur3 (`Hashing.Murmur3.Hash64`). Its words are native memory: dispose it. `CopyTo` writes them as ORC stores them;
  the static `TestHash(bitset, hashFunctions, hash)` tests a stored filter where it lies, without copying.
* A test returns false only when the value was never added.
