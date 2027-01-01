# Kaminari.Sazanami.Blocks

Columns of a few thousand rows as plain structs over native memory: what the expression and filter programs compute on,
and what the query engine passes from step to step. A block says how its values are stored, never which Arrow type they
are of: that is known once, when a program is compiled. Look here before slicing Arrow arrays in a loop, or writing a
kernel that must handle offsets, dictionaries and constants itself.

## Which one to use

| You need | Use |
|---|---|
| A run of rows of a column: values, validity, and strings of any layout | `ColumnBlock` |
| How an Arrow type is stored, and whether a block can hold it | `StorageTypes` (`TryOf`, `Of`, `Size`) |
| The columns of a batch read as blocks, a run of rows at a time | `ArrowBlocks` (`Open`, `Block`, `OpenAll`) |
| Memory for one block's work, taken back all at once | `BlockScratch` (`Rent`, `RentPointer`, `RentMask`, `Reset`, `Detach`) |
| A block made flat; rows chosen from two blocks; values taken from several, each from a row of one of them; rows compacted by a mask; floating values rounded to places; the bytes of a block that lie outside its rows (long strings, the items of lists) | `BlockKernels` (`Flatten`, `Choose`, `Pick`, `Compact`, `Round`, `LongBytes`) |
| The years and the other parts of dates and times, the dates of times and the midnights of dates, times in another unit, times moved by a length of time, dates months later | `TemporalBlocks` (`Years`, `Parts`, `Dates`, `Midnights`, `InUnit`, `Moved`, `OffsetMonths`) |
| Parts of strings as views of the same bytes (substrings, strings without characters at their ends, the n-th part between separators); strings rewritten (upper or lower case, replaced, reversed, filled up to a width, one behind another); their lengths, and where a string starts in them; numbers, truths, dates and times as text, and text read as them, the rows whose text is none named | `TextBlocks` (`Substring`, `Stripped`, `SplitParts`; `Cased`, `Replaced`, `Reversed`, `Filled`, `Concat`; `Lengths`, `Positions`; `Shown`, `Read`) |
| A function of one column run over a block of any encoding: a constant once, a dictionary's entries once each, only the rows wanted, the rows it refuses named | `MapKernel` (`Run`, `OrNull`) over an `IBlockMap`; of one string or value `IPart`, `IRewrite`, `IShow`, `IRead`, `ITest` (`TextBlocks.Maps.cs`) |
| What a function made of a dictionary's entries, kept from block to block, and the memory of its strings | `MapMemo` (one for each function and thread) |
| Numbers written by a format: places, exponents, groups of digits, signs, a width | `TextBlocks` (`NumbersFormed`), one number: `Text.NumberFormat` |
| Functions of floating numbers: whole numbers, roots, powers, logarithms, trigonometry, the gamma function; remainders; exponents to the base 2; random numbers | `MathBlocks` (`Map`, `Exponents`, `Random`) |
| Divisors and multiples two integers share, factorials, combinations | `WholeNumberBlocks` (`GreatestDivisors`, `LeastMultiples`, `Factorials`, `Combinations`) |
| The ends of bins of one width between two numbers, as lists | `ListBlocks.Bins` |
| Integers in digits to a base from 2 to 36; bars of blocks as wide as a number is large | `TextBlocks` (`BinaryOf`, `InBase`, `Bars`) |
| Lists, maps and structs looked into: a list's length and an item of it, a map's keys, values and the value of a key, maps made of keys and values, a struct made of fields and a field of one, values made null off the rows of a test, lists put side by side, their items numbered, a map made of a list of entries, two values compared where they lie, each for the rows wanted alone | `NestedBlocks` (`Lengths`, `Item`, `MapPart`, `MapValue`, `MapHas`, `MapOf`, `Same`, `Equal`, `IsNull`) |
| What is made of each list: its sum, its mean, its least and greatest item, whether it holds a value, its strings joined; the distance, the cosine similarity and the inner product of two taken as vectors (`Measure`); a list made of the values of a row; lists made of a list's items (a slice, those of some numbers, reversed, in order, each once, what two lists share, have together or one has alone); each for the rows wanted alone | `ListBlocks` |
| The place of each row's value among listed integers, dates, decimals or strings (few or thousands) | `ValuePlaces` (`Find`) |
| What stands for each of a few integers or strings (an enum's names for its numbers), and the rows whose value is none of them | `ValueMap` (`Map`) |
| Decimal arithmetic, rescaling, rounding to places, and casts between decimals, integers and floating values, the rows without room for their value named | `DecimalBlocks` |
| Numbers added up or their extremes picked, over a block or by the group of each row; nulls counted | `AggregateKernels` (`Values`, `Sum`, `Add`, `AddCarrying`, `Pick`, `CountNulls`) |
| Strings tested by a pattern, its matches counted, taken out, replaced, or what lies between them as lists; strings taken apart at a text | `TextBlocks` (`Matched`, `CountMatches`, `Extracted`, `AllExtracted`, `Replaced`, `Split`, `Parts`, `Like`) |
| Digests of strings or binaries, their bytes in hexadecimal or binary digits or Base64 and back, integers in hexadecimal; title case; edit distances | `TextBlocks` (`Digested`, `BytesShown`, `BytesRead`, `TextsOfBytes`, `HexOf`, `Titled`, `Distances`); of whole Arrow arrays `Kernels.TextFunctions` |
| Values out of strings that are JSON, by a path: as text or as JSON, their types, lengths and names | `TextBlocks` (`JsonValues`, `JsonTypes`, `JsonLengths`, `JsonNames`, `JsonExists`, `AreJson`) |
| Values of any type, nested too, as JSON texts | `TextBlocks.JsonMade`, its writers by `JsonWriterOf` |
| Strings that are JSON changed or compared (`JsonEditor`), or taken apart into lists of entries | `TextBlocks` (`JsonChanged`, `JsonContains`, `JsonEntries`) |
| One number for the values of each row, the same every day (users keep it: not for the engine's own tables) | `HashBlocks` (`Of`) |
| The value at a place among many, were they in order: medians and quantiles without a sort, by several threads | `PlaceSelect`; the places: `QuantileRule` |
| Variances: of a block or by the group of each row, and of pieces put together | `Deviation`, `AggregateKernels.Deviate` |
| Covariances, correlations and lines through pairs of numbers, alike | `Regression`, `AggregateKernels.Relate`; the pairs from structs: `NestedBlocks.Pairs` |
| Skewness, kurtosis; sums that keep what they round away, and products, alike | `Shape`, `Tally` (`INumberState`), `AggregateKernels.Take`; of lists `ListBlocks.Measure` |
| The median distance of values from their median | `QuantileRule` (`Apart`), `AggregateKernels.MedianDistance` |
| What is made of how often each value comes: entropy, a histogram, the most frequent ones | `ValueCounts.Read` of values counted once each; of lists `ListBlocks.Counted`, the most frequent alone `ListBlocks.Mode` |
| Values of some rows kept by number (one of each group, say) and replaced; the least or greatest string of each | `ValueSlots`, `TextSlots`; of lists, maps and structs `ListSlots`, `StructSlots` |
| The first or the last row of each group, whatever the order blocks come in | `RowPlaces` |
| Rows in memory to read by blocks, whoever holds them; something that takes blocks of rows, or some rows of them | `IRowBlocks`, `IBlockSink`, `ISelectingBlockSink` |
| Rows of a block whose memory goes, copied whole, their strings too | `BlockKernels.Hold` |
| Many rows taken in an order of their own, of several columns | `InterleavedRows` (`MayPay`, `AreScattered`, `Take`); of few rows or columns `BlockKernels.Take` |
| The row numbers of rows each given many times one after another, and of a run of rows given again and again (rows by rows, for `Take`) | `BlockKernels.Repeated`, `BlockKernels.Cycled` |
| Memory for the long strings a kernel makes, which a result can hold | `TextRoom` |
| Blocks gathered into Arrow batches of a schema | `BlockAppender` (`Append`, `Take`) |

## ColumnBlock

* **Encodings:** `Flat` holds a value per row; `Constant` one value for every row; `Dictionary` a 32-bit index per row
  into `Entries`, a flat block. `IndexOf(row)` gives the place of a row's value in any of them.
* **Validity** is 64-bit words, bit `i % 64` of word `i / 64`; a null pointer means every row is valid. The bits past the
  last row are clear, as in the masks of `Filters`.
* **Null slots hold anything.** A kernel may compute on a null's number, but must not follow a null's view into a data
  buffer.
* **`Bound`** (decimals): all values lie within ±2^`Bound`; 0 when nobody has looked. `DecimalBlocks` finds it once per
  block and derives its results' from it: where it proves that nothing overflows, whole blocks are computed unchecked,
  on 64 bits when they fit.
* **A block owns nothing.** Its memory is the batch's (`ArrowBlocks`) or a `BlockScratch`'s: it is gone once that batch
  is disposed or that scratch reset.
* `EntriesId` is a number of its own for each dictionary read: what was computed on the entries for one block holds for
  every other block with the same number (`FilterProgram.State`).

## Reading and writing batches

* **`ArrowBlocks.Open`** checks the arrays' buffers against their lengths once, so that cutting blocks need not. With
  `views: true` strings and binaries of every layout come as views, which is what `BlockKernels` works on.
* Nothing is copied where the layout allows it; validity and booleans that do not start on a word are shifted into the
  scratch, as are dictionary indices of other widths.
* **`BlockAppender`** gives batches that own or hold all their memory, whatever became of the blocks. It takes whole
  batches too, and of a block the rows a mask keeps: do not compact what is only going to be appended.
* **The items of a column of lists go into one buffer**, of at most 2 GB a batch. `HasRoom` says whether rows go behind those there
  in one batch; an appender made with someone to take batches (`full`) gives the rows there are as a batch of their own first, and
  rows that have no room without that, or in a batch alone, fail by name before anything is copied.
* **Long strings are shared, not copied**, where that is possible and pays: `BytesBuffer.Owner` says who holds a data
  buffer (native memory read through `ArrowBlocks` with `views: true`; none for literals, scratch and managed memory),
  and it stays with the buffer through `Flatten`, `Compact` and `Choose`. The appender takes a reference as it appends,
  so the source may be disposed right after. One reference holds the **whole** source batch, all columns: the caller
  says whether the rows are worth that (`share`); else their strings are copied. A column shares a number of buffers that grows with its rows.
* **`TextRoom`** goes on behind the strings of the blocks before while a result holds them, and writes over them when none does. The buffer it gives is the same memory each time,
  and longer: a column has it once.
* **`InterleavedRows`** holds nothing of the columns it was made from but the data buffers of long strings, by a reference to each owner.

## Writing a kernel

* **The loop is a method of its own**, marked `NoInlining`, with nothing but the loop: a method that takes memory of the stack is compiled once and without a profile, and keeps what
  its loop counts in memory.
* **What does not change from row to row is told by a type** where a loop is worth compiling for each case (`TextBlocks.Concat`: which of two pieces is the same for every row), not
  asked in the loop.
* **Which rows are null is anything**: a loop over values that may be null chooses without a branch (a mask, an empty value in the null's place), and never follows a null's view.
* **A view is put together in registers** and written once; no part of it is written and read back wider.
* **Memory for long strings is taken when the first one comes**, for at most what the rows from there on can need; a block of short strings takes none. A view's length and place
  are checked against its buffer before a byte is read, and bytes are read past a string only where its buffer goes on.

## Writing a function

A function of one column says what it makes of **one value**; `MapKernel` has the loop, the nulls, the constants and the dictionaries.

1. **Say it as a struct** of the kind that fits (`TextBlocks.Maps.cs`):

   | It makes | Kind | Runs through |
   |---|---|---|
   | a text of a text | `IRewrite` (`Most`: the room it takes at the most) | `Rewritten` |
   | a part of the text itself, not copied | `IPart` | `Parts` |
   | a text of a value | `IShow<T>` (or an `IMaker`, whose room depends on the values) | `Shown` |
   | a value of a text, or a refusal | `IRead<T>` | `Read` |
   | true or false of a text | `ITest` | `Tested` |
   | something of whole blocks, by vectors | an `IBlockMap` of its own | `MapKernel.Run` |

   `MayLack` says that a text may have no result: a length below 0 is null.
2. **Refusals:** `MapKernel.Run` names the rows whose value is refused, `MapKernel.OrNull` makes them null.
3. **Pass the `MapMemo` and the rows wanted on.** With a memo each entry of a dictionary is computed once for as long as the dictionary is read, and long strings live as long
   as the result needs them. The result may then be a dictionary too: read it through `Flatten` or `IndexOf`.
4. **An operand of the row beside it** (a width that changes from row to row) goes around all this: `PartsByRow`, `RewrittenByRow`. The number of an entry is no row's.
5. **It may be asked for an entry no row has.** What costs something visible, or throws, must not be a function of this kind.
6. In a loop of your own copy the block, what the function holds and the number of rows into locals first, and take no span of a `ReadOnlyMemory` for each row.

What the query engine adds is a case in its binder (`kernel/Inazuma/Binding/ExpressionBinder.Texts.cs` and those beside it): `Mapped(e, text, type, node, kernel)`, the kernel with a memo and the rows wanted where it is
dear, with a memo alone where it is not, with neither where a dictionary is no gain.
