# Kaminari.Sazanami.Kernels

Small loops over spans that readers, writers and compute kernels share: bit ranges of LSB-first bitmaps, values laid
out over slots by a validity (and back), the bounds of a run of numbers, byte strings against their neighbours, short
copies and powers of ten. The vectorized ones use .NET's portable vector APIs, one code path for x64 and arm64, with
a scalar path for the rest. Look here before writing a bit loop, a null expansion, a min/max pass or a string-prefix
comparison of your own.

## Which one to use

| You need | Use |
|---|---|
| Bit ranges of an LSB-first bitmap (Arrow validity, Parquet bit-packed booleans): read 64 bits at any offset, count, copy, fill | `Bits` (`Get`, `Word`, `Count`, `Copy`, `Fill`) |
| Which slots of a run are valid: all, one byte per slot, or the bits of a bitmap from an offset | `SlotMask` (`FromBytes`, `FromBits`; byte spans convert implicitly) |
| Values stored one per valid slot spread over every slot, nulls zeroed | `MaskExpand` (`Scatter`, `InPlace`, `Gather` for dictionary indices, `Bits` for booleans) |
| The values of the slots a keep mask selects, packed in order (row filtering, in decoding and after) | `MaskCompact` (`Values<T>`, `Values` of any byte width, `Bits`) |
| The least and greatest of a run of integers or floats, for statistics | `MinMax` (`Integers`, `Floating`) |
| The prefix each string shares with the one before it; whether neighbours are in order | `AdjacentBytes` (`Prefixes`, `Order`, `CommonPrefix`, `Compare`) |
| Of 64-bit words the bits a mask names, moved together in their order (keys that differ in few bits: digits as text) | `BitGather` (`Of`, `InPlace`) |
| A short byte string copied without a call per value | `ShortCopy.Copy` (up to `MaxInline` bytes inline) |
| An offset added to every int; the largest int read as unsigned; the n-th zero byte | `VectorKernels` (`AddInPlace`, `MaxUnsigned`, `IndexOfNthZero`) |
| Guids (16 bytes in .NET order) as bytes that order as `Guid.CompareTo`, and back | `GuidOrder.Keys` |
| Title case and digests of a whole Arrow array, for an engine that calls back | `TextFunctions` (`TitleCased`, `Digested`) |
| 10^n as `long` (n ≤ 18), `Int128` (n ≤ 38) or 256 bits (n ≤ 76) | `PowersOfTen` (`Longs`, `Int128s`, `Int256s`) |
| A big-endian two's complement decimal of any length as a `long`, an `Int128` or Decimal256's 256 bits; a little-endian value checked against a width and written big-endian at any width; big-endian bytes resized to another width; two of any lengths ordered by value; an `Int128` in the fewest bytes (Iceberg's decimal bounds) | `TwosComplement` (`ReadLong`, `TryReadInt128`, `TryReadInt256`, `FitsIn`, `TryWriteBigEndian`, `TryResizeBigEndian`, `CompareBigEndian`, `MinimalBigEndian`) |
| The least bytes above every byte string with a prefix: a binary's upper bound cut short, the end of a prefix's range | `PrefixBound.Above` (text by characters: `Utf8Text.UpperBound`) |
| A number's little-endian bytes as a new array (a statistics bound: Parquet PLAIN, Iceberg single values) | `LittleEndianBytes` (`Int32`, `Int64`, `Single`, `Double`) |
| Decimal256's 256 bits checked against a precision, negated, added; the 256-bit product of two 128-bit numbers, and its quotient by one | `Int256Math` (`FitsDigits`, `Negate`, `Add`, `Multiply`, `DivRem`) |
| Floating values rounded to decimal places by their exact value, as .NET 11's `Math.Round` (the tensors' `Round` scales and rounds twice) | `RoundToPlaces` (`Round`) |
| Decimals of up to 38 digits added, multiplied, divided or rescaled exactly, rounded half to even, or refused; what a division leaves (columns: `Blocks.DecimalBlocks`) | `DecimalMath` (`TryAdd`, `TryMultiply`, `TryDivide`, `TryRescale`, `Remainder`, `Divide`, `Digits`, `Fits`) |
| The gamma function and the logarithm of its magnitude | `GammaFunction` (`Gamma`, `LogGamma`) |
| The greatest common divisor and the least common multiple of two integers, factorials and combinations, exact or refused | `WholeNumbers` |
| The ends of bins of one width between two numbers, the width a round one if asked for | `EquiWidthBins` |

Row masks of 64-bit words and their algebra (`And`, `Or`, `Not`, `Count`) are `Filters.Masks`.

## Bitmaps and masks

* **Layout:** every bitmap here is LSB-first: bit `i` is bit `i % 8` of byte `i / 8` (or bit `i % 64` of word
  `i / 64`). `Bits` takes bit positions as `long`.
* **`Bits`** works a 64-bit word at a time and touches single bits only at a range's ends; `Word` reads fewer bits at
  the end of the bitmap as 0 and never reads past it.
* **`SlotMask`** is a `ref struct`: an empty mask means every slot is valid. `IsBits` says which form it holds;
  `CountValid`, `Word` and `ToBytes` read either form.
* **`MaskExpand`** writes every slot (so the destination may start uninitialized) and first checks that the number of
  values equals the mask's valid slots. `InPlace` expands within one span, from the end.
* **`MaskCompact`** takes masks as 64-bit words (bit `i % 64` of word `i / 64`, bits past the last slot ignored), as the
  filters make them, with a value per valid slot (an empty validity: every slot valid). `Values` returns how many
  values it wrote, `Bits` how many of the packed bits are set. The lengths are checked in front, and the loops then
  check nothing, so the target needs no room beyond the values kept.

## Statistics and order

* **`MinMax.Floating`** skips NaN (counting them) and orders -0 below +0, as Java's `Float.compare` does; it returns
  false when every value is NaN. `MinMax.Integers` takes at least one value.
* **`AdjacentBytes`** compares unsigned, byte by byte (code point order for UTF-8), and never reads past either
  string. A column's values are given as data and `offsets` (one more than the values, rising, within the data);
  `ValidOffsets` checks them without throwing. `Order` sets bits (it never clears them): in `bad` for a value that
  sorts before the one above it (after it when descending), in `tie` for an equal one.

## Wide integers

* **`TwosComplement`** reads big-endian two's complement values of any length (Parquet's, Avro's and Iceberg's
  decimals): `TryReadInt128` and `TryReadInt256` refuse bytes beyond the last 16 or 32 that are not sign extension (an
  empty span is 0); `ReadLong` takes 1 to 8 bytes. Back the other way, `TryWriteBigEndian` writes a little-endian value
  (Arrow's decimals) big-endian into a span of any width, sign-extended into a wider one, refused (nothing written)
  when it does not hold in a narrower one (`FitsIn`); `TryResizeBigEndian` does the same from big-endian bytes.
  Nothing is allocated but by `MinimalBigEndian`, which returns the fewest bytes (at least one) as an array.
* **`Int256Math`** works on `Int256Bits`, Decimal256's 256 bits as little-endian words: `FitsDigits` compares the
  magnitude with `PowersOfTen.Int256s` (the most negative value reads as 2^255, beyond every precision); nothing is
  allocated per value.
