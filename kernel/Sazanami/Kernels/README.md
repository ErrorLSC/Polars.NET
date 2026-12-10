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
| The values of the slots a keep mask selects, packed in order (row filtering during decoding) | `MaskCompact` (`Values<T>`, `Values` of any byte width, `Bits`) |
| The least and greatest of a run of integers or floats, for statistics | `MinMax` (`Integers`, `Floating`) |
| The prefix each string shares with the one before it; whether neighbours are in order | `AdjacentBytes` (`Prefixes`, `Order`, `CommonPrefix`, `Compare`) |
| A short byte string copied without a call per value | `ShortCopy.Copy` (up to `MaxInline` bytes inline) |
| An offset added to every int; the largest int read as unsigned; the n-th zero byte | `VectorKernels` (`AddInPlace`, `MaxUnsigned`, `IndexOfNthZero`) |
| 10^n as `long` (n ≤ 18), `Int128` (n ≤ 38) or 256 bits (n ≤ 76) | `PowersOfTen` (`Longs`, `Int128s`, `Int256s`) |
| A big-endian two's complement decimal as Decimal256's 256 bits, checked against a precision | `Int256Math` (`TryFromBigEndian`, `FitsDigits`, `Negate`) |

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
* **`MaskCompact`** takes masks as 64-bit words (bit `i % 64` of word `i / 64`, bits past the last slot clear), as the
  filters make them, with a value per valid slot (an empty validity: every slot valid). `Values` returns how many
  values it wrote, `Bits` how many of the packed bits are set.

## Statistics and order

* **`MinMax.Floating`** skips NaN (counting them) and orders -0 below +0, as Java's `Float.compare` does; it returns
  false when every value is NaN. `MinMax.Integers` takes at least one value.
* **`AdjacentBytes`** compares unsigned, byte by byte (code point order for UTF-8), and never reads past either
  string. A column's values are given as data and `offsets` (one more than the values, rising, within the data);
  `ValidOffsets` checks them without throwing. `Order` sets bits (it never clears them): in `bad` for a value that
  sorts before the one above it (after it when descending), in `tie` for an equal one.

## Wide integers

* **`Int256Math`** reads a big-endian two's complement value of any length (Parquet's and Avro's decimals) into
  `Int256Bits`, Decimal256's 256 bits as little-endian words; bytes beyond the last 32 must be sign extension.
  `FitsDigits` compares the magnitude with `PowersOfTen.Int256s` (the most negative value reads as 2^255, beyond every
  precision); nothing is allocated per value.
