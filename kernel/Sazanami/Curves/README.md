# Kaminari.Sazanami.Curves

Space-filling curves over k dimensions: each point (one unsigned coordinate per dimension) gets a key, and sorting by
the key keeps points that are close in every dimension close in the order. Data files laid out this way (Z-ordering,
clustering) let filters on any of the dimensions skip files. Look here before writing a bit interleaver or a Hilbert
curve of your own.

## Which one to use

| You need | Use |
|---|---|
| Z-order keys of full 64-bit coordinates, any number of dimensions (Iceberg's `ZOrderByteUtils.interleaveBits` layout) | `SpaceFillingCurve.ZOrder(coordinates, dimensions, keys)` |
| Z-order keys of coordinates of fewer bits | `SpaceFillingCurve.ZOrder(coordinates, dimensions, bits, keys)` (`ZOrderWidth`) |
| Hilbert keys (consecutive keys always neighbouring cells) | `SpaceFillingCurve.Hilbert` (`BitsPerDimension`) |
| Coordinates from an Arrow column's values (order-preserving 64-bit images) | `OrderedPrefix` (`Kaminari.Sazanami.Ordering`) |

## SpaceFillingCurve

* **Coordinates come dimension by dimension**: dimension `d`'s at `[d × points, (d + 1) × points)`. They are ordinals
  (range ids, for instance) or order-preserving images of values.
* **Z-order keys are byte strings** of `ZOrderWidth(dimensions, bits)` bytes each, written one after another: the
  coordinates' bits interleaved high bits first and, within one bit level, dimension 0 first, zero-padded to the last
  byte. They compare as unsigned byte strings in the curve's order, and no bits are lost whatever the number of
  dimensions.
* **Hilbert keys are `UInt128`**, one per point: `dimensions × bits` is at most 128 (`KeyBits`), so
  `BitsPerDimension(dimensions)` caps the bits (at most 64).
* Wrong sizes are an `ArgumentException`; a coordinate of more bits than given, or bits that do not fit, an
  `ArgumentOutOfRangeException`.
* Portable code only: no instruction-set specific paths.
