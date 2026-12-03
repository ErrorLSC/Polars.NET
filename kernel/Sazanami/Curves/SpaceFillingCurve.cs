namespace Kaminari.Sazanami.Curves;

/// <summary>
/// Space-filling curves over k dimensions: each point (one unsigned coordinate per dimension) gets a key, and sorting
/// by the key keeps points that are close in every dimension close in the order. Used to lay out data files
/// (Z-ordering, clustering) so that filters on any of the dimensions skip files. Z-order keys are byte strings of any
/// number of dimensions; Hilbert keys are 128-bit. Coordinates are ordinals (for instance range ids) or
/// order-preserving images of values. Portable code only: no instruction-set specific paths.
/// </summary>
public static class SpaceFillingCurve
{
    /// <summary>The width of a key.</summary>
    public const int KeyBits = 128;

    /// <summary>The most bits each of <paramref name="dimensions"/> coordinates can keep in a key (at most 64).</summary>
    public static int BitsPerDimension(int dimensions)
    {
        if (dimensions is < 1 or > KeyBits) throw new ArgumentOutOfRangeException(nameof(dimensions), $"Between 1 and {KeyBits} dimensions.");
        return Math.Min(64, KeyBits / dimensions);
    }

    /// <summary>
    /// Z-order keys of full 64-bit coordinates in any number of dimensions, as bytes: each key is 8 × k bytes, the
    /// coordinates' bits interleaved high bits first and, within one bit level, dimension 0 first, written big-endian,
    /// so that keys compare as unsigned byte strings in the curve's order. Coordinates are ordinals or order-preserving
    /// images of values (<see cref="Ordering.OrderedPrefix"/>); none are lost, whatever the number of dimensions.
    /// </summary>
    /// <remarks>Iceberg's <c>ZOrderByteUtils.interleaveBits</c> over 8-byte columns lays its keys out the same.</remarks>
    /// <param name="coordinates">The coordinates dimension by dimension: dimension d's at [d × points, (d + 1) × points).</param>
    /// <param name="dimensions">The number of dimensions, k.</param>
    /// <param name="keys">Receives the keys one after another: points × 8 × k bytes.</param>
    /// <exception cref="ArgumentException">The coordinates are not points × k, or the keys not points × 8 × k bytes.</exception>
    public static void ZOrder(ReadOnlySpan<ulong> coordinates, int dimensions, Span<byte> keys) => ZOrder(coordinates, dimensions, 64, keys);

    /// <summary>The bytes of a Z-order key of <paramref name="dimensions"/> coordinates of <paramref name="bits"/> bits each.</summary>
    public static int ZOrderWidth(int dimensions, int bits) => (dimensions * bits + 7) / 8;

    /// <summary>
    /// Z-order keys of coordinates of <paramref name="bits"/> bits each, in any number of dimensions, as bytes: each key
    /// is <see cref="ZOrderWidth"/> bytes, the coordinates' bits interleaved high bits first and, within one bit level,
    /// dimension 0 first, zero-padded to the last byte, so that keys compare as unsigned byte strings in the curve's
    /// order. With 64 bits, the keys of <see cref="ZOrder(ReadOnlySpan{ulong}, int, Span{byte})"/>.
    /// </summary>
    /// <param name="coordinates">The coordinates dimension by dimension: dimension d's at [d × points, (d + 1) × points); each below 2^bits.</param>
    /// <param name="dimensions">The number of dimensions, k.</param>
    /// <param name="bits">The bits of a coordinate, 1 to 64.</param>
    /// <param name="keys">Receives the keys one after another: points × <see cref="ZOrderWidth"/> bytes.</param>
    /// <exception cref="ArgumentException">The coordinates are not points × k, or the keys not points × the width.</exception>
    /// <exception cref="ArgumentOutOfRangeException">No dimension, bits outside 1 to 64, or a coordinate of more bits.</exception>
    public static void ZOrder(ReadOnlySpan<ulong> coordinates, int dimensions, int bits, Span<byte> keys)
    {
        if (dimensions < 1) throw new ArgumentOutOfRangeException(nameof(dimensions), "At least one dimension.");
        if (bits is < 1 or > 64) throw new ArgumentOutOfRangeException(nameof(bits), "1 to 64 bits a coordinate.");
        if (coordinates.Length % dimensions != 0) throw new ArgumentException($"{coordinates.Length} coordinates do not make points of {dimensions} dimensions.", nameof(coordinates));
        int points = coordinates.Length / dimensions, width = ZOrderWidth(dimensions, bits);
        if (keys.Length != (long)points * width) throw new ArgumentException($"{points} keys of {width} bytes take {(long)points * width} bytes, not {keys.Length}.", nameof(keys));
        if (bits < 64)
        {
            ulong limit = 1UL << bits;
            foreach (ulong c in coordinates)
            {
                if (c >= limit) throw new ArgumentOutOfRangeException(nameof(coordinates), $"A coordinate is above 2^{bits} - 1.");
            }
        }
        int up = 64 - bits; // each coordinate moved to the top: its high bit first
        if (dimensions <= Spread128Dimensions)
        {
            // A byte level of every coordinate at a time: their k bytes spread k bits apart and merged make k key bytes;
            // the levels past the coordinates' bits hold only zeros and are not computed.
            UInt128[] spread = SpreadTable(dimensions);
            int levels = (bits + 7) / 8;
            Span<byte> full = stackalloc byte[8 * Spread128Dimensions];
            for (int p = 0; p < points; p++)
            {
                for (int level = 0; level < levels; level++)
                {
                    int shift = 56 - 8 * level;
                    UInt128 merged = 0;
                    for (int d = 0; d < dimensions; d++)
                        merged |= spread[(int)(((coordinates[d * points + p] << up) >> shift) & 0xFF)] << (dimensions - 1 - d);
                    Span<byte> bytes = full.Slice(level * dimensions, dimensions);
                    for (int b = 0; b < dimensions; b++) bytes[b] = (byte)(merged >> (8 * (dimensions - 1 - b)));
                }
                full[..width].CopyTo(keys.Slice(p * width, width));
            }
            return;
        }
        // More dimensions than one 128-bit merge holds: bit by bit.
        keys.Clear();
        for (int p = 0; p < points; p++)
        {
            Span<byte> key = keys.Slice(p * width, width);
            int at = 0;
            for (int bit = 63; bit >= up; bit--)
            {
                for (int d = 0; d < dimensions; d++, at++)
                {
                    if ((((coordinates[d * points + p] << up) >> bit) & 1) != 0) key[at >> 3] |= (byte)(0x80 >> (at & 7));
                }
            }
        }
    }

    // The most dimensions whose merged byte level (8 × k bits) fits one 128-bit value.
    private const int Spread128Dimensions = 16;

    /// <summary>
    /// Hilbert keys: the position of each point along a Hilbert curve through the grid of 2^bits cells per
    /// dimension. Unlike Z-order, consecutive keys are always neighbouring cells, so clusters are more compact.
    /// </summary>
    /// <param name="coordinates">The coordinates dimension by dimension, as <see cref="ZOrder(ReadOnlySpan{ulong}, int, int, Span{byte})"/>
    /// takes them: dimension d's at [d × points, (d + 1) × points); each below 2^bits.</param>
    /// <param name="dimensions">The number of dimensions, k.</param>
    /// <param name="bits">Bits per coordinate; dimensions × bits at most 128.</param>
    /// <param name="keys">Receives one key per point.</param>
    /// <exception cref="ArgumentException">The coordinates are not points × k.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The bits do not fit a key, or a coordinate does not fit the bits.</exception>
    public static void Hilbert(ReadOnlySpan<ulong> coordinates, int dimensions, int bits, Span<UInt128> keys)
    {
        int k = dimensions;
        int points = keys.Length;
        Check(coordinates, k, bits, points);
        if (k == 1)
        {
            for (int p = 0; p < points; p++) keys[p] = coordinates[p];
            return;
        }
        UInt128[] spread = SpreadTable(k);
        int bytes = (bits + 7) / 8;
        Span<ulong> x = k <= 32 ? stackalloc ulong[k] : new ulong[k];
        for (int p = 0; p < points; p++)
        {
            for (int d = 0; d < k; d++) x[d] = coordinates[d * points + p];
            AxesToTranspose(x, bits);
            // The transposed form read bit level by bit level, dimension 0 first, is the Hilbert index.
            UInt128 key = 0;
            for (int d = 0; d < k; d++)
            {
                int lane = k - 1 - d;
                for (int j = 0; j < bytes; j++)
                    key |= spread[(int)((x[d] >> (8 * j)) & 0xFF)] << (8 * j * k + lane);
            }
            keys[p] = key;
        }
    }

    /// <summary>
    /// Skilling's transform (AIP Conf. Proc. 707, 2004): turns a point's coordinates in place into the "transposed"
    /// Hilbert index, whose bits interleaved give the index.
    /// </summary>
    private static void AxesToTranspose(Span<ulong> x, int bits)
    {
        int n = x.Length;
        ulong m = 1UL << (bits - 1);
        // Inverse undo excess work.
        for (ulong q = m; q > 1; q >>= 1)
        {
            ulong p = q - 1;
            for (int i = 0; i < n; i++)
            {
                if ((x[i] & q) != 0)
                {
                    x[0] ^= p;
                }
                else
                {
                    ulong t = (x[0] ^ x[i]) & p;
                    x[0] ^= t;
                    x[i] ^= t;
                }
            }
        }
        // Gray encode.
        for (int i = 1; i < n; i++) x[i] ^= x[i - 1];
        ulong flip = 0;
        for (ulong q = m; q > 1; q >>= 1)
        {
            if ((x[n - 1] & q) != 0) flip ^= q - 1;
        }
        for (int i = 0; i < n; i++) x[i] ^= flip;
    }

    private static void Check(ReadOnlySpan<ulong> coordinates, int k, int bits, int points)
    {
        if (k < 1) throw new ArgumentOutOfRangeException(nameof(k), "At least one dimension.");
        if (bits < 1 || bits > BitsPerDimension(k))
            throw new ArgumentOutOfRangeException(nameof(bits), $"{k} dimensions keep 1 to {BitsPerDimension(k)} bits each.");
        if (coordinates.Length != (long)points * k) throw new ArgumentException("Every dimension needs one coordinate per key.", nameof(coordinates));
        ulong limit = bits == 64 ? ulong.MaxValue : (1UL << bits) - 1;
        foreach (ulong v in coordinates)
        {
            if (v > limit) throw new ArgumentOutOfRangeException(nameof(coordinates), $"A coordinate is above 2^{bits} - 1.");
        }
    }

    // For k dimensions: each byte value with its bit j moved to bit j * k, so that a coordinate's bits land k apart.
    private static readonly UInt128[]?[] s_spread = new UInt128[]?[KeyBits + 1];

    private static UInt128[] SpreadTable(int k)
    {
        UInt128[]? table = Volatile.Read(ref s_spread[k]);
        if (table is not null) return table;
        table = new UInt128[256];
        for (int b = 0; b < 256; b++)
        {
            UInt128 v = 0;
            for (int j = 0; j < 8; j++)
            {
                if ((b & (1 << j)) != 0 && j * k < KeyBits) v |= UInt128.One << (j * k);
            }
            table[b] = v;
        }
        Volatile.Write(ref s_spread[k], table);
        return table;
    }
}
