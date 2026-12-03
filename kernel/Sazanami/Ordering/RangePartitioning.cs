using System.Buffers.Binary;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Curves;

namespace Kaminari.Sazanami.Ordering;

/// <summary>
/// The range boundaries of one column, taken from a sample: values are cut into at most a given number of ranges
/// of about equal row counts, and any value of the column maps to the number of its range (a range id). Equal
/// values always share a range; nulls take range 0, with the smallest values. The order is the column's natural
/// order: numbers by value (NaN above every number, -0.0 equal to 0.0), strings and binary by their bytes,
/// decimals by value (one scale per column), dates and timestamps by their stored count (one unit per column).
/// </summary>
public sealed class RangeBoundaries
{
    // How values are compared: by exact 64-bit images (OrderedPrefix, Natural), as 128-bit decimals, or by their bytes.
    private enum Kind { Images, Wide, Bytes }

    private readonly Kind _kind;
    private readonly int _count;
    private readonly ulong[] _images = [];
    private readonly Int128[] _wide = [];
    private readonly byte[] _bytes = [];    // the boundaries' bytes one after another
    private readonly int[] _offsets = [0];  // boundary j: _bytes[_offsets[j] .. _offsets[j + 1]]

    private RangeBoundaries(Kind kind, int count, ulong[] images, Int128[] wide, byte[] bytes, int[] offsets) =>
        (_kind, _count, _images, _wide, _bytes, _offsets) = (kind, count, images, wide, bytes, offsets);

    /// <summary>The number of ranges: one more than the boundaries.</summary>
    public int RangeCount => _count + 1;

    /// <summary>Boundaries for at most <paramref name="maxRanges"/> ranges, from a sample of the column's values.</summary>
    /// <exception cref="NotSupportedException">The column's type has no order here.</exception>
    public static RangeBoundaries FromSample(IArrowArray sample, int maxRanges)
    {
        ArgumentNullException.ThrowIfNull(sample);
        if (maxRanges < 1) throw new ArgumentOutOfRangeException(nameof(maxRanges), "At least one range.");
        Kind kind = KindOf(sample);
        int n = sample.Length;
        bool nulls = sample.NullCount > 0;
        switch (kind)
        {
            case Kind.Images:
            {
                using var images = new NativeArray<ulong>(n);
                Span<ulong> all = images.AsSpan(0, n);
                OrderedPrefix.Write(sample, all);
                int count = 0;
                for (int i = 0; i < n; i++)
                {
                    if (!nulls || !sample.IsNull(i)) all[count++] = all[i];
                }
                Span<ulong> sorted = all[..count];
                sorted.Sort();
                ulong[] cuts = Cuts<ulong>(sorted, maxRanges);
                return new RangeBoundaries(kind, cuts.Length, cuts, [], [], [0]);
            }
            case Kind.Wide:
            {
                using var values = new NativeArray<Int128>(n);
                ReadOnlySpan<byte> raw = DecimalBytes(sample);
                int count = 0;
                for (int i = 0; i < n; i++)
                {
                    if (!nulls || !sample.IsNull(i)) values[count++] = Decimal(raw, i);
                }
                Span<Int128> sorted = values.AsSpan(0, count);
                sorted.Sort();
                Int128[] cuts = Cuts<Int128>(sorted, maxRanges);
                return new RangeBoundaries(kind, cuts.Length, [], cuts, [], [0]);
            }
            default:
            {
                // The non-null values' positions, sorted by their bytes; the boundaries' bytes copied out.
                using var positions = new NativeArray<int>(n);
                int count = 0;
                for (int i = 0; i < n; i++)
                {
                    if (!nulls || !sample.IsNull(i)) positions[count++] = i;
                }
                Span<int> sorted = positions.AsSpan(0, count);
                sorted.Sort(new ByBytes(sample));
                List<int> picked = [];
                int length = 0;
                for (int r = 1; r < maxRanges && count > 0; r++)
                {
                    int at = sorted[(int)((long)r * count / maxRanges)];
                    ReadOnlySpan<byte> value = ArrowBytes.Of(sample, at);
                    if (value.SequenceEqual(ArrowBytes.Of(sample, sorted[0]))
                        || (picked.Count > 0 && value.SequenceEqual(ArrowBytes.Of(sample, picked[^1])))) continue;
                    picked.Add(at);
                    length += value.Length;
                }
                byte[] bytes = new byte[length];
                int[] offsets = new int[picked.Count + 1];
                for (int j = 0; j < picked.Count; j++)
                {
                    ReadOnlySpan<byte> value = ArrowBytes.Of(sample, picked[j]);
                    value.CopyTo(bytes.AsSpan(offsets[j]));
                    offsets[j + 1] = offsets[j] + value.Length;
                }
                return new RangeBoundaries(kind, picked.Count, [], [], bytes, offsets);
            }
        }
    }

    // The boundaries of sorted values: the value at each cut (as Spark's range bounds), so that a cut inside a run of
    // equal values starts the range at the run; none equal to the smallest value (the first range would be empty) or to
    // the boundary before (equal values never straddle one).
    private static T[] Cuts<T>(ReadOnlySpan<T> sorted, int maxRanges) where T : IEqualityOperators<T, T, bool>
    {
        List<T> picked = [];
        for (int r = 1; r < maxRanges && sorted.Length > 0; r++)
        {
            T value = sorted[(int)((long)r * sorted.Length / maxRanges)];
            if (value == sorted[0] || (picked.Count > 0 && value == picked[^1])) continue;
            picked.Add(value);
        }
        return [.. picked];
    }

    /// <summary>The range id of every value (nulls: 0).</summary>
    /// <exception cref="ArgumentException">Fewer ids than values, or values of another kind than the sample's.</exception>
    public void Assign(IArrowArray column, Span<uint> ids)
    {
        ArgumentNullException.ThrowIfNull(column);
        if (ids.Length < column.Length) throw new ArgumentException("Fewer ids than values.", nameof(ids));
        if (KindOf(column) != _kind)
            throw new ArgumentException($"Values of type {column.Data.DataType.Name} do not compare with these boundaries' values.", nameof(column));
        int n = column.Length;
        bool nulls = column.NullCount > 0;
        switch (_kind)
        {
            case Kind.Images:
            {
                using var scratch = new NativeArray<ulong>(n);
                Span<ulong> images = scratch.AsSpan(0, n);
                OrderedPrefix.Write(column, images);
                ReadOnlySpan<ulong> boundaries = _images;
                for (int i = 0; i < n; i++) ids[i] = (uint)UpperBound(boundaries, images[i]);
                break;
            }
            case Kind.Wide:
            {
                ReadOnlySpan<Int128> boundaries = _wide;
                ReadOnlySpan<byte> values = DecimalBytes(column);
                for (int i = 0; i < n; i++) ids[i] = (uint)UpperBound(boundaries, Decimal(values, i));
                break;
            }
            default:
                for (int i = 0; i < n; i++) ids[i] = (uint)UpperBound(ArrowBytes.Of(column, i));
                break;
        }
        if (!nulls) return;
        for (int i = 0; i < n; i++)
        {
            if (column.IsNull(i)) ids[i] = 0;
        }
    }

    // The number of boundaries at most the value.
    private static int UpperBound<T>(ReadOnlySpan<T> boundaries, T value) where T : IComparisonOperators<T, T, bool>
    {
        int lo = 0, hi = boundaries.Length;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (boundaries[mid] <= value) lo = mid + 1;
            else hi = mid;
        }
        return lo;
    }

    private int UpperBound(ReadOnlySpan<byte> value)
    {
        int lo = 0, hi = _count;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (_bytes.AsSpan(_offsets[mid], _offsets[mid + 1] - _offsets[mid]).SequenceCompareTo(value) <= 0) lo = mid + 1;
            else hi = mid;
        }
        return lo;
    }

    // Integers, booleans, dates, times, timestamps, durations and floating-point numbers compare by their exact images
    // (NaN above every number, -0.0 equal to 0.0); 128-bit decimals by value; strings and binary by their bytes.
    private static Kind KindOf(IArrowArray array) => array switch
    {
        Int8Array or Int16Array or Int32Array or Int64Array or UInt8Array or UInt16Array or UInt32Array or UInt64Array => Kind.Images,
        BooleanArray or Date32Array or Date64Array or TimestampArray or Time32Array or Time64Array or DurationArray => Kind.Images,
        FloatArray or DoubleArray => Kind.Images,
        Decimal128Array => Kind.Wide,
        BinaryArray or LargeBinaryArray or BinaryViewArray => Kind.Bytes,
        _ => throw new NotSupportedException($"Values of type {array.Data.DataType.Name} have no order for clustering."),
    };

    // A 128-bit decimal array's values, from its first (16 bytes each, little-endian).
    private static ReadOnlySpan<byte> DecimalBytes(IArrowArray array) =>
        ((Decimal128Array)array).ValueBuffer.Span.Slice(array.Offset * 16, array.Length * 16);

    private static Int128 Decimal(ReadOnlySpan<byte> values, int i) => BinaryPrimitives.ReadInt128LittleEndian(values.Slice(i * 16, 16));

    // Positions of a string or binary array, ordered by their values' bytes.
    private readonly struct ByBytes(IArrowArray values) : IComparer<int>
    {
        public int Compare(int a, int b) => ArrowBytes.Of(values, a).SequenceCompareTo(ArrowBytes.Of(values, b));
    }
}

/// <summary>
/// Curve keys of rows from their range ids (one per column), as Spark's multi-dimensional clustering makes them.
/// Liquid clustering: the ids placed along a Hilbert curve, a random byte added to spread rows with equal ids, rows
/// assigned to buckets by key range, the bucket boundaries taken from a sample's keys; rows are not sorted within a
/// bucket (Spark's default). Z-ordering: the ids, scaled to one width, interleaved into byte keys rows are sorted by.
/// </summary>
public static class ClusteringKeys
{
    /// <summary>
    /// A range id spread over <paramref name="bits"/> bits: 0 stays 0, the last of <paramref name="ranges"/> becomes
    /// 2^bits − 1, the others in proportion. A curve then gives every column the whole width whatever its number of
    /// ranges: a column of few ranges would otherwise stay in the low bits, below those of a column of many, and
    /// cluster nothing.
    /// </summary>
    /// <param name="id">The range id, below <paramref name="ranges"/>.</param>
    /// <param name="ranges">The column's number of ranges.</param>
    /// <param name="bits">The width, 1 to 32 bits.</param>
    public static ulong Scaled(uint id, int ranges, int bits) =>
        ranges <= 1 ? 0 : (ulong)id * ((1UL << bits) - 1) / (ulong)(ranges - 1);

    /// <summary>
    /// The Z-order key of every row of <paramref name="columns"/>: each value's range id (from the column's
    /// <paramref name="boundaries"/>), scaled to the bits of the most ranges (<see cref="Scaled"/>), the ids interleaved
    /// (<see cref="SpaceFillingCurve.ZOrder(ReadOnlySpan{ulong}, int, int, Span{byte})"/>, column 0 first). Keys compare as
    /// unsigned byte strings; nulls take range 0, with the smallest values. Built in native memory.
    /// </summary>
    /// <param name="columns">One array per column, as long as each other.</param>
    /// <param name="boundaries">The range boundaries of each column, in the same order.</param>
    /// <exception cref="ArgumentException">The arrays are not one per boundaries, or not as long as each other.</exception>
    public static FixedSizeBinaryArray ZOrderKeys(IReadOnlyList<IArrowArray> columns, IReadOnlyList<RangeBoundaries> boundaries)
    {
        int rows = columns is { Count: > 0 } ? columns[0].Length : 0;
        int k = CheckColumns(columns, boundaries, rows);
        int bits = BitsFor(boundaries.Max(static b => b.RangeCount));
        using var ids = new NativeArray<uint>(rows);
        using var coordinates = new NativeArray<ulong>(checked(rows * k));
        for (int c = 0; c < k; c++)
        {
            Span<uint> id = ids.AsSpan(0, rows);
            boundaries[c].Assign(columns[c], id);
            Span<ulong> to = coordinates.AsSpan(c * rows, rows);
            int ranges = boundaries[c].RangeCount;
            for (int i = 0; i < rows; i++) to[i] = Scaled(id[i], ranges, bits);
        }
        using var builder = new NativeFixedSizeBinaryBuilder(new FixedSizeBinaryType(SpaceFillingCurve.ZOrderWidth(k, bits)));
        SpaceFillingCurve.ZOrder(coordinates.AsSpan(0, rows * k), k, bits, builder.AppendSlots(rows));
        return (FixedSizeBinaryArray)builder.ExportArray();
    }

    // One array per boundaries, every one of the rows' length: the number of columns.
    private static int CheckColumns(IReadOnlyList<IArrowArray> columns, IReadOnlyList<RangeBoundaries> boundaries, int rows)
    {
        ArgumentNullException.ThrowIfNull(columns);
        ArgumentNullException.ThrowIfNull(boundaries);
        int k = boundaries.Count;
        if (k == 0 || columns.Count != k) throw new ArgumentException($"{columns.Count} arrays for {k} columns.", nameof(columns));
        foreach (IArrowArray column in columns)
        {
            if (column.Length != rows) throw new ArgumentException("The arrays are not as long as each other or as the keys.", nameof(columns));
        }
        return k;
    }

    /// <summary>The bits a range id takes for <paramref name="ranges"/> ranges.</summary>
    public static int BitsFor(int ranges) => Math.Max(1, 32 - BitOperations.LeadingZeroCount((uint)Math.Max(1, ranges - 1)));

    /// <summary>
    /// The liquid clustering key of every row of <paramref name="columns"/>: the Hilbert index of its range ids (from the
    /// columns' <paramref name="boundaries"/>, in the bits of the most ranges), shifted up by 8 bits for a noise byte.
    /// Nulls take range 0, with the smallest values.
    /// </summary>
    /// <param name="columns">One array per column, each as long as <paramref name="keys"/>.</param>
    /// <param name="boundaries">The range boundaries of each column, in the same order.</param>
    /// <param name="noise">The noise bytes' source; null for none (keys then differ only by their ids).</param>
    /// <param name="keys">Receives one key per row.</param>
    /// <exception cref="ArgumentException">The arrays are not one per boundaries or not as long as the keys, or their
    /// range ids do not fit a key (columns × bits above 56).</exception>
    public static void HilbertKeys(IReadOnlyList<IArrowArray> columns, IReadOnlyList<RangeBoundaries> boundaries, Random? noise, Span<ulong> keys)
    {
        int k = CheckColumns(columns, boundaries, keys.Length);
        int bits = BitsFor(boundaries.Max(static b => b.RangeCount));
        if (k * bits > 56) throw new ArgumentException($"{k} columns of {bits} bits do not fit a key.", nameof(columns));
        int rows = keys.Length;
        using var ids = new NativeArray<uint>(rows);
        using var coordinates = new NativeArray<ulong>(checked(rows * k));
        using var curve = new NativeArray<UInt128>(rows);
        for (int c = 0; c < k; c++)
        {
            Span<uint> id = ids.AsSpan(0, rows);
            boundaries[c].Assign(columns[c], id);
            Span<ulong> to = coordinates.AsSpan(c * rows, rows);
            for (int i = 0; i < rows; i++) to[i] = id[i];
        }
        Span<UInt128> index = curve.AsSpan(0, rows);
        SpaceFillingCurve.Hilbert(coordinates.AsSpan(0, rows * k), k, bits, index);
        for (int p = 0; p < rows; p++) keys[p] = ((ulong)index[p] << 8) | (byte)(noise?.Next(256) ?? 0);
    }

    /// <summary>
    /// The bucket of every row of <paramref name="columns"/>: its <see cref="HilbertKeys"/> key placed among the
    /// <paramref name="bucketBoundaries"/> (<see cref="Bucket"/>). Built in native memory.
    /// </summary>
    /// <exception cref="ArgumentException">As <see cref="HilbertKeys"/>.</exception>
    public static UInt32Array Buckets(
        IReadOnlyList<IArrowArray> columns, IReadOnlyList<RangeBoundaries> boundaries, ReadOnlySpan<ulong> bucketBoundaries, Random? noise)
    {
        ArgumentNullException.ThrowIfNull(columns);
        int rows = columns.Count > 0 ? columns[0].Length : 0;
        using var keys = new NativeArray<ulong>(rows);
        Span<ulong> key = keys.AsSpan(0, rows);
        HilbertKeys(columns, boundaries, noise, key);
        using var builder = new NativeFixedWidthBuilder<uint>(UInt32Type.Default);
        Span<uint> buckets = builder.AppendSlots(rows);
        for (int p = 0; p < rows; p++) buckets[p] = Bucket(bucketBoundaries, key[p]);
        return (UInt32Array)builder.ExportArray();
    }

    /// <summary>
    /// Boundaries for at most <paramref name="buckets"/> buckets of about equal row counts, from the
    /// <see cref="HilbertKeys"/> keys of a sample's rows.
    /// </summary>
    /// <exception cref="ArgumentException">As <see cref="HilbertKeys"/>.</exception>
    public static ulong[] BucketBoundaries(
        IReadOnlyList<IArrowArray> sample, IReadOnlyList<RangeBoundaries> boundaries, int buckets, Random? noise)
    {
        ArgumentNullException.ThrowIfNull(sample);
        int rows = sample.Count > 0 ? sample[0].Length : 0;
        using var keys = new NativeArray<ulong>(rows);
        Span<ulong> key = keys.AsSpan(0, rows);
        HilbertKeys(sample, boundaries, noise, key);
        return BucketBoundaries(key, buckets);
    }

    /// <summary>
    /// Boundaries for at most <paramref name="buckets"/> buckets of about equal row counts, from a sample's keys.
    /// </summary>
    public static ulong[] BucketBoundaries(ReadOnlySpan<ulong> sampleKeys, int buckets)
    {
        if (buckets < 1) throw new ArgumentOutOfRangeException(nameof(buckets), "At least one bucket.");
        using var copy = new NativeArray<ulong>(sampleKeys.Length);
        Span<ulong> sorted = copy.AsSpan(0, sampleKeys.Length);
        sampleKeys.CopyTo(sorted);
        sorted.Sort();
        List<ulong> boundaries = [];
        for (int b = 1; b < buckets && sorted.Length > 0; b++)
        {
            ulong at = sorted[(int)((long)b * sorted.Length / buckets)];
            // A boundary starts a bucket: never at the smallest key (an empty first bucket) nor twice.
            if (at > sorted[0] && (boundaries.Count == 0 || boundaries[^1] < at)) boundaries.Add(at);
        }
        return [.. boundaries];
    }

    /// <summary>The bucket of a key: the number of boundaries at most the key.</summary>
    public static uint Bucket(ReadOnlySpan<ulong> boundaries, ulong key)
    {
        int lo = 0, hi = boundaries.Length;
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (boundaries[mid] <= key) lo = mid + 1;
            else hi = mid;
        }
        return (uint)lo;
    }
}
