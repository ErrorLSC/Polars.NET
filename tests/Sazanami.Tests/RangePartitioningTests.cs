using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Ordering;

namespace Sazanami.Tests;

public class RangePartitioningTests
{
    private static uint[] Ids(RangeBoundaries boundaries, IArrowArray values)
    {
        var ids = new uint[values.Length];
        boundaries.Assign(values, ids);
        return ids;
    }

    private static Int32Array Ints(params int?[] values)
    {
        var b = new Int32Array.Builder();
        foreach (int? v in values)
        {
            if (v is int i) b.Append(i);
            else b.AppendNull();
        }
        return b.Build();
    }

    [Fact]
    public void Ranges_HoldAboutEqualCounts_AndKeepTheOrder()
    {
        Int32Array sample = Ints([.. Enumerable.Range(0, 100).Select(i => (int?)i)]);
        RangeBoundaries boundaries = RangeBoundaries.FromSample(sample, 4);
        Assert.Equal(4, boundaries.RangeCount);
        uint[] ids = Ids(boundaries, sample);
        Assert.Equal([25, 25, 25, 25], ids.GroupBy(i => i).OrderBy(g => g.Key).Select(g => g.Count()));
        Assert.True(ids.Zip(ids.Skip(1)).All(p => p.First <= p.Second));
        // Values outside the sample fall into the end ranges.
        Assert.Equal([0u, 3u], Ids(boundaries, Ints(-1000, 1000)));
    }

    [Fact]
    public void EqualValues_ShareARange_AndNullsTakeTheFirst()
    {
        // Mostly one value: it is never split, so fewer ranges than asked.
        Int32Array sample = Ints([.. Enumerable.Repeat((int?)7, 90), .. Enumerable.Range(0, 10).Select(i => (int?)(100 + i)), null, null]);
        RangeBoundaries boundaries = RangeBoundaries.FromSample(sample, 10);
        uint[] ids = Ids(boundaries, Ints(7, 7, 100, 109, null));
        Assert.Equal(ids[0], ids[1]);
        Assert.True(ids[2] > ids[0] && ids[3] >= ids[2]);
        Assert.Equal(0u, ids[4]);
        Assert.True(boundaries.RangeCount <= 10);

        RangeBoundaries single = RangeBoundaries.FromSample(Ints(5, 5, 5), 8);
        Assert.Equal(1, single.RangeCount);
        Assert.Equal([0u, 0u, 0u], Ids(single, Ints(1, 5, 9)));

        RangeBoundaries empty = RangeBoundaries.FromSample(Ints(null, null), 8);
        Assert.Equal(1, empty.RangeCount);
    }

    [Fact]
    public void RepeatedValues_AreCutIntoTheRangesAsked()
    {
        // 100 values, 30 times each: every cut falls inside a run of equal values, which then starts the range (cuts
        // there used to be dropped: one range).
        Int32Array sample = Ints([.. Enumerable.Range(0, 3000).Select(i => (int?)(i / 30))]);
        RangeBoundaries boundaries = RangeBoundaries.FromSample(sample, 7);
        Assert.Equal(7, boundaries.RangeCount);
        uint[] ids = Ids(boundaries, sample);
        Assert.True(ids.Zip(ids.Skip(1)).All(p => p.First <= p.Second));
        Assert.Equal(7, ids.Distinct().Count());
        // Values the sample holds 30 times keep one range each.
        Assert.All(ids.Chunk(30), run => Assert.Single(run.Distinct()));

        // Two values, unevenly: two ranges, the smaller value alone in the first.
        RangeBoundaries two = RangeBoundaries.FromSample(Ints([.. Enumerable.Range(0, 1000).Select(i => (int?)(i < 517 ? 0 : 1))]), 7);
        Assert.Equal(2, two.RangeCount);
        Assert.Equal([0u, 1u], Ids(two, Ints(0, 1)));
    }

    [Fact]
    public void Strings_OrderByTheirBytes_AndDoublesPutNaNLast()
    {
        var strings = new StringArray.Builder().AppendRange(["b", "a", "ab", "c", "aa", "bb"]).Build();
        RangeBoundaries s = RangeBoundaries.FromSample(strings, 3);
        uint[] ids = Ids(s, new StringArray.Builder().AppendRange(["a", "aa", "ab", "b", "bb", "c"]).Build());
        Assert.True(ids.Zip(ids.Skip(1)).All(p => p.First <= p.Second));
        Assert.True(ids[^1] > ids[0]);

        var doubles = new DoubleArray.Builder().AppendRange([1.0, double.NaN, -2.0, 0.0, -0.0, 3.0]).Build();
        RangeBoundaries d = RangeBoundaries.FromSample(doubles, 6);
        uint[] dIds = Ids(d, new DoubleArray.Builder().AppendRange([-2.0, -0.0, 0.0, 1.0, 3.0, double.NaN]).Build());
        Assert.Equal(dIds[1], dIds[2]); // -0.0 equals 0.0
        Assert.True(dIds[5] > dIds[4]); // NaN above every number
    }

    [Fact]
    public void Decimals_OrderByValue()
    {
        var type = new Apache.Arrow.Types.Decimal128Type(20, 2);
        var b = new Decimal128Array.Builder(type);
        decimal[] sample = [3.50m, -1.25m, 100m, 0m, 2m];
        foreach (decimal v in sample) b.Append(v);
        RangeBoundaries boundaries = RangeBoundaries.FromSample(b.Build(), 5);
        var probe = new Decimal128Array.Builder(type);
        decimal[] probes = [-1.25m, 0m, 2m, 3.50m, 100m];
        foreach (decimal v in probes) probe.Append(v);
        Assert.Equal([0u, 1u, 2u, 3u, 4u], Ids(boundaries, probe.Build()));
    }

    [Fact]
    public void Keys_FollowTheHilbertCurve_AndBucketsSplitBySampledKeys()
    {
        Assert.Equal(10, ClusteringKeys.BitsFor(1000));
        Assert.Equal(1, ClusteringKeys.BitsFor(1));
        Assert.Equal(1, ClusteringKeys.BitsFor(2));

        // Without noise: neighbouring cells get keys one curve step apart (the low byte is the noise byte), column 0 first.
        Int32Array x = Ints(0, 0, 1, 1), y = Ints(0, 1, 1, 0);
        RangeBoundaries[] cells = [RangeBoundaries.FromSample(x, 1000), RangeBoundaries.FromSample(y, 1000)];
        var keys = new ulong[4];
        ClusteringKeys.HilbertKeys([x, y], cells, null, keys);
        Assert.Equal([0UL, 1UL << 8, 2UL << 8, 3UL << 8], keys);
        // Six columns of 10 bits (a thousand ranges) do not fit a key; nor do keys of another length than the rows.
        Int32Array wide = Ints([.. Enumerable.Range(0, 1000).Select(i => (int?)i)]);
        RangeBoundaries thousand = RangeBoundaries.FromSample(wide, 1000);
        Assert.Throws<ArgumentException>(() => ClusteringKeys.HilbertKeys([wide, wide, wide, wide, wide, wide], [.. Enumerable.Repeat(thousand, 6)], null, new ulong[1000]));
        Assert.Throws<ArgumentException>(() => ClusteringKeys.HilbertKeys([x, y], cells, null, new ulong[3]));

        ulong[] sample = [.. Enumerable.Range(0, 1000).Select(i => (ulong)i * 7)];
        ulong[] boundaries = ClusteringKeys.BucketBoundaries(sample, 4);
        Assert.Equal(3, boundaries.Length);
        var counts = new int[4];
        foreach (ulong k in sample) counts[ClusteringKeys.Bucket(boundaries, k)]++;
        Assert.All(counts, c => Assert.Equal(250, c));
        // Keys all alike: one bucket.
        Assert.Empty(ClusteringKeys.BucketBoundaries([5, 5, 5, 5], 4));
    }

    [Fact]
    public void Scaled_SpreadsRangeIdsOverTheWholeWidth()
    {
        Assert.Equal(0UL, ClusteringKeys.Scaled(0, 1000, 10));
        Assert.Equal(1023UL, ClusteringKeys.Scaled(999, 1000, 10));
        Assert.Equal(511UL, ClusteringKeys.Scaled(50, 101, 10)); // 50 × 1023 / 100
        Assert.Equal(1023UL, ClusteringKeys.Scaled(1, 2, 10));   // two ranges: the two ends
        Assert.Equal(0UL, ClusteringKeys.Scaled(0, 1, 10));      // one range: nothing to spread
        Assert.Equal((ulong)uint.MaxValue, ClusteringKeys.Scaled(999, 1000, 32));
    }

    [Fact]
    public void ZOrderKeys_ScaleEveryColumnToOneWidth_AndInterleaveColumn0First()
    {
        // a: two values (two ranges); b: a thousand (10 bits). Scaled, a's id is 0 or 1023: its top bit leads the key.
        Int32Array a = Ints([.. Enumerable.Range(0, 1000).Select(i => (int?)(i % 2))]);
        Int32Array b = Ints([.. Enumerable.Range(0, 1000).Select(i => (int?)(999 - i))]);
        RangeBoundaries[] boundaries = [RangeBoundaries.FromSample(a, 1000), RangeBoundaries.FromSample(b, 1000)];
        Assert.Equal(2, boundaries[0].RangeCount);
        Assert.Equal(1000, boundaries[1].RangeCount);

        using FixedSizeBinaryArray keys = ClusteringKeys.ZOrderKeys([a, b], boundaries);

        Assert.Equal(1000, keys.Length);
        Assert.Equal(3, ((FixedSizeBinaryType)keys.Data.DataType).ByteWidth); // 2 × 10 bits
        uint[] idsA = Ids(boundaries[0], a), idsB = Ids(boundaries[1], b);
        for (int i = 0; i < 1000; i++)
        {
            ulong x = ClusteringKeys.Scaled(idsA[i], 2, 10), y = ClusteringKeys.Scaled(idsB[i], 1000, 10);
            byte[] expected = new byte[3];
            for (int bit = 9, at = 0; bit >= 0; bit--, at += 2)
            {
                if (((x >> bit) & 1) != 0) expected[at / 8] |= (byte)(0x80 >> (at % 8));
                if (((y >> bit) & 1) != 0) expected[(at + 1) / 8] |= (byte)(0x80 >> ((at + 1) % 8));
            }
            Assert.Equal(expected, keys.GetBytes(i).ToArray());
        }
        // Sorted by key, every row of a's first value comes before every row of its second: a column of two values
        // splits the order in half (unscaled, its one bit would be the key's last).
        int[] order = [.. Enumerable.Range(0, 1000).OrderBy(i => Convert.ToHexString(keys.GetBytes(i)), StringComparer.Ordinal)];
        Assert.Equal(500, order.TakeWhile(i => a.GetValue(i) == 0).Count());
    }

    [Fact]
    public void ZOrderKeys_PutNullsWithTheSmallestValues_AndCheckTheirInputs()
    {
        Int32Array a = Ints(3, null, 1, 2);
        RangeBoundaries[] boundaries = [RangeBoundaries.FromSample(a, 1000)];
        using (FixedSizeBinaryArray keys = ClusteringKeys.ZOrderKeys([a], boundaries))
        {
            Assert.Equal(keys.GetBytes(2).ToArray(), keys.GetBytes(1).ToArray()); // null as 1
            Assert.True(keys.GetBytes(2).SequenceCompareTo(keys.GetBytes(3)) < 0);
            Assert.True(keys.GetBytes(3).SequenceCompareTo(keys.GetBytes(0)) < 0);
        }
        using (FixedSizeBinaryArray none = ClusteringKeys.ZOrderKeys([Ints()], [RangeBoundaries.FromSample(Ints(), 1000)]))
            Assert.Equal(0, none.Length);
        Assert.Throws<ArgumentException>(() => ClusteringKeys.ZOrderKeys([a, a], boundaries));
        Assert.Throws<ArgumentException>(() => ClusteringKeys.ZOrderKeys([], []));
        Assert.Throws<ArgumentException>(() => ClusteringKeys.ZOrderKeys([a, Ints(1)], [boundaries[0], boundaries[0]]));
    }

    [Fact]
    public void Buckets_PlaceEveryRowsKey_AmongTheSampledBoundaries()
    {
        var random = new Random(3);
        using Int32Array a = new Int32Array.Builder().AppendRange(Enumerable.Range(0, 5000).Select(_ => random.Next(300))).Build(PooledArrowAllocator.Instance);
        using StringArray b = new StringArray.Builder().AppendRange(Enumerable.Range(0, 5000).Select(_ => $"customer_{random.Next(2000):D5}")).Build(PooledArrowAllocator.Instance);
        IArrowArray[] columns = [a, b];
        RangeBoundaries[] boundaries = [RangeBoundaries.FromSample(a, 1000), RangeBoundaries.FromSample(b, 1000)];
        var keys = new ulong[5000];
        ClusteringKeys.HilbertKeys(columns, boundaries, null, keys);
        ulong[] bucketBoundaries = ClusteringKeys.BucketBoundaries(columns, boundaries, 5, null);
        Assert.Equal(ClusteringKeys.BucketBoundaries(keys, 5), bucketBoundaries);
        Assert.Equal(4, bucketBoundaries.Length);

        using UInt32Array buckets = ClusteringKeys.Buckets(columns, boundaries, bucketBoundaries, null);

        Assert.Equal(5000, buckets.Length);
        Assert.Equal(0, buckets.NullCount);
        Assert.Equal(keys.Select(k => ClusteringKeys.Bucket(bucketBoundaries, k)), buckets.Values.ToArray());
        // The sample is every row: buckets of about equal counts.
        Assert.All(buckets.Values.ToArray().CountBy(i => i), c => Assert.InRange(c.Value, 800, 1200));
        // Noise moves only the low byte: the same buckets but at their edges.
        using UInt32Array noisy = ClusteringKeys.Buckets(columns, boundaries, bucketBoundaries, new Random(1));
        Assert.True(buckets.Values.ToArray().Zip(noisy.Values.ToArray()).Count(p => p.First != p.Second) < 250);
    }

    [Fact]
    public void Numbers_CompareByValue_WhateverTheirWidth()
    {
        // Unsigned 64-bit values above long.MaxValue come last.
        using UInt64Array unsigned = new UInt64Array.Builder().AppendRange([ulong.MaxValue, 0, (ulong)long.MaxValue + 1, 1, long.MaxValue])
            .Build(PooledArrowAllocator.Instance);
        RangeBoundaries u = RangeBoundaries.FromSample(unsigned, 5);
        Assert.Equal([4u, 0u, 3u, 1u, 2u], Ids(u, unsigned));

        // Floats as doubles: negatives below -0.0 = 0.0, infinity below NaN.
        using FloatArray floats = new FloatArray.Builder().AppendRange([-3f, -1f, -0f, 0f, 2f, float.PositiveInfinity, float.NaN])
            .Build(PooledArrowAllocator.Instance);
        RangeBoundaries f = RangeBoundaries.FromSample(floats, 7);
        Assert.Equal(6, f.RangeCount);
        Assert.Equal([0u, 1u, 2u, 2u, 3u, 4u, 5u], Ids(f, floats));

        // Booleans: false below true, nulls with the smallest.
        using BooleanArray bools = new BooleanArray.Builder().Append(true).AppendNull().Append(false).Append(true).Build(PooledArrowAllocator.Instance);
        RangeBoundaries t = RangeBoundaries.FromSample(bools, 2);
        Assert.Equal([1u, 0u, 0u, 1u], Ids(t, bools));

        // Timestamps by their count.
        using TimestampArray times = new TimestampArray.Builder(TimeUnit.Microsecond, "UTC")
            .Append(DateTimeOffset.FromUnixTimeSeconds(30)).Append(DateTimeOffset.FromUnixTimeSeconds(-10)).Append(DateTimeOffset.FromUnixTimeSeconds(20))
            .Build(PooledArrowAllocator.Instance);
        Assert.Equal([2u, 0u, 1u], Ids(RangeBoundaries.FromSample(times, 3), times));
    }

    [Fact]
    public void EveryLayoutOfAString_TakesTheSameRanges()
    {
        // Long values sharing their first nine bytes, short ones (inline in a view), the empty string, non-ASCII.
        var random = new Random(9);
        string?[] values = [.. Enumerable.Range(0, 400).Select(i => i % 37 == 0 ? null
            : (i % 5) switch { 0 => "", 1 => $"c{random.Next(50)}", 2 => $"é字{random.Next(50)}", _ => $"customer_{random.Next(500):D5}" })];
        var plain = new StringArray.Builder();
        var large = new LargeStringArray.Builder();
        var views = new StringViewArray.Builder();
        var binary = new BinaryArray.Builder();
        foreach (string? v in values)
        {
            if (v is null)
            {
                plain.AppendNull();
                large.AppendNull();
                views.AppendNull();
                binary.AppendNull();
            }
            else
            {
                plain.Append(v);
                large.Append(v);
                views.Append(v);
                binary.Append(System.Text.Encoding.UTF8.GetBytes(v).AsSpan());
            }
        }
        using StringArray p = plain.Build(PooledArrowAllocator.Instance);
        using LargeStringArray l = large.Build(PooledArrowAllocator.Instance);
        using StringViewArray w = views.Build(PooledArrowAllocator.Instance);
        using BinaryArray bin = binary.Build(PooledArrowAllocator.Instance);
        RangeBoundaries boundaries = RangeBoundaries.FromSample(p, 20);
        // A fifth of the values are the empty string, the smallest: the cuts inside their run start no range.
        Assert.InRange(boundaries.RangeCount, 15, 19);
        uint[] expected = Ids(boundaries, p);
        // The ids keep the bytes' order, and nulls take range 0.
        int[] at = [.. Enumerable.Range(0, values.Length).Where(i => values[i] is not null).OrderBy(i => values[i], StringComparer.Ordinal)];
        Assert.True(at.Zip(at.Skip(1)).All(q => expected[q.First] <= expected[q.Second]));
        Assert.All(Enumerable.Range(0, values.Length).Where(i => values[i] is null), i => Assert.Equal(0u, expected[i]));
        foreach (IArrowArray layout in (IArrowArray[])[l, w, bin])
        {
            Assert.Equal(expected, Ids(boundaries, layout));
            RangeBoundaries own = RangeBoundaries.FromSample(layout, 20);
            Assert.Equal(boundaries.RangeCount, own.RangeCount);
            Assert.Equal(expected, Ids(own, p));
        }
    }

    [Fact]
    public void SlicedArrays_AreReadFromWhereTheyAreCut()
    {
        // Each array: three values outside the others' span, the values (nulls among them), two more outside; its slice
        // must sample and range as the values alone do.
        var random = new Random(4);
        int?[] values = [.. Enumerable.Range(0, 60).Select(i => i % 7 == 3 ? null : (int?)random.Next(20))];
        int?[] padded = [-1000, 1000, null, .. values, 5000, -5000];
        var type = new Decimal128Type(20, 2);
        Same(() => new Int32Array.Builder(), (b, v) => b.Append(v), b => b.AppendNull(), b => b.Build(PooledArrowAllocator.Instance));
        Same(() => new Decimal128Array.Builder(type), (b, v) => b.Append(v * 1.25m), b => b.AppendNull(), b => b.Build(PooledArrowAllocator.Instance));
        Same(() => new StringArray.Builder(), (b, v) => b.Append($"customer_{v:D5}"), b => b.AppendNull(), b => b.Build(PooledArrowAllocator.Instance));
        Same(() => new BooleanArray.Builder(), (b, v) => b.Append(v % 2 == 0), b => b.AppendNull(), b => b.Build(PooledArrowAllocator.Instance));

        void Same<TBuilder, TArray>(Func<TBuilder> builder, Action<TBuilder, int> append, Action<TBuilder> appendNull, Func<TBuilder, TArray> build)
            where TArray : Apache.Arrow.Array
        {
            using TArray alone = Build(values), whole = Build(padded);
            using IArrowArray slice = whole.Slice(3, values.Length);
            RangeBoundaries a = RangeBoundaries.FromSample(alone, 5), b = RangeBoundaries.FromSample(slice, 5);
            Assert.Equal(a.RangeCount, b.RangeCount);
            uint[] expected = Ids(a, alone);
            Assert.Equal(expected, Ids(a, slice));
            Assert.Equal(expected, Ids(b, slice));

            TArray Build(int?[] of)
            {
                TBuilder b = builder();
                foreach (int? v in of)
                {
                    if (v is int i) append(b, i);
                    else appendNull(b);
                }
                return build(b);
            }
        }
    }

    [Fact]
    public void ValuesOfAnotherKind_OrNoOrder_AreRefused()
    {
        RangeBoundaries ints = RangeBoundaries.FromSample(Ints(1, 2, 3), 3);
        using StringArray strings = new StringArray.Builder().Append("a").Build(PooledArrowAllocator.Instance);
        Assert.Throws<ArgumentException>(() => Ids(ints, strings));
        Assert.Throws<NotSupportedException>(() => RangeBoundaries.FromSample(new NullArray(2), 3));
        Assert.Throws<NotSupportedException>(() => Ids(ints, new NullArray(2)));
    }

    [Fact]
    public void Nulls_AreLeftOutOfTheSample_AndTakeRange0()
    {
        // Two values among eight nulls: one boundary, between them (nulls counted in, the cut would fall among them).
        int?[] values = [null, 7, null, null, 3, null, null, null, null, null];
        var type = new Decimal128Type(10, 2);
        var decimals = new Decimal128Array.Builder(type);
        var strings = new StringArray.Builder();
        foreach (int? v in values)
        {
            if (v is int i)
            {
                decimals.Append(i - 10m); // -3.00 and -7.00: a null slot's 0.00 lies above both
                strings.Append($"customer_{i:D5}");
            }
            else
            {
                decimals.AppendNull();
                strings.AppendNull();
            }
        }
        using Decimal128Array d = decimals.Build(PooledArrowAllocator.Instance);
        using StringArray s = strings.Build(PooledArrowAllocator.Instance);
        uint[] expected = [0, 1, 0, 0, 0, 0, 0, 0, 0, 0];
        foreach (IArrowArray column in (IArrowArray[])[Ints(values), d, s])
        {
            RangeBoundaries boundaries = RangeBoundaries.FromSample(column, 2);
            Assert.Equal(2, boundaries.RangeCount);
            Assert.Equal(expected, Ids(boundaries, column));
        }
    }

    [Fact]
    public void Strings_AreCutAsNumbersAre()
    {
        static StringArray Strings(IEnumerable<string> values) => new StringArray.Builder().AppendRange(values).Build(PooledArrowAllocator.Instance);

        // One value: one range.
        using StringArray single = Strings(["x", "x", "x"]);
        Assert.Equal(1, RangeBoundaries.FromSample(single, 8).RangeCount);

        // Runs of 30 equal values: every cut starts a range at its run, and a run keeps one range.
        using StringArray runs = Strings(Enumerable.Range(0, 3000).Select(i => $"customer_{i / 30:D3}"));
        RangeBoundaries boundaries = RangeBoundaries.FromSample(runs, 7);
        Assert.Equal(7, boundaries.RangeCount);
        uint[] ids = Ids(boundaries, runs);
        Assert.True(ids.Zip(ids.Skip(1)).All(p => p.First <= p.Second));
        Assert.All(ids.Chunk(30), run => Assert.Single(run.Distinct()));

        // Two values, unevenly: the larger starts the second range (a value equal to a boundary is in its range).
        using StringArray two = Strings(Enumerable.Range(0, 1000).Select(i => i < 517 ? "a" : "b"));
        RangeBoundaries split = RangeBoundaries.FromSample(two, 7);
        Assert.Equal(2, split.RangeCount);
        using StringArray probe = Strings(["a", "b", "", "c"]);
        Assert.Equal([0u, 1u, 0u, 1u], Ids(split, probe));
    }
}
