using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Ordering;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="MergePairs"/> against a nested-loop join of model values, pair by pair in order: random sorted tables of
/// few distinct keys cut into random batches (of one row and of none too), merged the way an engine does it (one left
/// batch and one right window at a time, runs at a window's end copied together with what follows them, pair buffers
/// of 1 to 7 places so that calls stop inside runs), for the four kinds, one and two keys, both directions and null
/// placements, nulls equal or not, plain numbers read plainly or through the general comparison. Then what the model
/// rounds reach rarely: long runs, empty sides, null keys only, and rows that are not in the order they are said to have.
/// </summary>
public class MergePairsTests
{
    private static readonly MergeKind[] AllKinds = [MergeKind.Inner, MergeKind.Left, MergeKind.Semi, MergeKind.Anti];

    /// <summary>One side of a join: its key values by key and row, the rows cut into batches, and the arrays of all rows.</summary>
    private sealed class Side(string[] kinds, object?[][] keys, int[] cuts) : IDisposable
    {
        private readonly IArrowArray[] _whole = [.. kinds.Select((kind, k) => Build(kind, keys[k]))];

        public object?[][] Keys => keys;

        public int Rows => keys[0].Length;

        public int Batches => cuts.Length - 1;

        /// <summary>The first row of batch <paramref name="b"/> (the rows, for the batch behind the last).</summary>
        public int Start(int b) => cuts[b];

        /// <summary>Batch <paramref name="b"/>: slices of the whole arrays, so that batches start at an offset.</summary>
        public MergeKeys Batch(int b, bool plain) =>
            new([.. _whole.Select(w => ArrowArrayFactory.BuildArray(w.Data.Slice(cuts[b], cuts[b + 1] - cuts[b])))], plain);

        /// <summary>Rows <paramref name="from"/> .. <paramref name="to"/> copied into arrays of their own, as a run is.</summary>
        public IArrowArray[] Copy(int from, int to) => [.. kinds.Select((kind, k) => Build(kind, keys[k].AsSpan(from, to - from)))];

        public void Dispose()
        {
            foreach (IArrowArray array in _whole) array.Dispose();
        }
    }

    private static IArrowArray Build(string kind, ReadOnlySpan<object?> values)
    {
        switch (kind)
        {
            case "int64":
            {
                var builder = new Int64Array.Builder();
                foreach (object? v in values) _ = v is long x ? builder.Append(x) : builder.AppendNull();
                return builder.Build(PooledArrowAllocator.Instance);
            }
            case "int32":
            {
                var builder = new Int32Array.Builder();
                foreach (object? v in values) _ = v is int x ? builder.Append(x) : builder.AppendNull();
                return builder.Build(PooledArrowAllocator.Instance);
            }
            case "date32":
            {
                var builder = new Date32Array.Builder();
                foreach (object? v in values) _ = v is int x ? builder.Append(DateOnly.FromDayNumber(719162 + x)) : builder.AppendNull();
                return builder.Build(PooledArrowAllocator.Instance);
            }
            case "timestamp":
            {
                var builder = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"));
                foreach (object? v in values) _ = v is long x ? builder.Append(DateTimeOffset.UnixEpoch.AddSeconds(x)) : builder.AppendNull();
                return builder.Build(PooledArrowAllocator.Instance);
            }
            case "double":
            {
                var builder = new DoubleArray.Builder();
                foreach (object? v in values) _ = v is double x ? builder.Append(x) : builder.AppendNull();
                return builder.Build(PooledArrowAllocator.Instance);
            }
            default:
            {
                var builder = new StringViewArray.Builder();
                foreach (object? v in values) _ = v is string x ? builder.Append(x) : builder.AppendNull();
                return builder.Build(PooledArrowAllocator.Instance);
            }
        }
    }

    /// <summary>Whether a key of this kind without nulls is read as plain numbers.</summary>
    private static bool IsPlain(string kind) => kind is "int64" or "int32" or "date32" or "timestamp";

    private static readonly string[] Texts = ["", "a", "ab", "b", "a text longer than twelve bytes", "a text longer than twelve bytez"];

    private static readonly double[] Doubles = [double.NaN, -0.0, 0.0, -1.5, 1.0, double.PositiveInfinity, double.NegativeInfinity];

    private static readonly long[] Longs = [long.MinValue, -1, 0, 1, 2, 3, long.MaxValue];

    private static readonly int[] Ints = [int.MinValue, -1, 0, 1, 2, 3, int.MaxValue];

    /// <summary>A value of a kind: of a handful with <paramref name="few"/> (long runs), else of some sixty (mostly one row a key).</summary>
    private static object Value(Random random, string kind, bool few) => kind switch
    {
        "int64" => few ? Longs[random.Next(Longs.Length)] : (long)random.Next(-30, 30),
        "timestamp" => (long)random.Next(few ? 5 : 60) - 2,
        "int32" => few ? Ints[random.Next(Ints.Length)] : random.Next(-30, 30),
        "date32" => random.Next(few ? 5 : 60) - 2,
        "double" => few ? Doubles[random.Next(Doubles.Length)] : random.Next(-30, 30) / 2.0,
        _ => few ? Texts[random.Next(Texts.Length)] : $"k{random.Next(60):00}",
    };

    /// <summary>The model order of two values: NaN above every number and equal to itself, -0.0 equal to 0.0, texts by their (ASCII) bytes.</summary>
    private static int Model(object? a, object? b, SortKey key)
    {
        if (a is null || b is null) return a is null && b is null ? 0 : (a is null) == key.NullsFirst ? -1 : 1;
        int sign = (a, b) switch
        {
            (long x, long y) => x.CompareTo(y),
            (int x, int y) => x.CompareTo(y),
            (string x, string y) => Math.Sign(string.CompareOrdinal(x, y)),
            (double x, double y) => x == y ? 0 : double.IsNaN(x) ? (double.IsNaN(y) ? 0 : 1) : double.IsNaN(y) ? -1 : x < y ? -1 : 1,
            _ => throw new InvalidOperationException("Values of two kinds."),
        };
        return key.Descending ? -sign : sign;
    }

    /// <summary>Random rows, sorted by the model order unless they are to lie, cut at random.</summary>
    private static Side Table(Random random, string[] kinds, SortKey[] order, int rows, bool few, double nulls, bool sorted)
    {
        object?[][] keys = [.. kinds.Select(kind => Enumerable.Range(0, rows).Select(_ => random.NextDouble() < nulls ? null : Value(random, kind, few)).ToArray())];
        if (sorted)
        {
            int[] rank = [.. Enumerable.Range(0, rows).Order(Comparer<int>.Create((a, b) =>
            {
                for (int k = 0; k < kinds.Length; k++)
                {
                    if (Model(keys[k][a], keys[k][b], order[k]) is var sign and not 0) return sign;
                }
                return a.CompareTo(b);
            }))];
            keys = [.. keys.Select(column => rank.Select(i => column[i]).ToArray())];
        }
        // Cuts drawn with repeats: batches of no row, and many of one.
        int batches = rows == 0 ? random.Next(3) : random.Next(1, Math.Min(rows, 9) + 2);
        int[] cuts = batches == 0 ? [0] : [0, .. Enumerable.Range(0, batches - 1).Select(_ => random.Next(rows + 1)).Order(), rows];
        return new Side(kinds, keys, cuts);
    }

    /// <summary>The join by a loop in a loop: (left row, right row), -1 for no right row; left rows alone for semi and anti joins.</summary>
    private static List<(int Left, int Right)> Reference(Side left, Side right, MergeKind kind, bool nullsEqual)
    {
        List<(int, int)> pairs = [];
        for (int l = 0; l < left.Rows; l++)
        {
            int matches = 0;
            for (int r = 0; r < right.Rows; r++)
            {
                bool equal = true;
                for (int k = 0; k < left.Keys.Length && equal; k++)
                {
                    object? a = left.Keys[k][l], b = right.Keys[k][r];
                    equal = a is null || b is null ? nullsEqual && a is null && b is null : Model(a, b, default) == 0;
                }
                if (!equal) continue;
                matches++;
                if (kind is MergeKind.Inner or MergeKind.Left) pairs.Add((l, r));
            }
            if (matches == 0 ? kind is MergeKind.Left or MergeKind.Anti : kind == MergeKind.Semi) pairs.Add((l, -1));
        }
        return pairs;
    }

    /// <summary>
    /// The merge driven as an engine drives it; every call must give pairs, move on, or stop for a reason answered
    /// here with new rows, within a number of calls that the rows and pairs bound.
    /// </summary>
    /// <param name="plain">Whether plain numbers are read plainly: yes, no, or drawn per batch (null).</param>
    private static List<(int Left, int Right)> Drive(Random random, Side left, Side right, SortKey[] order, MergeKind kind, bool nullsEqual, bool? plain, string where)
    {
        var merge = new MergePairs(order, kind, nullsEqual);
        List<(int Left, int Right)> pairs = [];
        // Runs of right rows reported with their left rows instead of written, from a few pairs on, or never.
        int runPairs = random.Next(3) == 0 ? 0 : random.Next(1, 40), runRows = random.Next(1, 4);
        bool reported = false; // a call stopped at such a run with pairs in the buffers: the next one stops there with none
        int capacity = random.Next(1, 8);
        int[] lefts = new int[capacity], rights = new int[capacity];
        MergeState state = default;
        bool Plain() => plain ?? random.Next(2) == 0;

        int leftBatch = 0, rightBatch = 0, windowStart = 0, afterBatch = 0, afterStart = 0, calls = 0;
        bool wholeRun = false, ended = right.Batches == 0, moreRight = false;
        if (left.Batches == 0) return pairs;
        MergeKeys leftKeys = left.Batch(0, Plain());
        MergeKeys? window = null;
        IArrowArray[] run = [];
        if (!ended) Window(0, 0);
        try
        {
            while (leftBatch < left.Batches)
            {
                Assert.True(++calls <= 3 * (left.Rows + right.Rows + pairs.Count) + 2 * (left.Batches + right.Batches) + 8, $"{where}: the merge does not end");
                lefts.AsSpan().Fill(int.MinValue);
                rights.AsSpan().Fill(int.MinValue);
                MergeState before = state;
                MergeStop stop = ended
                    ? merge.Rest(leftKeys.Length, ref state, lefts, rights, out int count)
                    : merge.Next(leftKeys, window!, wholeRun, moreRight, ref state, lefts, rights, out count, runPairs, runRows);
                Assert.InRange(count, 0, capacity);
                if (reported)
                {
                    Assert.True(stop == MergeStop.Product && count == 0, $"{where}: a run reported once is not reported again ({stop}, {count} pairs)");
                    reported = false;
                }
                for (int i = 0; i < count; i++)
                {
                    Assert.InRange(lefts[i], 0, leftKeys.Length - 1);
                    int rightRow = -1;
                    if (merge.HasRights)
                    {
                        Assert.InRange(rights[i], -1, ended ? -1 : window!.Length - 1);
                        if (rights[i] >= 0) rightRow = windowStart + rights[i];
                    }
                    else Assert.Equal(int.MinValue, rights[i]);
                    int leftRow = left.Start(leftBatch) + lefts[i];
                    Assert.True(pairs.Count == 0 || pairs[^1].Left <= leftRow, $"{where}: left rows go back");
                    pairs.Add((leftRow, rightRow));
                }
                Assert.True(pairs.Count <= left.Rows * (right.Rows + 1), $"{where}: more pairs than rows can give");
                bool moved = (state.Left, state.Right, state.RunEnd, state.Paired) != (before.Left, before.Right, before.RunEnd, before.Paired);
                Assert.True(count > 0 || moved || stop != MergeStop.Full, $"{where}: a call that neither gives nor moves");
                switch (stop)
                {
                    case MergeStop.LeftEnd:
                        Assert.Equal(leftKeys.Length, state.Left);
                        Assert.Equal(0, state.Paired);
                        if (++leftBatch < left.Batches) leftKeys = left.Batch(leftBatch, Plain());
                        state.NextLeft();
                        break;
                    case MergeStop.RightEnd:
                        Assert.False(wholeRun || ended, $"{where}: RightEnd of a run");
                        Assert.Equal(window!.Length, state.Right);
                        Assert.Equal(0, state.RunEnd);
                        if (rightBatch + 1 < right.Batches) Window(rightBatch + 1, 0);
                        else ended = true;
                        break;
                    case MergeStop.Full:
                        Assert.Equal(capacity, count);
                        break;
                    case MergeStop.Product:
                    {
                        Assert.True(merge.HasRights && runPairs > 0 && !ended, $"{where}: a run reported where none is asked for");
                        // (Neither the left row nor the right one moved: the state says the same again, as the asserts above allow.)
                        Assert.Equal(0, state.Paired);
                        Assert.InRange(state.LeftEnd, state.Left + 1, leftKeys.Length);
                        int first = wholeRun ? 0 : state.Right, last = wholeRun ? window!.Length : state.RunEnd;
                        Assert.InRange(last, first + runRows, window!.Length);
                        Assert.True((long)(state.LeftEnd - state.Left) * (last - first) >= runPairs, $"{where}: fewer pairs than asked for are reported");
                        if (count > 0 && random.Next(2) == 0)
                        {
                            // As one that hands the pairs on first: the same stop again.
                            reported = true;
                            break;
                        }
                        int taken = random.Next(1, state.LeftEnd - state.Left + 1);
                        for (int l = state.Left; l < state.Left + taken; l++)
                        {
                            for (int r = first; r < last; r++) pairs.Add((left.Start(leftBatch) + l, windowStart + r));
                        }
                        int at = state.Left;
                        state.Took(taken);
                        Assert.Equal(at + taken, state.Left);
                        t_products++;
                        break;
                    }
                    case MergeStop.RunAtEnd:
                        Assert.True(merge.HasRights && !wholeRun && moreRight, $"{where}: a run reported where none is asked for");
                        Assert.InRange(state.Right, 0, window!.Length - 1);
                        Assert.Equal((0, 0), (state.RunEnd, state.Paired));
                        if (rightBatch + 1 == right.Batches && random.Next(2) == 0)
                        {
                            // The side turns out to have ended: the same window again, the run paired in place.
                            moreRight = false;
                            break;
                        }
                        int runStart = windowStart + state.Right, runEnd = right.Start(rightBatch + 1);
                        afterBatch = rightBatch + 1;
                        afterStart = 0;
                        for (; afterBatch < right.Batches; afterBatch++)
                        {
                            MergeKeys next = right.Batch(afterBatch, Plain());
                            int equal = next.EqualPrefix(window, state.Right);
                            Assert.InRange(equal, 0, next.Length);
                            runEnd += equal;
                            if (equal == next.Length) continue; // an empty batch too: the run may go on behind it
                            afterStart = equal;
                            break;
                        }
                        run = right.Copy(runStart, runEnd);
                        window = new MergeKeys(run, Plain());
                        windowStart = runStart;
                        wholeRun = true;
                        state.NextRight();
                        break;
                    default:
                        Assert.Equal(MergeStop.RunDone, stop);
                        Assert.True(wholeRun, $"{where}: RunDone of a batch");
                        Assert.Equal(0, state.Paired);
                        Release();
                        wholeRun = false;
                        if (afterBatch < right.Batches) Window(afterBatch, afterStart);
                        else ended = true;
                        break;
                }
            }
        }
        finally
        {
            Release();
        }
        return pairs;

        void Window(int batch, int start)
        {
            rightBatch = batch;
            window = right.Batch(batch, Plain());
            windowStart = right.Start(batch);
            // The last batch is not always known to be the last.
            moreRight = batch + 1 < right.Batches || random.Next(3) == 0;
            state.NextRight(start);
        }

        void Release()
        {
            foreach (IArrowArray array in run) array.Dispose();
            run = [];
        }
    }

    /// <summary>The runs <see cref="Drive"/> was given as left rows by right rows, on this thread.</summary>
    [ThreadStatic]
    private static int t_products;

    private static string Text(List<(int Left, int Right)> pairs) => string.Join(" ", pairs.Select(p => $"{p.Left}:{p.Right}"));

    [Theory]
    [InlineData("int64")]
    [InlineData("int32")]
    [InlineData("date32")]
    [InlineData("timestamp")]
    [InlineData("string")]
    [InlineData("double")]
    [InlineData("int64,int64")]
    [InlineData("int32,string")]
    [InlineData("string,double")]
    [InlineData("double,int64")]
    public void SortedSidesInRandomBatches_GiveTheNestedLoopJoin_InOrder(string keyKinds)
    {
        string[] kinds = keyKinds.Split(',');
        int plainRounds = 0;
        t_products = 0;
        for (int seed = 0; seed < 400; seed++)
        {
            var random = new Random(seed * 7919 + keyKinds.Length);
            SortKey[] order = [.. kinds.Select(_ => new SortKey(random.Next(2) == 0, random.Next(2) == 0))];
            bool few = random.Next(4) != 0, nullsEqual = random.Next(2) == 0;
            double nulls = random.Next(3) == 0 ? 0 : random.Next(2) == 0 ? 0.1 : 0.4;
            using Side left = Table(random, kinds, order, random.Next(41), few, nulls, sorted: true);
            using Side right = Table(random, kinds, order, random.Next(41), few, nulls, sorted: true);
            if (kinds.Length == 1 && IsPlain(kinds[0]) && nulls == 0 && left.Rows > 0 && right.Rows > 0) plainRounds++;
            foreach (MergeKind kind in AllKinds)
            {
                string expected = Text(Reference(left, right, kind, nullsEqual));
                foreach (bool? plain in (bool?[])[true, false, null])
                {
                    string where = $"{keyKinds} seed {seed} {kind} plain {plain}";
                    Assert.True(expected == Text(Drive(random, left, right, order, kind, nullsEqual, plain, where)), where);
                }
            }
        }
        // Not vacuous: plain keys were read plainly in a good part of the rounds.
        if (kinds.Length == 1 && IsPlain(kinds[0])) Assert.InRange(plainRounds, 20, 400);
        // Nor are the runs given as left rows by right rows: a hundred and more (with two keys, fewer rows have one), in the pairs compared above.
        Assert.True(t_products >= 100, $"{keyKinds}: {t_products} runs reported");
    }

    /// <summary>
    /// Where a run of right rows is reported with its left rows (<see cref="MergeStop.Product"/>) and where its pairs are written:
    /// from <paramref name="runRows"/> right rows on, with left rows enough for <paramref name="runPairs"/> pairs, neither one less.
    /// The pairs are the same either way (the theories above); this is about which way.
    /// </summary>
    [Theory]
    // right rows, left rows, pairs asked for, right rows asked for, plain numbers read plainly: the runs reported
    [InlineData(5, 4, 20, 5, false, 1)] // exactly as many of both
    [InlineData(5, 3, 20, 5, false, 0)] // a left row short: 15 pairs
    [InlineData(4, 100, 20, 5, false, 0)] // a right row short, however many left rows
    [InlineData(5, 100, 0, 5, false, 0)] // not asked for
    [InlineData(5, 4, 17, 5, false, 1)] // 17 pairs need four left rows of five right ones
    [InlineData(5, 3, 16, 5, false, 0)] // and 16 need four as well
    [InlineData(40, 1, 20, 5, false, 1)] // one left row is enough where the right rows alone are that many pairs
    [InlineData(16, 4, 64, 16, true, 1)] // the plain loop leaves such a run to be reported: from sixteen right rows on, whatever is asked
    [InlineData(16, 3, 64, 16, true, 0)]
    [InlineData(16, 1, 8, 16, true, 1)] // fewer pairs asked for than the run has rows: one left row is looked at, not the row before it
    [InlineData(15, 100, 64, 1, true, 0)] // fewer than sixteen: the plain loop writes them, having room
    [InlineData(24, 3, 64, 16, false, 1)] // 72 pairs
    [InlineData(24, 3, 64, 16, true, 0)] // which the plain loop writes: it looks four left rows on (64 by the next power of two below 24)
    [InlineData(24, 4, 64, 16, true, 1)]
    public void ARunIsReportedWithItsLeftRows_FromEnoughRowsOfBothSidesOn(int rightRows, int leftRows, int runPairs, int runRows, bool plain, int expected)
    {
        // A key before the run on each side, and one after it.
        object?[] leftValues = [1L, .. Enumerable.Repeat((object?)5L, leftRows), 9L], rightValues = [3L, .. Enumerable.Repeat((object?)5L, rightRows), 7L, 9L];
        using var left = new Side(["int64"], [leftValues], [0, leftValues.Length]);
        using var right = new Side(["int64"], [rightValues], [0, rightValues.Length]);
        foreach (MergeKind kind in (MergeKind[])[MergeKind.Inner, MergeKind.Left])
        {
            var merge = new MergePairs([new SortKey()], kind, nullsEqual: false);
            MergeKeys leftKeys = left.Batch(0, plain), rightKeys = right.Batch(0, plain);
            int[] lefts = new int[8192], rights = new int[8192];
            MergeState state = default;
            int products = 0, written = 0;
            MergeStop stop;
            int count;
            while ((stop = merge.Next(leftKeys, rightKeys, wholeRun: false, moreRight: false, ref state, lefts, rights, out count, runPairs, runRows)) == MergeStop.Product)
            {
                written += count;
                products++;
                // The left rows of the key, all of them, by the right rows of the run: those the state names.
                Assert.Equal((1, 1 + leftRows, 1, 1 + rightRows, 0), (state.Left, state.LeftEnd, state.Right, state.RunEnd, state.Paired));
                state.Took(leftRows);
            }
            written += count;
            Assert.Equal(MergeStop.LeftEnd, stop);
            Assert.Equal(expected, products);
            // What is not reported is written: a pair a left row of the keys 1 (without a match: a left join's) and 9, and those of the run.
            Assert.Equal((kind == MergeKind.Left ? 2 : 1) + (expected == 0 ? leftRows * rightRows : 0), written);
        }
        // A semi join never reports: one right row of a key decides.
        var semi = new MergePairs([new SortKey()], MergeKind.Semi, nullsEqual: false);
        MergeState semiState = default;
        int[] rows = new int[8192];
        Assert.Equal(MergeStop.LeftEnd, semi.Next(left.Batch(0, plain), right.Batch(0, plain), false, false, ref semiState, rows, [], out int kept, Math.Max(1, runPairs), 1));
        Assert.Equal(leftRows + 1, kept);
    }

    [Fact]
    public void ALeftRowWithPairsWritten_IsNotReported_TheRowsBehindItAre()
    {
        // Five right rows of a key and four left ones, buffers for three pairs. Nothing is to be reported at first: the call stops
        // inside the run, three pairs of the first left row written.
        object?[] leftValues = [.. Enumerable.Repeat((object?)5L, 4)], rightValues = [.. Enumerable.Repeat((object?)5L, 5)];
        using var left = new Side(["int64"], [leftValues], [0, 4]);
        using var right = new Side(["int64"], [rightValues], [0, 5]);
        var merge = new MergePairs([new SortKey()], MergeKind.Inner, nullsEqual: false);
        MergeKeys leftKeys = left.Batch(0, plain: false), rightKeys = right.Batch(0, plain: false);
        int[] lefts = new int[3], rights = new int[3];
        MergeState state = default;
        Assert.Equal(MergeStop.Full, merge.Next(leftKeys, rightKeys, wholeRun: false, moreRight: false, ref state, lefts, rights, out int count));
        Assert.Equal((3, 0, 3), (count, state.Left, state.Paired));
        // Runs are to be reported from now on: the row's other two pairs are written all the same, and the rows behind it reported.
        Assert.Equal(MergeStop.Product, merge.Next(leftKeys, rightKeys, wholeRun: false, moreRight: false, ref state, lefts, rights, out count, runPairs: 1, runRows: 1));
        Assert.Equal((2, 1, 4, 0), (count, state.Left, state.LeftEnd, state.Paired));
        Assert.Equal((0, 3, 0, 4), (lefts[0], rights[0], lefts[1], rights[1]));
    }

    [Fact]
    public void LeftRowsTakenOfAReportedRun_AreCheckedAgainstIt()
    {
        MergeState state = new() { Left = 3, LeftEnd = 7 };
        Assert.Throws<ArgumentOutOfRangeException>(() => state.Took(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => state.Took(5));
        state.Took(4);
        Assert.Equal(7, state.Left);
    }

    [Theory]
    [InlineData("int64", false)]
    [InlineData("int32", false)]
    [InlineData("date32", false)]
    [InlineData("timestamp", false)]
    [InlineData("int64", true)]
    [InlineData("int32", true)]
    public void PlainNumbers_AreReadPlainly_AndGiveThePairsOfTheGeneralLoop(string kind, bool descending)
    {
        // Larger sides: mostly one row a key, some runs, buffers that hold many pairs.
        var random = new Random(kind.Length);
        SortKey[] order = [new SortKey(descending)];
        object?[] Sorted(int rows, int range) => [.. Enumerable.Range(0, rows).Select(_ => random.Next(range)).OrderBy(v => descending ? -v : v).Select(v => kind is "int64" or "timestamp" ? (object)(long)v : v)];
        using var left = new Side([kind], [Sorted(3000, 2500)], [0, 1, 700, 700, 1900, 3000]);
        using var right = new Side([kind], [Sorted(2000, 2500)], [0, 900, 901, 2000]);
        MergeKeys leftKeys = left.Batch(1, plain: true), general = left.Batch(1, plain: false);
        Assert.Equal(kind is "int64" or "timestamp" ? 8 : 4, leftKeys.Width);
        Assert.Equal(0, general.Width);
        foreach (MergeKind join in AllKinds)
        {
            string expected = Text(Reference(left, right, join, nullsEqual: false));
            Assert.True(expected == Text(Drive(random, left, right, order, join, false, plain: true, $"{kind} {join}")), $"{kind} {join} plain");
            Assert.True(expected == Text(Drive(random, left, right, order, join, false, plain: false, $"{kind} {join}")), $"{kind} {join} general");
        }

        // One call over buffers with room for all: the same pairs from both loops, the plain one having stopped nowhere.
        using var few = new Side([kind], [Sorted(200, 400)], [0, 200]);
        object?[] distinct = [.. Sorted(300, 400).Distinct()];
        using var many = new Side([kind], [distinct], [0, distinct.Length]);
        foreach (MergeKind join in AllKinds)
        {
            var merge = new MergePairs(order, join, nullsEqual: false);
            int[] lefts = new int[512], rights = new int[512], leftsGeneral = new int[512], rightsGeneral = new int[512];
            MergeState state = default, stateGeneral = default;
            MergeStop stop = merge.Next(few.Batch(0, true), many.Batch(0, true), false, false, ref state, lefts, rights, out int count);
            MergeStop stopGeneral = merge.Next(few.Batch(0, false), many.Batch(0, false), false, false, ref stateGeneral, leftsGeneral, rightsGeneral, out int countGeneral);
            Assert.Equal((stopGeneral, countGeneral, stateGeneral.Left, stateGeneral.Right), (stop, count, state.Left, state.Right));
            Assert.Equal(leftsGeneral.AsSpan(0, count), lefts.AsSpan(0, count));
            if (merge.HasRights) Assert.Equal(rightsGeneral.AsSpan(0, count), rights.AsSpan(0, count));
        }
    }

    [Theory]
    [InlineData("int64")]
    [InlineData("int32")]
    [InlineData("string")]
    [InlineData("double")]
    [InlineData("int64,string")]
    public void RowsNotInTheirOrder_GiveSomePairs_AndTheMergeEnds(string keyKinds)
    {
        string[] kinds = keyKinds.Split(',');
        for (int seed = 0; seed < 300; seed++)
        {
            var random = new Random(seed * 104729 + keyKinds.Length);
            SortKey[] order = [.. kinds.Select(_ => new SortKey(random.Next(2) == 0, random.Next(2) == 0))];
            bool few = random.Next(2) == 0, nullsEqual = random.Next(2) == 0;
            double nulls = random.Next(2) == 0 ? 0 : 0.2;
            // One side or both lie.
            int liar = random.Next(3);
            using Side left = Table(random, kinds, order, random.Next(1, 61), few, nulls, sorted: liar == 1);
            using Side right = Table(random, kinds, order, random.Next(1, 61), few, nulls, sorted: liar == 0);
            foreach (MergeKind kind in AllKinds)
            {
                foreach (bool? plain in (bool?[])[true, false, null])
                {
                    // The driver checks every row number, that left rows never go back, and the number of calls.
                    List<(int Left, int Right)> pairs = Drive(random, left, right, order, kind, nullsEqual, plain, $"{keyKinds} seed {seed} {kind} plain {plain}");
                    if (kind is MergeKind.Semi or MergeKind.Anti) Assert.True(pairs.Count <= left.Rows);
                    if (kind == MergeKind.Left) Assert.True(pairs.Select(p => p.Left).Distinct().Count() == left.Rows, "a left join gives every left row");
                }
            }
        }
    }

    [Fact]
    public void EmptySides_GiveNothing_OrTheLeftRowsAlone()
    {
        var random = new Random(5);
        SortKey[] order = [new SortKey()];
        object?[] three = [1L, 1L, 2L];
        int[][] noRows = [[0], [0, 0], [0, 0, 0]];
        foreach (int[] cuts in noRows)
        {
            using var empty = new Side(["int64"], [[]], cuts);
            using var rows = new Side(["int64"], [three], [0, 2, 3]);
            foreach (bool plain in (bool[])[true, false])
            {
                Assert.Equal("", Text(Drive(random, empty, rows, order, MergeKind.Left, false, plain, "no left rows")));
                Assert.Equal("", Text(Drive(random, empty, empty, order, MergeKind.Anti, false, plain, "no rows")));
                Assert.Equal("", Text(Drive(random, rows, empty, order, MergeKind.Inner, false, plain, "inner, no right rows")));
                Assert.Equal("", Text(Drive(random, rows, empty, order, MergeKind.Semi, false, plain, "semi, no right rows")));
                Assert.Equal("0:-1 1:-1 2:-1", Text(Drive(random, rows, empty, order, MergeKind.Left, false, plain, "left, no right rows")));
                Assert.Equal("0:-1 1:-1 2:-1", Text(Drive(random, rows, empty, order, MergeKind.Anti, false, plain, "anti, no right rows")));
            }
        }
    }

    [Theory]
    [InlineData("int64")]
    [InlineData("string")]
    public void ARunOverSeveralBatchesOfBothSides_IsPairedWhole(string kind)
    {
        var random = new Random(11);
        object Key(int v) => kind == "int64" ? (long)v : $"key {v} of more than twelve bytes";
        // Left: 3 rows of key 1, 50 of key 7, 2 of key 9; right: 2 of key 0, 40 of key 7 (over six batches, one of them empty), 3 of key 8.
        object?[] leftKeys = [.. Enumerable.Repeat(Key(1), 3), .. Enumerable.Repeat(Key(7), 50), .. Enumerable.Repeat(Key(9), 2)];
        object?[] rightKeys = [.. Enumerable.Repeat(Key(0), 2), .. Enumerable.Repeat(Key(7), 40), .. Enumerable.Repeat(Key(8), 3)];
        using var left = new Side([kind], [leftKeys], [0, 7, 14, 21, 28, 35, 42, 49, 55]);
        using var right = new Side([kind], [rightKeys], [0, 6, 12, 12, 18, 24, 30, 36, 42, 45]);
        foreach (MergeKind join in AllKinds)
        {
            List<(int Left, int Right)> expected = Reference(left, right, join, nullsEqual: false);
            if (join == MergeKind.Inner) Assert.Equal(2000, expected.Count);
            foreach (bool? plain in (bool?[])[true, false, null])
            {
                for (int round = 0; round < 8; round++)
                    Assert.True(Text(expected) == Text(Drive(random, left, right, [new SortKey()], join, false, plain, $"{kind} {join}")), $"{kind} {join} plain {plain}");
            }
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void KeysThatAreAllNull_MatchEachOtherOnlyWhereNullsAreEqual(bool nullsFirst, bool twoKeys)
    {
        var random = new Random(3);
        string[] kinds = twoKeys ? ["int64", "string"] : ["int64"];
        SortKey[] order = [.. kinds.Select(_ => new SortKey(NullsFirst: nullsFirst))];
        using var left = new Side(kinds, [.. kinds.Select(_ => new object?[5])], [0, 2, 5]);
        using var right = new Side(kinds, [.. kinds.Select(_ => new object?[4])], [0, 1, 1, 4]);
        for (int round = 0; round < 8; round++)
        {
            Assert.Equal(20, Drive(random, left, right, order, MergeKind.Inner, nullsEqual: true, null, "inner, nulls equal").Count);
            Assert.Equal("0:-1 1:-1 2:-1 3:-1 4:-1", Text(Drive(random, left, right, order, MergeKind.Semi, nullsEqual: true, null, "semi, nulls equal")));
            Assert.Equal("", Text(Drive(random, left, right, order, MergeKind.Anti, nullsEqual: true, null, "anti, nulls equal")));
            Assert.Equal("", Text(Drive(random, left, right, order, MergeKind.Inner, nullsEqual: false, null, "inner")));
            Assert.Equal("", Text(Drive(random, left, right, order, MergeKind.Semi, nullsEqual: false, null, "semi")));
            Assert.Equal("0:-1 1:-1 2:-1 3:-1 4:-1", Text(Drive(random, left, right, order, MergeKind.Left, nullsEqual: false, null, "left")));
            Assert.Equal("0:-1 1:-1 2:-1 3:-1 4:-1", Text(Drive(random, left, right, order, MergeKind.Anti, nullsEqual: false, null, "anti")));
        }
    }

    [Fact]
    public void ANullInALaterKey_HasNoMatch_AndTheRowsAroundItHaveTheirs()
    {
        // Nulls first in the second key: the null row lies between the groups of key 1 and key 2, not at an end.
        SortKey[] order = [new SortKey(), new SortKey(NullsFirst: true)];
        object?[][] keys = [[1L, 1L, 2L, 2L, 2L, 3L], ["a", "b", null, "a", "a", "a"]];
        using var left = new Side(["int64", "string"], keys, [0, 3, 6]);
        using var right = new Side(["int64", "string"], keys, [0, 4, 6]);
        var random = new Random(1);
        for (int round = 0; round < 8; round++)
        {
            Assert.Equal("0:0 1:1 2:-1 3:3 3:4 4:3 4:4 5:5", Text(Drive(random, left, right, order, MergeKind.Left, nullsEqual: false, null, "left")));
            Assert.Equal("0:0 1:1 2:2 3:3 3:4 4:3 4:4 5:5", Text(Drive(random, left, right, order, MergeKind.Inner, nullsEqual: true, null, "inner, nulls equal")));
            Assert.Equal("2:-1", Text(Drive(random, left, right, order, MergeKind.Anti, nullsEqual: false, null, "anti")));
        }
    }

    /// <summary>
    /// Where the rows of a key end, from any row on, in the batch of the row itself or in the next one: rows tie as a grouping takes
    /// them for one group (a null with a null, NaN with NaN, -0.0 with 0.0, strings by their bytes, every key of several), read as
    /// plain numbers or compared.
    /// </summary>
    [Fact]
    public void RunEnd_IsWhereTheKeyOfARowEnds()
    {
        foreach (bool plain in (bool[])[true, false])
        {
            using IArrowArray longs = Build("int64", [1L, 1L, 2L, 2L, 2L, 3L]), next = Build("int64", [3L, 3L, 4L]);
            MergeKeys keys = new([longs], plain), following = new([next], plain);
            Assert.Equal(plain ? 8 : 0, keys.Width);
            Assert.Equal([2, 2, 5, 5, 5, 6], Enumerable.Range(0, 6).Select(row => keys.RunEnd(row, keys, row)));
            // From a row on, by the key of the one before it: there, where that key has ended.
            Assert.Equal((2, 3, 5, 5), (keys.RunEnd(2, keys, 1), keys.RunEnd(3, keys, 1), keys.RunEnd(5, keys, 4), keys.RunEnd(5, keys, 5 - 1)));
            Assert.Equal((6, 6), (keys.RunEnd(5, keys, 5), keys.RunEnd(6, keys, 5)));
            // Over the end of a batch: the next one's rows by the last row's key.
            Assert.Equal((2, 2, 0, 3), (following.RunEnd(0, keys, 5), following.RunEnd(1, keys, 5), following.RunEnd(0, keys, 4), following.RunEnd(2, following, 2)));
            Assert.Equal(following.RunEnd(0, keys, 5), following.EqualPrefix(keys, 5));
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.RunEnd(7, keys, 0));
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.RunEnd(0, keys, 6));
        }

        using IArrowArray doubles = Build("double", [-0.0, 0.0, double.NaN, double.NaN, null, null, 1.0]);
        MergeKeys floating = new([doubles]);
        Assert.Equal((2, 4, 6, 7), (floating.RunEnd(0, floating, 0), floating.RunEnd(2, floating, 2), floating.RunEnd(4, floating, 4), floating.RunEnd(6, floating, 6)));

        using IArrowArray texts = Build("string", ["a", "a", "a text longer than twelve bytes", "a text longer than twelve bytes", "a text longer than twelve bytez", null]);
        MergeKeys strings = new([texts]);
        Assert.Equal((2, 4, 5, 6), (strings.RunEnd(0, strings, 0), strings.RunEnd(2, strings, 2), strings.RunEnd(4, strings, 4), strings.RunEnd(5, strings, 5)));

        // Several keys: a row is of the run when every key ties, a null with a null.
        using IArrowArray first = Build("int32", [1, 1, 1, null, null, 2]), second = Build("string", ["x", "x", null, null, null, null]);
        MergeKeys both = new([first, second]);
        Assert.Equal((2, 3, 5, 6), (both.RunEnd(0, both, 0), both.RunEnd(2, both, 2), both.RunEnd(3, both, 3), both.RunEnd(5, both, 5)));
        Assert.Equal(2, both.RunEnd(2, both, 0));
    }

    /// <summary>
    /// A run that goes on past the first rows, which are compared one by one, is followed by the pairs of neighbouring rows, some at a
    /// time and then many: it ends where rows compared one by one say it does, for runs of every length around the sizes of those
    /// steps, from its first row and from any row inside it, by a row of the batch itself or by the last one of the batch before;
    /// with strings short and long, doubles (a zero of either sign, NaNs of two payloads), nulls, two keys, and in slices.
    /// </summary>
    [Theory]
    [InlineData("string")]
    [InlineData("double")]
    [InlineData("int64")]
    [InlineData("two")]
    public void RunEnd_OfARunThatGoesOn_IsWhereRowsComparedOneByOneSayItEnds(string kind)
    {
        Random random = new(20261226);
        int[] lengths = [1, 2, 7, 8, 9, 10, 63, 64, 65, 71, 72, 73, 74, 135, 136, 327, 328, 329, 330, 1351, 1352, 1353, 4096, 5447, 5448, 5449, 9545, 12000];
        int[] runs = [.. lengths.OrderBy(_ => random.Next()), .. lengths.OrderBy(_ => random.Next())];
        List<object?> first = [], second = [];
        for (int g = 0; g < runs.Length; g++)
        {
            for (int i = 0; i < runs[g]; i++)
            {
                // Values that tie where they are one key: a zero with its sign or without, one NaN with another, a null with a null.
                first.Add(kind switch
                {
                    "string" => g % 7 == 3 ? null : g % 2 == 0 ? $"k{g}" : $"a key of the run {g}, longer than twelve bytes",
                    "double" => g % 7 == 3 ? null : g % 5 == 1 ? (i % 2 == 0 ? 0.0 : -0.0) : g % 5 == 2 ? (i % 2 == 0 ? double.NaN : BitConverter.UInt64BitsToDouble(0x7FF8_0000_0000_0001)) : g + 0.5,
                    "int64" => g % 7 == 3 ? null : (long)g,
                    _ => g / 2,
                });
                second.Add(g % 2 == 0 ? null : $"the second key of the run {g}");
            }
        }
        string type = kind == "two" ? "int32" : kind;
        using IArrowArray whole = Build(type, [.. first]), others = Build("string", [.. second]);
        foreach (int offset in (int[])[0, 5])
        {
            // (A slice shares its buffers: none is disposed but the whole.)
            IArrowArray sliced = ArrowArrayFactory.Slice(whole, offset, whole.Length - offset), slicedOthers = ArrowArrayFactory.Slice(others, offset, whole.Length - offset);
            MergeKeys keys = kind == "two" ? new([sliced, slicedOthers]) : new([sliced]);
            Assert.Equal(0, keys.Width);
            int at = -offset, checkedRuns = 0;
            foreach (int length in runs)
            {
                int start = Math.Max(0, at), end = at + length;
                at = end;
                if (end <= 0) continue;
                int[] froms = [start, Math.Min(end - 1, start + 1), Math.Min(end - 1, start + 7), Math.Min(end - 1, start + 8), Math.Min(end - 1, start + 72), random.Next(start, end), end - 1];
                foreach (int from in froms)
                {
                    Assert.Equal(Slowly(keys, from, keys, from), keys.RunEnd(from, keys, from));
                    Assert.Equal(end, keys.RunEnd(from, keys, start));
                }
                // Past its end by its own key: there at once; and the rows of the run after it by its last row: none.
                if (end < keys.Length) Assert.Equal((end, end), (keys.RunEnd(end, keys, start), keys.RunEnd(end, keys, end - 1)));
                checkedRuns++;

                // The same run as the first rows of a batch of its own, by the last row of the one before it.
                if (start == 0 || length < 9) continue;
                IArrowArray head = ArrowArrayFactory.Slice(sliced, start - 1, 1), headOthers = ArrowArrayFactory.Slice(slicedOthers, start - 1, 1);
                IArrowArray rest = ArrowArrayFactory.Slice(sliced, start, keys.Length - start), restOthers = ArrowArrayFactory.Slice(slicedOthers, start, keys.Length - start);
                IArrowArray tail = ArrowArrayFactory.Slice(sliced, start, length), tailOthers = ArrowArrayFactory.Slice(slicedOthers, start, length);
                MergeKeys above = kind == "two" ? new([head, headOthers]) : new([head]), next = kind == "two" ? new([rest, restOthers]) : new([rest]), only = kind == "two" ? new([tail, tailOthers]) : new([tail]);
                Assert.Equal(0, next.EqualPrefix(above, 0));
                Assert.Equal(length, next.EqualPrefix(keys, start));
                // To the very end of a batch: every row has the key.
                Assert.Equal(length, only.EqualPrefix(keys, end - 1));
            }
            Assert.True(checkedRuns >= runs.Length - 1);
        }

        static int Slowly(MergeKeys keys, int from, MergeKeys run, int row)
        {
            int n = from;
            while (n < keys.Length && keys.Ties(n, run, row)) n++;
            return n;
        }
    }

    /// <summary>
    /// The first row that does not sort before a row of another batch, found by halving the rows: in rows that are in their order it is
    /// the row a look at one row after another finds, from any row on, for every kind of key, direction and place of nulls, plain numbers
    /// read plainly or not; in rows that are not, it is some row from where the search began to the end, never one outside.
    /// </summary>
    [Theory]
    [InlineData("int64")]
    [InlineData("int32")]
    [InlineData("string")]
    [InlineData("double")]
    [InlineData("int64,string")]
    public void Reach_IsTheFirstRowThatDoesNotSortBeforeARow_AndStaysInsideWhereTheRowsLie(string keyKinds)
    {
        string[] kinds = keyKinds.Split(',');
        int beyond = 0, inside = 0;
        for (int seed = 0; seed < 200; seed++)
        {
            var random = new Random(seed * 7919 + keyKinds.Length);
            SortKey[] order = [.. kinds.Select(_ => new SortKey(random.Next(2) == 0, random.Next(2) == 0))];
            bool sorted = seed % 4 != 0, plain = random.Next(2) == 0;
            using Side rows = Table(random, kinds, order, random.Next(1, 80), few: random.Next(2) == 0, nulls: random.Next(2) * 0.2, sorted);
            using Side others = Table(random, kinds, order, random.Next(1, 20), few: random.Next(2) == 0, nulls: random.Next(2) * 0.2, sorted: true);
            using Owned all = new(rows.Copy(0, rows.Rows)), other = new(others.Copy(0, others.Rows));
            MergeKeys keys = new(all.Arrays, plain), against = new(other.Arrays, plain);
            for (int row = 0; row < others.Rows; row++)
            {
                for (int from = 0; from <= rows.Rows; from += random.Next(1, 4))
                {
                    int reach = keys.Reach(from, against, row, order);
                    Assert.InRange(reach, from, rows.Rows);
                    if (!sorted) continue;
                    int first = from;
                    while (first < rows.Rows && Sign(first) < 0) first++;
                    Assert.True(first == reach, $"{keyKinds} seed {seed}: from {from} by row {row}: {reach}, a look at each row says {first}");
                    if (reach == rows.Rows) beyond++;
                    else if (reach > from) inside++;

                    int Sign(int r)
                    {
                        for (int k = 0; k < kinds.Length; k++)
                        {
                            if (Model(rows.Keys[k][r], others.Keys[k][row], order[k]) is var sign and not 0) return sign;
                        }
                        return 0;
                    }
                }
            }
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.Reach(rows.Rows + 1, against, 0, order));
        }
        Assert.True(beyond > 100 && inside > 300, $"{beyond} behind all rows, {inside} inside");
    }

    /// <summary>Arrays of a test's own, freed with it.</summary>
    private sealed class Owned(IArrowArray[] arrays) : IDisposable
    {
        public IArrowArray[] Arrays => arrays;

        public void Dispose()
        {
            foreach (IArrowArray array in arrays) array.Dispose();
        }
    }

    /// <summary>
    /// The keys of one batch are read by several threads at once, each merging rows of its own with them: every thread gets the
    /// pairs one thread gets, for plain numbers, strings and two keys with nulls.
    /// </summary>
    [Theory]
    [InlineData("int64")]
    [InlineData("string")]
    [InlineData("int32,string")]
    public void TheKeysOfABatch_AreMergedWithByThreadsAtOnce(string keyKinds)
    {
        string[] kinds = keyKinds.Split(',');
        var random = new Random(keyKinds.Length);
        SortKey[] order = [.. kinds.Select(static _ => new SortKey())];
        using Side right = Table(random, kinds, order, 4000, few: false, nulls: 0.1, sorted: true);
        using Owned shared = new(right.Copy(0, right.Rows));
        MergeKeys rightKeys = new(shared.Arrays);
        Side[] lefts = [.. Enumerable.Range(0, 6).Select(_ => Table(random, kinds, order, 3000, few: false, nulls: 0.1, sorted: true))];
        try
        {
            List<(int, int)> Merge(Side left)
            {
                using Owned own = new(left.Copy(0, left.Rows));
                MergeKeys leftKeys = new(own.Arrays);
                var merge = new MergePairs(order, MergeKind.Left, nullsEqual: true);
                MergeState state = default;
                int[] ofLeft = new int[97], ofRight = new int[97];
                List<(int, int)> pairs = [];
                while (true)
                {
                    MergeStop stop = merge.Next(leftKeys, rightKeys, wholeRun: false, moreRight: false, ref state, ofLeft, ofRight, out int count);
                    for (int i = 0; i < count; i++) pairs.Add((ofLeft[i], ofRight[i]));
                    if (stop == MergeStop.RightEnd)
                    {
                        // No right row is left: the left rows that follow have none.
                        while (true)
                        {
                            stop = merge.Rest(leftKeys.Length, ref state, ofLeft, ofRight, out count);
                            for (int i = 0; i < count; i++) pairs.Add((ofLeft[i], ofRight[i]));
                            if (stop == MergeStop.LeftEnd) return pairs;
                        }
                    }
                    if (stop == MergeStop.LeftEnd) return pairs;
                    Assert.Equal(MergeStop.Full, stop);
                    // The end of a run ahead, by the row before it: what an item asks of the batch that follows.
                    _ = rightKeys.RunEnd(Math.Min(state.Right + 1, rightKeys.Length), rightKeys, Math.Min(state.Right, rightKeys.Length - 1));
                    _ = rightKeys.Reach(0, leftKeys, state.Left, order);
                }
            }
            List<(int, int)>[] alone = [.. lefts.Select(Merge)];
            Assert.All(alone, static pairs => Assert.True(pairs.Count >= 3000));
            for (int round = 0; round < 5; round++)
            {
                var together = new List<(int, int)>[lefts.Length];
                using Barrier start = new(lefts.Length);
                Thread[] threads = [.. lefts.Select((left, i) => new Thread(() =>
                {
                    start.SignalAndWait();
                    together[i] = Merge(left);
                }))];
                foreach (Thread thread in threads) thread.Start();
                foreach (Thread thread in threads) thread.Join();
                for (int i = 0; i < lefts.Length; i++) Assert.Equal(alone[i], together[i]);
            }
        }
        finally
        {
            foreach (Side left in lefts) left.Dispose();
        }
    }

    [Fact]
    public void WhatCannotBeMerged_IsRefusedByName()
    {
        using var nothing = new NullArray(3);
        var refused = Assert.Throws<NotSupportedException>(() => new MergeKeys([nothing]));
        Assert.Contains("null", refused.Message);
        Assert.Contains("key 0", refused.Message);

        using IArrowArray longs = Build("int64", [1L, 2L, 3L]), ints = Build("int32", [1, 2]);
        MergeKeys left = new([longs]), other = new([ints]);
        var merge = new MergePairs([new SortKey()], MergeKind.Inner, nullsEqual: false);
        MergeState state = default;
        int[] lefts = new int[4], rights = new int[4];
        Assert.Throws<ArgumentException>(() => merge.Next(left, other, false, false, ref state, lefts, rights, out _));
        Assert.Throws<ArgumentException>(() => other.EqualPrefix(left, 0));
        Assert.Throws<ArgumentException>(() => merge.Next(left, left, false, false, ref state, [], rights, out _));
        Assert.Throws<ArgumentException>(() => merge.Next(left, left, false, false, ref state, lefts, new int[3], out _));
        Assert.Throws<ArgumentException>(() => new MergeKeys([longs, ints]));
        // A state of a longer batch reads nothing of this one.
        state.Right = 4;
        Assert.Throws<ArgumentException>(() => merge.Next(left, left, false, false, ref state, lefts, rights, out _));
        state = new MergeState { RunEnd = 9 };
        Assert.Throws<ArgumentException>(() => merge.Next(left, left, false, false, ref state, lefts, rights, out _));
        // Semi joins write no right rows and need no place for them.
        state = default;
        Assert.Equal(MergeStop.LeftEnd, new MergePairs([new SortKey()], MergeKind.Semi, false).Next(left, left, false, true, ref state, lefts, [], out int count));
        Assert.Equal(3, count);
    }
}
