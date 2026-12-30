using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Ordering;

namespace Sazanami.Tests;

/// <summary>The latest row of a key, a stretch of both sides after another, against a look at every row.</summary>
public sealed unsafe class LatestRowsTests
{
    private readonly record struct Row(long A, long B, long On);

    /// <summary>
    /// Rows in the order of the value, or of one key or both and then the value: within each stretch a row finds what a look at all right rows of the stretch finds, whatever the stretches before
    /// left behind, also where their keys were too many to be kept; and the last rows are those of each key.
    /// </summary>
    [Fact]
    public void RowsAreFoundAsByLookingAtEach()
    {
        SortKey[] order = [default, default, default];
        for (int round = 0; round < 200; round++)
        {
            Random random = new(round);
            int lead = random.Next(3);
            bool equal = random.Next(2) == 0;
            using KeyGroups keys = KeyGroups.Shared([Int64Type.Default, Int64Type.Default]);
            using LatestRows latest = new([Int64Type.Default, Int64Type.Default], StorageType.Int64, equal, order, together: lead == 2, keys: keys, mostKeys: random.Next(2) == 0 ? 5 : 1000);
            Dictionary<int, (long, long)> numbered = [];
            for (int stretch = 0; stretch < 6; stretch++)
            {
                Row[] left = Draw(random.Next(3) * 60), right = Draw(random.Next(3) * 60);
                using Int64Array la = Of(left, static r => r.A), lb = Of(left, static r => r.B), lon = Of(left, static r => r.On), ra = Of(right, static r => r.A), rb = Of(right, static r => r.B), ron = Of(right, static r => r.On);
                MergeKeys? ofLeft = Lead(la, lb), ofRight = Lead(ra, rb);
                using BlockScratch scratch = new();
                LeftRows lefts = new(la, lb, lon);
                latest.Begin(lefts, left.Length, random.Next(3) switch { 0 => 1, 1 => 7, _ => 50 }, ofLeft, 0);
                fixed (long* a = ra.Values, b = rb.Values, on = ron.Values)
                {
                    for (int start = 0; start < right.Length; start += 50)
                    {
                        int length = Math.Min(50, right.Length - start);
                        latest.AddRight([Block(a + start, length), Block(b + start, length)], Block(on + start, length), length, 1000 + start, ofRight, start, scratch);
                    }
                }
                latest.Finish();

                long[] expected = [.. left.Select(l => (long)System.Array.FindLastIndex(right, r => (r.A, r.B) == (l.A, l.B) && (equal ? r.On <= l.On : r.On < l.On))).Select(static r => r < 0 ? LatestRows.NotHere : 1000 + r)];
                Assert.Equal(expected, lefts.FoundRows);
                Assert.Equal(Enumerable.Range(0, left.Length).Where(i => expected[i] < 0), latest.Open.ToArray());
                if (lead == 2) Assert.Equal(right.Length == 0 ? LatestRows.NotHere : 1000 + right.Length - 1, latest.Last[0]);
                else Assert.Equal(right.Index().GroupBy(static r => (r.Item.A, r.Item.B), static r => 1000L + r.Index).Select(static g => g.Max()).Order(), latest.Touched.ToArray().Select(g => latest.Last[g]).Order());
                if (latest.Keys is not null)
                {
                    // A number is one key's for good, also where the stretch numbered its keys itself.
                    long[] rows = [.. Enumerable.Repeat(-1L, keys.Count)];
                    fixed (long* to = rows) latest.PutLast(to, 7);
                    Assert.Equal(rows.Where(static r => r >= 0).Order(), latest.Touched.ToArray().Select(g => latest.Last[g] + 7).Order());
                    foreach (var (number, last) in rows.Index().Where(static r => r.Item >= 0))
                    {
                        Row row = right[last - 1007];
                        numbered.TryAdd(number, (row.A, row.B));
                        Assert.Equal((row.A, row.B), numbered[number]);
                    }
                    Assert.Equal(numbered.Count, numbered.Values.Distinct().Count());
                }

                MergeKeys? Lead(Int64Array a, Int64Array b) => lead == 0 ? null : new(lead == 1 ? [a] : [a, b]);
            }

            Row[] Draw(int count)
            {
                Row[] rows = [.. Enumerable.Range(0, count).Select(_ => new Row(random.Next(4), random.Next(5), random.Next(40)))];
                return [.. lead switch
                {
                    0 => rows.OrderBy(static r => r.On),
                    1 => rows.OrderBy(static r => r.A).ThenBy(static r => r.On),
                    _ => rows.OrderBy(static r => r.A).ThenBy(static r => r.B).ThenBy(static r => r.On),
                }];
            }
        }

        static Int64Array Of(Row[] rows, Func<Row, long> value) => new Int64Array.Builder().AppendRange(rows.Select(value)).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance);

    }

    private static ColumnBlock Block(long* values, int length) => ColumnBlock.Flat(StorageType.Int64, values, null, length);

    private sealed class LeftRows(Int64Array a, Int64Array b, Int64Array on) : ILeftRows
    {
        public long[] FoundRows { get; } = new long[on.Length];

        public void Read(int start, int length, ColumnBlock[] keys, out ColumnBlock value, BlockScratch scratch)
        {
            // (Native memory: it stays where it is.)
            fixed (long* pa = a.Values, pb = b.Values, pon = on.Values)
            {
                (keys[0], keys[1]) = (Block(pa + start, length), Block(pb + start, length));
                value = Block(pon + start, length);
            }
        }

        public void Found(int start, int length, long* found) => new ReadOnlySpan<long>(found, length).CopyTo(FoundRows.AsSpan(start));
    }
}
