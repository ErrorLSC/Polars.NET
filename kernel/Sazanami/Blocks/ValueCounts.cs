using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What is made of how often each value comes.</summary>
internal enum CountStatistic : byte
{
    /// <summary>The bits it takes on average to tell one of the values (log2).</summary>
    Entropy,

    /// <summary>A map of each value to its count, in the order of the values.</summary>
    Histogram,

    /// <summary>A list of the values that come most often, of those as often the one that came first.</summary>
    MostFrequent,
}

/// <summary>One of them, and for <see cref="CountStatistic.MostFrequent"/> how many values at most.</summary>
internal readonly record struct CountRule(CountStatistic Statistic, int Most = 0);

/// <summary>Values that are counted, each once, read as what is asked of the counts: those of groups, or of lists.</summary>
internal static unsafe class ValueCounts
{
    /// <summary>
    /// What <paramref name="rule"/> says of each of <paramref name="groups"/> groups; null for one without values. The result does not depend on the order the values of a group are given in, but for
    /// <see cref="CountStatistic.MostFrequent"/>: of values as frequent the one given first comes first.
    /// </summary>
    /// <param name="rule">What is asked.</param>
    /// <param name="values">The values, none of them null.</param>
    /// <param name="rows">The rows of the groups' values, group after group; put in another order here.</param>
    /// <param name="counts">How often each of them comes; put in another order too.</param>
    /// <param name="starts">Where each group's begin, and at last where the last one's end.</param>
    /// <param name="groups">The groups.</param>
    /// <param name="scratch">Holds the result.</param>
    public static ColumnBlock Read(CountRule rule, in ColumnBlock values, int* rows, long* counts, int* starts, int groups, BlockScratch scratch)
    {
        Span<ulong> valid = scratch.RentMask(groups);
        valid.Clear();
        for (int g = 0; g < groups; g++) valid[g >> 6] |= (starts[g + 1] > starts[g] ? 1UL : 0) << (g & 63);
        fixed (ulong* there = valid) // scratch: native memory, whose address holds
        {
            if (rule.Statistic == CountStatistic.Entropy)
            {
                double* entropies = scratch.RentPointer<double>(groups);
                for (int g = 0; g < groups; g++) entropies[g] = Entropy(new(counts + starts[g], starts[g + 1] - starts[g]));
                return ColumnBlock.Flat(StorageType.Float64, entropies, there, groups);
            }
            int total = starts[groups], first = starts[0], taken = 0;
            int* order = scratch.RentPointer<int>(total - first), offsets = scratch.RentPointer<int>(groups + 1), picked = scratch.RentPointer<int>(total - first);
            bool maps = rule.Statistic == CountStatistic.Histogram;
            ulong* often = maps ? scratch.RentPointer<ulong>(total - first) : null;
            for (int g = 0; g < groups; g++)
            {
                offsets[g] = taken;
                Span<int> places = new(order + taken, starts[g + 1] - starts[g]);
                for (int i = 0; i < places.Length; i++) places[i] = starts[g] + i;
                if (maps) places.Sort(new ByValue(values, rows));
                else places.Sort(new ByCount(counts));
                // (What is left out makes room for the next group's: none is written over before it is read.)
                foreach (int place in maps ? places : places[..Math.Min(places.Length, rule.Most)])
                {
                    if (maps) often[taken] = (ulong)counts[place];
                    picked[taken++] = rows[place];
                }
            }
            offsets[groups] = taken;
            ColumnBlock* entries = scratch.RentPointer<ColumnBlock>(1);
            *entries = BlockKernels.Take(values, picked, taken, nullRows: false, scratch);
            if (maps)
            {
                ColumnBlock* parts = scratch.RentPointer<ColumnBlock>(2);
                parts[0] = *entries;
                parts[1] = ColumnBlock.Flat(StorageType.UInt64, often, null, taken);
                *entries = new ColumnBlock { Storage = StorageType.Struct, Width = 2, Length = taken, Entries = parts };
            }
            return new ColumnBlock { Storage = StorageType.List, Values = offsets, Valid = Masks.IsFull(valid, groups) ? null : there, Length = groups, Entries = entries };
        }
    }

    // (The counts in order: added up so, the last bits are the same whatever order they came in.)
    private static double Entropy(Span<long> counts)
    {
        long total = 0;
        foreach (long count in counts) total += count;
        counts.Sort();
        double entropy = 0;
        foreach (long count in counts)
        {
            double share = (double)count / total;
            entropy -= share * Math.Log2(share);
        }
        return entropy + 0.0; // (one value: 0, not -0)
    }

    private readonly struct ByValue(ColumnBlock values, int* rows) : IComparer<int>
    {
        public int Compare(int x, int y) => ListBlocks.Compare(values, rows[x], values, rows[y]);
    }

    private readonly struct ByCount(long* counts) : IComparer<int>
    {
        public int Compare(int x, int y) => counts[x] != counts[y] ? counts[y].CompareTo(counts[x]) : x.CompareTo(y);
    }
}
