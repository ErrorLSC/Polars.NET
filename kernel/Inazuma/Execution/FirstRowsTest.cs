using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What a source is told of a sort that asks for the first rows alone: a row whose first key is behind the last of as many as are asked for, among those the threads have seen
/// so far (<see cref="FirstImages"/>), need not be read. The bound gets closer as the rows go by; until there is one every row stays.
/// </summary>
/// <param name="first">What the threads know, as the sort's gatherings tell it.</param>
/// <param name="column">The source's column that is the first key.</param>
/// <param name="type">Its type in the source.</param>
/// <param name="order">The order it is sorted in.</param>
/// <param name="judgedAfter">The rows asked about under a bound after which it is judged, each time anew, whether asking pays.</param>
internal sealed unsafe class FirstRowsTest(FirstImages first, string column, IArrowType type, SortKey order, long judgedAfter = 1 << 20) : IRowTest
{
    private const int Step = 4096;

    /// <summary>How often in a row nearly every row must have passed before no more are asked about: the first ones meet a bound of the first rows seen, whatever comes later.</summary>
    private const int MostInVain = 4;

    private long _asked, _passed; // since it was judged last
    private int _inVain;
    private volatile bool _off;

    public IReadOnlyList<string> Columns { get; } = [column];

    public IReadOnlyList<IArrowType> Types { get; } = [type];

    public bool ComesFirst => true;

    /// <summary>Not once nearly all rows go on passing the bound they meet: they come in the order turned round, or near it.</summary>
    public bool Asks => !_off;

    public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep)
    {
        if (_off || length == 0 || first.Bound == ulong.MaxValue) return;
        using ArrowBlocks blocks = new();
        using BlockScratch scratch = new();
        blocks.Open(columns);
        StorageType storage = StorageTypes.Of(type);
        long asked = 0, passed = 0;
        for (int start = 0; start < length; start += Step)
        {
            int some = Math.Min(Step, length - start);
            Span<ulong> wanted = keep.Slice(start >> 6, Masks.Words(some));
            int before = Masks.Count(wanted);
            if (before == 0) continue;
            scratch.Reset();
            ulong* images = scratch.RentPointer<ulong>(some);
            OrderedPrefix.Write(BlockKernels.Flatten(blocks.Block(0, start, some, scratch), storage, scratch), order, new(images, some));
            ulong bound = first.Bound; // (one that ties may be among them)
            for (int w = 0; w < wanted.Length; w++)
            {
                ulong within = 0, word = wanted[w];
                if (word == 0) continue;
                int from = w << 6, rows = Math.Min(64, some - from);
                for (int i = 0; i < rows; i++) within |= (images[from + i] <= bound ? 1UL : 0) << i;
                wanted[w] = word & within;
            }
            asked += before;
            passed += Masks.Count(wanted);
        }
        Interlocked.Add(ref _passed, passed);
        if (Interlocked.Add(ref _asked, asked) < judgedAfter) return;
        // Whoever takes the count judges it (what others add in between is of the next one).
        long all = Interlocked.Exchange(ref _asked, 0), through = Interlocked.Exchange(ref _passed, 0);
        if (all < judgedAfter) return;
        if (through <= 0.9 * all) Volatile.Write(ref _inVain, 0);
        else if (Interlocked.Increment(ref _inVain) >= MostInVain) _off = true;
    }
}
