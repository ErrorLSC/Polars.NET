using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Joining;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What a source is told of a join on the way of its rows: a row whose key the build side has none of need not be read. It
/// asks the join's own table, as the join will, for as long as that is there; after it every row passes. So does every row
/// once most turned out to have a match: the search then costs more than the rows left out save.
/// </summary>
/// <param name="rows">The build side, as the stage holds it.</param>
/// <param name="columns">The source's columns that are the key.</param>
/// <param name="types">Their types in the source.</param>
/// <param name="judgedAfter">The rows asked about before it is judged whether asking pays.</param>
/// <param name="offAbove">The share of them that passed above which no more are asked about.</param>
/// <param name="part">Of a key of several columns the one whose values alone are asked for (<see cref="JoinTable.MarksOf"/>, which has them), <paramref name="columns"/> then being that; -1: the whole key.</param>
internal sealed unsafe class JoinKeyTest(SharedRows rows, string[] columns, IArrowType[] types, long judgedAfter = JoinKeyTest.JudgedAfter, double offAbove = JoinKeyTest.OffAbove, int part = -1) : IRowTest
{
    /// <summary>The rows looked for side by side (whole mask words): what a search touches of them stays in the cache.</summary>
    private const int Step = 4096;

    /// <summary>The rows asked about before it is judged whether asking pays: a batch of a file, about.</summary>
    public const long JudgedAfter = 65536;

    /// <summary>
    /// The share of rows with a match above which a source is no longer asked to leave the others out. Half: the search is made again by
    /// the join for every row that passes, and the columns of a row left out cost about as much as it.
    /// </summary>
    public const double OffAbove = 0.5;

    private long _asked, _passed;
    private volatile bool _off;

    public IReadOnlyList<string> Columns => columns;

    public IReadOnlyList<IArrowType> Types => types;

    public bool Asks => !_off;

    /// <summary>Set for the one of a source's tests that is to leave the fewest rows, where those are few: what the others and the filter ask of is then read of these alone.</summary>
    public bool ComesFirst { get; set; }

    /// <summary>The rows asked about, and those that passed.</summary>
    public (long Asked, long Passed) Counts => (Volatile.Read(ref _asked), Volatile.Read(ref _passed));

    public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep)
    {
        // The source may ask on threads of its own, after the stage that read it is done with: the rows and the table are held for the
        // time of the search, and whoever lets go of them last frees them.
        if (_off || length == 0 || !rows.TryHold()) return;
        try
        {
            JoinRows build = (JoinRows)rows.Blocks;
            if (!build.TryHoldTable(out JoinTable? table)) return;
            try
            {
                Search(table!, columns, length, keep);
            }
            finally
            {
                build.ReleaseTable();
            }
        }
        finally
        {
            rows.Release();
        }
    }

    private void Search(JoinTable table, ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep)
    {
        using ArrowBlocks blocks = new();
        using BlockScratch lasting = new(), each = new();
        blocks.Open(columns, views: true);
        Span<ColumnBlock> keys = stackalloc ColumnBlock[columns.Length];
        int* firsts = lasting.RentPointer<int>(Step), counts = lasting.RentPointer<int>(Step);
        Span<ulong> found = lasting.RentMask(Step);
        JoinTable.Memory memory = default;
        long asked = 0, passed = 0;
        for (int start = 0; start < length; start += Step)
        {
            int some = Math.Min(Step, length - start);
            Span<ulong> wanted = keep.Slice(start >> 6, Masks.Words(some));
            int before = Masks.Count(wanted);
            if (before == 0) continue;
            each.Reset();
            if (part >= 0)
            {
                table.MarksOf(part)!.Keep(BlockKernels.Flatten(blocks.Block(0, start, some, each), StorageTypes.Of(types[0]), each), wanted);
                passed += Masks.Count(wanted);
                asked += before;
                continue;
            }
            for (int c = 0; c < keys.Length; c++) keys[c] = blocks.Block(c, start, some, each);
            table.Find(keys, some, before == some ? default : wanted, ref memory, each, firsts, counts);
            passed += JoinMasks.Matched(counts, some, found);
            Masks.And(wanted, found[..wanted.Length]);
            asked += before;
        }
        Interlocked.Add(ref _asked, asked);
        Interlocked.Add(ref _passed, passed);
        // Read in this order: every row counted as passed was counted as asked before, whatever other threads add in between.
        long through = Volatile.Read(ref _passed), all = Volatile.Read(ref _asked);
        if (all >= judgedAfter && through > offAbove * all) _off = true;
    }
}
