using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;
using System.Text;
using static Inazuma.Tests.WindowTests;
using static Inazuma.Tests.PlanTests;

namespace Inazuma.Tests;

/// <summary>What the engine holds at most, told by the native memory of the whole process: no other test runs beside these.</summary>
[CollectionDefinition(nameof(MemoryTests), DisableParallelization = true)]
[Collection(nameof(MemoryTests))]
public sealed class MemoryTests
{
    /// <summary>A program over the items of lists, one inside another, leaves nothing behind it, also where an item fails.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void ProgramsOverTheItemsOfLists_LeaveNothing(int threads) => WithRows(new Random(19), [.. Enumerable.Range(0, 5000).Select(static i => new Row(i, i, null, null, null, null, null, null, null, null, null, null))], source =>
    {
        ScalarExpr lists = Fn(ScalarFunction.ListOf, Col("L"), Col("L"), Bin(BinaryOp.Subtract, Col("L"), Lit(LiteralValue.NewInt64(1))));
        ScalarExpr small = Fn(ScalarFunction.ListEval, Fn(ScalarFunction.ListFilter, lists, Bin(BinaryOp.Gt, Col(""), Lit(LiteralValue.NewInt64(10)))), ScalarExpr.NewCast(Col(""), LogicalTypes.UInt32, true));
        ScalarExpr failing = Fn(ScalarFunction.ListEval, lists, ScalarExpr.NewCast(Col(""), LogicalTypes.UInt32, true)); // the first row's last is -1
        long before = NativeMemoryLedger.Bytes;
        EngineOptions options = new(Threads: threads, BlockRows: 512, MorselRows: 1024);
        Assert.Equal(5000, Tables.Run(Project(Scan(), ("n", Fn(ScalarFunction.ListLen, small))), source, options).Count);
        Assert.Throws<OverflowException>(() => Tables.Run(Project(Scan(), ("n", Fn(ScalarFunction.ListLen, failing))), source, options));
        Assert.Equal(before, NativeMemoryLedger.Bytes);
        return 0;
    });

    /// <summary>What a grouping holds follows its groups: the rows may be any number.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(4, false)]
    [InlineData(4, true)]
    public void MemoryFollowsTheGroups(int threads, bool inOrder)
    {
        Random random = new(18);
        const int groups = 20_000, times = 100;
        // Each key once in a batch: no table of a thread's own shrinks.
        int[] keys = [.. Enumerable.Range(0, groups)];
        random.Shuffle(keys);
        Row[] rows = [.. keys.Select(static k => new Row(k, k, null, null, null, null, null, null, null, null, null, null))];
        WithRows(random, rows, source =>
        {
            Counting many = new(source, times);
            LogicalPlan plan = GroupBy(Scan(), [("k", Col("I"))], [("n", Agg(AggKind.Len, null)), ("s", Agg(AggKind.Sum, Col("L")))], null, inOrder);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            List<object?[]> result = Tables.Run(plan, many, new(Threads: threads, BlockRows: 512, MorselRows: 4096, RowsApart: 1000, MostApart: 40_000));
            Assert.Equal(groups, result.Count);
            Assert.All(result, static r => Assert.Equal(((object?)(uint)times, (object?)((long)(int)r[0]! * times)), (r[1], r[2])));
            // All the rows as they are take 24 MB, and as groups of tables several times that.
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 20_000_000);
            return 0;
        });
    }

    /// <summary>The same of long strings kept of each group: what is set aside is measured by them too.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MemoryFollowsTheStringsOfTheGroups(bool least)
    {
        Random random = new(20);
        const int groups = 3000, times = 60, length = 2000;
        int[] keys = [.. Enumerable.Range(0, groups)];
        random.Shuffle(keys);
        string text = new('x', length);
        // Each key several times among a few: tables that shrink their rows, and copy a string of each group.
        Row[] rows = [.. keys.Chunk(20).SelectMany(static some => Enumerable.Repeat(some, 6).SelectMany(static k => k)).Select(k => new Row(k, null, null, null, null, null, null, $"{k:D4}{text}", null, null, null, null))];
        WithRows(random, rows, source =>
        {
            Counting many = new(source, times);
            LogicalPlan plan = GroupBy(Scan(), [("k", Col("I"))], [("s", Agg(least ? AggKind.Min : AggKind.Last, Col("V")))], null, false);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            // By their number alone no groups would be condensed.
            List<object?[]> result = Tables.Run(plan, many, new(Threads: 4, BlockRows: 512, MorselRows: 4096, RowsApart: 500, MostApart: 200_000));
            Assert.Equal(groups, result.Count);
            Assert.All(result, static r => Assert.StartsWith($"{r[0]:D4}", (string)r[1]!));
            // 6 MB of strings, each of the times they come.
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 300_000_000);
            return 0;
        });
    }

    /// <summary>A few first rows with long strings, which each round leaves some of, do not hold the rounds.</summary>
    [Fact]
    public void FirstRowsWithLongStrings_DoNotHoldTheOthers()
    {
        string text = new('x', 1000);
        Row[] rows = [.. Enumerable.Range(0, 5000).Select(i => new Row(i % 1000 == 7 ? 9 : 1, i, null, null, null, null, null, text, null, null, null, null))];
        WithRows(new Random(22), rows, source =>
        {
            LogicalPlan first = LogicalPlan.NewLimit(Sort(Scan(), (Col("I"), true, true), (Col("L"), true, true)), 0, 1024);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            Assert.Equal(1024, Tables.Run(first, new Counting(source, 100), new(Threads: 1)).Count);
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 60_000_000); // of 500 MB
            return 0;
        });
    }

    /// <summary>The rows up to a limit with more behind it are read as they are made: the threads hold a bounded part of them ahead of the reader, however many they are.</summary>
    [Fact]
    public void RowsUpToALimit_AreNotHeldForWhatIsBehindIt()
    {
        Random random = new(23);
        Row[] rows = [.. Enumerable.Range(0, 12_000).Select(i => Tables.Random(random, 0.05) with { I = i % 10, L = i })];
        WithRows(random, rows, source =>
        {
            LogicalPlan some = LogicalPlan.NewLimit(LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.GtEq, Col("L"), Int(100))), 1000, 1_700_000);
            EngineOptions options = new(Threads: 4, BlockRows: 512, MorselRows: 2048, BatchRows: 8192, AheadBytes: 4 << 20);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            List<object?[]> groups = Tables.Run(GroupBy(some, [("I", Col("I"))], [("n", Agg(AggKind.Len, null)), ("t", Agg(AggKind.Max, Col("T"))), ("v", Agg(AggKind.Max, Col("V"))), ("m", Agg(AggKind.Sum, Col("M")))], inOrder: false), new Counting(source, 150), options);
            Assert.Equal(1_700_000, groups.Sum(static g => Convert.ToInt64(g[1])));
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 25_000_000); // the columns read take 90 MB in all
            return 0;
        });
    }

    /// <summary>Of many rows only a few are held where the first ones are asked for.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void TheFirstRowsOfASort_DoNotHoldTheOthers(int threads)
    {
        Random random = new(20);
        Row[] rows = [.. Enumerable.Range(0, 12_000).Select(i => Tables.Random(random, 0.05) with { L = i })];
        WithRows(random, rows, source =>
        {
            EngineOptions options = new(Threads: threads, BlockRows: 512, MorselRows: 2048);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            Assert.Equal(10, Tables.Run(LogicalPlan.NewLimit(Sort(Scan(), (Col("L"), true, true)), 0, 10), new Counting(source, 150), options).Count);
            Assert.InRange(NativeMemoryLedger.Peak - before, 0, 25_000_000); // 1.8 million rows take ten times that
            return 0;
        });
    }

    private static readonly EngineOptions s_joining = new(BlockRows: 512, MorselRows: 4096, BatchRows: 4096);

    /// <summary>
    /// The most a merged join of two <see cref="GeneratedRows"/> may hold, twice over: of each side the batch at hand and one read ahead;
    /// the pairs of two morsels a thread (two numbers a pair); where the sides have a step, the rows of a morsel a thread on each side,
    /// copied; and the right rows of one key, which are put together, as they grow and whole. With more threads than one, once more:
    /// the bytes the items may hold ahead (<see cref="AheadBytes"/> for each thread here: the batches read and the pairs made of
    /// them), and what the item begun last may hold beyond them (a left batch, two right ones). Nothing in it follows the rows of a table.
    /// </summary>
    private static long MergedAtMost(int threads, bool filtered, int run)
    {
        const long rowBytes = 2 * sizeof(long), pairBytes = 2 * sizeof(int);
        long sides = 2 * 2 * GeneratedRows.BatchRows * rowBytes, pairs = 2 * threads * s_joining.MorselRows * pairBytes;
        long steps = filtered ? 2 * threads * s_joining.MorselRows * rowBytes : 0;
        long ahead = threads == 1 ? 0 : threads * AheadBytes + 3 * GeneratedRows.BatchRows * rowBytes;
        return 2 * (sides + pairs + steps + 2 * run * rowBytes) + ahead;
    }

    /// <summary>What a merged join may hold ahead here, for each of its threads: a batch of a table.</summary>
    private const long AheadBytes = GeneratedRows.BatchRows * 2 * sizeof(long);

    /// <summary>
    /// A join of two tables that come in the order of its key, merged, holds neither: 40 million rows joined with 20 million, a gigabyte
    /// made and read in all, with no more held at any time than a few batches and morsels (<see cref="MergedAtMost"/>), fifty times less
    /// at the least (what is held follows no table's rows, so the other cases make do with fewer); on one thread or four, with the keys checked as they are read, and with sides that have a step of their own. Where
    /// 50,000 right rows have one key, those are held too, copied, and nothing more: told by what the same join holds without them.
    /// </summary>
    [Theory]
    [InlineData(40, 4, false, 0, false)]
    [InlineData(8, 1, false, 0, false)]
    [InlineData(8, 4, false, 0, true)]
    [InlineData(8, 4, true, 0, false)]
    [InlineData(12, 4, false, 50_000, false)]
    public void AMergedJoin_HoldsNeitherSide(int millions, int threads, bool filtered, int run, bool checks)
    {
        const long rowBytes = 2 * sizeof(long);
        long leftRows = millions * 1_000_000L;
        long held = Held(run, out long made), bound = MergedAtMost(threads, filtered, run);
        Assert.InRange(held, 1, bound);
        Assert.True(made >= 50 * bound, $"{made} bytes were read, against {bound} to be held at most");
        if (run == 0) return;
        // The rows of one key are held, copied: they are in the most held, and they are what it has more than the same join without them.
        Assert.True(held >= run * rowBytes, $"{held} bytes were held, with {run} rows of one key of {rowBytes} bytes each");
        // (With items, the same join without those rows may hold what is allowed ahead while it is read, and the join with them holds
        // little of that while the reading thread pairs the rows of the one key alone: by so much the difference may be less.)
        long more = held - Held(0, out _), ahead = threads == 1 ? 0 : threads * AheadBytes + 3 * GeneratedRows.BatchRows * rowBytes;
        Assert.InRange(more, run * rowBytes / 2 - ahead, 4 * run * rowBytes);

        // The most held while the join of two tables made anew is read, with so many right rows of one key; and the bytes the tables made.
        long Held(int ofOneKey, out long read)
        {
            GeneratedRows left = new("left", leftRows, perKey: 2, checks: checks), right = new("right", leftRows / 2, perKey: 1, ofOneKey, checks);
            CompiledQuery query = CompiledQuery.Create(Summed(left, right, filtered), [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], s_joining with { Threads = threads, Merge = true, AheadBytes = threads * AheadBytes });
            Assert.Equal(1, query.Merged);
            Assert.Equal([0, 1], query.LeansOn);
            NativeMemoryLedger.ResetPeak();
            long before = NativeMemoryLedger.Bytes;
            List<object?[]> rows;
            using (IBatchStream stream = query.Execute()) rows = Tables.Rows(stream);
            long most = NativeMemoryLedger.Peak - before;
            Assert.Equal(Expected(left, right), (rows.Single()[0], rows.Single()[1], rows.Single()[2]));
            // Each left row with the one right row of its key: all of them, their numbers, and each right row's number twice.
            if (ofOneKey == 0) Assert.Equal(((uint)leftRows, leftRows * (leftRows - 1) / 2, leftRows / 2 * (leftRows / 2 - 1)), (rows.Single()[0], rows.Single()[1], rows.Single()[2]));
            read = left.Made + right.Made;
            return most;
        }
    }

    /// <summary>
    /// The same join of the same tables, hashed, holds the side it builds its table of: 16 bytes a row of the 20 million for their columns
    /// alone, which is a hundred times what the merged join may hold.
    /// </summary>
    [Fact]
    public void TheSameJoinHashed_HoldsTheSideItBuilds()
    {
        const long leftRows = 40_000_000;
        GeneratedRows left = new("left", leftRows, perKey: 2), right = new("right", leftRows / 2, perKey: 1);
        CompiledQuery query = CompiledQuery.Create(Summed(left, right, false), [SourceBinding.NewTable(left), SourceBinding.NewTable(right)], s_joining with { Threads = 4, Merge = false, Build = Kaminari.Inazuma.JoinSide.Right });
        Assert.Equal(0, query.Merged);
        Assert.Empty(query.LeansOn);
        NativeMemoryLedger.ResetPeak();
        long before = NativeMemoryLedger.Bytes;
        List<object?[]> rows;
        using (IBatchStream stream = query.Execute()) rows = Tables.Rows(stream);
        long held = NativeMemoryLedger.Peak - before;
        Assert.Equal(Expected(left, right), (rows.Single()[0], rows.Single()[1], rows.Single()[2]));
        Assert.True(held >= 2 * sizeof(long) * right.Rows, $"the hashed join held {held} bytes");
        Assert.True(held >= 100 * MergedAtMost(4, false, 0), $"the hashed join held {held} bytes, the merged one may hold {MergedAtMost(4, false, 0)}");
    }

    /// <summary>The rows of the join of the two tables by their keys, counted, and the values of each side summed.</summary>
    private static LogicalPlan Summed(GeneratedRows left, GeneratedRows right, bool filtered)
    {
        // A filter that keeps every row and that the table does not apply: the side has a step, and its rows are no longer the table's as they come.
        LogicalPlan Side(int slot, GeneratedRows rows) => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), rows.Schema) is var scan && filtered ? LogicalPlan.NewFilter(scan, ScalarExpr.NewUnary(UnaryOp.IsNotNull, Col("v"))) : scan;
        return Project(MergeJoinTests.Join(Side(0, left), Side(1, right), ["k"], JoinKind.Inner, ordered: false), ("n", Agg(AggKind.Len, null)), ("left", Agg(AggKind.Sum, Col("v"))), ("right", Agg(AggKind.Sum, Col("v_r"))));
    }

    /// <summary>What <see cref="Summed"/> gives of the two tables, counted from what they say of their rows.</summary>
    private static (object?, object?, object?) Expected(GeneratedRows left, GeneratedRows right)
    {
        long pairs = 0, ofLeft = 0, ofRight = 0;
        for (long r = 0; r < right.Rows; r++)
        {
            long key = right.Key(r);
            // The left rows of a key are those numbered from PerKey times the key on.
            for (long l = key * left.PerKey; l < Math.Min((key + 1) * left.PerKey, left.Rows); l++)
            {
                pairs++;
                ofLeft += l;
                ofRight += r;
            }
        }
        return ((uint)pairs, ofLeft, ofRight);
    }

    /// <summary>
    /// A median keeps every value until its groups are complete, and nothing is written elsewhere: where the data in memory pass what
    /// they may meanwhile, the query fails, naming the aggregate, and holds nothing after. (The limit is the process's: this class
    /// runs alone.)
    /// </summary>
    [Theory]
    [InlineData(1, true)]
    [InlineData(4, true)]
    [InlineData(4, false)]
    public void AMedianOfMoreThanMemoryMayHold_FailsByName(int threads, bool grouped)
    {
        Random random = new(5);
        Row[] rows = [.. Enumerable.Range(0, 60_000).Select(i => new Row(random.Next(500), random.Next(), null, null, null, null, null, null, null, null, null, null))];
        (string, Kaminari.Samidare.IR.ScalarExpr)[] middle = [("m", PlanTests.Agg(Kaminari.Samidare.IR.AggKind.Median, PlanTests.Col("L")))];
        Kaminari.Samidare.IR.LogicalPlan plan = grouped ? PlanTests.GroupBy(PlanTests.Scan(), [("k", PlanTests.Col("I"))], middle, null, false) : PlanTests.Project(PlanTests.Scan(), middle);
        PlanTests.WithRows(random, rows, source =>
        {
            EngineOptions options = new(Threads: threads);
            long most = HeldValues.MostBytes, before = NativeMemoryLedger.Bytes;
            try
            {
                HeldValues.MostBytes = 1;
                var refused = Assert.Throws<NotSupportedException>(() => Tables.Run(plan, source, options));
                Assert.StartsWith("Median(col(\"L\")) keeps every value until its groups are complete", refused.Message);
            }
            finally
            {
                HeldValues.MostBytes = most;
            }
            Assert.Equal(before, NativeMemoryLedger.Bytes);
            Assert.Equal(grouped ? 500 : 1, Tables.Run(plan, source, options).Count);
            Assert.Equal(before, NativeMemoryLedger.Bytes);
            return 0;
        });
    }
}

/// <summary>
/// A table made as it is read, in batches of 8192 rows of native memory that the reader frees: a key <c>k</c>, ascending, and the
/// row's number <c>v</c>, both 64-bit. It says the order of its keys, and checks nothing itself. <see cref="Made"/> counts the bytes of the batches it gave.
/// </summary>
/// <param name="name">Its name.</param>
/// <param name="rows">How many rows it has.</param>
/// <param name="perKey">How many rows have each key, from 0 on.</param>
/// <param name="run">The rows in the middle that have one key more, all the same; the keys go on after them.</param>
/// <param name="checks">Whether who leans on the order is to check it (<see cref="IBatchSource.ChecksOrder"/>); else it is trusted.</param>
internal sealed class GeneratedRows(string name, long rows, int perKey, int run = 0, bool checks = false) : IBatchSource, Kaminari.Samidare.IR.ISourceOrdering, ISourceStatistics
{
    public const int BatchRows = 8192;
    private static readonly Schema s_schema = new([new Field("k", Int64Type.Default, true), new Field("v", Int64Type.Default, true)], null);
    private readonly long _runStart = (rows - run) / 2 / perKey * perKey;
    private long _made;

    public long Rows => rows;

    public int PerKey => perKey;

    /// <summary>The bytes of all the batches given, by every read.</summary>
    public long Made => Interlocked.Read(ref _made);

    /// <summary>The key of a row.</summary>
    public long Key(long row) => row < _runStart ? row / perKey : row < _runStart + run ? _runStart / perKey : (row - run) / perKey + (run > 0 ? 1 : 0);

    public string Name => name;

    public LogicalSchema Schema { get; } = new(ListModule.OfSeq(s_schema.FieldsList.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    public FSharpList<ColumnOrder> RowOrder => ListModule.OfArray([new ColumnOrder("k", false, FSharpValueOption<bool>.Some(true))]);

    public FSharpOption<long> EstimatedRows => FSharpOption<long>.Some(rows);

    public bool ChecksOrder => checks;

    public IBatchStream Open(IReadOnlyList<int> columns) => new Stream(this, columns);

    public IBatchStream Open(SourceRead read) => new Stream(this, read.Columns);

    private sealed class Stream(GeneratedRows table, IReadOnlyList<int> columns) : IBatchStream
    {
        private long _next;

        public Schema Schema { get; } = new([.. columns.Select(static c => s_schema.FieldsList[c])], null);

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_next >= table.Rows) return null;
            int count = (int)Math.Min(BatchRows, table.Rows - _next);
            var arrays = new IArrowArray[columns.Count];
            for (int c = 0; c < arrays.Length; c++)
            {
                using NativeFixedWidthBuilder<long> builder = new(Int64Type.Default);
                builder.Reserve(count);
                Span<long> values = builder.AppendSlots(count);
                if (columns[c] == 0)
                {
                    for (int i = 0; i < count; i++) values[i] = table.Key(_next + i);
                }
                else
                {
                    for (int i = 0; i < count; i++) values[i] = _next + i;
                }
                arrays[c] = builder.ExportArray();
            }
            _next += count;
            Interlocked.Add(ref table._made, (long)count * sizeof(long) * arrays.Length);
            return new(Schema, arrays, count);
        }

        public void Dispose()
        {
        }
    }
}
