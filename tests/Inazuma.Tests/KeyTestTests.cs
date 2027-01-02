using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Inazuma.Tests;

/// <summary>
/// A source that applies the tests of rows it is handed (<see cref="SourceRead.Tests"/>) as a file's reader does: it reads their columns
/// beside those asked for, asks each test, and leaves out what they allow: all of it, some of it or none, by <paramref name="random"/>.
/// With <paramref name="filters"/> it applies the filters it is asked for itself as well, exactly, as a file's reader does (lowered over
/// its columns): the plan's own, and the keys that joins ask for, beside which it is handed their tests.
/// </summary>
internal sealed class Tested(IBatchSource source, Random? random = null, bool filters = false) : IBatchSource, ISourceStatistics, IColumnStatisticsSource, ISourceOrdering
{
    /// <summary>The order the source says: a read that leans on it is the source's to check (the rows left out here are of rows in order).</summary>
    public FSharpList<ColumnOrder> RowOrder => (source as ISourceOrdering)?.RowOrder ?? FSharpList<ColumnOrder>.Empty;

    /// <summary>How often it was opened, and how often for a plan that leans on its order.</summary>
    public int Opened, OpenedInOrder;

    private readonly Lock _lock = new();
    private Schema? _columns; // the columns as the source gives them

    /// <summary>The filters it applied itself, over all runs.</summary>
    public int Filtered;

    // A filter as a program over the source's columns, where all of it is one and it reads a column.
    private FilterProgram? Lowered(ScalarExpr filter)
    {
        lock (_lock)
        {
            if (_columns is null)
            {
                using IBatchStream all = source.Open([.. Enumerable.Range(0, Schema.Fields.Count())]);
                _columns = all.Schema;
            }
        }
        LoweredFilter lowered = FilterLowering.lower(_columns, filter);
        return lowered.Exact && OptionModule.IsSome(lowered.Program) && lowered.Program.Value.Columns.Count > 0 ? lowered.Program.Value : null;
    }

    /// <summary>The tests it was handed, over all runs.</summary>
    public List<IRowTest> Handed { get; } = [];

    /// <summary>The rows it read, and those it left out.</summary>
    public long Read, LeftOut;

    public string Name => source.Name;

    public LogicalSchema Schema => source.Schema;

    public FSharpOption<long>? EstimatedRows => (source as ISourceStatistics)?.EstimatedRows;

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => (source as IColumnStatisticsSource)?.TryGetColumnStatistics(column);

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => (source as IColumnStatisticsSource)?.TryGetColumnRange(column);

    public bool Filters(ScalarExpr filter) => filters ? Lowered(filter) is not null : source.Filters(filter);

    public IBatchStream Open(IReadOnlyList<int> columns) => Open(new SourceRead(columns));

    public IBatchStream Open(SourceRead read)
    {
        Interlocked.Increment(ref Opened);
        if (read.InOrder) Interlocked.Increment(ref OpenedInOrder);
        string[] names = [.. Schema.Fields.Select(static f => f.Name)];
        List<int> columns = [.. read.Columns];
        // The filter it took (every part of it was asked about, and is a program's): its columns read beside the others.
        FilterProgram? program = filters && read.Filter is { } filter ? Lowered(filter) ?? throw new InvalidOperationException("a filter the source did not take") : null;
        foreach (FilterColumn column in program?.Columns ?? [])
        {
            if (!columns.Contains(System.Array.IndexOf(names, column.Path[0]))) columns.Add(System.Array.IndexOf(names, column.Path[0]));
        }
        if (program is not null) Interlocked.Increment(ref Filtered);
        int[][] at = [.. read.Tests.Select(t => t.Columns.Select(name =>
        {
            int ordinal = System.Array.IndexOf(names, name);
            Assert.True(ordinal >= 0, $"a test of the column '{name}', which the source has not");
            if (!columns.Contains(ordinal)) columns.Add(ordinal);
            return columns.IndexOf(ordinal);
        }).ToArray())];
        int seed;
        lock (_lock)
        {
            Handed.AddRange(read.Tests);
            seed = random?.Next() ?? 0;
        }
        return new Stream(this, source.Open(read with { Columns = columns, Tests = [], Filter = program is null ? read.Filter : null }), read, at, random is null ? null : new Random(seed), program is null ? null : [.. columns.Select(c => names[c])]);
    }

    /// <param name="filtered">The names of the columns read, where the filter of <paramref name="read"/> is applied here.</param>
    private sealed class Stream(Tested owner, IBatchStream inner, SourceRead read, int[][] at, Random? random, string[]? filtered) : IBatchStream
    {
        // The filter as a program over the columns as a batch has them (the batches of one source differ in how they lay strings out).
        private readonly Dictionary<string, FilterProgram> _programs = [];

        public Schema Schema { get; } = new([.. inner.Schema.FieldsList.Take(read.Columns.Count)], null);

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default)
        {
            while (inner.ReadNextRecordBatch(cancellationToken) is { } batch)
            {
                using (batch)
                {
                    int length = batch.Length;
                    var keep = new ulong[Math.Max(1, Masks.Words(length))];
                    if (filtered is null) Masks.Fill(keep, length, true);
                    else
                    {
                        // The rows of the filter, exactly: the tests are asked of those, and what they allow to be left out is of those.
                        Field[] fields = [.. filtered.Select((name, c) => new Field(name, ValueTypes.ValueType(batch.Column(c).Data.DataType), true))];
                        string layout = string.Join(",", fields.Select(static f => f.DataType.Name));
                        if (!_programs.TryGetValue(layout, out FilterProgram? program)) _programs[layout] = program = FilterLowering.lower(new Schema(fields, null), read.Filter!).Program.Value;
                        IArrowArray[] of = [.. program.Columns.Select(c => ArrowProjection.Below(batch.Column(System.Array.IndexOf(filtered, c.Path[0])), c.Path.AsSpan(1)))];
                        program.Evaluate(of, length, keep);
                    }
                    ulong[] passed = [.. keep];
                    for (int t = 0; t < at.Length; t++)
                    {
                        IRowTest test = read.Tests[t];
                        IArrowArray[] columns = [.. at[t].Select(batch.Column)];
                        // A column read as another type is not tested (dictionaries are of their values' type to the engine).
                        if (!columns.Zip(test.Types).All(static c => ValueTypes.Same(c.First.Data.DataType, c.Second) || ValueTypes.IsBytes(ValueTypes.ValueType(c.First.Data.DataType)) && ValueTypes.IsBytes(c.Second))) continue;
                        if (test.Asks) test.Keep(columns, length, keep);
                    }
                    // What the tests allow to be left out may stay: all of it, or some.
                    for (int i = 0, mode = random?.Next(4) ?? 0; i < length && mode > 1; i++)
                    {
                        if (mode == 3 || random!.Next(2) == 0) keep[i >> 6] |= 1UL << (i & 63);
                    }
                    Masks.And(keep, passed);
                    int kept = Masks.Count(keep);
                    Interlocked.Add(ref owner.Read, length);
                    Interlocked.Add(ref owner.LeftOut, Masks.Count(passed) - kept);
                    if (kept == 0 && length > 0) continue;
                    List<IArrowArray> given = [];
                    for (int c = 0; c < read.Columns.Count; c++) given.Add(ArrowFilter.Filter(batch.Column(c), keep));
                    return new RecordBatch(Schema, given, kept);
                }
            }
            return null;
        }

        public void Dispose() => inner.Dispose();
    }
}

/// <summary>A source as it is (with <paramref name="fromEnd"/> false, one that is not read from its end; with <paramref name="skips"/>, one that passes over rows and knows how many it has, where it can), counting the rows it gives and keeping what it was asked.</summary>
internal sealed class Counted(IBatchSource source, bool fromEnd = true, bool skips = false) : IBatchSource, ISourceStatistics, IColumnStatisticsSource
{
    private readonly Lock _lock = new();

    public long Rows;

    /// <summary>How often its rows were asked for.</summary>
    public int Estimates;

    public List<SourceRead> Reads { get; } = [];

    public string Name => source.Name;

    public LogicalSchema Schema => source.Schema;

    public FSharpOption<long>? EstimatedRows
    {
        get
        {
            Interlocked.Increment(ref Estimates);
            return (source as ISourceStatistics)?.EstimatedRows;
        }
    }

    public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => (source as IColumnStatisticsSource)?.TryGetColumnStatistics(column);

    public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => (source as IColumnStatisticsSource)?.TryGetColumnRange(column);

    public bool Filters(ScalarExpr filter) => source.Filters(filter);

    public bool ReadsFields => source.ReadsFields;

    public bool ReadsFromEnd => fromEnd && source.ReadsFromEnd;

    public long Skips(long rows, bool fromEnd) => skips ? source.Skips(rows, fromEnd) : 0;

    public long? ExactRows => skips ? source.ExactRows : null;

    public bool ChecksOrder => skips && source.ChecksOrder;

    public IBatchStream Open(IReadOnlyList<int> columns) => Open(new SourceRead(columns));

    public IBatchStream Open(SourceRead read)
    {
        lock (_lock) Reads.Add(read);
        return new Stream(this, source.Open(read));
    }

    private sealed class Stream(Counted owner, IBatchStream inner) : IBatchStream
    {
        public Schema Schema => inner.Schema;

        public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => Count(await inner.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => Count(inner.ReadNextRecordBatch(cancellationToken));

        private RecordBatch? Count(RecordBatch? batch)
        {
            Interlocked.Add(ref owner.Rows, batch?.Length ?? 0);
            return batch;
        }

        public void Dispose() => inner.Dispose();
    }
}

/// <summary>
/// What joins tell the sources on the way of their rows (<see cref="JoinKeyTest"/>): the rows a source may leave out are those no join
/// keeps, whatever the kind of join, its keys and what else the plan does; a side whose rows all stay is told nothing.
/// </summary>
public sealed class KeyTestTests
{
    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static LogicalPlan Scan(int slot) => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(slot), Tables.Schema);

    private static LogicalPlan Join(LogicalPlan left, LogicalPlan right, JoinKind kind, string[] leftKeys, string[]? rightKeys = null, bool nullsEqual = false, string suffix = "_r") =>
        LogicalPlan.NewJoin(left, right, ListModule.OfSeq(leftKeys.Select(Col)), ListModule.OfSeq((rightKeys ?? leftKeys).Select(Col)), kind, FSharpOption<string>.Some(suffix), JoinKeyCoalescing.KeepBoth, nullsEqual, false);

    private static MemoryBatchSource Table(string name, IEnumerable<Row> rows, List<RecordBatch> made)
    {
        int first = made.Count;
        foreach (Row[] some in rows.Chunk(5000))
        {
            using ArrowRowBuilder<Row> builder = new();
            builder.AppendRange(some);
            made.Add(builder.ExportBatch());
        }
        return new(name, made[first].Schema, made.Skip(first).ToList());
    }

    private static Row Of(int i, long? l, string? t = null, short? s = null) => new(i, l, s, null, null, null, t, null, null, null, null, null);

    private static List<object?[]> Run(LogicalPlan plan, IBatchSource[] sources, EngineOptions options)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [.. sources.Select(static s => SourceBinding.NewTable(s))], options);
        using IBatchStream stream = query.Execute();
        return Tables.Rows(stream);
    }

    private static string[] Sorted(List<object?[]> rows) => [.. rows.Select(static r => string.Join("|", r.Select(static v => v ?? "null"))).Order(StringComparer.Ordinal)];

    // The big side is read as a probe: the other one is built.
    private static EngineOptions Options(int threads = 2, long keyTestRows = 0) => new(Threads: threads, BlockRows: 256, MorselRows: 1024, Build: JoinSide.Right, KeyTestRows: keyTestRows) { KeyRows = 0 };

    /// <summary>
    /// For each kind of join and of key: the rows are those of the same plan without tests, and the source is handed a test exactly
    /// where rows without a match are left out, which it then leaves out itself.
    /// </summary>
    [Fact]
    public void AJoin_TellsTheSourceOfItsRowsWhichOnesItKeeps()
    {
        List<RecordBatch> made = [];
        try
        {
            // 20000 rows with keys 0..9999 twice, a null key each 50th; the other side has each 10th key (some twice) and a null key.
            MemoryBatchSource big = Table("big", Enumerable.Range(0, 20_000).Select(static i => Of(i, i % 50 == 0 ? null : i % 10_000, $"text of key {i % 10_000}", (short)(i % 7))), made);
            MemoryBatchSource small = Table("small", Enumerable.Range(0, 1200).Select(static i => Of(i, i == 7 ? null : i % 1000 * 10L, $"text of key {i % 1000 * 10}", (short)(i % 7))), made);
            (string Name, LogicalPlan Plan, bool Told, bool Drops)[] cases =
            [
                ("inner", Join(Scan(0), Scan(1), JoinKind.Inner, ["L"]), true, true),
                ("inner, nulls equal", Join(Scan(0), Scan(1), JoinKind.Inner, ["L"], nullsEqual: true), true, true),
                ("semi", Join(Scan(0), Scan(1), JoinKind.Semi, ["L"]), true, true),
                ("inner, a string key", Join(Scan(0), Scan(1), JoinKind.Inner, ["T"]), true, true),
                ("inner, two keys", Join(Scan(0), Scan(1), JoinKind.Inner, ["L", "S"]), true, true),
                ("inner, two keys, nulls equal", Join(Scan(0), Scan(1), JoinKind.Inner, ["L", "T"], nullsEqual: true), true, true),
                ("inner, keys of other columns", Join(Scan(0), Scan(1), JoinKind.Inner, ["I"], ["I"]), true, true),
                ("left: every row stays", Join(Scan(0), Scan(1), JoinKind.Left, ["L"]), false, false),
                ("anti: the rows without a match stay", Join(Scan(0), Scan(1), JoinKind.Anti, ["L"]), false, false),
                ("full", Join(Scan(0), Scan(1), JoinKind.Full, ["L"]), false, false),
                ("a limit before the join", Join(LogicalPlan.NewLimit(Scan(0), 0, 15_000), Scan(1), JoinKind.Inner, ["L"]), false, false),
                ("numbered rows", Join(LogicalPlan.NewWithRowIndex(Scan(0), "n", null), Scan(1), JoinKind.Inner, ["L"]), false, false),
                ("a computed key", LogicalPlan.NewJoin(Scan(0), Scan(1), ListModule.OfArray([ScalarExpr.NewBinary(BinaryOp.Add, Col("L"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(0)))]), ListModule.OfArray([Col("L")]), JoinKind.Inner, FSharpOption<string>.Some("_r"), JoinKeyCoalescing.KeepBoth, false, false), false, false),
                ("a filter of the engine's before it", Join(LogicalPlan.NewFilter(Scan(0), ScalarExpr.NewBinary(BinaryOp.Lt, Col("I"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(15_000)))), Scan(1), JoinKind.Inner, ["L"]), true, true),
                ("two joins after one another", Join(Join(Scan(0), Scan(1), JoinKind.Semi, ["L"]), Scan(1), JoinKind.Inner, ["I"]), true, true),
                // The left side built: the source's rows mark those they find, and what the join after it drops would mark none.
                ("a left join whose left side is built, then an inner one", Join(Join(Scan(1), Scan(0), JoinKind.Left, ["L"], suffix: "_b"), Scan(1), JoinKind.Inner, ["I_b"], ["I"], suffix: "_s"), true, true),
                ("a left join, then an inner one", Join(Join(Scan(0), Scan(1), JoinKind.Left, ["T"]), Scan(1), JoinKind.Inner, ["L"], suffix: "_s"), true, true),
            ];
            foreach (var (name, plan, told, drops) in cases)
            {
                foreach (int threads in (int[])[1, 4])
                {
                    // (Which side is built is the engine's to choose where the case says which it must be: the one of fewer rows.)
                    EngineOptions options = name.Contains("is built") ? Options(threads) with { Build = null } : Options(threads);
                    string[] expected = Sorted(Run(plan, [big, small], options with { KeyTestRows = long.MaxValue }));
                    Tested tested = new(big);
                    string[] actual = Sorted(Run(plan, [tested, small], options));
                    Assert.True(expected.SequenceEqual(actual), $"{name}, {threads} threads: {actual.Length} rows, not {expected.Length}");
                    Assert.True(tested.Handed.Count > 0 == told, $"{name}: {tested.Handed.Count} tests handed to the source");
                    // Of the join that marks alone: none of those behind it.
                    if (name.Contains("is built")) Assert.Equal(["L"], Assert.Single(tested.Handed).Columns);
                    Assert.True(tested.LeftOut > 0 == drops, $"{name}: {tested.LeftOut} of {tested.Read} rows left out");
                    // The side that is built reads its source whole.
                    Tested built = new(small);
                    Assert.True(expected.SequenceEqual(Sorted(Run(plan, [big, built], options))), name);
                    Assert.Empty(built.Handed);
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in made) batch.Dispose();
        }
    }

    /// <summary>What is left out is all the join would drop: the rows of a key with a match, and of a null where nulls are equal, stay.</summary>
    [Fact]
    public void TheRowsLeftOut_AreThoseWithoutAMatch()
    {
        List<RecordBatch> made = [];
        try
        {
            MemoryBatchSource big = Table("big", Enumerable.Range(0, 20_000).Select(static i => Of(i, i % 50 == 0 ? null : i % 10_000)), made);
            MemoryBatchSource small = Table("small", Enumerable.Range(0, 1000).Select(static i => Of(i, i == 7 ? null : i * 10L)), made);
            long matching = Enumerable.Range(0, 20_000).LongCount(static i => i % 50 != 0 && i % 10_000 % 10 == 0 && i % 10_000 != 70), nulls = 20_000 / 50;
            foreach (bool nullsEqual in (bool[])[false, true])
            {
                Tested tested = new(big);
                List<object?[]> rows = Run(Join(Scan(0), Scan(1), JoinKind.Semi, ["L"], nullsEqual: nullsEqual), [tested, small], Options());
                long expected = matching + (nullsEqual ? nulls : 0);
                Assert.Equal(expected, rows.Count);
                Assert.Equal((20_000, 20_000 - expected), (tested.Read, tested.LeftOut));
                var test = Assert.IsType<JoinKeyTest>(Assert.Single(tested.Handed));
                Assert.Equal((20_000, expected), test.Counts);
                Assert.Equal(["L"], test.Columns);
            }
        }
        finally
        {
            foreach (RecordBatch batch in made) batch.Dispose();
        }
    }

    /// <summary>
    /// A source of few rows is handed no test, nor one of keys it is told exactly (one by one, or as a range without gaps); beside such
    /// keys, and beside a filter of the plan, it is handed those of the other joins.
    /// </summary>
    [Fact]
    public void ASourceIsHandedNoTest_WhereItHasFewRows_OrItsKeysAreToldExactly()
    {
        List<RecordBatch> made = [];
        try
        {
            MemoryBatchSource big = Table("big", Enumerable.Range(0, 20_000).Select(static i => Of(i, i)), made);
            MemoryBatchSource small = Table("small", Enumerable.Range(0, 100).Select(static i => Of(i, i * 100L, $"text {i}")), made);
            LogicalPlan plan = Join(Scan(0), Scan(1), JoinKind.Inner, ["L"]);

            Tested few = new(big);
            Assert.Equal(100, Run(plan, [few, small], Options(keyTestRows: 20_001)).Count);
            Assert.Empty(few.Handed);
            Tested enough = new(big);
            Assert.Equal(100, Run(plan, [enough, small], Options(keyTestRows: 20_000)).Count);
            Assert.Single(enough.Handed);

            // A source that takes filters is asked for the hundred keys, one by one: that says all, and leaves few rows.
            Filtering listed = new(big);
            Assert.Equal(100, Run(plan, [listed, small], Options()).Count);
            Assert.Empty(listed.Handed);
            Assert.Contains("IN", listed.Asked.Single());
            // With fewer rows for each key than telling it takes, the join's own table is asked instead.
            Filtering scant = new(big), just = new(big);
            Assert.Equal(100, Run(plan, [scant, small], Options() with { KeyRows = 201 }).Count);
            Assert.DoesNotContain(scant.Asked, static a => a.Contains("IN"));
            Assert.Single(scant.Handed);
            Assert.Equal(100, Run(plan, [just, small], Options() with { KeyRows = 200 }).Count);
            Assert.Contains("IN", just.Asked.Single());

            // Of a key of several columns the values of one are told, and the test of the whole key is handed in beside them. Where a null is a key none are.
            MemoryBatchSource pairs = Table("pairs", Enumerable.Range(0, 20_000).Select(static i => Of(i, i, null, (short)(i % 7))), made), some = Table("some", Enumerable.Range(0, 100).Select(static i => Of(i, i == 9 ? null : i * 100L, null, (short)(i % 2))), made);
            long expected = Enumerable.Range(0, 100).Count(static i => i != 9 && i * 100 % 7 == i % 2);
            Filtering whole = new(pairs), nullable = new(pairs);
            Assert.Equal(expected, Run(Join(Scan(0), Scan(1), JoinKind.Inner, ["S", "L"]), [whole, some], Options()).Count);
            Assert.Contains("\"L\") IN", whole.Asked.Single());
            Assert.Equal(["S", "L"], Assert.Single(whole.Handed).Columns);
            Assert.Equal(expected, Run(Join(Scan(0), Scan(1), JoinKind.Inner, ["S", "L"], nullsEqual: true), [nullable, some], Options()).Count);
            Assert.Empty(nullable.Asked);

            // Of a table of more rows than are told one by one too, where one of its columns has few values: that one, whatever the other has.
            MemoryBatchSource many = Table("many", Enumerable.Range(0, 4_500).Select(static i => Of(i, i * 3L, null, i % 500 == 0 ? null : (short)(i % 2 - 1))), made);
            Filtering by = new(pairs);
            Assert.Equal(Enumerable.Range(0, 4_500).Count(static i => i % 500 != 0 && i * 3 % 7 == i % 2 - 1), Run(Join(Scan(0), Scan(1), JoinKind.Inner, ["S", "L"]), [by, many], Options()).Count);
            Assert.Contains("\"S\") IN", by.Asked.Single());

            // Beside what another join has told of a column of its own (a fifth of the rows), the values of one are told all the same where they leave fewer.
            Filtering besides = new(pairs);
            MemoryBatchSource fifth = Table("fifth", Enumerable.Range(0, 4_000).Select(static i => Of(i, i)), made);
            Assert.Equal(Enumerable.Range(0, 100).Count(static i => i != 9 && i * 100 < 4_000 && i * 100 % 7 == i % 2),
                Run(Join(Join(Scan(0), Scan(2), JoinKind.Semi, ["I"]), Scan(1), JoinKind.Inner, ["S", "L"]), [besides, some, fifth], Options()).Count);
            Assert.Contains("\"L\") IN", besides.Asked.Single());
            Assert.Contains("\"I\"", besides.Asked.Single());

            // A second join on the way, whose keys are no numbers, is told of beside the list: its test is asked of the rows the list leaves.
            Filtering second = new(big);
            LogicalPlan two = Join(Join(Scan(0), Scan(1), JoinKind.Inner, ["L"]), Scan(1), JoinKind.Semi, ["T"]);
            Run(two, [second, small], Options());
            Assert.Equal(["T"], Assert.Single(second.Handed).Columns);
            Assert.Contains("IN", second.Asked.Single());
            // (Without a list both joins are told of.)
            Filtering unlisted = new(big);
            Run(Join(Join(Scan(0), Scan(2), JoinKind.Inner, ["L"]), Scan(1), JoinKind.Semi, ["T"]), [unlisted, small, Table("gaps2", Enumerable.Range(0, 6000).Select(static i => Of(i, 2000 + i * 2L)), made)], Options());
            Assert.Equal(2, unlisted.Handed.Count);

            // Two joins by numbers, each with few keys all over the source's: the first one's are told one by one, the second's would be read for every
            // row beside them, and are a test's instead.
            Filtering numbers = new(big);
            Assert.Equal(34, Run(Join(Join(Scan(0), Scan(1), JoinKind.Inner, ["L"]), Scan(2), JoinKind.Semi, ["I"]), [numbers, small, Table("spread", Enumerable.Range(0, 100).Select(static i => Of(i * 150, i)), made)], Options()).Count);
            Assert.DoesNotContain("\"I\"", Assert.Single(numbers.Asked));
            Assert.Equal(["I"], Assert.Single(numbers.Handed).Columns);

            // Beside a filter of the plan that the source applies, as well: a test's columns are read for the rows that keeps.
            Filtering filtered = new(big);
            LogicalPlan beside = Join(LogicalPlan.NewFilter(Scan(0), ScalarExpr.NewBinary(BinaryOp.GtEq, Col("I"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(0)))), Scan(1), JoinKind.Inner, ["T"], ["T"]);
            Run(beside, [filtered, small], Options());
            Assert.Equal(["T"], Assert.Single(filtered.Handed).Columns);

            // Every number of a range is a key: the range says all there is to say.
            MemoryBatchSource all = Table("all", Enumerable.Range(5000, 6000).Select(static i => Of(i, i)), made);
            Filtering ranged = new(big);
            Assert.Equal(6000, Run(plan, [ranged, all], Options()).Count);
            Assert.Empty(ranged.Handed);
            Assert.Contains(">=", ranged.Asked.Single());

            // Every value the source has is a key (each row of a table that others point to): nothing is asked for and no test handed in,
            // beside a filter of the plan as without one.
            MemoryBatchSource every = Table("every", Enumerable.Range(0, 20_000).Select(static i => Of(i, i)), made);
            foreach (LogicalPlan rows in (LogicalPlan[])[Scan(0), LogicalPlan.NewFilter(Scan(0), ScalarExpr.NewBinary(BinaryOp.GtEq, Col("I"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(0))))])
            {
                Filtering pointing = new(big);
                Assert.Equal(20_000, Run(Join(rows, Scan(1), JoinKind.Inner, ["L"]), [pointing, every], Options()).Count);
                Assert.Empty(pointing.Handed);
                Assert.DoesNotContain(pointing.Asked, static asked => asked.Contains("<=") || asked.Contains("IN")); // the plan's own filter at most
            }

            // Keys with gaps around all the source has, too many to ask for one by one: their range would leave out no row and is not
            // asked for; the test is handed in alone.
            MemoryBatchSource around = Table("around", Enumerable.Range(0, 10_500).Select(static i => Of(i, i * 2L)), made);
            Filtering within = new(big);
            Assert.Equal(10_000, Run(plan, [within, around], Options()).Count);
            Assert.Single(within.Handed);
            Assert.Empty(within.Asked);

            // The same of keys with gaps over nearly all the source has: the range would leave out a tenth of the rows, and the test wait for it.
            Filtering nearly = new(big);
            Assert.Equal(6000, Run(plan, [nearly, Table("nearly", Enumerable.Range(0, 6000).Select(static i => Of(i, 1000 + i * 3L)), made)], Options()).Count);
            Assert.Single(nearly.Handed);
            Assert.Empty(nearly.Asked);

            // Few keys without a gap between them: their range, not each of them.
            Filtering close = new(big);
            Assert.Equal(100, Run(plan, [close, Table("close", Enumerable.Range(700, 100).Select(static i => Of(i, i)), made)], Options()).Count);
            Assert.Empty(close.Handed);
            Assert.Contains(">=", Assert.Single(close.Asked));
            Assert.DoesNotContain("IN", close.Asked[0]);

            // A few keys spread wide, beside a filter of the plan on another column: asked for one by one they would have the key read for
            // every row, so the test is handed in instead, to be asked of the rows the filter keeps.
            Filtering wide = new(big);
            Run(Join(LogicalPlan.NewFilter(Scan(0), ScalarExpr.NewBinary(BinaryOp.GtEq, Col("I"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(0)))), Scan(1), JoinKind.Inner, ["L"]), [wide, small], Options());
            Assert.Equal(["L"], Assert.Single(wide.Handed).Columns);
            Assert.DoesNotContain(wide.Asked, static asked => asked.Contains("IN"));

            // Many keys with gaps: their range is asked for, and the test beside it.
            MemoryBatchSource gaps = Table("gaps", Enumerable.Range(0, 6000).Select(static i => Of(i, 2000 + i * 2L)), made);
            Filtering both = new(big);
            Assert.Equal(6000, Run(plan, [both, gaps], Options()).Count);
            Assert.Single(both.Handed);
            Assert.Contains(">=", both.Asked.Single());
        }
        finally
        {
            foreach (RecordBatch batch in made) batch.Dispose();
        }
    }

    /// <summary>A source is asked for its rows (which may cost it reading: the footers of many files) only where a join has something to tell it.</summary>
    [Fact]
    public void ASourceWithoutAJoinOnTheWay_IsNotAskedForItsRows()
    {
        List<RecordBatch> made = [];
        try
        {
            MemoryBatchSource big = Table("big", Enumerable.Range(0, 20_000).Select(static i => Of(i, i)), made);
            MemoryBatchSource small = Table("small", Enumerable.Range(0, 6000).Select(static i => Of(i, 2000 + i * 2L)), made);
            (LogicalPlan Plan, bool Asked)[] plans =
            [
                (Scan(0), false),
                (LogicalPlan.NewLimit(Scan(0), 0, 10), false),
                (LogicalPlan.NewFilter(Scan(0), ScalarExpr.NewBinary(BinaryOp.Lt, Col("I"), ScalarExpr.NewLiteral(LiteralValue.NewInt32(5)))), false),
                (Join(LogicalPlan.NewLimit(Scan(0), 0, 15_000), Scan(1), JoinKind.Inner, ["L"]), false), // behind a limit: nothing to tell
                (Join(Scan(0), Scan(1), JoinKind.Inner, ["L"]), true),
            ];
            foreach (var (plan, asked) in plans)
            {
                Counted counted = new(big);
                CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(counted), SourceBinding.NewTable(small)], Options());
                int before = counted.Estimates; // the binder's own, for the side to build
                using (IBatchStream stream = query.Execute()) Tables.Rows(stream);
                Assert.True(counted.Estimates > before == asked, $"{counted.Estimates - before} times asked for its rows:\n{IrOps.Format(plan)}");
            }
        }
        finally
        {
            foreach (RecordBatch batch in made) batch.Dispose();
        }
    }

    /// <summary>A source that says it applies every filter (and applies none: the joins decide) and records what it is handed.</summary>
    private sealed class Filtering(MemoryBatchSource source) : IBatchSource, ISourceStatistics, IColumnStatisticsSource
    {
        public List<IRowTest> Handed { get; } = [];

        public List<string> Asked { get; } = [];

        public string Name => source.Name;

        public LogicalSchema Schema => source.Schema;

        public FSharpOption<long>? EstimatedRows => source.EstimatedRows;

        public FSharpOption<ColumnStatistics>? TryGetColumnStatistics(string column) => source.TryGetColumnStatistics(column);

        public FSharpOption<Tuple<LiteralValue, LiteralValue>>? TryGetColumnRange(string column) => source.TryGetColumnRange(column);

        // A filter of the plan is the source's to apply exactly: only what joins ask beside it may be taken and left undone.
        public bool Filters(ScalarExpr filter) => true;

        public IBatchStream Open(IReadOnlyList<int> columns) => source.Open(columns);

        public IBatchStream Open(SourceRead read)
        {
            Handed.AddRange(read.Tests);
            if (read.Filter is not null) Asked.Add(IrOps.Format(read.Filter));
            return source.Open(read.Columns);
        }
    }

    /// <summary>Once most rows turned out to have a match, the test no longer asks: every row passes, and a reader need not ask.</summary>
    [Fact]
    public void ATestWhoseRowsMostlyPass_NoLongerAsks()
    {
        List<RecordBatch> made = [];
        try
        {
            // Nine rows in ten have a match.
            MemoryBatchSource big = Table("big", Enumerable.Range(0, 200_000).Select(static i => Of(i, i % 1000)), made);
            MemoryBatchSource small = Table("small", Enumerable.Range(0, 900).Select(static i => Of(i, i)), made);
            Tested tested = new(big);
            Assert.Equal(180_000, Run(Join(Scan(0), Scan(1), JoinKind.Semi, ["L"]), [tested, small], Options(threads: 1)).Count);
            var test = Assert.IsType<JoinKeyTest>(Assert.Single(tested.Handed));
            Assert.False(test.Asks);
            var (asked, passed) = test.Counts;
            Assert.InRange(asked, JoinKeyTest.JudgedAfter, JoinKeyTest.JudgedAfter + 5000); // judged at the end of the batch that got there
            Assert.Equal(asked * 9 / 10, passed);
            Assert.Equal(asked - passed, tested.LeftOut);

            // One row in ten: it goes on asking to the end.
            MemoryBatchSource fewer = Table("fewer", Enumerable.Range(0, 100).Select(static i => Of(i, i)), made);
            Tested other = new(big);
            Assert.Equal(20_000, Run(Join(Scan(0), Scan(1), JoinKind.Semi, ["L"]), [other, fewer], Options(threads: 1)).Count);
            var asking = Assert.IsType<JoinKeyTest>(Assert.Single(other.Handed));
            Assert.True(asking.Asks);
            Assert.Equal((200_000, 20_000), asking.Counts);
        }
        finally
        {
            foreach (RecordBatch batch in made) batch.Dispose();
        }
    }

    /// <summary>
    /// The table is held by whoever asks it: closed by the stages that probed it while a source asks, it is there until that one lets
    /// go; asked after it, with the rows still held, or after the rows are gone, a test lets every row pass.
    /// </summary>
    [Fact]
    public unsafe void TheTable_IsThereForWhoeverHoldsIt_AndATestAskedAfterItLetsEveryRowPass()
    {
        using ArrowRowBuilder<Row> builder = new();
        builder.AppendRange([.. Enumerable.Range(0, 100).Select(static i => Of(i, i * 10L))]);
        RecordBatch built = builder.ExportBatch(); // the rows' from here on
        int key = built.Schema.GetFieldIndex("L");
        Apache.Arrow.Types.IArrowType type = built.Schema.GetFieldByIndex(key).DataType;
        JoinRows rows = new(built, [.. Enumerable.Range(0, built.ColumnCount)], [key], new Kaminari.Sazanami.Joining.JoinKeys([type], false), [type], null, false, 1);
        SharedRows shared = new(rows, built.Length);
        JoinKeyTest test = new(shared, ["L"], [type]);
        using ArrowRowBuilder<Row> probe = new();
        probe.AppendRange([.. Enumerable.Range(0, 1000).Select(static i => Of(i, i))]);
        using RecordBatch asked = probe.ExportBatch();
        IArrowArray keys = asked.Column("L");
        var keep = new ulong[Masks.Words(keys.Length)];
        int Kept()
        {
            Masks.Fill(keep, keys.Length, true);
            test.Keep([keys], keys.Length, keep);
            return Masks.Count(keep);
        }

        Assert.Equal(100, Kept());
        // Held by a source that is asking: the stages' closing it leaves it there.
        Assert.True(rows.TryHoldTable(out Kaminari.Sazanami.Joining.JoinTable? table));
        rows.CloseTable();
        Assert.Null(rows.Table);
        Assert.Equal(100, table!.Rows);
        Assert.Equal(100, Kept()); // and another may still take it
        rows.ReleaseTable();
        // Gone: no one takes it any more, and every row passes.
        Assert.False(rows.TryHoldTable(out _));
        Assert.Equal(1000, Kept());
        Assert.Equal((2000, 200), test.Counts); // asked twice, not a third time
        rows.CloseTable(); // twice is once
        shared.Release();
        Assert.False(shared.TryHold());
        Assert.Equal(1000, Kept());
    }

    /// <summary>
    /// A source may ask on threads of its own after the query is done with and gone: the test then lets every row pass, and reads
    /// nothing of the table that is no more.
    /// </summary>
    [Fact]
    public void ATestAskedAfterTheQueryIsGone_LetsEveryRowPass()
    {
        List<RecordBatch> made = [];
        try
        {
            MemoryBatchSource big = Table("big", Enumerable.Range(0, 20_000).Select(static i => Of(i, i)), made);
            MemoryBatchSource small = Table("small", Enumerable.Range(0, 100).Select(static i => Of(i, i * 100L)), made);
            Tested tested = new(big);
            CompiledQuery query = CompiledQuery.Create(Join(Scan(0), Scan(1), JoinKind.Inner, ["L"]), [SourceBinding.NewTable(tested), SourceBinding.NewTable(small)], Options());
            IRowTest test;
            IArrowArray keys = made[0].Column("L");
            var keep = new ulong[Masks.Words(keys.Length)];
            using (IBatchStream stream = query.Execute())
            {
                Assert.Equal(100, Tables.Rows(stream).Count);
                test = Assert.Single(tested.Handed);
                Assert.Equal(19_900, tested.LeftOut); // while the query ran it answered
            }
            Masks.Fill(keep, keys.Length, true);
            test.Keep([keys], keys.Length, keep);
            Assert.Equal(keys.Length, Masks.Count(keep));
            Assert.Equal(20_000, ((JoinKeyTest)test).Counts.Asked); // and was not asked again
        }
        finally
        {
            foreach (RecordBatch batch in made) batch.Dispose();
        }
    }
}
