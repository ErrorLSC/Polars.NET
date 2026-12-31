using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

public class MemoryBatchSourceTests
{
    [Fact]
    public void TheOptimizerLearnsRowsAndKeyRanges()
    {
        Random random = new(11);
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(_ => Tables.Random(random, 0.2))];
        List<RecordBatch> batches = Tables.Batches(random, rows);
        try
        {
            MemoryBatchSource source = new("rows", batches[0].Schema, batches);
            Assert.Equal(3000, source.EstimatedRows.ToNullable());
            Assert.Equal((rows.Min(r => (long?)r.I), rows.Max(r => (long?)r.I)), Range(nameof(Row.I)));
            Assert.Equal((rows.Min(r => r.L), rows.Max(r => r.L)), Range(nameof(Row.L)));
            Assert.Equal((rows.Min(r => (long?)r.U), rows.Max(r => (long?)r.U)), Range(nameof(Row.U)));
            Assert.Equal((rows.Min(r => Days(r.Day)), rows.Max(r => Days(r.Day))), Range(nameof(Row.Day)));
            // Only whole numbers and dates, and only columns there are.
            Assert.All([nameof(Row.D), nameof(Row.T), nameof(Row.M), "none"], name => Assert.Null(source.TryGetColumnRange(name)));

            (long?, long?) Range(string column)
            {
                var (low, high) = source.TryGetColumnRange(column)!.Value;
                return (((LiteralValue.Int64)low).Item, ((LiteralValue.Int64)high).Item);
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }

        static long? Days(DateOnly? day) => day is { } d ? d.DayNumber - new DateOnly(1970, 1, 1).DayNumber : null;
    }

    // An engine as the SQL front end sees it, which has sources check the order they say.
    internal sealed class Backend : IQueryBackend
    {
        public bool SupportsAssertions => true;
        public bool RunsWindowFrames => true;
        public bool ChecksSourceOrder => true;
        public bool CountsDistinctByGrouping => true;
        public bool IsRegexPatternSupported(string pattern) => true;
        public bool IsDateTextSupported(string format, string culture) => true;
        public bool SharesRepeatedSubplanItself(LogicalPlan subplan) => false;
        public bool RepeatsSubplans => true;
        public bool GroupsFasterByNumbers => true;
        public bool HasEnumType => false;
        public bool CallsBack => false;
        public bool IsEngineType(Type declaring) => false;
        public Microsoft.FSharp.Core.FSharpOption<ILogicalTableSource>? TryBindExternalSource(object value) => null;
        public Exception CreatePushdownFailure(string stage, string expressionText, string unsupportedFeature) => new NotSupportedException(unsupportedFeature);
    }

    /// <summary>A SQL query from its text to its rows: the plan comes without the Sort and with the table to read in order, and the engine has the table check it.</summary>
    [Fact]
    public void ASqlQueryOrderedAsItsTableSays_RunsWithoutItsSort_TheTableChecked()
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(static i => Tables.Random(new Random(i), 0) with { I = i / 4 })];
        Row[] broken = [.. rows];
        (broken[1000], broken[2000]) = (broken[2000], broken[1000]);
        List<RecordBatch> batches = Tables.Batches(new Random(3), rows), others = Tables.Batches(new Random(4), broken);
        try
        {
            foreach (var (table, holds) in ((List<RecordBatch>, bool)[])[(batches, true), (others, false)])
            {
                Kaminari.Samidare.Sql.SqlCatalog catalog = new();
                catalog.Register("t", new MemoryBatchSource("t", table[0].Schema, table, [("I", new SortKey())], DeclaredOrder.Check));
                var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new Backend(), "select I, L from t where L is not null order by I nulls last");
                Assert.DoesNotContain("Sort", IrOps.Format(plan));
                Assert.Equal([0], inOrder);
                List<object?[]> Rows()
                {
                    using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 3), inOrder).Execute();
                    return Tables.Rows(stream);
                }
                if (holds) Assert.Equal(rows.Where(static r => r.L is not null).Select(static r => (r.I, r.L)), Rows().Select(static r => ((int?)r[0], (long?)r[1])));
                else Assert.Contains("Row 1001 of 't' sorts before the row above it by 'I': 250 after 500", Assert.Throws<InvalidDataException>(() => Rows()).Message);
            }
        }
        finally
        {
            foreach (RecordBatch batch in batches.Concat(others)) batch.Dispose();
        }
    }

    /// <summary>
    /// A SQL join of two tables that say they come in the order of its key, from its text to its rows: the plan as the front end makes
    /// it is merged, leaning on both tables, and gives each row its match; a table out of its order fails the query by its name.
    /// </summary>
    [Fact]
    public void ASqlJoinOfTablesInTheOrderOfItsKey_IsMerged_TheTablesChecked()
    {
        Row[] many = [.. Enumerable.Range(0, 3000).Select(static i => Tables.Random(new Random(i), 0) with { I = i / 4, L = i })];
        Row[] one = [.. Enumerable.Range(0, 600).Select(static i => Tables.Random(new Random(i), 0) with { I = i, V = $"v{i}" })];
        Row[] broken = [.. one];
        (broken[100], broken[400]) = (broken[400], broken[100]);
        List<RecordBatch> a = Tables.Batches(new Random(3), many), b = Tables.Batches(new Random(4), one), wrong = Tables.Batches(new Random(5), broken);
        try
        {
            foreach (var (right, holds) in ((List<RecordBatch>, bool)[])[(b, true), (wrong, false)])
            {
                Kaminari.Samidare.Sql.SqlCatalog catalog = new();
                catalog.Register("a", new MemoryBatchSource("a", a[0].Schema, a, [("I", new SortKey())], DeclaredOrder.Check));
                catalog.Register("b", new MemoryBatchSource("b", right[0].Schema, right, [("I", new SortKey())], DeclaredOrder.Check));
                var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new Backend(), "select a.L, b.V from a join b on a.I = b.I");
                CompiledQuery query = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 3, Merge: true), inOrder);
                Assert.True(query.Merged == 1, IrOps.Format(plan));
                Assert.Equal([0, 1], query.LeansOn);
                List<object?[]> Rows()
                {
                    using IBatchStream stream = query.Execute();
                    return Tables.Rows(stream);
                }
                if (holds) Assert.Equal(many.Where(static r => r.I < 600).Select(static r => (r.L, $"v{r.I}")).Order(), Rows().Select(static r => ((long?)r[0], (string)r[1]!)).Order());
                else Assert.Contains("of 'b' sorts before the row above it by 'I': 101 after 400", Assert.Throws<InvalidDataException>(() => Rows()).Message);
            }
        }
        finally
        {
            foreach (RecordBatch batch in a.Concat(b).Concat(wrong)) batch.Dispose();
        }
    }

    /// <summary>
    /// A chain of three tables in the order of one key, joined in SQL. A record of what the optimizer and the rule make of it today, not
    /// a rule of its own: the joins stay as written (the reordering of joins, which knows nothing of the tables' orders, moves none
    /// here; where it does, a join left with a side out of the key's order is hashed), and the second join merges whichever table's
    /// column its key is written by: the first join's rows come by the first table's, and the second table's equals it in every row.
    /// So with a key of another integer type, cast as SQL writes it. The rows are the same however many joins merge.
    /// </summary>
    [Fact]
    public void ASqlChainOfThreeTablesInOneOrder_MergesWhatTheOptimizerLeavesInOrder()
    {
        Row[] many = [.. Enumerable.Range(0, 3000).Select(static i => Tables.Random(new Random(i), 0) with { I = i / 4, L = i })];
        Row[] one = [.. Enumerable.Range(0, 600).Select(static i => Tables.Random(new Random(i), 0) with { I = i, V = $"v{i}" })];
        Row[] few = [.. Enumerable.Range(0, 100).Select(static i => Tables.Random(new Random(i), 0) with { I = 3 * i, L = 3 * i, T = $"t{i}" })];
        List<RecordBatch> a = Tables.Batches(new Random(3), many), b = Tables.Batches(new Random(4), one), c = Tables.Batches(new Random(5), few);
        try
        {
            Kaminari.Samidare.Sql.SqlCatalog catalog = new();
            foreach (var (name, table) in ((string, List<RecordBatch>)[])[("a", a), ("b", b), ("c", c)])
                catalog.Register(name, new MemoryBatchSource(name, table[0].Schema, table, [("I", new SortKey())], DeclaredOrder.Check));
            // The third table again, saying the order of its column of another type, which holds the same numbers.
            catalog.Register("d", new MemoryBatchSource("d", c[0].Schema, c, [("L", new SortKey())], DeclaredOrder.Check));
            List<(long?, string, string)> expected = [.. many.Where(static r => r.I < 300 && r.I % 3 == 0).Select(static r => (r.L, $"v{r.I}", $"t{r.I / 3}")).Order()];
            foreach (var (third, on, merged) in ((string, string, int)[])[("c", "b.I = c.I", 2), ("c", "a.I = c.I", 2), ("d", "b.I = d.L", 2), ("d", "d.L = a.I", 2)])
            {
                var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new Backend(), $"select a.L, b.V, {third}.T from a join b on a.I = b.I join {third} on {on}");
                foreach (bool merge in (bool[])[false, true])
                {
                    CompiledQuery query = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 3, Merge: merge), inOrder);
                    Assert.True(query.Merged == (merge ? merged : 0), $"{query.Merged} joins merged of\n{IrOps.Format(plan)}");
                    using IBatchStream stream = query.Execute();
                    Assert.Equal(expected, Tables.Rows(stream).Select(static r => ((long?)r[0], (string)r[1]!, (string)r[2]!)).Order());
                }
            }
        }
        finally
        {
            foreach (RecordBatch batch in a.Concat(b).Concat(c)) batch.Dispose();
        }
    }

    /// <summary>The order said of rows in memory is believed until a plan leans on it: then all rows are checked before the first is given.</summary>
    [Fact]
    public void AnOrderSaidOfTheRows_IsCheckedForThePlanThatLeansOnIt()
    {
        Row[] rows = [.. Enumerable.Range(0, 3000).Select(static i => Tables.Random(new Random(i), 0) with { I = i / 4, T = $"t{i % 4}" })];
        (rows[2501], rows[2502]) = (rows[2502], rows[2501]);
        List<RecordBatch> batches = Tables.Batches(new Random(3), rows);
        try
        {
            (string, SortKey)[] order = [("I", new SortKey()), ("T", new SortKey(Descending: false, NullsFirst: true))];
            MemoryBatchSource source = new("rows", batches[0].Schema, batches, order, DeclaredOrder.Check);
            Assert.Equal([("I", false, true), ("T", false, true)], source.RowOrder.Select(static o => (o.Column, o.Descending, o.NullsLast.IsNone))); // no key is null in any row: either end is in order
            LogicalPlan sorted = LogicalPlan.NewSort(PlanTests.Scan(), ListModule.OfArray([new SortOrder(PlanTests.Col("I"), false, true), new SortOrder(PlanTests.Col("T"), false, false)]));
            var (plan, leaned) = LogicalOptimizer.optimizeCompleteInOrder(false, false, [SourceBinding.NewTable(source)], sorted);
            Assert.DoesNotContain("Sort", IrOps.Format(plan));
            Assert.Equal([0], leaned);
            // Not leaned on, the rows come as they are.
            Assert.Equal(3000, Tables.Run(plan, source).Count);
            foreach (int _ in (int[])[1, 2])
            {
                InvalidDataException wrong = Assert.Throws<InvalidDataException>(() => Tables.Run(plan, source, inOrder: [.. leaned]));
                Assert.Equal("Row 2502 of 'rows' sorts before the row above it by 'T' (the keys before it tie: 'I'): \"t1\" after \"t2\", while the table was said to come sorted by 'T' ascending, "
                             + "nulls first, and the query leans on that (a sort was left out for it, a join merges its sides by it, or groups are made as its rows come). Give the table with DeclaredOrder.Ignore to have the query run without it.", wrong.Message);
            }
            // The first rows are no rows of the query while a later one is out of order.
            LogicalPlan few = LogicalPlan.NewLimit(plan, 0, 5);
            Assert.Throws<InvalidDataException>(() => Tables.Run(few, source, inOrder: [.. leaned]));

            // Trusted (unless said otherwise it is), the order is leaned on and not checked: the rows as they are. Ignored, none is said, and the Sort stays.
            MemoryBatchSource trusting = new("rows", batches[0].Schema, batches, order), ignoring = new("rows", batches[0].Schema, batches, order, DeclaredOrder.Ignore);
            Assert.Equal(2, trusting.RowOrder.Length);
            Assert.Equal(3000, Tables.Run(plan, trusting, inOrder: [.. leaned]).Count);
            Assert.Empty(ignoring.RowOrder);
            var (sorting, none) = LogicalOptimizer.optimizeCompleteInOrder(false, false, [SourceBinding.NewTable(ignoring)], sorted);
            Assert.Contains("Sort", IrOps.Format(sorting));
            Assert.Empty(none);
            List<object?[]> inOrder = Tables.Run(sorting, ignoring);
            Assert.Equal(rows.OrderBy(static r => r.I).ThenBy(static r => r.T, StringComparer.Ordinal).Select(static r => (r.I, r.T)), inOrder.Select(static r => ((int?)r[0], (string?)r[6])));

            Assert.Contains("'none', which is no column", Assert.Throws<ArgumentException>(() => new MemoryBatchSource("rows", batches[0].Schema, batches, [("none", new SortKey())])).Message);
            Schema lists = new([new Field("l", new Apache.Arrow.Types.ListType(Apache.Arrow.Types.Int32Type.Default), true)], null);
            Assert.Contains("values of type list have no order", Assert.Throws<ArgumentException>(() => new MemoryBatchSource("rows", lists, [], [("l", new SortKey())])).Message);
        }
        finally
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
        }
    }
}
