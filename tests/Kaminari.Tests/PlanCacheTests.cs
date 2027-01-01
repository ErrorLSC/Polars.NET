using System.Globalization;
using System.Linq.Expressions;
using Kaminari.Linq;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Core;

namespace Kaminari.Tests;

/// <summary>A query's plan is kept and run over other tables of the same columns: what it was made by must be true of them too.</summary>
public sealed class PlanCacheTests
{
    public sealed record Reading(int At, string Name, double Value);

    private static readonly Reading[] Sorted = [.. Enumerable.Range(0, 500).Select(static i => new Reading(i / 2, $"n{i * 7 % 11}", i * 0.5))];
    private static readonly Reading[] Shuffled = [.. Sorted.OrderBy(static r => r.Name).ThenByDescending(static r => r.At)];

    private static Query<Reading> InOrder() => Query.ScanRows(Sorted, static rows => rows.OrderBy(static r => r.At));

    private static IQueryable<Reading> ByTime(Query<Reading> rows) => rows.Where(static r => r.Value > 3).OrderBy(static r => r.At);

    /// <summary>A sort left out for rows said to come sorted is not left out of the same query over others, whichever ran first.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ASaidOrder_IsPartOfWhatAPlanIsMadeFor(bool sortedFirst)
    {
        for (int run = 0; run < 6; run++)
        {
            bool sorted = run < 3 == sortedFirst;
            var query = (Query<Reading>)ByTime(sorted ? InOrder() : Query.ScanRows(Shuffled));
            Assert.Equal(!sorted, query.Plan.Contains("Sort"));
            Assert.Equal((sorted ? Sorted : Shuffled).Where(static r => r.Value > 3).OrderBy(static r => r.At), query.ToList());
        }
    }

    /// <summary>Of two cultures of one name, one with settings of its own, each has its own plan.</summary>
    [Fact]
    public void ACulturesSettings_ArePartOfIt()
    {
        CultureInfo before = CultureInfo.CurrentCulture, plain = CultureInfo.GetCultureInfo("en-US"), own = (CultureInfo)plain.Clone();
        own.NumberFormat.NumberDecimalSeparator = "_";
        try
        {
            foreach (CultureInfo culture in (CultureInfo[])[plain, plain, own, own, plain])
            {
                CultureInfo.CurrentCulture = culture;
                Assert.Equal(1.5.ToString(culture), Query.ScanRows(Sorted).Where(static r => r.Value == 1.5).Select(static r => r.Value.ToString()).First());
            }
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
    }

    /// <summary>So of the terminals, which stand on such a plan.</summary>
    [Fact]
    public void ATerminal_OverASortLeftOut()
    {
        foreach (bool sorted in (bool[])[true, true, true, false, true])
        {
            Reading[] rows = sorted ? Sorted : Shuffled;
            Query<Reading> table = sorted ? InOrder() : Query.ScanRows(Shuffled);
            Assert.Equal(rows.Where(static r => r.Value > 3).OrderBy(static r => r.At).First(), ByTime(table).First());
            Assert.Equal(rows.Where(static r => r.Value > 3).OrderBy(static r => r.At).Last(), ByTime(table).Last());
            Assert.Equal(rows.Where(static r => r.Value > 3).OrderBy(static r => r.At).ElementAt(17), ByTime(table).ElementAt(17));
            Assert.Equal(rows.Where(static r => r.Value > 3).OrderBy(static r => r.At).Take(9).Sum(static r => r.Value), ByTime(table).Take(9).Sum(static r => r.Value));
            Assert.True(ByTime(table).SequenceEqual(ByTime(table)));
        }
    }

    /// <summary>What repeats itself in a query is worked out once for a terminal over it too.</summary>
    [Fact]
    public void ATerminal_KeepsWhatIsShared()
    {
        IQueryable<KeyValuePair<string, double>> totals = Query.ScanRows(Shuffled).GroupBy(static r => r.Name).Select(static g => new KeyValuePair<string, double>(g.Key, g.Sum(r => r.Value)));
        var both = totals.Join(totals, static a => a.Key, static b => b.Key, static (a, b) => new { a.Key, Twice = a.Value + b.Value });
        Assert.Equal(Shuffled.Sum(static r => r.Value) * 2, both.Sum(static p => p.Twice), 6);
        Assert.Equal(11, both.Count());
    }

    /// <summary>How many rows a query has is planned without their order; its rows then are not, nor the other way round.</summary>
    [Fact]
    public void ACount_IsNotPlannedAsTheRows()
    {
        Query<Reading> table = Query.ScanRows(Shuffled);
        IQueryable<double> sorted = table.Where(static r => r.Value > 3).OrderBy(static r => r.Value).Select(static r => r.Value);
        double[] expected = [.. Shuffled.Where(static r => r.Value > 3).Select(static r => r.Value).Order()];
        for (int run = 0; run < 3; run++)
        {
            Assert.Equal(expected.Length, sorted.Count());
            Assert.Equal(expected, sorted);
            Assert.Equal(expected.Sum(), sorted.Sum(), 6);
            Assert.Equal(expected[0], sorted.First());
        }
        Expression query = sorted.Expression;
        ILogicalTableSource root = ((IRootQuery)table).Root!;
        for (int run = 0; run < 3; run++)
        {
            Assert.DoesNotContain("Sort", IrOps.Format(QueryCompiler.Compile(EngineBackend.Instance, root, typeof(double), query, false, true).Compiled.Plan));
            Assert.Contains("Sort", IrOps.Format(QueryCompiler.Compile(EngineBackend.Instance, root, typeof(double), query, false, false).Compiled.Plan));
        }
    }

    /// <summary>Another engine's plan of the same query is another plan: what one runs is not given to the other.</summary>
    [Fact]
    public void ABackend_HasItsOwnPlans()
    {
        Query<Reading> table = InOrder();
        Expression query = ByTime(table).Expression;
        ILogicalTableSource root = ((IRootQuery)table).Root!;
        for (int run = 0; run < 3; run++) Assert.DoesNotContain("Sort", Planned(EngineBackend.Instance));
        for (int run = 0; run < 3; run++) Assert.Contains("Sort", Planned(new Unordered()));
        Assert.DoesNotContain("Sort", Planned(EngineBackend.Instance));

        string Planned(IQueryBackend backend) => IrOps.Format(QueryCompiler.Compile(backend, root, typeof(Reading), query, false, false).Compiled.Plan);
    }

    /// <summary>The engine's backend, but that it has no source check its order.</summary>
    private sealed class Unordered : IQueryBackend
    {
        private static readonly IQueryBackend s_engine = EngineBackend.Instance;

        public bool ChecksSourceOrder => false;
        public bool SupportsAssertions => s_engine.SupportsAssertions;
        public bool RunsWindowFrames => s_engine.RunsWindowFrames;
        public bool CountsDistinctByGrouping => s_engine.CountsDistinctByGrouping;
        public bool IsRegexPatternSupported(string pattern) => true;
        public bool IsDateTextSupported(string format, string culture) => true;
        public bool SharesRepeatedSubplanItself(LogicalPlan subplan) => false;
        public bool RepeatsSubplans => true;
        public bool GroupsFasterByNumbers => true;
        public bool HasEnumType => false;
        public bool CallsBack => false;
        public bool IsEngineType(Type declaring) => s_engine.IsEngineType(declaring);
        public FSharpOption<ILogicalTableSource>? TryBindExternalSource(object value) => s_engine.TryBindExternalSource(value);
        public Exception CreatePushdownFailure(string stage, string expressionText, string unsupportedFeature) => s_engine.CreatePushdownFailure(stage, expressionText, unsupportedFeature);
    }
}
