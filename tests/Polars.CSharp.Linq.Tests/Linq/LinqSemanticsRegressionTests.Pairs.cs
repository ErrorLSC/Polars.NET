#nullable enable annotations
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Pairs of an object and a value, or of two objects, after Concat or Union: each object is then held in a struct
/// column of its member's name, not laid out flat as the two sides of a join (2026-12-16).
/// </summary>
public partial class LinqSemanticsRegressionTests
{
    public record ScPair(ScRow Row, long V);

    private static IQueryable<(ScRow, long)> PackedPairs(IQueryable<ScRow> q) =>
        q.Select(x => new ValueTuple<ScRow, long>(x, x.I)).Concat(q.Select(x => new ValueTuple<ScRow, long>(x, 0L)));

    [Fact]
    public void The_Members_Of_A_Pair_Concatenated_Are_Read_From_Its_Columns()
    {
        AssertScalars(q => PackedPairs(q).Select(p => p.Item2 + p.Item1.Id));
        AssertScalars(q => PackedPairs(q).Where(p => p.Item1.I > 0).Select(p => p.Item1.S));
        AssertScalars(q => PackedPairs(q).OrderBy(p => p.Item1.Id).ThenBy(p => p.Item2).Select(p => p.Item2));
        AssertScalars(q => PackedPairs(q).Select(p => p.Item1));
        AssertScalars(q => PackedPairs(q).GroupBy(p => p.Item1.Id % 2).Select(g => g.Sum(p => p.Item2)));
        AssertScalars(q => q.Select(x => new ValueTuple<ScRow, long>(x, x.I)).Union(q.Select(x => new ValueTuple<ScRow, long>(x, 0L))).Select(p => p.Item2 + p.Item1.Id));
        AssertScalars(q => q.Select(x => Tuple.Create(x, (long)x.I)).Concat(q.Select(x => Tuple.Create(x, 0L))).Select(p => p.Item2 + p.Item1.Id));
    }

    [Fact]
    public void A_Pair_Of_Two_Objects_Concatenated_Reads_Each()
    {
        AssertScalars(q => q.Select(x => new ValueTuple<ScRow, ScRow>(x, x)).Concat(q.Select(x => new ValueTuple<ScRow, ScRow>(x, x))).Select(p => p.Item1.Id + p.Item2.I));
        // A join's pairs, laid out flat, then packed by the Concat.
        AssertScalars(q => q.Join(q, a => a.Id, b => b.Id, (a, b) => new ValueTuple<ScRow, ScRow>(a, b)).Concat(q.Select(x => new ValueTuple<ScRow, ScRow>(x, x))).Select(p => p.Item1.Id * 10 + p.Item2.Id));
        AssertScalars(q => q.Join(q, a => a.Id, b => b.Id, (a, b) => new ValueTuple<ScRow, ScRow>(a, b)).Select(p => p.Item1.Id * 10 + p.Item2.I));
    }

    [Fact]
    public void Records_And_Anonymous_Pairs_Concatenated_Read_Their_Members()
    {
        AssertScalars(q => q.Select(x => new ScPair(x, x.I)).Concat(q.Select(x => new ScPair(x, 0L))).Select(p => p.V + p.Row.Id));
        AssertScalars(q => q.Select(x => new { x, v = (long)x.I }).Concat(q.Select(x => new { x, v = 0L })).Select(p => p.v + p.x.Id));
        AssertScalars(q => q.Select(x => new ValueTuple<ScRow, long>(x, x.I)).Where(p => p.Item2 > 1000).DefaultIfEmpty().Select(p => p.Item2));
    }
}
