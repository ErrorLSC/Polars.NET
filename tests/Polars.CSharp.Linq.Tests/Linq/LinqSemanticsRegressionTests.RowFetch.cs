#nullable enable annotations
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// First, Last and Single with a predicate the engine computes plan as the source's Where: put on the source's
/// finished plan, the filter gave Polars' optimizer a shape it panicked on ("entered unreachable code": a filter over
/// a sort over the same sort's Except or Intersect), which `Where(p).First()` never had (R15 of the LINQ scan).
/// </summary>
public partial class LinqSemanticsRegressionTests
{
    public record FetchRow(int Id, int K, string S);

    private static readonly FetchRow[] FetchRows = [new(0, 3, "a"), new(1, 1, "b"), new(2, 2, "c"), new(3, 5, "d"), new(4, 4, "e")];

    private static void AssertFetch<T>(Func<IQueryable<FetchRow>, T> query)
    {
        using var frame = DataFrame.From(FetchRows);
        Assert.Equal(query(FetchRows.AsQueryable()), query(frame.AsQueryable<FetchRow>()));
    }

    [Fact]
    public void A_row_fetched_by_a_predicate_after_a_set_operation_of_a_sorted_source_is_found()
    {
        AssertFetch(q => { var s = q.OrderBy(x => x.K); return s.Except(s.Take(2)).OrderBy(x => x.K).First(x => x.Id > 0); });
        AssertFetch(q => { var s = q.OrderBy(x => x.K); return s.Intersect(s.Take(2)).OrderBy(x => x.K).First(x => x.Id >= 0); });
        AssertFetch(q => { var s = q.OrderBy(x => x.K); return s.Except(s.Take(2)).OrderBy(x => x.K).Last(x => x.Id > 0); });
        AssertFetch(q => { var s = q.OrderBy(x => x.K); return s.Except(s.Take(2)).OrderBy(x => x.K).Single(x => x.Id == 3); });
        AssertFetch(q => { var s = q.OrderBy(x => x.K); return s.Except(s.Take(2)).OrderBy(x => x.K).FirstOrDefault(x => x.Id > 9, new FetchRow(-1, -1, "none")); });
        AssertFetch(q => { var s = q.OrderBy(x => x.K); return s.Except(s.Take(2)).OrderBy(x => x.K).SingleOrDefault(x => x.Id > 9); });
    }

    [Fact]
    public void A_predicate_of_a_method_of_ours_still_fetches_the_row()
    {
        // A method of ours: the engine calls it back for each row.
        using var frame = DataFrame.From(FetchRows);
        Assert.Equal(FetchRows.OrderBy(x => x.K).First(x => OddId(x.Id)), frame.AsQueryable<FetchRow>().OrderBy(x => x.K).First(x => OddId(x.Id)));
    }

    // A method, not a local function: an expression tree cannot call a local function.
    private static bool OddId(int id) => id % 2 == 1;
}
