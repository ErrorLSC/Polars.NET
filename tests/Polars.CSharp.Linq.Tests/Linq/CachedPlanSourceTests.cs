using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// A query run again over other frames reads those, also when its plan comes from the cache and part of it runs on the
/// client (a plan is cached once it was compiled twice).
/// </summary>
public class CachedPlanSourceTests
{
    public record Person(int Id, int? Team);
    public record Team(int Id, string Name);

    private static readonly Person[] People = [new(1, 1), new(2, 2), new(3, null)];

    private static string Joined(IEnumerable<string> names) => string.Join("+", names.Select(n => n));

    private static bool Has(IQueryable<Team> teams, int? id) => teams.Any(t => t.Id == id);

    private static int Teams(IEnumerable<Team> teams, int more) => teams.Count() + more;

    private static string[] Twice(string name) => [name, name];

    private static void EachTime<T>(Func<IQueryable<Person>, IQueryable<Team>, IQueryable<T>> query)
    {
        Team[][] frames = [[new(1, "a")], [new(2, "b")], [], [new(1, "c"), new(1, "d")], [new(2, "e"), new(1, "f")]];
        foreach (var teams in frames)
        {
            using DataFrame left = DataFrame.From<Person>(People), right = DataFrame.From<Team>(teams);
            Assert.Equal(query(People.AsQueryable(), teams.AsQueryable()).ToList(), query(left.AsQueryable<Person>(), right.AsQueryable<Team>()).ToList());
        }
    }

    [Fact]
    public void A_group_join_whose_result_is_made_on_the_client() =>
        EachTime((p, t) => p.GroupJoin(t, x => x.Team, k => k.Id, (x, ks) => new { x.Id, Names = Joined(ks.Select(k => k.Name)) }));

    [Fact]
    public void A_group_join_read_by_the_engine_and_by_the_client() =>
        EachTime((p, t) => p.GroupJoin(t, x => x.Team, k => k.Id, (x, ks) => new { x.Id, N = ks.Count(), Names = Joined(ks.Select(k => k.Name)) }));

    [Fact]
    public void A_join_whose_result_is_made_on_the_client() =>
        EachTime((p, t) => p.Join(t, x => x.Team, k => k.Id, (x, k) => new { x.Id, Names = Joined(Twice(k.Name)) }));

    [Fact]
    public void A_function_that_takes_a_query() =>
        EachTime((p, t) => p.Where(x => Has(t, x.Team)).Select(x => x.Id));

    [Fact]
    public void A_function_that_takes_a_query_in_a_projection() =>
        EachTime((p, t) => p.Select(x => new { x.Id, N = Teams(t, x.Id) }));

    [Fact]
    public void A_subquery_read_on_the_client() =>
        EachTime((p, t) => p.Select(x => new { x.Id, Names = Joined(t.Where(k => k.Id == x.Team).Select(k => k.Name)) }));
}
