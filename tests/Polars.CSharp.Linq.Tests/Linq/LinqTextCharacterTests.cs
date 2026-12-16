using System.Linq.Expressions;
using Kaminari.Samidare;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Predicates over the characters of a text (<c>s.Count(char.IsDigit)</c>, <c>s.All(c => c != ' ')</c>,
/// <c>s.Where(..).Count()</c>, <c>s.Distinct().Count()</c>) run in the engine, which splits the text into its characters;
/// they were a callback per row. <c>Count(predicate)</c> of a list column too.
/// </summary>
public class LinqTextCharacterTests
{
    public record Row(int Id, string S, char C, int[] L);

    private static readonly Row[] Rows =
    [
        new(0, "Hello World", 'o', [1, 2, 3]), new(1, "", 'a', []), new(2, "a1b2 C3", 'b', [5, 5]), new(3, "ÉéÀ  ", ' ', [0]),
        new(4, "aaa", 'a', [7, 8, 9, 10]),
    ];

    private static void Native<T>(Expression<Func<Row, T>> selector)
    {
        using var frame = DataFrame.From(Rows);
        var query = frame.AsQueryable<Row>().Select(selector);
        var plan = ((IQueryExplainable)query).InspectPlan(true);
        Assert.False(plan.HasUdf || plan.HasClientProjection || plan.IsFullFallback, $"{selector}: {plan.FormatReport()}");
        Assert.Equal(Rows.AsQueryable().Select(selector).ToList(), query.ToList());
    }

    [Fact]
    public void Characters_counted_by_a_predicate()
    {
        Native(x => x.S.Count(c => c == 'a'));
        Native(x => x.S.Count(char.IsLetter));
        Native(x => x.S.Count(char.IsDigit));
        Native(x => x.S.Count(c => char.IsUpper(c)));
        Native(x => x.S.Count(c => c >= '0' && c <= '9'));
        Native(x => x.S.Count(c => "aeiou".Contains(c)));
        Native(x => x.S.Count(c => char.ToUpper(c) == 'A'));
        Native(x => x.S.ToLower().Count(c => c == 'h'));
        Native(x => x.S.Where(char.IsLetter).Count());
    }

    [Fact]
    public void Any_and_all_of_the_characters()
    {
        Native(x => x.S.All(c => c != 'b'));
        Native(x => x.S.All(char.IsLetter));
        Native(x => x.S.Any(c => char.IsUpper(c)));
        Native(x => x.S.Any(char.IsWhiteSpace));
        Native(x => x.S.Where(c => c > 'a').Any());
        Native(x => (x.S ?? "").Any(c => c == 'a'));
        Native(x => ((IEnumerable<char>)(x.S ?? "")).All(c => c != 'a'));
    }

    [Fact]
    public void Distinct_characters_and_the_array_of_them()
    {
        Native(x => x.S.Distinct().Count());
        Native(x => x.S.ToCharArray().Length);
    }

    [Fact]
    public void Elements_of_a_list_counted_by_a_predicate()
    {
        Native(x => x.L.Count(v => v > 2));
        Native(x => x.L.Where(v => v % 2 == 0).Count());
    }

    /// <summary>A predicate that reads the row beside the character stays in .NET, and agrees.</summary>
    [Fact]
    public void A_predicate_that_reads_the_row()
    {
        using var frame = DataFrame.From(Rows);
        Assert.Equal(Rows.Select(x => x.S.Count(c => c == x.C)), frame.AsQueryable<Row>().Select(x => x.S.Count(c => c == x.C)).ToList());
    }
}
