using System.Collections;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record ElementRow(int Id, int Key, int V, string Name, int? Opt, double D);

public record ElementName(int Id, string Name);

/// <summary>
/// The sequences a query makes of the elements of a group (<c>g.OrderBy(..).Take(2).Where(..)</c>): every step runs where it is
/// written, and the elements are those an element selector makes. The results are those of LINQ to Objects.
/// </summary>
public class LinqGroupElementsTests
{
    private static readonly ElementRow[] Rows =
    [
        new(1, 3, 10, "c", null, 1.5), new(2, 5, 20, "b", 1, double.NaN), new(3, 3, 5, "a", null, 0.0), new(4, 9, 7, "d", 2, -1),
        new(5, 5, 1, "c", 1, 2), new(6, 3, 8, "a", 2, 0.0), new(7, 1, 8, null, null, 4), new(8, 3, 10, "c", 2, double.NaN), new(9, 5, 20, null, 3, 2),
    ];

    private static readonly ElementName[] Others = [new(1, "c"), new(2, "a"), new(3, "zz"), new(4, "a")];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        double d => d.ToString("0.####"),
        ElementRow r => $"#{r.Id}",
        ElementName o => $"~{o.Id}",
        IEnumerable e => "[" + string.Join(" ", e.Cast<object>().Select(Text)) + "]",
        ITuple t => "(" + string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i]))) + ")",
        _ when value.GetType().Name.Contains("AnonymousType") => "{" + string.Join(",", value.GetType().GetProperties().Select(p => Text(p.GetValue(value)))) + "}",
        _ => value.ToString(),
    };

    private static void AssertSame<T>(Func<IQueryable<ElementRow>, IQueryable<T>> query)
    {
        using var rows = DataFrame.From<ElementRow>(Rows);
        Assert.Equal(Text(query(Rows.AsQueryable())), Text(query(rows.AsQueryable<ElementRow>())));
    }

    /// <summary>One value of each group.</summary>
    private static void AssertValue<T>(Expression<Func<IGrouping<int, ElementRow>, T>> value) =>
        AssertSame(q => q.GroupBy(x => x.Key).Select(value));

    [Fact]
    public void Slices_Run_Where_They_Are_Written()
    {
        AssertValue(g => g.Take(2).Where(x => x.V > 5).Count());
        AssertValue(g => g.Where(x => x.V > 5).Take(2).Count());
        AssertValue(g => g.Take(2).Skip(1).Sum(x => x.V));
        AssertValue(g => g.Skip(1).Take(2).Sum(x => x.V));
        AssertValue(g => g.Take(1).Take(3).Count());
        AssertValue(g => g.Skip(1).Skip(1).Count());
        AssertValue(g => g.Take(3).Skip(1).Take(1).Select(x => x.Id).ToList());
        AssertValue(g => g.Take(-1).Count());
        AssertValue(g => g.Take(2).Any(x => x.V == 8));
        AssertValue(g => g.Skip(1).Any());
        AssertValue(g => g.Take(1).All(x => x.V > 7));
        AssertValue(g => g.Skip(9).All(x => x.V > 7));
        AssertValue(g => g.Select(x => x.Opt).Take(2).Count());
    }

    [Fact]
    public void Orders_Run_Where_They_Are_Written()
    {
        AssertValue(g => g.Take(2).OrderBy(x => x.V).Select(x => x.Id).ToList());
        AssertValue(g => g.OrderBy(x => x.V).Take(2).OrderBy(x => x.Id).Select(x => x.Id).ToList());
        AssertValue(g => g.OrderByDescending(x => x.V).ThenByDescending(x => x.Id).Take(2).Select(x => x.Id).ToList());
        AssertValue(g => g.OrderBy(x => x.Name).OrderByDescending(x => x.V).Select(x => x.Id).ToList());
        AssertValue(g => g.OrderBy(x => x.V).Where(x => x.V > 5).First().Id);
        AssertValue(g => g.OrderBy(x => x.V).Skip(1).Where(x => x.Id > 2).OrderByDescending(x => x.Id).Select(x => x.Id).ToList());
        AssertValue(g => g.OrderBy(x => x.V).Take(2).Where(x => x.Id > 2).Count());
        AssertValue(g => g.OrderBy(x => x.V).Take(2).Any(x => x.Id == 1));
        AssertValue(g => g.OrderBy(x => x.D).Last().Id);
        AssertValue(g => g.OrderBy(x => x.V).ElementAt(0));
    }

    [Fact]
    public void Distinct_Keeps_The_First_Of_Equals()
    {
        AssertValue(g => g.DistinctBy(x => x.Name).Count());
        AssertValue(g => g.DistinctBy(x => x.Name).Sum(x => x.V));
        AssertValue(g => g.DistinctBy(x => x.Name).ToList());
        AssertValue(g => g.DistinctBy(x => x.Name).Select(x => x.Id).ToList());
        AssertValue(g => g.OrderByDescending(x => x.Id).DistinctBy(x => x.Name).Select(x => x.Id).ToList());
        AssertValue(g => g.DistinctBy(x => new { x.Name, x.V }).Select(x => x.Id).ToList());
        AssertValue(g => g.DistinctBy(x => x.Name).Where(x => x.V > 5).Count());
        AssertValue(g => g.DistinctBy(x => x.Name).Any(x => x.V == 8));
        AssertValue(g => g.Select(x => x.Name).Distinct().Take(1).ToList());
        AssertValue(g => g.Select(x => x.Name).Take(2).Distinct().Count());
        AssertValue(g => g.Select(x => x.Opt).Distinct().ToList());
        AssertValue(g => g.Select(x => x.D).Distinct().Count());
        AssertValue(g => g.Select(x => x.V).Distinct().Sum());
        AssertValue(g => g.OrderByDescending(x => x.V).ThenBy(x => x.Id).Select(x => x.V % 7).Distinct().First());
        AssertValue(g => g.OrderBy(x => x.Id).Select(x => x.V % 7).Distinct().Last());
        // Which rows are first is read of the order beneath, also where the groups are ordered after.
        AssertSame(q => q.OrderByDescending(x => x.Id).GroupBy(x => x.Key).Select(g => new { g.Key, S = g.DistinctBy(x => x.Name).Sum(x => x.V) }).OrderBy(t => t.Key));
        AssertValue(g => g.Select(x => x.V).Distinct().Select(v => v % 5).ToList());
    }

    [Fact]
    public void Steps_After_A_Selection_Read_What_It_Made()
    {
        AssertValue(g => g.Select(x => x.V * 2).Where(v => v > 15).Sum());
        AssertValue(g => g.Select(x => x.V % 5).OrderBy(v => v).ToList());
        AssertValue(g => g.Select(x => new { V = x.Id }).Sum(t => t.V));
        AssertValue(g => g.Select(x => new { V = x.Id, W = x.V * 2 }).Where(t => t.V > 2).Sum(t => t.W));
        AssertValue(g => g.Select(x => new { V = x.Id }).OrderByDescending(t => t.V).First().V);
        AssertValue(g => g.Select(x => new { V = x.Id, W = x.V * 2 }).ToList());
        AssertValue(g => g.Where(x => x.V < 10).MaxBy(x => x.V).Id);
        AssertValue(g => g.Take(2).MinBy(x => x.V).Id);
        AssertValue(g => g.Select(x => new { V = x.Id }).MaxBy(t => t.V).V);
    }

    /// <summary>Its members were read from the columns of their names: V was the source's.</summary>
    [Fact]
    public void Elements_Are_What_The_Element_Selector_Makes()
    {
        AssertSame(q => q.GroupBy(x => x.Key, x => new { V = x.V * 2 }).Select(g => g.ToList()));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { V = x.V * 2 }).Select(g => g.ToArray()));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { V = x.Id, Id = x.V }).Select(g => new { g.Key, L = g.ToList() }));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { x.V, W = x.Id * 2 }).Select(g => new { g.Key, L = g.OrderBy(t => t.W).ToList() }));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { V = x.V * 2 }).Select(g => new { g.Key, F = g.First() }));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { V = x.V * 2 }).Select(g => new { g.Key, F = g.First().V }));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { V = x.V * 2 }).Select(g => new { g.Key, F = g.MaxBy(t => t.V).V }));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { V = x.V * 2 }, (k, g) => new { k, L = g.ToList() }));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { x, N = x.V + 1 }).Select(g => new { g.Key, L = g.ToList() }));
        AssertSame(q => q.GroupBy(x => x.Key, x => x.V * 2).Select(g => new { g.Key, L = g.ToList() }));
        AssertSame(q => q.GroupBy(x => x.Key, x => x.V * 2).Select(g => new { g.Key, L = g.Where(v => v > 15).Sum() }));
        AssertSame(q => q.GroupBy(x => x.Key, x => x.V * 2).Select(g => new { g.Key, L = g.Sum(v => v + 1) }));
        AssertSame(q => q.GroupBy(x => x.Key, x => x.Opt).Select(g => new { g.Key, L = g.ToList() }));
    }

    [Fact]
    public void Rows_Of_A_Join_Are_Elements()
    {
        using var rows = DataFrame.From<ElementRow>(Rows);
        using var others = DataFrame.From<ElementName>(Others);
        Assert.Equal(Text(Lists(Rows.AsQueryable(), Others.AsQueryable())), Text(Lists(rows.AsQueryable<ElementRow>(), others.AsQueryable<ElementName>())));
        Assert.Equal(Text(Outer(Rows.AsQueryable(), Others.AsQueryable())), Text(Outer(rows.AsQueryable<ElementRow>(), others.AsQueryable<ElementName>())));

        static object Lists(IQueryable<ElementRow> q, IQueryable<ElementName> r) =>
            q.Join(r, x => x.Name, y => y.Name, (x, y) => new { x, y }).GroupBy(t => t.y.Id).Select(g => new { g.Key, L = g.ToList() });
        static object Outer(IQueryable<ElementRow> q, IQueryable<ElementName> r) =>
            q.Join(r, x => x.Name, y => y.Name, (x, y) => new { x, y }).GroupBy(t => t.y.Id, t => t.x).Select(g => new { g.Key, L = g.ToList() });
    }

    /// <summary>One row of each group: the result had rows of default values.</summary>
    [Fact]
    public void A_Whole_Element_Is_The_Result()
    {
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.First()));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.Last()));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.OrderBy(x => x.V).ThenBy(x => x.Id).First()));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.MaxBy(x => x.V)));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => new { g.Key, M = g.MinBy(x => x.V) }));
        AssertSame(q => q.GroupBy(x => x.Key, (k, g) => g.OrderByDescending(x => x.V).First()));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { x.V, W = x.Id }, (k, g) => g.First()));
        AssertSame(q => q.GroupBy(x => x.Key, x => new { x.V, W = x.Id }).Select(g => g.Last()));
        AssertSame(q => q.GroupBy(x => x.Key).Where(g => g.Count() > 1).OrderByDescending(g => g.Key).Select(g => g.OrderBy(x => x.V).First()));
        // The steps after it read its members.
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.OrderBy(x => x.V).First()).Where(x => x.V > 5).OrderByDescending(x => x.Id).Select(x => new { x.Name, x.V }));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.First()).GroupBy(x => x.Name).Select(g => new { g.Key, N = g.Count() }));
    }

    [Fact]
    public void A_Missing_Element_Is_Null()
    {
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.Where(x => x.V > 9).FirstOrDefault()));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.Skip(1).FirstOrDefault()));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.Skip(1).FirstOrDefault()).Distinct());
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.Skip(1).FirstOrDefault()).Select(x => new { Missing = x == null }));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.Where(x => x.V > 9).FirstOrDefault()).Where(x => x != null).Select(x => x.Name));
        AssertSame(q => q.GroupBy(x => x.Key).Select(g => g.Where(x => x.V > 5).FirstOrDefault()).Where(x => x != null && x.V > 7).OrderByDescending(x => x.Id).Take(2));
    }

    /// <summary>Chains of steps over the elements of a group, at random.</summary>
    [Fact]
    public void Random_Steps_Match_Linq_To_Objects()
    {
        var random = new Random(20261214);
        string[] names = ["a", "b", "c", null];
        for (int round = 0; round < 60; round++)
        {
            ElementRow[] data = [.. Enumerable.Range(0, random.Next(1, 25)).Select(i => new ElementRow(i, random.Next(4), random.Next(-5, 6), names[random.Next(4)], random.Next(3) == 0 ? null : random.Next(3), random.Next(4) == 0 ? double.NaN : random.Next(3)))];
            using var df = DataFrame.From<ElementRow>(data);
            List<string> steps = [];
            var value = Chain(random, steps);
            string expected = Text(data.AsQueryable().GroupBy(x => x.Key).Select(value)), actual = Text(df.AsQueryable<ElementRow>().GroupBy(x => x.Key).Select(value));
            Assert.True(expected == actual, $"round {round}: {string.Join(", ", steps)}\nexpected {expected}\nactual   {actual}");
        }

        static Expression<Func<IGrouping<int, ElementRow>, List<int>>> Chain(Random random, List<string> steps)
        {
            var group = Expression.Parameter(typeof(IGrouping<int, ElementRow>), "g");
            Expression rows = group;
            for (int i = random.Next(1, 6); i > 0; i--)
            {
                int n = random.Next(0, 4);
                Expression<Func<IEnumerable<ElementRow>, IEnumerable<ElementRow>>> step = random.Next(8) switch
                {
                    0 => s => s.Where(x => x.V > 0),
                    1 => s => s.Where(x => x.Opt != null),
                    2 => n switch { 0 => s => s.Take(1), 1 => s => s.Take(2), 2 => s => s.Take(3), _ => s => s.Take(5) },
                    3 => n switch { 0 => s => s.Skip(1), 1 => s => s.Skip(2), _ => s => s.Skip(0) },
                    4 => s => s.OrderBy(x => x.V).ThenByDescending(x => x.Opt),
                    5 => s => s.OrderByDescending(x => x.D),
                    6 => s => s.DistinctBy(x => x.V),
                    _ => s => s.DistinctBy(x => x.Opt),
                };
                steps.Add(step.Body.ToString());
                rows = new Replacer(step.Parameters[0], rows).Visit(step.Body);
            }
            Expression<Func<IEnumerable<ElementRow>, List<int>>> last = s => s.Select(x => x.Id).ToList();
            return Expression.Lambda<Func<IGrouping<int, ElementRow>, List<int>>>(new Replacer(last.Parameters[0], rows).Visit(last.Body), group);
        }
    }

    private sealed class Replacer(Expression target, Expression replacement) : ExpressionVisitor
    {
        public override Expression Visit(Expression node) => ReferenceEquals(node, target) ? replacement : base.Visit(node);
    }
}
