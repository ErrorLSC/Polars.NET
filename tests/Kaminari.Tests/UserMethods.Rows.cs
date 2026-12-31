namespace Kaminari.Tests;

// Queries whose types others of UserMethods.cs have too: where a call may stand, and what the engine does with its rows. Not for the Native AOT app, whose compiler would take each as code of its own.
internal static partial class UserMethods
{
    public static readonly (string Name, Func<IQueryable<Item>, IQueryable<object?>> Query)[] OfRows =
    [
        ("a delegate, a test before", static q => { Func<int, int> by = static id => 100 / id; return q.Select(x => new { A = x.Id > 0 ? by(x.Id) : -1 }); }),
        ("a delegate of a group's values", static q => { Func<int, double, double> rated = static (k, s) => k + s; return q.GroupBy(static x => x.Id % 7).Where(g => rated(g.Key, g.Sum(x => x.Price)) > 10).Select(g => new { g.Key, R = rated(g.Key, g.Sum(x => x.Price)) }).OrderBy(static r => r.Key); }),
        ("a delegate as a key and an order", static q => { Func<int, int> of = static id => id % 5; return q.GroupBy(x => of(x.Id)).Select(static g => new { g.Key, N = g.Count() }).OrderByDescending(x => of(x.Key)); }),
        ("a group's values, ordered, some of them", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new
        {
            g.Key, N = g.Count(), A = Several.Folded(g.Where(x => x.IsOpen).OrderByDescending(x => x.Name).ThenBy(x => x.Id).Select(x => x.Id).Take(20).ToArray()), B = Several.AtRank(g.Select(x => x.Price * 2).ToArray(), g.Key / 10.0),
        })),
        ("a group of values", static q => q.GroupBy(static x => x.Id % 7, static x => x.Price).Select(static g => new { g.Key, A = Several.OfSequence(g) })),
        ("a group and its key", static q => q.GroupBy(static x => x.Id % 7, static x => x.Price, static (key, prices) => new { key, A = Several.OfSequence(prices) })),
        ("a group's values, tested and ordered by", static q => q.GroupBy(static x => x.Id % 90).Where(static g => Several.AtRank(g.Select(x => x.Price).ToArray(), 0.5) > 1850).OrderByDescending(static g => Several.OfSequence(g.Select(x => x.Price))).Select(static g => new { g.Key, M = g.Max(x => x.Id) })),
        ("all the rows' values", static q => q.GroupBy(static x => 1).Select(static g => new { A = Several.Folded(g.Select(x => x.Id).ToArray()) })),
        ("a query expression's group", static q => from x in q group x by new { x.Letter, x.IsOpen } into g let m = Several.AtRank(g.Select(x => x.Price).ToArray(), 0.5) where m > 1880 orderby g.Key.Letter, g.Key.IsOpen select new { g.Key.Letter, g.Key.IsOpen, m }),
        ("a column of lists, tested before", static q => q.Where(static x => x.Id % 5 != 0).Select(static x => new { x.Id, A = x.Id % 3 == 0 ? Several.Tags(x.Tags) : -1 })),
        ("a let of a list's items", static q => from x in q let tags = x.Tags.Where(static t => t != "t1") from t in tags select new { x.Id, t, N = x.Tags.Length }),
        ("a let of a list, counted", static q => from x in q let tags = x.Tags.Where(static t => t != "t1") where tags.Count() > 1 select new { x.Id, N = tags.Count(), A = tags.Any(static t => t == "t2") }),
        ("a let of a method's rows", static q => from x in q let made = Several.Upto(x.Id) from i in made where i % 7 != 0 select new { x.Id, i }),
        ("a let of a method's rows, counted", static q => from x in q let made = Several.Upto(x.Id) select new { x.Id, N = made.Count(), S = made.Sum() }),
        ("a let of a method's rows of a group", static q => from x in q group x by x.Id % 90 into g let unmet = Several.Unmet(g.Select(x => new Week(x.Id, x.Price)).ToArray(), 50_000) from u in unmet select new { g.Key, u.Step }),
        ("a list written out", static q => q.Select(static x => new { A = Several.OfSequence(new[] { x.Price, x.Id, 3 }) })),
        ("the matches of a row", static q => q.GroupJoin(q.Where(static y => y.Id % 2 == 0), static x => x.Id % 50, static y => y.Id, static (x, ys) => new { x.Id, A = Several.OfSequence(ys.Select(y => y.Price)), B = Several.Folded(ys.Select(y => y.Id).ToArray()) })),
        ("the rows of a query for a row", static q => q.Where(static x => x.Id < 60).Select(x => new { x.Id, A = Several.Folded(q.Where(y => y.Id % 100 == x.Id && y.IsOpen).Select(y => y.Id).ToArray()) })),
        ("a member of an object given", static q => q.Select(static x => new { x.Id, A = Several.Halves(x.Id).A }).Where(static r => r.A % 3 != 0)),
        ("many rows of a row", static q => q.SelectMany(static x => Several.Upto(x.Id)).Select(static i => new { i })),
        ("many rows of a group, without the group", static q => q.GroupBy(static x => x.Id % 90).SelectMany(static g => Several.Unmet(g.OrderBy(x => x.Name).ThenBy(x => x.Id).Select(x => new Week(x.Id, x.Price)).ToList(), g.Average(x => x.Price)))),
        ("many rows of a group, grouped again", static q => from x in q group x by x.Id % 90 into g from w in Several.Unmet(g.Select(x => new Week(x.Id, x.Price)).ToArray(), 50_000) group w.Quantity by w.Step % 4 into s orderby s.Key select new { s.Key, N = s.Count(), Q = s.Sum() }),
        ("many rows of a row's matches", static q => from x in q.Where(static x => x.Id < 50) join d in q on x.Id equals d.Id % 60 into ds from w in Several.Unmet(ds.Select(d => new Week(d.Id, d.Price)).ToArray(), x.Price) select new { x.Id, w.Step, w.Quantity }),
        ("two groups of matches counted", static q => from x in q.Where(static x => x.Id < 90) join d in q on x.Id equals d.Id % 60 into ds join s in q on x.Id equals s.Id % 70 into ss where ds.Count() > 0 select new { x.Id, N = ds.Count(), M = ss.Sum(s => s.Price) }),
        ("two sequences of a row, one value", static q => from x in q join d in q.Where(static y => y.Id % 3 == 0) on x.Id equals d.Id % 60 into ds join s in q on x.Id equals s.Id % 70 into ss select new { x.Id, A = Several.Both(ds.Select(d => d.Price).ToArray(), ss.Select(s => s.Stock).ToArray(), 1) }),
        ("an exponent", static q => q.Select(static x => new { A = Math.ILogB(x.Price), B = Math.ILogB(-x.Price / 7 + 3), C = x.Weight == null ? (int?)null : Math.ILogB(x.Weight.Value) })),
        ("a leap year", static q => q.Select(static x => new { A = DateTime.IsLeapYear(x.Id + 1), B = DateTime.IsLeapYear(x.At.Year) })),
        ("of a group's values, tested", static q => q.GroupBy(static x => x.Id % 7).Where(static g => Open.Band(g.Sum(x => x.Price)) != "low" && Open.Taxed(g.Key) > 3).Select(static g => new { g.Key, T = s_tariff.Of(g.Max(x => x.Price)) }).OrderBy(static r => r.Key)),
        ("an enum of another", static q => q.Where(static x => Open.Other(x.Grade) == Grade.High).Select(static x => new { x.Id })),
        ("a widened argument", static q => q.Select(static x => new { A = Open.Taxed(x.Id) })),
        ("an extension", static q => q.Select(static x => new { A = x.Price.Extended(4) })),
        ("within one another", static q => q.Select(static x => new { A = Open.Band(Open.Taxed(x.Price) * 2) })),
        ("&& before", static q => q.Where(static x => x.Id % 3 != 0 && Open.PerUnit(x.Price, x.Id % 3) > 100).Select(static x => new { x.Id })),
        ("a filter before", static q => q.Where(static x => x.Id % 3 != 0).Select(static x => new { P = Open.PerUnit(x.Price, x.Id % 3) })),
        ("a query expression", static q => from x in q let b = Open.Band(x.Price) where b != "mid" orderby x.Id descending select new { x.Id, b }),
        ("a key", static q => q.GroupBy(static x => Open.Band(x.Price)).Select(static g => new { g.Key, N = g.Count(), S = g.Sum(x => x.Id) }).OrderBy(static r => r.N)),
        ("in an aggregate", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new { g.Key, S = g.Sum(x => Open.Halved(x.Stock)) }).OrderBy(static r => r.Key)),
        ("an order", static q => q.OrderByDescending(static x => Open.Digits(x.Name)).ThenBy(static x => x.Id).Select(static x => new { x.Id })),
        ("the first rows", static q => q.OrderBy(static x => x.Id).Select(static x => new { A = Open.Taxed(x.Price) }).Take(10)),
        ("a list's items", static q => q.Select(static x => new { x.Id, N = x.Tags.Count(t => Open.Digits(t) == 1 && Open.Same(t) != "t1") })),
    ];
}
