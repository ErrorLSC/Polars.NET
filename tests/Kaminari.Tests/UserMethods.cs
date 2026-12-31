namespace Kaminari.Tests;

/// <summary>
/// Queries that call methods of the caller's on their rows: compared with LINQ to Objects through delegates by Kaminari.Tests, which has no generated code, and through generated
/// code, under the JIT and Native AOT, by Kaminari.Aot.Tests.
/// </summary>
internal static class UserMethods
{
    public enum Grade : byte { Low = 1, High = 7 }

    public sealed record Item(
        int Id, double Price, int? Stock, string Name, string? Note, bool IsOpen, decimal Cost, DateTime At, DateOnly Day, TimeOnly Clock, TimeSpan Took, DateTimeOffset Seen, Guid Key, char Letter, Grade Grade,
        Grade? Maybe, long Big, float Rate, short Small, byte Tiny, double? Weight, string[] Tags)
    {
        public double Total() => Price * Id;
    }

    // (More than a block of rows, and texts longer than a view holds in place.)
    internal static readonly Item[] Items =
    [
        .. Enumerable.Range(0, 5000).Select(static i => new Item(
            i, i * 0.75, i % 3 == 0 ? null : i, i % 5 == 0 ? "" : $"item {i % 40} of a longer name é漢", i % 4 == 0 ? null : $"n{i % 7}", i % 2 == 0, i * 1.25m, new DateTime(2024, 1, 1).AddMinutes(i * 37), new DateOnly(1969, 12, 1).AddDays(i),
            new TimeOnly(i % 24, i % 60, i % 60), TimeSpan.FromSeconds(i - 2000), new DateTimeOffset(2024, 3, 1, 0, 0, 0, TimeSpan.Zero).AddHours(i), new Guid(i, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11), (char)('a' + i % 26), i % 2 == 0 ? Grade.Low : Grade.High,
            i % 3 == 0 ? null : Grade.High, i * 10_000_000_000L, i * 0.5f, (short)(i % 300), (byte)i, i % 6 == 0 ? null : i / 3.0, [.. Enumerable.Range(0, i % 4).Select(t => $"t{t}")])),
    ];

    /// <summary>Methods generated code can name.</summary>
    internal static class Open
    {
        public static double Taxed(double price) => price * 1.1 + 1;
        public static string Band(double price) => price > 1000 ? "a band with a longer name" : price > 10 ? "mid" : "low";
        public static int? Halved(int? stock) => stock is { } s && s % 2 == 0 ? s / 2 : null;
        public static string? Joined(string name, string? note) => note is null ? null : $"{name}/{note}";
        public static bool IsDear(double price, decimal cost) => price * 2 > (double)cost + 100;
        public static decimal Rounded(decimal cost, int places) => Math.Round(cost / 3, places);
        public static DateTime Later(DateTime at, TimeSpan took) => at + took;
        public static DateOnly NextMonth(DateOnly day) => day.AddMonths(1);
        public static TimeOnly Noon(TimeOnly clock) => clock.AddHours(12);
        public static TimeSpan Twice(TimeSpan took) => took * 2;
        public static DateTimeOffset Tomorrow(DateTimeOffset seen) => seen.AddDays(1);
        public static Guid Turned(Guid key) => new([.. key.ToByteArray().Reverse()]);
        public static char Upper(char letter) => char.ToUpperInvariant(letter);
        public static Grade Other(Grade grade) => grade == Grade.Low ? Grade.High : Grade.Low;
        public static Grade? OtherOrNull(Grade? grade) => grade is null ? Grade.Low : null;
        public static long Mixed(long big, float rate, short small, byte tiny) => big + (long)rate + small + tiny;
        public static double Weighed(double? weight, double otherwise) => weight ?? otherwise;
        public static double Nine(int a, double b, int c, double d, int e, double f, int g, double h, int i) => a + b * c + d * e + f * g + h * i;
        public static T Same<T>(T value) => value;
        public static double PerUnit(double price, int stock) => stock == 0 ? throw new InvalidOperationException("no stock at all") : price / stock;
        public static int Digits(string text) => text.Count(char.IsAsciiDigit);
    }

    public sealed record Week(int Step, double Quantity);

    public sealed record Mark(string Name, int? Stock, Grade Grade, DateOnly Day);

    public struct Pair
    {
        public int A { get; set; }
        public int B { get; set; }
    }

    /// <summary>Methods given several values of a group or a list, whose results tell their order too.</summary>
    internal static class Several
    {
        // (Sorts what it is given, which is its own.)
        public static double AtRank(double[] values, double share)
        {
            Array.Sort(values);
            return values.Length == 0 ? -1 : values[(int)((values.Length - 1) * share)];
        }

        public static int Folded(int[] ids) => ids.Aggregate(17, static (sum, id) => unchecked(sum * 31 + id));
        public static int OfList(List<int> ids) => ids.Count == 0 ? -1 : ids[^1] * 3 + ids.Count;
        public static int OfReadOnly(IReadOnlyList<int> ids) => ids.Count == 0 ? -1 : ids[0] * 5 + ids.Count;
        public static double OfSequence(IEnumerable<double> values) => values.Select(static (v, i) => v * (i % 3)).Sum();
        public static string? Texts(IEnumerable<string?> texts, string between) => string.Join(between, texts.Take(5).Select(static t => t ?? "null")) is { Length: > 0 } joined ? joined : null;
        public static int Tags(string[] tags) => tags.Sum(static t => t.Length) * 10 + tags.Length;
        public static double Both(double[] prices, int?[] stock, double by) => prices.Length > stock.Length ? -1 : prices.Zip(stock, static (p, s) => p * (s ?? 1)).Sum() + by;
        public static long Moments(DateTime[] at, DateOnly[] day, TimeSpan[] took) => at.Length + at[^1].Ticks % 1000003 + day[0].DayNumber + took[^1].Ticks % 1009;
        public static string Kinds(char[] letters, bool[] open, Guid[] keys, decimal[] costs) => $"{new string(letters[..Math.Min(3, letters.Length)])} {open.Count(static o => o)} {keys[^1]} {costs.Sum():0.00}";
        public static int Grades(Grade[] grades, Grade?[] maybe) => grades.Sum(static g => (int)g) * 100 + maybe.Count(static m => m == Grade.High);
        public static double Least(IReadOnlyCollection<double> values) => values.Count == 0 ? throw new ArgumentException("no values") : values.Min();
        public static double Weeks(Week[] weeks, double most) => weeks.Where(w => w.Quantity < most).Select(static (w, i) => w.Step * 3 + w.Quantity * (i + 1)).Sum() + weeks.Length;
        public static string Marked(IEnumerable<Mark> marks) => string.Join(",", marks.Take(4).Select(static m => $"{m.Name}:{m.Stock}:{m.Grade}:{m.Day:yyyy-MM-dd}"));
        public static int Pairs(List<Pair> pairs) => pairs.Sum(static p => p.A * p.B % 1009);
        public static Week Summed(Week[] weeks) => new(weeks.Length, weeks.Sum(static w => w.Quantity));
        public static Mark? LastMark(Mark[] marks) => marks.Length % 3 == 0 ? null : marks[^1];
        public static Pair Halves(int id) => new() { A = id / 2, B = id - id / 2 };
        public static double[] Running(double[] values)
        {
            for (int i = 1; i < values.Length; i++) values[i] += values[i - 1];
            return values;
        }

        public static IEnumerable<int> Upto(int id)
        {
            for (int i = 0; i < id % 4; i++) yield return id * 10 + i;
        }

        public static List<string?> Cut(string name) => [.. name.Split(' ').Select(static part => part.Length == 2 ? null : part)];

        // What is left of a stock after each want, the wants it does not hold.
        public static IEnumerable<Week> Unmet(IReadOnlyList<Week> wants, double held)
        {
            foreach (Week want in wants)
            {
                double taken = Math.Min(held, want.Quantity);
                held -= taken;
                if (want.Quantity > taken) yield return new(want.Step, want.Quantity - taken);
            }
        }

        public static Mark[] Marks(int id, string name) => [.. Enumerable.Range(0, id % 3).Select(i => new Mark(name, i == 0 ? null : id, i % 2 == 0 ? Grade.High : Grade.Low, new DateOnly(2024, 1, 1).AddDays(i)))];
        public static Grade[] BothGrades(Grade grade) => [grade, Open.Other(grade)];
        public static IEnumerable<Week> Matched(Week[] demand, Week[] supply) => demand.Zip(supply, static (d, s) => new Week(d.Step - s.Step, d.Quantity + s.Quantity));
        public static int IsNone(string[]? tags) => tags is null ? 1 : 0;
    }

    // Not to be named by generated code: called through a delegate.
    private static class Hidden
    {
        public static double Taxed(double price) => price * 1.1 + 1;
        public static double Spread(double[] prices, List<int?> stock, IEnumerable<string> names) => prices.Max() - prices.Min() + stock.Count(static s => s is null) + names.First().Length;
        public static string? Joined(string name, string? note) => note is null ? null : $"{name}/{note}";
        public static int? Halved(int? stock) => stock is { } s && s % 2 == 0 ? s / 2 : null;
        public static Grade? OtherOrNull(Grade? grade) => grade is null ? Grade.Low : null;
        public static decimal Third(decimal a, int b, string c, bool d, DateOnly e, char f, long g, double h) => Math.Round(a / 3 + b + c.Length + (d ? 1 : 0) + e.Day + f + g % 10 + (int)h, 4);
        public static double Nine(int a, double b, int c, double d, int e, double f, int g, double h, int i) => a + b;
    }

    public interface IPricing
    {
        double Of(double price);
    }

    public class Tariff(double by) : IPricing
    {
        public double Of(double price) => price * by;
        public virtual double Scaled(double price, int stock) => price * by / (stock + 1);
    }

    public sealed class Doubled() : Tariff(2)
    {
        public override double Scaled(double price, int stock) => -price;
    }

    public readonly struct Limit(double most)
    {
        public double Cut(double price) => Math.Min(price, most);
    }

    internal static double Looked(double[] steps, double price) => steps.Count(s => s < price);

    internal static double PerPiece(int shop, double sum, long pieces) => shop + sum / pieces;

    public delegate string? Label(string name, int? stock);

    private delegate double Unnamed(double price);

    private static readonly Func<double, double> s_rate = static price => price * 1.1 + 1;
    private static readonly Label s_label = static (name, stock) => stock is null ? null : $"{name}:{stock}";
    private static readonly Func<int, double>[] s_steep = [static id => id, static id => id * 2.5];
    private static readonly Unnamed s_unnamed = static price => price / 2;
    private static readonly Tariff s_tariff = new(1.5);
    private static readonly IPricing s_pricing = new Doubled();
    private static readonly Doubled s_doubled = new();
    private static readonly char[] s_digits = ['1', '3', '5'];
    private static readonly double[] s_steps = [10, 100, 1000];

    public static readonly (string Name, Func<IQueryable<Item>, IQueryable<object?>> Query)[] Queries =
    [
        ("of a struct", static q => { Limit limit = new(500); return q.Select(x => new { A = limit.Cut(x.Price) }); }),
        ("of an object around", static q => { Tariff around = new(3); return q.Select(x => new { A = around.Of(x.Price), B = s_tariff.Scaled(x.Price, x.Id) }); }),
        ("of an interface, an override", static q => q.Select(static x => new { A = s_pricing.Of(x.Price), B = s_doubled.Scaled(x.Price, 3), C = ((Tariff)s_doubled).Scaled(x.Price, 3) })),
        ("a delegate, two of one type", static q => { double by = 3; Func<double, double> rate = p => p * by, other = Math.Sqrt; return q.Select(x => new { A = rate(x.Price), B = other(x.Price), C = s_rate.Invoke(x.Price), D = s_steep[1](x.Id) }); }),
        ("a delegate of one's own type", static q => q.Where(static x => s_label(x.Name, x.Stock) != null).Select(static x => new { x.Id, L = s_label(x.Name, x.Stock) })),
        ("a delegate of a method of an object, of several", static q => { Func<double, double> of = s_tariff.Of; of += new Limit(100).Cut; return q.Select(x => new { A = of(x.Price) }); }),
        ("a delegate of enums and nulls", static q => { Func<Grade?, Grade> known = static g => g ?? Grade.Low; Func<Grade, char, int?> code = static (g, c) => g == Grade.High ? c : null; return q.Select(x => new { A = known(x.Maybe), B = code(x.Grade, x.Letter) }); }),
        ("a delegate, a test before", static q => { Func<int, int> by = static id => 100 / id; return q.Select(x => new { A = x.Id > 0 ? by(x.Id) : -1 }); }),
        ("a delegate of a group's values", static q => { Func<int, double, double> rated = static (k, s) => k + s; return q.GroupBy(static x => x.Id % 7).Where(g => rated(g.Key, g.Sum(x => x.Price)) > 10).Select(g => new { g.Key, R = rated(g.Key, g.Sum(x => x.Price)) }).OrderBy(static r => r.Key); }),
        ("a delegate as a key and an order", static q => { Func<int, int> of = static id => id % 5; return q.GroupBy(x => of(x.Id)).Select(static g => new { g.Key, N = g.Count() }).OrderByDescending(x => of(x.Key)); }),
        ("a delegate of a list's items", static q => { int most = 1; Func<string, bool> isFirst = t => t.Length > 1 && t[1] - '0' < most; Func<string, int> size = static t => t.Length; return q.Select(x => new
        {
            A = x.Tags.Count(isFirst), B = x.Tags.Any(isFirst), C = x.Tags.All(isFirst), D = x.Tags.Where(isFirst).Count(), E = x.Tags.Sum(size), F = x.Tags.Count(t => isFirst(t) && size(t) == 2), G = x.Tags.FirstOrDefault(isFirst),
        }); }),
        ("methods by name of a list's items", static q => { Tariff of = new(2); return q.Select(x => new { A = x.Tags.Sum(Open.Digits), B = x.Tags.Select(t => t.Length * 1.0).Sum(of.Of), C = x.Tags.Select(Open.Digits).Sum() }); }),
        ("a group's values", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new { g.Key, A = Several.AtRank(g.Select(x => x.Price).ToArray(), 0.9), B = Several.Folded(g.Select(x => x.Id).ToArray()) })),
        ("a group's values, ordered, some of them", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new
        {
            g.Key, N = g.Count(), A = Several.Folded(g.Where(x => x.IsOpen).OrderByDescending(x => x.Name).ThenBy(x => x.Id).Select(x => x.Id).Take(20).ToArray()), B = Several.AtRank(g.Select(x => x.Price * 2).ToArray(), g.Key / 10.0),
        })),
        ("a group's values as a list and as interfaces", static q => q.GroupBy(static x => x.Id % 900).Select(static g => new
        {
            g.Key, A = Several.OfList(g.Select(x => x.Id).ToList()), B = Several.OfReadOnly(g.Select(x => x.Id).ToList()), C = Several.OfReadOnly(g.Select(x => x.Id).ToArray()), D = Several.OfSequence(g.Select(x => x.Price)), E = Several.OfSequence(g.OrderByDescending(x => x.Id).Select(x => x.Price)),
        })),
        ("a group of values", static q => q.GroupBy(static x => x.Id % 7, static x => x.Price).Select(static g => new { g.Key, A = Several.OfSequence(g) })),
        ("a group and its key", static q => q.GroupBy(static x => x.Id % 7, static x => x.Price, static (key, prices) => new { key, A = Several.OfSequence(prices) })),
        ("a group's texts", static q => q.GroupBy(static x => x.Id % 70).Select(static g => new { g.Key, A = Several.Texts(g.Select(x => x.Note), "+"), B = Several.Texts(g.Select(x => x.Name).Distinct(), g.Key.ToString()) })),
        ("a group's values of several types", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new
        {
            A = Several.Both(g.Select(x => x.Price).ToArray(), g.Select(x => x.Stock).ToArray(), g.Sum(x => x.Price)), B = Several.Moments(g.Select(x => x.At).ToArray(), g.Select(x => x.Day).ToArray(), g.Select(x => x.Took).ToArray()),
            C = Several.Kinds(g.Select(x => x.Letter).ToArray(), g.Select(x => x.IsOpen).ToArray(), g.Select(x => x.Key).ToArray(), g.Select(x => x.Cost).ToArray()),
        })),
        ("a group's enums", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new { A = Several.Grades(g.Select(x => x.Grade).ToArray(), g.Select(x => x.Maybe).ToArray()) })),
        ("a group's values, tested and ordered by", static q => q.GroupBy(static x => x.Id % 90).Where(static g => Several.AtRank(g.Select(x => x.Price).ToArray(), 0.5) > 1850).OrderByDescending(static g => Several.OfSequence(g.Select(x => x.Price))).Select(static g => new { g.Key, M = g.Max(x => x.Id) })),
        ("all the rows' values", static q => q.GroupBy(static x => 1).Select(static g => new { A = Several.Folded(g.Select(x => x.Id).ToArray()) })),
        ("a query expression's group", static q => from x in q group x by new { x.Letter, x.IsOpen } into g let m = Several.AtRank(g.Select(x => x.Price).ToArray(), 0.5) where m > 1880 orderby g.Key.Letter, g.Key.IsOpen select new { g.Key.Letter, g.Key.IsOpen, m }),
        ("a delegate of a group's values, several", static q => { Func<double[], int, double> of = static (values, at) => values[at]; return q.GroupBy(static x => x.Id % 7).Select(g => new { A = of(g.Select(x => x.Price).ToArray(), 3) }); }),
        ("a column of lists", static q => q.Select(static x => new { A = Several.Tags(x.Tags), B = Several.Texts(x.Tags, "-"), C = Several.Tags(x.Tags.Where(t => t != "t0").ToArray()), D = Several.Texts(x.Tags.Select(t => t + "'"), ",") })),
        ("a column of lists, tested before", static q => q.Where(static x => x.Id % 5 != 0).Select(static x => new { x.Id, A = x.Id % 3 == 0 ? Several.Tags(x.Tags) : -1 })),
        ("a let of a list's items", static q => from x in q let tags = x.Tags.Where(static t => t != "t1") from t in tags select new { x.Id, t, N = x.Tags.Length }),
        ("a let of a list, counted", static q => from x in q let tags = x.Tags.Where(static t => t != "t1") where tags.Count() > 1 select new { x.Id, N = tags.Count(), A = tags.Any(static t => t == "t2") }),
        ("a let of a method's rows", static q => from x in q let made = Several.Upto(x.Id) from i in made where i % 7 != 0 select new { x.Id, i }),
        ("a let of a method's rows, counted", static q => from x in q let made = Several.Upto(x.Id) select new { x.Id, N = made.Count(), S = made.Sum() }),
        ("a let of a method's rows of a group", static q => from x in q group x by x.Id % 90 into g let unmet = Several.Unmet(g.Select(x => new Week(x.Id, x.Price)).ToArray(), 50_000) from u in unmet select new { g.Key, u.Step }),
        ("a list written out", static q => q.Select(static x => new { A = Several.OfSequence(new[] { x.Price, x.Id, 3 }) })),
        ("the matches of a row", static q => q.GroupJoin(q.Where(static y => y.Id % 2 == 0), static x => x.Id % 50, static y => y.Id, static (x, ys) => new { x.Id, A = Several.OfSequence(ys.Select(y => y.Price)), B = Several.Folded(ys.Select(y => y.Id).ToArray()) })),
        ("the rows of a query for a row", static q => q.Where(static x => x.Id < 60).Select(x => new { x.Id, A = Several.Folded(q.Where(y => y.Id % 100 == x.Id && y.IsOpen).Select(y => y.Id).ToArray()) })),
        ("a group's objects", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new { g.Key, A = Several.Weeks(g.Select(x => new Week(x.Id, x.Price)).ToArray(), 3000), B = Several.Weeks(g.OrderByDescending(x => x.Price).Select(x => new Week(x.Id * 2, x.Price)).Take(9).ToArray(), g.Max(x => x.Price)) })),
        ("a group's objects of several types", static q => q.GroupBy(static x => x.Id % 70).Select(static g => new { g.Key, A = Several.Marked(g.Select(x => new Mark(x.Name, x.Stock, x.Grade, x.Day))), B = Several.Pairs(g.Select(x => new Pair { A = x.Id, B = x.Id % 13 }).ToList()) })),
        ("an object given", static q => q.Select(static x => new { x.Id, H = Several.Halves(x.Id) })),
        ("a member of an object given", static q => q.Select(static x => new { x.Id, A = Several.Halves(x.Id).A }).Where(static r => r.A % 3 != 0)),
        ("an object given for a group", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new { g.Key, W = Several.Summed(g.Select(x => new Week(x.Id, x.Price)).ToArray()) })),
        ("an object or null", static q => q.GroupBy(static x => x.Id % 900).Select(static g => new { g.Key, M = Several.LastMark(g.Select(x => new Mark(x.Name, x.Stock, x.Grade, x.Day)).ToArray()) })),
        ("many rows of a row", static q => q.SelectMany(static x => Several.Upto(x.Id)).Select(static i => new { i })),
        ("many rows beside the row", static q => q.SelectMany(static x => Several.Upto(x.Id), static (x, i) => new { x.Id, x.Name, i }).Where(static r => r.i % 7 != 0)),
        ("many texts of a row", static q => q.SelectMany(static x => Several.Cut(x.Name), static (x, part) => new { x.Id, part })),
        ("many objects of a row", static q => q.SelectMany(static x => Several.Marks(x.Id, x.Name), static (x, m) => new { x.Id, m.Name, m.Stock, m.Day })),
        ("many objects as they are", static q => q.SelectMany(static x => Several.Marks(x.Id, x.Name))),
        ("many enums", static q => q.SelectMany(static x => Several.BothGrades(x.Grade), static (x, g) => new { x.Id, g })),
        ("many rows of a group", static q => from x in q group x by x.Id % 90 into g from w in Several.Unmet(g.Select(x => new Week(x.Id, x.Price)).ToArray(), 50_000) select new { g.Key, w.Step, w.Quantity }),
        ("many rows of a group, without the group", static q => q.GroupBy(static x => x.Id % 90).SelectMany(static g => Several.Unmet(g.OrderBy(x => x.Name).ThenBy(x => x.Id).Select(x => new Week(x.Id, x.Price)).ToList(), g.Average(x => x.Price)))),
        ("many rows of a group, grouped again", static q => from x in q group x by x.Id % 90 into g from w in Several.Unmet(g.Select(x => new Week(x.Id, x.Price)).ToArray(), 50_000) group w.Quantity by w.Step % 4 into s orderby s.Key select new { s.Key, N = s.Count(), Q = s.Sum() }),
        ("many values of a group", static q => q.GroupBy(static x => x.Id % 90).SelectMany(static g => Several.Running(g.Select(x => x.Price).ToArray()), static (g, v) => new { g.Key, v })),
        ("two sequences of a row", static q => from x in q.Where(static x => x.Id < 50) join d in q on x.Id equals d.Id % 60 into ds join s in q on x.Id equals s.Id % 70 into ss
            from w in Several.Matched(ds.Select(d => new Week(d.Id, d.Price)).ToArray(), ss.Select(s => new Week(s.Id, s.Price)).ToArray()) select new { x.Id, w.Step, w.Quantity }),
        ("many rows of a row's matches", static q => from x in q.Where(static x => x.Id < 50) join d in q on x.Id equals d.Id % 60 into ds from w in Several.Unmet(ds.Select(d => new Week(d.Id, d.Price)).ToArray(), x.Price) select new { x.Id, w.Step, w.Quantity }),
        ("two groups of matches counted", static q => from x in q.Where(static x => x.Id < 90) join d in q on x.Id equals d.Id % 60 into ds join s in q on x.Id equals s.Id % 70 into ss where ds.Count() > 0 select new { x.Id, N = ds.Count(), M = ss.Sum(s => s.Price) }),
        ("two sequences of a row, one value", static q => from x in q join d in q.Where(static y => y.Id % 3 == 0) on x.Id equals d.Id % 60 into ds join s in q on x.Id equals s.Id % 70 into ss select new { x.Id, A = Several.Both(ds.Select(d => d.Price).ToArray(), ss.Select(s => s.Stock).ToArray(), 1) }),
        (".NET's own", static q => q.Select(static x => new
        {
            A = string.Compare(x.Name, "item 2", StringComparison.OrdinalIgnoreCase), B = Math.BitIncrement(x.Price), C = StringComparer.OrdinalIgnoreCase.Compare(x.Name, "ITEM 3"), D = x.At.IsDaylightSavingTime(),
        })),
        ("an exponent", static q => q.Select(static x => new { A = Math.ILogB(x.Price), B = Math.ILogB(-x.Price / 7 + 3), C = x.Weight == null ? (int?)null : Math.ILogB(x.Weight.Value) })),
        ("a leap year", static q => q.Select(static x => new { A = DateTime.IsLeapYear(x.Id + 1), B = DateTime.IsLeapYear(x.At.Year) })),
        ("of a text that is null", static q => q.Select(static x => new { L = x.Note == null ? null : x.Note.LastIndexOfAny(s_digits).ToString() })),
        ("an object as an argument", static q => q.Select(static x => new { A = Looked(s_steps, x.Price) })),
        ("of a group's values", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new { g.Key, P = PerPiece(g.Key, g.Sum(x => x.Price), g.LongCount()) }).OrderBy(static r => r.Key)),
        ("of a group's values, tested", static q => q.GroupBy(static x => x.Id % 7).Where(static g => Open.Band(g.Sum(x => x.Price)) != "low" && Open.Taxed(g.Key) > 3).Select(static g => new { g.Key, T = s_tariff.Of(g.Max(x => x.Price)) }).OrderBy(static r => r.Key)),
        ("double", static q => q.Select(static x => (object?)Open.Taxed(x.Price))),
        ("text of a number", static q => q.Select(static x => new { x.Id, B = Open.Band(x.Price) })),
        ("int or null", static q => q.Select(static x => new { x.Id, H = Open.Halved(x.Stock) })),
        ("texts, one or null", static q => q.Select(static x => new { x.Id, J = Open.Joined(x.Name, x.Note) })),
        ("a filter", static q => q.Where(static x => Open.IsDear(x.Price, x.Cost)).Select(static x => new { x.Id })),
        ("decimal, a constant", static q => q.Select(static x => new { x.Id, R = Open.Rounded(x.Cost, 3) })),
        ("dates and times", static q => q.Select(static x => new { A = Open.Later(x.At, x.Took), B = Open.NextMonth(x.Day), C = Open.Noon(x.Clock), D = Open.Twice(x.Took), E = Open.Tomorrow(x.Seen) })),
        ("a Guid and a character", static q => q.Select(static x => new { A = Open.Turned(x.Key), B = Open.Upper(x.Letter) })),
        ("enums", static q => q.Select(static x => new { A = Open.Other(x.Grade), B = Open.OtherOrNull(x.Maybe) })),
        ("an enum of another", static q => q.Where(static x => Open.Other(x.Grade) == Grade.High).Select(static x => new { x.Id })),
        ("numbers of several widths", static q => q.Select(static x => new { A = Open.Mixed(x.Big, x.Rate, x.Small, x.Tiny) })),
        ("a widened argument", static q => q.Select(static x => new { A = Open.Taxed(x.Id) })),
        ("double or null", static q => q.Select(static x => new { A = Open.Weighed(x.Weight, -1) })),
        ("generic", static q => q.Select(static x => new { A = Open.Same(x.Name), B = Open.Same(x.Id) })),
        ("an extension", static q => q.Select(static x => new { A = x.Price.Extended(4) })),
        ("within one another", static q => q.Select(static x => new { A = Open.Band(Open.Taxed(x.Price) * 2) })),
        ("a test before", static q => q.Select(static x => new { x.Id, P = x.Id % 3 != 0 && x.Id > 0 ? Open.PerUnit(x.Price, x.Id % 3) : -1 })),
        ("&& before", static q => q.Where(static x => x.Id % 3 != 0 && Open.PerUnit(x.Price, x.Id % 3) > 100).Select(static x => new { x.Id })),
        ("a filter before", static q => q.Where(static x => x.Id % 3 != 0).Select(static x => new { P = Open.PerUnit(x.Price, x.Id % 3) })),
        ("a query expression", static q => from x in q let b = Open.Band(x.Price) where b != "mid" orderby x.Id descending select new { x.Id, b }),
        ("a key", static q => q.GroupBy(static x => Open.Band(x.Price)).Select(static g => new { g.Key, N = g.Count(), S = g.Sum(x => x.Id) }).OrderBy(static r => r.N)),
        ("in an aggregate", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new { g.Key, S = g.Sum(x => Open.Halved(x.Stock)) }).OrderBy(static r => r.Key)),
        ("an order", static q => q.OrderByDescending(static x => Open.Digits(x.Name)).ThenBy(static x => x.Id).Select(static x => new { x.Id })),
        ("the first rows", static q => q.OrderBy(static x => x.Id).Select(static x => new { A = Open.Taxed(x.Price) }).Take(10)),
        ("a list's items", static q => q.Select(static x => new { x.Id, N = x.Tags.Count(t => Open.Digits(t) == 1 && Open.Same(t) != "t1") })),
    ];

    /// <summary>Run by generated code alone: more parameters than a method called through a delegate may have.</summary>
    public static readonly (string Name, Func<IQueryable<Item>, IQueryable<object?>> Query)[] OfGeneratedCode =
    [
        ("nine parameters", static q => q.Select(static x => new { A = Open.Nine(x.Id, x.Price, x.Id, x.Price, 3, x.Price, x.Id, 0.5, x.Tiny) })),
    ];

    /// <summary>Of methods generated code cannot name: refused without dynamic code.</summary>
    public static readonly (string Name, Func<IQueryable<Item>, IQueryable<object?>> Query)[] ThroughDelegates =
    [
        ("a delegate", static q => q.Select(static x => new { A = Hidden.Taxed(x.Price), B = Hidden.Joined(x.Name, x.Note), C = Hidden.Halved(x.Stock), D = Hidden.OtherOrNull(x.Maybe) })),
        ("a delegate of a group's values as they are", static q => q.GroupBy(static x => x.Id % 7).Select(static g => new { g.Key, A = Hidden.Spread(g.Select(x => x.Price).ToArray(), g.Select(x => x.Stock).ToList(), g.Select(x => x.Name)) })),
        ("a delegate of a private type", static q => q.Select(static x => new { A = s_unnamed(x.Price) })),
        ("a delegate of eight", static q => q.Select(static x => new { A = Hidden.Third(x.Cost, x.Id, x.Name, x.IsOpen, x.Day, x.Letter, x.Big, x.Price) })),
    ];

    /// <summary>A method that code cannot name, with nine parameters.</summary>
    public static IQueryable<double> Refused(IQueryable<Item> items) => items.Select(static x => Hidden.Nine(x.Id, x.Price, x.Id, x.Price, x.Id, x.Price, x.Id, x.Price, x.Id));
}

internal static class UserExtensions
{
    public static double Extended(this double price, int by) => price + by;
}
