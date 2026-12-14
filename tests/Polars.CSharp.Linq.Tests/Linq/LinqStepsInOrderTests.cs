using Polars.CSharp.Linq;
using static Polars.CSharp.Tests.LinqNullRowTests;

namespace Polars.CSharp.Tests;

public enum SoKind { A, B }

public record SoTyped(int Id, decimal Price, DateTime At, SoKind Kind, DateOnly Day, List<int> Tags, double Ratio, bool Flag, string Note);

public record SoNumbers(short Small, float Single, uint Unsigned);

public record SoMember(int Id, SoKind Kind);

public class SoPartial
{
    public int A { get; set; }
    public int B { get; set; }
}

/// <summary>
/// DefaultIfEmpty, Chunk, AggregateBy and Shuffle run where they stand in the query: the steps and the values after them read
/// what they give. Compared with LINQ to Objects.
/// </summary>
public class LinqStepsInOrderTests
{
    private static readonly NrRow Given = new(-1, -2, -3, "given", 5);

    private static readonly SoTyped[] Typed =
    [
        new(1, 1.5m, new(2024, 1, 2), SoKind.B, new(2024, 5, 6), [1, 2], 2.5, true, null),
        new(2, 2.5m, new(2025, 1, 2), SoKind.A, new(2025, 5, 6), [], double.NaN, false, "x"),
    ];

    private static readonly SoTyped GivenTyped = new(9, 9.25m, new(2026, 1, 2), SoKind.B, new(2026, 5, 6), [3], 1.5, true, null);

    [Fact]
    public void Steps_After_DefaultIfEmpty_Read_The_Default()
    {
        AssertSame((q, _) => q.DefaultIfEmpty(Given).Where(x => x.V > 6));
        AssertSame((q, _) => q.DefaultIfEmpty(Given).Where(x => x.V > 600));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Where(x => x.V < 0));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Select(x => new { x.Id, x.Name }));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty().Select(x => x == null ? -5 : x.Id));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty().Where(x => x != null));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(null).Where(x => x == null));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).DefaultIfEmpty().Select(v => v + 1));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).DefaultIfEmpty(7).Select(v => v + 1));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.Opt).DefaultIfEmpty().Select(v => v == null ? 0 : 1));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.Name).DefaultIfEmpty("none").Select(v => v + "!"));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).OrderBy(x => x.Id).Take(3));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Concat(q.Take(1)));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Append(Given));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).GroupBy(x => x.Key).Select(g => new { g.Key, N = g.Count() }));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).GroupBy(x => x.Key));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Skip(1).DefaultIfEmpty());
        AssertSame((q, r) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Join(r, x => x.Name, _ => "given", (x, y) => new { x.V, y.Id }));
        AssertSame((q, _) => q.OrderBy(x => x.V).DefaultIfEmpty(Given).Skip(2).Take(2));
        AssertSame((q, _) => (from x in q let n = x.V * 2 where n > 900 select n).DefaultIfEmpty(3).Select(n => n * 2));
    }

    [Fact]
    public void Values_After_DefaultIfEmpty_Read_The_Default()
    {
        AssertSame((q, _) => q.DefaultIfEmpty().Count());
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty().Count());
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Count(x => x.V < 0));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty().Any());
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).All(x => x.V > 0));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).DefaultIfEmpty().Max());
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).DefaultIfEmpty(-7).Max());
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).DefaultIfEmpty(-7).Sum());
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).DefaultIfEmpty(-7).Average());
        AssertSame((q, _) => q.Select(x => x.V).DefaultIfEmpty(-7).Min());
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Max(x => x.V));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).First());
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Last());
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty().Single());
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty().FirstOrDefault(Given));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).ElementAt(0));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Contains(Given));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).MinBy(x => x.V));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).DefaultIfEmpty(5).SequenceEqual(new[] { 5 }));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).DefaultIfEmpty(5).Aggregate((a, b) => a + b));
    }

    [Fact]
    public void Another_Query_Reads_The_Default()
    {
        AssertSame((q, r) => from x in q.Take(2) from y in r.Where(y => y.Id > 99).DefaultIfEmpty() select new { x.Id, N = y == null ? "none" : y.Name });
        AssertSame((q, r) => from x in q.Take(2) from y in r.Where(y => y.Id > 99).DefaultIfEmpty() select new { x, y });
        AssertSame((q, r) => from x in q.Take(2) from y in r.Where(y => y.Id > 99).DefaultIfEmpty(new NrOther(0, "d")) select new { x.Id, y.Name });
        AssertSame((q, r) => from x in q.Take(2) from y in r.DefaultIfEmpty() select new { x.Id, y.Name });
        AssertSame((q, _) => q.Take(1).Concat(q.Where(x => x.Id > 99).DefaultIfEmpty(Given)));
        AssertSame((q, r) => r.Join(q.Where(x => x.Id > 99).DefaultIfEmpty(Given), _ => -1, x => x.Id, (y, x) => new { y.Id, x.Name }));
        AssertSame((q, r) => q.Take(2).Zip(r.Where(y => y.Id > 99).DefaultIfEmpty(new NrOther(0, "d")), (x, y) => new { x.Id, y.Name }));
        AssertSame((q, r) => q.Where(x => r.Where(y => y.Id > 99).Select(y => y.Id).DefaultIfEmpty(3).Contains(x.Key)));
        AssertSame((q, r) => q.Select(x => new { x.Id, N = r.Where(y => y.Id > 99).DefaultIfEmpty().Count() }));
    }

    [Fact]
    public void A_Query_For_Each_Row_Reads_The_Default()
    {
        AssertSame((q, r) => from x in q from n in r.Where(y => y.Id == x.Id).Select(y => y.Id).DefaultIfEmpty(-1).Select(n => n * 2) select new { x.Id, n });
        AssertSame((q, r) => from x in q from y in r.Where(y => y.Id == x.Id).DefaultIfEmpty().Where(y => y == null || y.Id > 1) select new { x.Id, N = y == null ? "-" : y.Name });
        AssertSame((q, r) => from x in q from y in r.Where(y => y.Id > x.Id).OrderByDescending(y => y.Id).DefaultIfEmpty(new NrOther(-7, "d")).Skip(1) select new { x.Id, y.Name });
        AssertSame((q, r) => q.Select(x => new { x.Id, N = r.Where(y => y.Id == x.Id).DefaultIfEmpty().Count() }));
        AssertSame((q, r) => q.Select(x => new { x.Id, N = r.Where(y => y.Id == x.Id).Select(y => y.Id).DefaultIfEmpty(-1).Sum() }));
        AssertSame((q, r) => q.Select(x => new { x.Id, N = r.Where(y => y.Id == x.Id).Select(y => y.Name).DefaultIfEmpty("none").First() }));
        AssertSame((q, r) => q.Where(x => r.Where(y => y.Id == x.Id).Select(y => y.Id).DefaultIfEmpty(3).Contains(x.Key)));
        AssertSame((q, r) => q.Where(x => r.Where(y => y.Id == x.Id).DefaultIfEmpty(new NrOther(-7, "d")).All(y => y.Id < 0)));
        AssertSame((q, r) => from x in q
                             from n in r.Where(y => y.Id == x.Id).GroupBy(_ => 1).Select(g => new { N = g.Count() }).DefaultIfEmpty(new { N = -1 }).Select(g => g.N)
                             select new { x.Id, n });
    }

    [Fact]
    public void DefaultIfEmpty_Over_Rows_Of_Two()
    {
        AssertSame((q, r) => q.Join(r, x => x.Id, y => y.Id, (x, y) => new { x, y }).DefaultIfEmpty().Where(p => p.x.V > 5).Select(p => new { p.x, p.y.Name }));
        AssertSame((q, r) => q.Join(r, x => x.Id, y => y.Id, (x, y) => new { x, y }).DefaultIfEmpty().OrderByDescending(p => p.x.Id));
        AssertSame((q, r) => q.Join(r, x => x.Id, y => y.Id + 90, (x, y) => new { x, y }).DefaultIfEmpty(new { x = Given, y = new NrOther(5, "five") }).Where(p => p.y.Id == 5));
        AssertSame((q, r) => q.Join(r, x => x.Id, y => y.Id, (x, y) => new { x, y }).DefaultIfEmpty(new { x = Given, y = new NrOther(5, "five") }).Select(p => p.x.Name + p.y.Name));
        AssertSame((q, r) => q.Join(r, x => x.Id, y => y.Id + 90, (x, y) => new { x, y }).DefaultIfEmpty().Count());
        AssertSame((q, r) => q.Join(r, x => x.Id, y => y.Id + 90, (x, y) => new { x, y }).DefaultIfEmpty().First());
    }

    private static void AssertTyped<T>(Func<IQueryable<SoTyped>, IQueryable<T>> query)
    {
        using var rows = DataFrame.From<SoTyped>(Typed);
        foreach (int above in (int[])[0, 99])
            Assert.Equal([.. query(Typed.AsQueryable().Where(x => x.Id > above))], query(rows.AsQueryable<SoTyped>().Where(x => x.Id > above)).ToList());
    }

    [Fact]
    public void The_Default_Has_The_Types_Of_The_Rows()
    {
        AssertTyped(q => q.DefaultIfEmpty(GivenTyped).Select(x => new { x.Id, x.Price, x.At, x.Kind, x.Day, x.Ratio, x.Flag, x.Note }));
        AssertTyped(q => q.DefaultIfEmpty(GivenTyped).Where(x => x.Kind == SoKind.B).Select(x => x.Tags.Count));
        AssertTyped(q => q.Select(x => x.Price).DefaultIfEmpty(3.75m).Select(x => x + 1));
        AssertTyped(q => q.Select(x => x.Price).DefaultIfEmpty().Select(x => x + 1));
        AssertTyped(q => q.Select(x => x.At).DefaultIfEmpty().Select(x => x.Year));
        AssertTyped(q => q.Select(x => x.Day).DefaultIfEmpty().Select(x => x.Year));
        AssertTyped(q => q.Select(x => x.Kind).DefaultIfEmpty().Select(x => x == SoKind.A));
        AssertTyped(q => q.Select(x => x.Kind).DefaultIfEmpty(SoKind.B).Skip(0));
        AssertTyped(q => q.Select(x => x.Ratio).DefaultIfEmpty(double.NaN).Select(x => x + 1));
        AssertTyped(q => q.Select(x => x.Flag).DefaultIfEmpty().Select(x => !x));
        AssertTyped(q => q.Select(x => ValueTuple.Create(x.Id, x.Note)).DefaultIfEmpty(new ValueTuple<int, string>(4, "v")).Skip(0));
        AssertTyped(q => q.Select(x => ValueTuple.Create(x.Id, x.Note)).DefaultIfEmpty().Select(x => x.Item1));
        AssertTyped(q => q.Select(x => new SoPartial { A = x.Id }).DefaultIfEmpty(new SoPartial { A = 5, B = 6 }).Select(p => p.A + p.B));
    }

    [Fact]
    public void The_Default_Of_A_Table_With_More_Columns()
    {
        using var rows = DataFrame.From<SoTyped>(Typed);
        var none = rows.AsQueryable<SoMember>().Where(x => x.Id > 99);
        Assert.Equal(new SoMember(4, SoKind.B), none.DefaultIfEmpty(new SoMember(4, SoKind.B)).Where(x => x.Kind == SoKind.B).First());
        Assert.Equal(1, rows.AsQueryable<NrOther>().Where(x => x.Id > 99).DefaultIfEmpty().Count(x => x == null));
    }

    [Fact]
    public async Task DefaultIfEmpty_In_Frames_And_Batches()
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        var none = rows.AsQueryable<NrRow>().Where(x => x.Id > 99).DefaultIfEmpty(Given);
        using (var frame = none.ToDataFrame()) Assert.Equal([Given], frame.Rows<NrRow>().ToList());
        using (var lazy = none.ToLazyFrame())
        using (var frame = lazy.Collect()) Assert.Equal([Given], frame.Rows<NrRow>().ToList());
        using (var frame = rows.AsQueryable<NrRow>().DefaultIfEmpty(Given).ToDataFrame()) Assert.Equal(Rows.Length, frame.Height);
        List<NrRow> read = [];
        await foreach (var row in (IAsyncEnumerable<NrRow>)none) read.Add(row);
        await foreach (var row in (IAsyncEnumerable<NrRow>)rows.AsQueryable<NrRow>().DefaultIfEmpty(Given)) read.Add(row);
        Assert.Equal([Given, .. Rows], read);
    }

    [Fact]
    public void A_Cached_Plan_Reads_Its_Own_Rows_And_Default()
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        using var other = DataFrame.From<NrRow>([new(50, 3, 1, "q", null)]);
        Assert.Equal([1, 50, 2, 1], [FirstId(rows, 1), FirstId(other, 1), FirstId(rows, 2), FirstId(rows, 1)]);

        static int FirstId(DataFrame frame, int given) =>
            frame.AsQueryable<NrRow>().Where(x => x.Id > 40).DefaultIfEmpty(new NrRow(given, 0, 0, "", 0)).Select(x => x.Id).First();
    }

    [Fact]
    public void Steps_After_Chunk_Read_Chunks()
    {
        AssertSame((q, _) => q.Chunk(3).Take(1));
        AssertSame((q, _) => q.Chunk(3).Skip(1));
        AssertSame((q, _) => q.Chunk(3).Skip(1).Take(1));
        AssertSame((q, _) => q.Chunk(3).TakeLast(1));
        AssertSame((q, _) => q.Chunk(3).Select(c => new { N = c.Length, S = c.Sum(x => x.V) }));
        AssertSame((q, _) => q.Chunk(3).Where(c => c.Length == 3).Select(c => c.Max(x => x.V)));
        AssertSame((q, _) => q.Chunk(3).Select((c, i) => new { i, c.Length }));
        AssertSame((q, _) => q.Chunk(3).SelectMany(c => c.Take(1)));
        AssertSame((q, _) => q.Chunk(3).Reverse());
        AssertSame((q, _) => q.Chunk(3).OrderByDescending(c => c.Sum(x => x.V)));
        AssertSame((q, _) => q.Chunk(4).Chunk(2));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Chunk(2).DefaultIfEmpty());
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).Chunk(2));
        AssertSame((q, _) => q.Select(x => x.V).Chunk(3).Select(c => c.Sum()));
        AssertSame((q, _) => q.Chunk(3).Concat(q.Chunk(5)));
        AssertSame((q, r) => r.Chunk(2).Select(c => new { c.Length, N = q.Count() }));
        AssertSame((q, r) => q.Join(r, x => x.Id, y => y.Id, (x, y) => new { x, y }).Chunk(2).Select(c => c[0].y.Name));
    }

    [Fact]
    public void Values_After_Chunk_Read_Chunks()
    {
        AssertSame((q, _) => q.Chunk(3).Count());
        AssertSame((q, _) => q.Chunk(7).LongCount());
        AssertSame((q, _) => q.Chunk(3).Count(c => c.Length == 3));
        AssertSame((q, _) => q.Chunk(3).Take(2).Count());
        AssertSame((q, _) => q.Chunk(3).Where(c => c.Length == 3).Count());
        AssertSame((q, _) => q.Chunk(3).SelectMany(c => c).Count());
        AssertSame((q, _) => q.Chunk(3).Any());
        AssertSame((q, _) => q.Where(x => x.Id > 99).Chunk(3).Any());
        AssertSame((q, _) => q.Chunk(3).All(c => c.Length == 3));
        AssertSame((q, _) => q.Chunk(3).First());
        AssertSame((q, _) => q.Where(x => x.Id > 99).Chunk(3).FirstOrDefault());
        AssertSame((q, _) => q.Chunk(3).Last());
        AssertSame((q, _) => q.Chunk(3).ElementAt(1));
        AssertSame((q, _) => q.Chunk(30).Single());
        AssertSame((q, _) => q.Chunk(3).Sum(c => c.Length));
        AssertSame((q, _) => q.Chunk(3).MaxBy(c => c.Sum(x => x.V)));
        using var rows = DataFrame.From<NrRow>(Rows);
        Assert.Throws<ArgumentOutOfRangeException>(() => rows.AsQueryable<NrRow>().Chunk(0).Count());
    }

    [Fact]
    public void Taking_Chunks_Reads_Their_Rows_Only()
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        Assert.Contains("Limit: offset=3 count=3", rows.AsQueryable<NrRow>().Chunk(3).Skip(1).Take(1).ExplainLogicalPlan());
    }

    [Fact]
    public void Steps_After_AggregateBy_Read_Its_Accumulators()
    {
        AssertSame((q, _) => q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V).Take(2));
        AssertSame((q, _) => q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V).Where(p => p.Value > 10).Select(p => new { p.Key, p.Value }));
        AssertSame((q, _) => q.AggregateBy(x => x.Key, k => k, (a, x) => a + x.V).Select(p => p.Value));
        AssertSame((q, _) => q.Where(x => x.Id > 99).AggregateBy(x => x.Key, 0, (a, x) => a + x.V).DefaultIfEmpty());
        AssertSame((q, _) => q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V).Chunk(2));
        AssertSame((q, _) => q.Chunk(2).AggregateBy(c => c.Length, 0, (a, c) => a + c[0].V));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty(Given).AggregateBy(x => x.Key, 0, (a, x) => a + x.V));
        AssertSame((q, r) => q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V).Join(r, p => p.Key, y => y.Id, (p, y) => new { p.Value, y.Name }));
        AssertSame((q, r) => r.Join(q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V), y => y.Id, p => p.Key, (y, p) => new { p.Value, y.Name }));
        AssertSame((q, _) => q.AggregateBy(x => x.Id < 3 ? "A" : "a", 0, (a, x) => a + x.V, StringComparer.OrdinalIgnoreCase));
        AssertSame((q, _) => q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V).Count());
        AssertSame((q, _) => q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V).First());
        AssertSame((q, _) => q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V).Any(p => p.Value > 10));
        AssertSame((q, _) => q.AggregateBy(x => x.Key, 0, (a, x) => a + x.V).Max(p => p.Value));
        using var rows = DataFrame.From<NrRow>(Rows);
        using var frame = rows.AsQueryable<NrRow>().AggregateBy(x => x.Key, 0, (a, x) => a + x.V).ToDataFrame();
        Assert.Equal((4, "Key Value"), (frame.Height, string.Join(" ", frame.Columns)));
    }

    [Fact]
    public void Steps_In_Net_Order_Text_As_The_Engine()
    {
        using var rows = DataFrame.From<NrOther>([new(1, "b"), new(2, "C"), new(3, "a")]);
        var query = rows.AsQueryable<NrOther>();
        Assert.Equal(["C", "a", "b"], query.Chunk(1).OrderBy(c => c[0].Name).Select(c => c[0].Name));
        Assert.Equal("C", query.Chunk(1).MinBy(c => c[0].Name)[0].Name);
        Assert.Equal("C", query.AggregateBy(x => x.Name, 0, (n, _) => n + 1).Min(p => p.Key));
    }

    [Fact]
    public void A_Query_For_Each_Chunk_Is_Refused()
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        var query = rows.AsQueryable<NrRow>();
        var chunks = Assert.ThrowsAny<Exception>(() => query.Chunk(2).Select(c => query.Count(x => x.Key == c[0].Id)).ToList());
        Assert.Contains("once for each of them", chunks.Message);
        var grouped = Assert.ThrowsAny<Exception>(() => query.CountBy(x => x.Name, StringComparer.OrdinalIgnoreCase).ToList());
        Assert.Contains("CountBy", grouped.Message);
    }

    [Fact]
    public void Steps_After_Shuffle_Read_Shuffled_Rows()
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        var query = rows.AsQueryable<NrRow>();
        AssertSame((q, _) => q.Shuffle().OrderBy(x => x.Id));
        AssertSame((q, _) => q.Shuffle().Where(x => x.Key == 3).Count());
        AssertSame((q, r) => q.Join(r, x => x.Id, y => y.Id, (x, y) => new { x, y }).Shuffle().OrderBy(p => p.x.Id).Select(p => p.y.Name));
        // One of seven rows comes first: the same one 60 times has a chance of 7^-59.
        Assert.True(Enumerable.Range(0, 60).Select(_ => query.Shuffle().First().Id).Distinct().Count() > 1);
        Assert.True(Enumerable.Range(0, 60).Select(_ => query.Shuffle().Select(x => x.Id).Take(1).ToList()[0]).Distinct().Count() > 1);
        Assert.Equal(Rows.OrderBy(x => x.Id), query.Shuffle().ToList().OrderBy(x => x.Id));
    }

    [Fact]
    public void A_Constant_Key_Gives_No_Group_Of_No_Rows()
    {
        AssertSame((q, _) => q.Where(x => x.Id > 99).GroupBy(_ => 1).Select(g => new { N = g.Count() }));
        AssertSame((q, _) => q.Where(x => x.Id > 99).GroupBy(_ => 1).Select(g => new { g.Key, M = g.Max(x => x.V) }));
        AssertSame((q, _) => q.Where(x => x.Id > 99).GroupBy(_ => new { A = 1, B = "b" }).Select(g => new { g.Key.B, N = g.Count() }));
        AssertSame((q, _) => q.Where(x => x.Id > 99).GroupBy(_ => 1).Where(g => g.Count() < 5).Select(g => g.Sum(x => x.V)));
        AssertSame((q, _) => q.Where(x => x.Id > 99).GroupBy(_ => 1).Count());
        AssertSame((q, _) => q.Where(x => x.Id > 99).GroupBy(_ => 1).Select(g => new { N = g.Count() }).DefaultIfEmpty(new { N = 0 }));
        AssertSame((q, _) => q.GroupBy(_ => 1).Select(g => new { g.Key, N = g.Count(), M = g.Max(x => x.V) }));
        AssertSame((q, _) => q.GroupBy(_ => 1).Where(g => g.Count() > 99).Select(g => g.Sum(x => x.V)));
    }

    [Fact]
    public void Sequences_Of_Two_Number_Types_Keep_Their_Values()
    {
        // The engine counts in unsigned integers: -1 beside them was null.
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new { N = (int?)g.Count() }).Append(new { N = (int?)-1 }));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => g.Count()).Concat(q.Select(x => -x.Id)));
        AssertSame((q, _) => q.Select(x => (int?)null).Concat(q.Select(x => (int?)x.Id)));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => g.Count()).Union(q.Select(x => -x.Id)));
        AssertSame((q, _) => q.Where(x => x.Id > 99).GroupBy(x => x.Key).Select(g => g.Count()).DefaultIfEmpty(-1).Select(n => n + 0));
        SoNumbers[] numbers = [new(1, 1.5f, 1), new(2, 2.5f, uint.MaxValue)];
        using var rows = DataFrame.From<SoNumbers>(numbers);
        var query = rows.AsQueryable<SoNumbers>();
        Assert.Equal([1, 2, 70000], query.Select(x => (int)x.Small).Concat([70000]));
        Assert.Equal([1.5, 2.5, 1e300], query.Select(x => (double)x.Single).Concat([1e300]));
        Assert.Equal([1L, uint.MaxValue, -1L], query.Select(x => (long)x.Unsigned).Concat([-1L]));
    }

    [Fact]
    public void A_Null_Value_Is_Not_The_Default_For_No_Row()
    {
        AssertSame((q, _) => q.Select(x => x.Opt).FirstOrDefault(4));
        AssertSame((q, _) => q.Select(x => x.Opt).LastOrDefault(4));
        AssertSame((q, _) => q.Where(x => x.Id == 1).Select(x => x.Opt).SingleOrDefault(4));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.Opt).FirstOrDefault(4));
        AssertSame((q, _) => q.Select(x => x.Opt).FirstOrDefault(o => o == null, 4));
        AssertSame((q, _) => q.Select(x => x.Opt).FirstOrDefault(o => o == 44, 4));
        AssertSame((q, _) => q.Where(x => x.Id > 99).FirstOrDefault(Given));
        AssertSame((q, _) => q.Where(x => x.Id > 99).Select(x => x.V).FirstOrDefault());
    }

    [Fact]
    public void SequenceEqual_Compares_Elements_Not_Columns()
    {
        AssertSame((_, r) => r.Select(y => y.Id).SequenceEqual(new[] { 1, 2, 3 }));
        AssertSame((_, r) => r.Select(y => y.Id).SequenceEqual(new[] { 1, 2, 4 }));
        AssertSame((_, r) => r.Select(y => y.Id).SequenceEqual(new List<int> { 1, 2 }));
        AssertSame((q, r) => r.Select(y => y.Id).SequenceEqual(q.Select(x => x.Id).Take(3)));
        AssertSame((q, r) => r.Select(y => y.Id).SequenceEqual(q.Select(x => x.V).Take(3)));
        AssertSame((q, _) => q.Select(x => x.Opt).SequenceEqual(new int?[] { null, 1, null, 2, 1, 2, null }));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => g.Count()).SequenceEqual(new[] { 3, 2, 1, 1 }));
        AssertSame((_, r) => r.Select(y => new { y.Name, y.Id }).SequenceEqual(new[] { new { Name = "c", Id = 1 }, new { Name = "a", Id = 2 }, new { Name = "zz", Id = 3 } }));
        // A table with more columns than its rows have members.
        using var rows = DataFrame.From<NrRow>(Rows);
        Assert.True(rows.AsQueryable<NrOther>().Take(2).SequenceEqual(new NrOther[] { new(1, "c"), new(2, "b") }));
        Assert.False(rows.AsQueryable<NrOther>().Take(2).SequenceEqual(new NrOther[] { new(1, "c"), new(2, "a") }));
    }
}
