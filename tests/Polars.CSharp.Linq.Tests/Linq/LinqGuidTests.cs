using System.Linq.Expressions;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Guids are stored as .NET's 16 bytes, whose order is not that of Guids: they compare, sort and aggregate as in .NET all
/// the same, and callbacks and text see the values.
/// </summary>
public class LinqGuidTests
{
    private record Row(int Id, Guid Key, Guid? Maybe, int Kind);

    private static readonly Row[] Rows = MakeRows();

    private static Row[] MakeRows()
    {
        var random = new Random(5);
        Guid Next()
        {
            Span<byte> bytes = stackalloc byte[16];
            random.NextBytes(bytes);
            return new(bytes);
        }
        return [.. Enumerable.Range(0, 60).Select(i => new Row(i, i % 9 == 0 ? Guid.Empty : Next(), i % 7 == 0 ? null : Next(), i % 4))];
    }

    private static void Same<T>(Expression<Func<IQueryable<Row>, T>> query)
    {
        using var df = DataFrame.From<Row>(Rows);
        var run = query.Compile();
        Assert.Equal(run(Rows.AsQueryable()), run(df.AsQueryable<Row>()));
    }

    private static void SameIds(Func<IQueryable<Row>, IQueryable<int>> query)
    {
        using var df = DataFrame.From<Row>(Rows);
        Assert.Equal(query(Rows.AsQueryable()).ToList(), query(df.AsQueryable<Row>()).ToList());
    }

    [Fact]
    public void A_guid_is_compared_with_a_value()
    {
        foreach (int row in (int[])[1, 9, 20])
        {
            Guid key = Rows[row].Key;
            Guid? maybe = Rows[row].Maybe;
            SameIds(q => q.Where(r => r.Key == key).Select(r => r.Id));
            SameIds(q => q.Where(r => r.Key != key).Select(r => r.Id));
            SameIds(q => q.Where(r => r.Maybe == maybe).Select(r => r.Id));
            SameIds(q => q.Where(r => r.Maybe != maybe).Select(r => r.Id));
            SameIds(q => q.Where(r => r.Key.Equals(key)).Select(r => r.Id));
            SameIds(q => q.Where(r => Equals(r.Key, key)).Select(r => r.Id));
            Same(q => q.First(r => r.Key == key).Id);
        }
        Guid? none = null;
        SameIds(q => q.Where(r => r.Maybe == none).Select(r => r.Id));
        SameIds(q => q.Where(r => (r.Maybe ?? Guid.Empty) == Guid.Empty).Select(r => r.Id));
        Same(q => q.Count(r => r.Key == Guid.Empty));
    }

    [Fact]
    public void Guids_order_as_in_dotnet()
    {
        Guid bound = Rows[7].Key;
        Guid? maybe = Rows[8].Maybe;
        SameIds(q => q.Where(r => r.Key < bound).Select(r => r.Id));
        SameIds(q => q.Where(r => r.Key >= bound).Select(r => r.Id));
        SameIds(q => q.Where(r => r.Maybe > maybe).Select(r => r.Id));
        SameIds(q => q.Where(r => r.Key <= r.Maybe).Select(r => r.Id));
        SameIds(q => q.Where(r => r.Key.CompareTo(bound) > 0).Select(r => r.Id));
        SameIds(q => q.OrderBy(r => r.Key).Select(r => r.Id));
        SameIds(q => q.OrderByDescending(r => r.Maybe).ThenBy(r => r.Id).Select(r => r.Id));
        SameIds(q => q.OrderBy(r => r.Kind).ThenByDescending(r => r.Key).Select(r => r.Id));
        SameIds(q => q.OrderBy(r => r.Key).ThenBy(r => r.Id).Skip(4).Take(5).Select(r => r.Id));
        Same(q => q.Select(r => r.Key).Order().ToList());
        Same(q => q.Select(r => r.Maybe).OrderDescending().ToList());
    }

    [Fact]
    public void Extremes_of_guids_are_dotnets()
    {
        Same(q => q.Min(r => r.Key));
        Same(q => q.Max(r => r.Key));
        Same(q => q.Min(r => r.Maybe));
        Same(q => q.Select(r => r.Key).Max());
        Same(q => q.MinBy(r => r.Maybe).Id);
        Same(q => q.MaxBy(r => r.Key).Id);
        Same(q => q.GroupBy(r => r.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, Min = g.Min(r => r.Maybe), Max = g.Max(r => r.Key) }).ToList());
        Same(q => q.GroupBy(r => r.Kind).OrderBy(g => g.Key).Select(g => g.MaxBy(r => r.Key).Id).ToList());
        Same(q => q.GroupBy(r => r.Kind).OrderBy(g => g.Key).Select(g => g.OrderBy(r => r.Key).Last().Id).ToList());
        Same(q => q.GroupBy(r => r.Key).OrderBy(g => g.Key).Select(g => g.Count()).ToList());
        Same(q => q.Select(r => q.Where(o => o.Kind == r.Kind).Max(o => o.Key)).ToList());
        Same(q => q.Select(r => q.Where(o => o.Kind == r.Kind).Min(o => o.Maybe)).ToList());
    }

    [Fact]
    public void The_greatest_of_no_guids_is_null()
    {
        Assert.Null(DataFrame.From<Row>(Rows).AsQueryable<Row>().Where(r => r.Id < 0).Max(r => r.Maybe));
        Assert.Throws<InvalidOperationException>(() => DataFrame.From<Row>(Rows).AsQueryable<Row>().Where(r => r.Id < 0).Max(r => r.Key));
    }

    [Fact]
    public void Callbacks_and_text_see_the_guid()
    {
        Same(q => q.Select(r => r.Key.ToString()).ToList());
        Same(q => q.Select(r => r.Key.ToString("N").Substring(0, 8)).ToList());
        Same(q => q.Select(r => $"{r.Key}/{r.Maybe}").ToList());
        Same(q => q.Select(r => "id " + r.Key).ToList());
        Same(q => q.Select(r => string.Format("{0:N}", r.Key)).ToList());
        Same(q => q.Select(r => Shown(r.Maybe)).ToList());
        Same(q => q.Select(r => r.Maybe.GetValueOrDefault()).ToList());
        Same(q => q.Select(r => new { r.Id, Same = Echo(r.Key) }).ToList());
    }

    private static string Shown(Guid? value) => value?.ToString() ?? "none";
    private static Guid Echo(Guid value) => value;
}
