using System.Linq.Expressions;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>LINQ's operators over a list a row holds, as LINQ to Objects has them; where that throws for a row, the row's value is null.</summary>
public sealed class ListItemTests
{
    private static readonly Held[] s_rows =
    [
        new(1, [3, 1, 4, 1, 5], [2.5, double.NaN, -0.0, 0.0, double.NaN], ["bb", null, "a", "bb", "ccc"], [new("x", 2), new("y", 1)]),
        new(2, [], [], [], []),
        new(3, [7], [double.NaN], [null], [new("z", 9)]),
        new(0, [0, 2, 8, 2], [double.PositiveInfinity, double.NegativeInfinity], ["", "a"], [new("x", 5), new("x", 5)]),
    ];

    [Fact]
    public void OneItem_IsDotNets()
    {
        Same(static x => x.N.First(i => i > x.Id));
        Same(static x => x.N.Last(i => i > x.Id));
        Same(static x => x.N.Single());
        Same(static x => x.N.Single(static i => i == 4 || i == 7));
        Same(static x => x.S.First(static s => s != null && s.Length == 1));
        Same(static x => x.D.Last(static d => d <= 0));
        Same(static x => x.O.First(static o => o.V > 1).K);
        Same(static x => x.O.Single().V);
    }

    [Fact]
    public void OneItemOrADefault_IsDotNets()
    {
        Same(static x => x.N.SingleOrDefault());
        Same(static x => x.N.SingleOrDefault(-1));
        Same(static x => x.N.SingleOrDefault(static i => i > 4));
        Same(static x => x.N.SingleOrDefault(static i => i > 4, x.Id));
        Same(static x => x.D.SingleOrDefault(static d => d > 2));
        Same(static x => x.S.SingleOrDefault(static s => s == "a", "none"));
    }

    [Fact]
    public void LongCount_IsALong()
    {
        Same(static x => x.N.LongCount() + int.MaxValue);
        Same(static x => x.S.LongCount(static s => s != null) + int.MaxValue);
    }

    [Fact]
    public void WhileAPredicateHolds()
    {
        Same(static x => x.N.TakeWhile(i => i != x.Id + 3).ToArray());
        Same(static x => x.N.SkipWhile(i => i > x.Id).ToArray());
        Same(static x => x.N.TakeWhile(static (i, at) => i >= at).ToArray());
        Same(static x => x.S.SkipWhile(static (s, at) => s != null || at == 1).ToArray());
        Same(static x => x.D.TakeWhile(static d => d > 0).ToArray());
        Same(static x => x.N.SkipWhile(static i => i < 4).TakeWhile(static i => i != 5).Sum());
    }

    /// <summary>.NET asks no item behind the first that settles the answer.</summary>
    [Fact]
    public void AFailingItemBehindTheAnswer_IsNotReached()
    {
        Held[] rows = [s_rows[0] with { N = [5, 20, 0] }];
        Same(static x => x.N.TakeWhile(static i => Tenth(i) > 1).ToArray(), rows);
        Same(static x => x.N.SkipWhile(static (i, _) => Tenth(i) > 1).ToArray(), rows);
        Same(static x => x.N.First(static i => Tenth(i) < 1), rows);
        Same(static x => x.N.FirstOrDefault(static i => Tenth(i) < 1, -1), rows);
        Assert.Throws<DivideByZeroException>(() => rows.AsQuery().Select(static x => x.N.TakeWhile(static i => Tenth(i) >= 0).ToArray()).ToList());
    }

    [Fact]
    public void ByAKey_IsTheFirstOfEquals()
    {
        Same(static x => x.N.MinBy(static i => i % 3));
        Same(static x => x.N.MaxBy(i => i % 4 - x.Id));
        Same(static x => x.D.MinBy(static d => d));
        Same(static x => x.D.MaxBy(static d => d));
        Same(static x => x.D.MaxBy(static d => -d));
        Same(static x => x.S.MinBy(static s => s));
        Same(static x => x.S.MaxBy(static s => s == null ? (int?)null : s.Length));
        Same(static x => x.O.MinBy(static o => o.V)!.K);
        Same(static x => x.N.MaxBy(static i => i == 4 ? Unit.Wide : Unit.Small));
        Same(static x => x.N.DistinctBy(static i => i % 3).ToArray());
        Same(static x => x.D.DistinctBy(static d => d).ToArray());
        Same(static x => x.S.DistinctBy(static s => s == null ? 2 : s.Length).ToArray());
        // (Items and keys that do not begin at the same place of their columns: rows left out, and items.)
        Expression<Func<Held, int[]>> once = static x => x.N.Skip(1).DistinctBy(static i => i % 3).ToArray();
        Assert.Equal(s_rows.Where(static x => x.Id != 2).Select(once.Compile()), s_rows.AsQuery().Where(static x => x.Id != 2).Select(once).ToList());
    }

    [Fact]
    public void WithTheIndex()
    {
        Same(static x => x.N.Select((i, at) => i * at + x.Id).ToArray());
        Same(static x => x.S.Select(static (s, at) => s + at).ToArray());
        Same(static x => x.N.Where(static (_, at) => at % 2 == 1).ToArray());
        Same(static x => x.S.Where(static (s, at) => s != null && at > 1).Count());
    }

    [Fact]
    public void Zip_IsAsLongAsTheShortest()
    {
        int[] captured = [10, 20];
        Same(static x => x.N.Zip(x.D).ToArray());
        Same(static x => x.N.Zip(x.S, x.D).ToArray());
        Same(x => x.N.Zip(captured, (a, b) => a + b * x.Id).ToArray());
        Same(static x => x.S.Zip(x.O, static (s, o) => s + o.K).ToArray());
    }

    /// <summary>No list is no empty one: nothing is taken of it.</summary>
    [Fact]
    public void OfNoList_IsNull()
    {
        var found = ((Missing[])[new(null, [1])]).AsQuery().Select(static x => new
        {
            First = (int?)x.N!.First(static i => i > 0), Single = (int?)x.N!.SingleOrDefault(), Count = (long?)x.N!.LongCount(), Least = (int?)x.N!.MinBy(static i => i),
            While = x.N!.TakeWhile(static i => i > 0).ToArray(), Rest = x.N!.SkipWhile(static i => i > 0).ToArray(), Once = x.N!.DistinctBy(static i => i).ToArray(),
            At = x.N!.Select(static (i, at) => i + at).ToArray(), Zip = x.M.Zip(x.N!, static (a, b) => a + b).ToArray(),
        }).ToList()[0];
        Assert.Equal((null, null, null, null), (found.First, found.Single, found.Count, found.Least));
        Assert.Equal([null, null, null, null, null], (int[]?[])[found.While, found.Rest, found.Once, found.At, found.Zip]);
    }

    internal static int Tenth(int i) => 10 / i;

    private static void Same<T>(Expression<Func<Held, T>> of, Held[]? rows = null) => Same(rows ?? s_rows, of);

    /// <summary>Each row's value is LINQ to Objects', and null where that throws for the row.</summary>
    internal static void Same<TRow, T>(TRow[] rows, Expression<Func<TRow, T>> of)
    {
        Func<TRow, T> expected = of.Compile();
        // (A row at a time: one .NET throws for is a null, which a value's type has no place for.)
        foreach (TRow row in rows)
        {
            Expression<Func<TRow, Boxed<T>>> boxed = Expression.Lambda<Func<TRow, Boxed<T>>>(Expression.MemberInit(Expression.New(typeof(Boxed<T>)), Expression.Bind(typeof(Boxed<T>).GetProperty("IsNull")!, IsNull(of.Body))), of.Parameters);
            T value;
            try
            {
                value = expected(row);
            }
            catch (Exception e) when (e is InvalidOperationException or NullReferenceException or ArgumentException or KeyNotFoundException)
            {
                Assert.True(((TRow[])[row]).AsQuery().Select(boxed).ToList()[0].IsNull, $"{of} of {row}: .NET throws");
                continue;
            }
            Assert.Equal(value, ((TRow[])[row]).AsQuery().Select(of).ToList()[0]);
        }

        static Expression IsNull(Expression value)
        {
            Type type = value.Type.IsValueType && Nullable.GetUnderlyingType(value.Type) is null ? typeof(Nullable<>).MakeGenericType(value.Type) : value.Type;
            return Expression.Equal(Expression.Convert(value, type), Expression.Constant(null, type));
        }
    }

    internal enum Unit { Wide = 5, Small = 2 }

    internal sealed record Held(int Id, int[] N, double[] D, string?[] S, Part[] O);

    internal sealed record Part(string K, int V);

    internal sealed record Missing(int[]? N, int[] M);

    internal sealed class Boxed<T>
    {
        public bool IsNull { get; set; }
    }
}
