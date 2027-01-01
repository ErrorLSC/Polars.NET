using System.Linq.Expressions;
using Kaminari.Linq;
using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>The greater and the lesser of two values of a row: .NET's rule in LINQ, SQL's in <c>greatest</c> and <c>least</c>.</summary>
public sealed class ExtremumTests
{
    private static readonly double[] s_edges = [double.NaN, double.NegativeInfinity, -1.5, -0.0, 0.0, 2, double.PositiveInfinity];

    private static readonly Pair[] s_pairs = [.. s_edges.SelectMany(static a => s_edges.Select(b => new Pair(a, b, (float)a, (float)b, a > 0 ? 3 : -3, b > 0 ? 2 : -4, a > 0 ? 1.25m : -2.5m, b > 0 ? 1.5m : -7m)))];

    [Fact]
    public void OfTwoValues_IsDotNets()
    {
        Expression<Func<Pair, (long, long, int, int, int, int, decimal)>> of = static p => new(
            BitConverter.DoubleToInt64Bits(Math.Max(p.A, p.B)), BitConverter.DoubleToInt64Bits(Math.Min(p.A, p.B)), BitConverter.SingleToInt32Bits(MathF.Max(p.F, p.G)), BitConverter.SingleToInt32Bits(MathF.Min(p.F, p.G)),
            Math.Max(p.I, p.J), Math.Min(p.I, p.J), Math.Min(Math.Max(p.M, p.N), 1.3m));
        Assert.Equal(s_pairs.AsQueryable().Select(of).ToList(), s_pairs.AsQuery().Select(of).ToList());
    }

    /// <summary>A null is no value to compare with, on whichever side it stands.</summary>
    [Fact]
    public void OfANull_IsNull()
    {
        (int?, int?)[] found = [.. s_pairs[..2].AsQuery().LeftJoin(s_pairs[..1].AsQuery(), static x => x.I, static y => y.I + 100, static (x, y) => new { A = (int?)Math.Max(x.I, y!.J), B = (int?)Math.Max(y!.J, x.I) }).ToList().Select(static r => (r.A, r.B))];
        Assert.Equal([(null, null), (null, null)], found);
    }

    /// <summary>Each operand is bound once, however deep they nest.</summary>
    [Fact]
    public void Nested_IsBoundOnce()
    {
        ParameterExpression p = Expression.Parameter(typeof(Pair), "p");
        Expression value = Expression.Call(((Func<int, int>)Twice).Method, Expression.Property(p, nameof(Pair.I)));
        for (int i = 0; i < 40; i++) value = Expression.Call(typeof(Math), nameof(Math.Max), null, value, Expression.Constant(i - 30));
        Assert.Equal(9, s_pairs[..1].AsQuery().Select(Expression.Lambda<Func<Pair, int>>(value, p)).First());
    }

    internal static int Twice(int x) => x * 2;

    [Fact]
    public void GreatestAndLeast_PassOverNulls()
    {
        SqlCatalog catalog = new();
        catalog.Add("t", ((Cell[])[new(1, null, double.NaN, 1, "b", null), new(2, 5, 1, double.NaN, null, "a"), new(3, null, null, null, null, null), new(4, 9, -0.0, 0.0, "b", "c")]).AsQuery());
        Cell[] Of(string function) => [.. catalog.Query("SELECT Id, f(N, Id, N % 7) AS N, f(D, E) AS D, f(E, D) AS E, f(S, T) AS S, f(T, S) AS T FROM t ORDER BY Id".Replace("f(", $"{function}(")).ToList<Cell>()];
        Assert.Equal([new(1, 1, double.NaN, double.NaN, "b", "b"), new(2, 5, double.NaN, double.NaN, "a", "a"), new(3, 3, null, null, null, null), new(4, 9, -0.0, 0.0, "c", "c")], Of("greatest"));
        Assert.Equal([new(1, 1, 1, 1, "b", "b"), new(2, 2, 1, 1, "a", "a"), new(3, 3, null, null, null, null), new(4, 2, -0.0, 0.0, "b", "b")], Of("least"));
        // (-0.0 and 0.0 are equal: the first.)
        Assert.Equal((true, false), (double.IsNegative(Of("greatest")[3].D!.Value), double.IsNegative(Of("greatest")[3].E!.Value)));
        // Of many, one pair after the other.
        Assert.Equal([39], catalog.Query("SELECT greatest(" + string.Join(", ", Enumerable.Range(0, 40).Select(static i => $"Id * 0 + {i}")) + ") AS m FROM t WHERE Id = 1").ToList<int>());
    }

    internal sealed record Pair(double A, double B, float F, float G, int I, int J, decimal M, decimal N);

    internal sealed record Cell(int Id, int? N, double? D, double? E, string? S, string? T);
}
