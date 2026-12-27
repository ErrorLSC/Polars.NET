#nullable enable annotations
using System.Numerics.Tensors;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

public record VectorRow(int Id, float[] V, double[] W);

/// <summary>
/// Distances and similarities of vectors by .NET's own functions (<see cref="TensorPrimitives"/>): computed by the engine, within the
/// last digits of what .NET says, as each adds in its own order.
/// </summary>
public class LinqVectorTests
{
    private static readonly VectorRow[] Rows = [.. Enumerable.Range(0, 40).Select(static i => new VectorRow(i, Some(i, 24), [.. Some(i + 100, 17).Select(static x => (double)x)]))];

    private static float[] Some(int seed, int count)
    {
        Random random = new(seed);
        return [.. Enumerable.Range(0, count).Select(_ => random.NextSingle() - 0.5f)];
    }

    private static void Native(Func<IQueryable<VectorRow>, IQueryable<double>> query)
    {
        using var frame = DataFrame.From(Rows);
        var rows = frame.AsQueryable<VectorRow>();
        Assert.Contains("100% Native Pushdown", query(rows).Explain());
        double[] due = [.. query(Rows.AsQueryable())], given = [.. query(rows)];
        Assert.Equal(due.Length, given.Length);
        for (int i = 0; i < due.Length; i++) Assert.True(Math.Abs(due[i] - given[i]) <= 1e-6 * Math.Max(1, Math.Abs(due[i])), $"row {i}: {due[i]:R}, not {given[i]:R}");
    }

    [Fact]
    public void Two_Vectors_Are_Measured_As_DotNet_Does()
    {
        foreach (int seed in (int[])[5000, 5001])
        {
            float[] looked = Some(seed, 24);
            double[] wide = [.. Some(seed, 17).Select(static x => (double)x)];
            Native(q => q.Select(x => (double)TensorPrimitives.Distance<float>(x.V, looked)));
            Native(q => q.Select(x => (double)TensorPrimitives.CosineSimilarity<float>(looked, x.V)));
            Native(q => q.Select(x => TensorPrimitives.Dot<double>(x.W, wide)));
            Native(q => q.OrderBy(x => TensorPrimitives.Distance<double>(x.W, wide)).Take(5).Select(x => (double)x.Id));
        }
        Native(q => q.Select(x => TensorPrimitives.CosineSimilarity<double>(x.W, x.W)));
    }

    [Fact]
    public void Vectors_Of_Two_Lengths_Fail_Where_They_Are_Reached()
    {
        float[] looked = [1, 2];
        using var frame = DataFrame.From((VectorRow[])[new(1, [1, 0], []), new(2, [1], [])]);
        var rows = frame.AsQueryable<VectorRow>();
        Assert.Contains("Two vectors of different lengths have no distance", Assert.Throws<InvalidOperationException>(() => rows.Select(x => TensorPrimitives.Distance<float>(x.V, looked)).ToList()).Message);
        Assert.Equal([1], rows.Where(x => x.V.Length == 2 && TensorPrimitives.Distance<float>(x.V, looked) < 3).Select(x => x.Id).ToList());
        Assert.Equal([2f, -1f], rows.Select(x => x.V.Length == 2 ? TensorPrimitives.Distance<float>(x.V, looked) : -1).ToList());
    }
}
