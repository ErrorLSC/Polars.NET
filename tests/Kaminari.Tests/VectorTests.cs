using System.Numerics.Tensors;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>Distances and similarities of vectors by .NET's own functions (<see cref="TensorPrimitives"/>), run by the engine: what .NET says of the same arrays.</summary>
public sealed class VectorTests
{
    private sealed record Document(int Id, float[] Vector, double[] Wide, int Group);

    private static readonly Document[] Documents = [.. Enumerable.Range(0, 300).Select(static i => new Document(i, Some(i, 24), [.. Some(i + 1000, 17).Select(static x => (double)x)], i % 7))];

    private static float[] Some(int seed, int count)
    {
        Random random = new(seed);
        return [.. Enumerable.Range(0, count).Select(_ => random.NextSingle() - 0.5f)];
    }

    [Fact]
    public void OfAColumnAndACapturedVector_DotNetsOwn()
    {
        // (Two in turn: a plan kept for the one would give the other's distances.)
        foreach (int seed in (int[])[5000, 5001])
        {
            float[] looked = Some(seed, 24);
            List<double> wide = [.. Some(seed, 17).Select(static x => (double)x)];
            double[] wideArray = [.. wide];
            Near(Documents.Select(x => TensorPrimitives.Distance<float>(x.Vector, looked)), Documents.AsQuery().Select(x => TensorPrimitives.Distance<float>(x.Vector, looked)));
            Near(Documents.Select(x => TensorPrimitives.CosineSimilarity<float>(looked, x.Vector)), Documents.AsQuery().Select(x => TensorPrimitives.CosineSimilarity<float>(looked, x.Vector)));
            Near(Documents.Select(x => (float)TensorPrimitives.Dot<double>(x.Wide, wideArray)), Documents.AsQuery().Select(x => (float)TensorPrimitives.Dot<double>(x.Wide, wideArray)));
            Assert.Equal(
                Documents.OrderBy(x => TensorPrimitives.Distance<float>(x.Vector, looked)).Take(10).Select(static x => x.Id),
                Documents.AsQuery().OrderBy(x => TensorPrimitives.Distance<float>(x.Vector, looked)).Take(10).Select(static x => x.Id).ToList());
            Assert.Equal(
                Documents.Where(x => TensorPrimitives.Distance<float>(x.Vector, looked) < 1.9f).Select(static x => x.Id),
                Documents.AsQuery().Where(x => TensorPrimitives.Distance<float>(x.Vector, looked) < 1.9f).Select(static x => x.Id).ToList());
        }
    }

    [Fact]
    public void OfTwoColumns_AndOfVectorsWrittenOut()
    {
        Near(Documents.Select(static x => TensorPrimitives.CosineSimilarity<float>(x.Vector, x.Vector)), Documents.AsQuery().Select(static x => TensorPrimitives.CosineSimilarity<float>(x.Vector, x.Vector)));
        Near(Documents.Select(static x => (float)TensorPrimitives.Distance<double>(new double[] { x.Id, x.Group }, new double[] { 1, 2 })),
            Documents.AsQuery().Select(static x => (float)TensorPrimitives.Distance<double>(new double[] { x.Id, x.Group }, new double[] { 1, 2 })));
        Near(Documents.GroupBy(static x => x.Group).OrderBy(static g => g.Key).Select(static g => g.Max(static x => TensorPrimitives.Dot<float>(x.Vector, x.Vector))),
            Documents.AsQuery().GroupBy(static x => x.Group).OrderBy(static g => g.Key).Select(static g => g.Max(static x => TensorPrimitives.Dot<float>(x.Vector, x.Vector))));
    }

    /// <summary>Vectors of two lengths fail the query, as .NET fails for them; not on rows a condition keeps from it.</summary>
    [Fact]
    public void OfTwoLengths_FailsWhereItIsReached()
    {
        float[] looked = [1, 2];
        Document[] rows = [new(1, [1, 0], [], 0), new(2, [1], [], 0)];
        Assert.Contains("A vector of 1 items and one of 2 have no distance", Assert.Throws<InvalidOperationException>(() => rows.AsQuery().Select(x => TensorPrimitives.Distance<float>(x.Vector, looked)).ToList()).Message);
        Assert.Equal([1], rows.AsQuery().Where(x => x.Vector.Length == 2 && TensorPrimitives.Distance<float>(x.Vector, looked) < 3).Select(static x => x.Id).ToList());
        Assert.Equal([2f, -1f], rows.AsQuery().Select(x => x.Vector.Length == 2 ? TensorPrimitives.Distance<float>(x.Vector, looked) : -1).ToList());
    }

    private static void Near(IEnumerable<float> expected, IQueryable<float> query)
    {
        float[] due = [.. expected], given = [.. query];
        Assert.Equal(due.Length, given.Length);
        for (int i = 0; i < due.Length; i++) Assert.True(Math.Abs(due[i] - given[i]) <= 1e-6 * Math.Max(1, Math.Abs(due[i])), $"row {i}: {due[i]:R}, not {given[i]:R}");
    }
}
