using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>The cube sizes of clustering, Spark's <c>optimize.clustering.mergeStrategy.minCubeSize.*</c>.</summary>
/// <param name="Min">A cube this large no longer takes new data in (<c>threshold</c>, 100 GiB).</param>
/// <param name="Target">Files go into one cube until the next would take it past this size (<c>targetCubeSize</c>, 150 GiB; at least <paramref name="Min"/>); the rest start a new cube.</param>
internal sealed record CubeSizes(long Min, long Target)
{
    public static readonly CubeSizes Default = new(100L << 30, 150L << 30);
}

/// <summary>
/// The cubes of a clustered table (<see cref="Clustering"/>), whoever reads and writes their rows: which files an OPTIMIZE clusters, which go into one cube, how many files a cube is cut
/// into, and what the log says of it, as Spark does.
/// </summary>
internal static class Cubes
{
    /// <summary>The names of clustering columns as the log has them: a JSON array.</summary>
    public static string NamesOf(IEnumerable<StructField[]> columns) => JsonText.StringArray([.. columns.Select(Clustering.LogicalName)]);

    /// <summary>
    /// The files an OPTIMIZE clusters, in Spark's order: new (unclustered) ones, then the cubes clustered by the same columns that are still small, by id, and with <paramref name="full"/> also
    /// the data clustered by other columns. Null: nothing is new, and at most one cube is small.
    /// </summary>
    /// <param name="table">The table.</param>
    /// <param name="names">Its clustering columns (<see cref="NamesOf"/>).</param>
    /// <param name="full">Whether it is an OPTIMIZE FULL.</param>
    /// <param name="sizes">The sizes of cubes.</param>
    public static List<AddAction>? Chosen(Snapshot table, string names, bool full, CubeSizes sizes)
    {
        List<AddAction> fresh = [.. table.Files.Where(static f => f.ClusteringProvider != Clustering.Provider)];
        // Cubes of the current columns that are still small take the new data in (Spark's merge strategy).
        List<AddAction> small = [.. table.Files.Where(IsCurrent)
            .GroupBy(IdOf)
            .Where(cube => cube.Sum(static f => f.Size) < sizes.Min)
            .OrderBy(static cube => cube.Key, StringComparer.Ordinal)
            .SelectMany(static cube => cube)];
        List<AddAction> stale = full
            ? [.. table.Files.Where(f => f.ClusteringProvider == Clustering.Provider && !IsCurrent(f)).OrderBy(IdOf, StringComparer.Ordinal)]
            : [];
        // A single cube alone is left as it is (Spark's filterOutSingleZCubes); two small ones are merged.
        return fresh.Count == 0 && stale.Count == 0 && small.Select(IdOf).Distinct().Count() <= 1 ? null : [.. fresh, .. small, .. stale];

        static string? IdOf(AddAction file) => file.Tags?.GetValueOrDefault(Clustering.CubeIdTag);

        bool IsCurrent(AddAction file) => file.ClusteringProvider == Clustering.Provider && file.Tags?.GetValueOrDefault(Clustering.CubeColumnsTag) == names;
    }

    /// <summary>
    /// Files put into cubes, in their order: one that would take the cube past its target starts the next one. The target is at least the size below which a cube is small (Spark takes the
    /// larger of the two).
    /// </summary>
    public static List<List<AddAction>> Bins(IEnumerable<AddAction> files, CubeSizes sizes)
    {
        long target = Math.Max(sizes.Target, sizes.Min);
        List<List<AddAction>> cubes = [];
        long bytes = 0;
        foreach (AddAction file in files)
        {
            if (cubes.Count == 0 || bytes + file.Size > target)
            {
                cubes.Add([]);
                bytes = 0;
            }
            cubes[^1].Add(file);
            bytes += file.Size;
        }
        return cubes;
    }

    /// <summary>How many files a cube is cut into: Spark's max(1, ⌊bytes / target⌋).</summary>
    /// <param name="files">The files its rows are in now.</param>
    /// <param name="target">The size a file is to have.</param>
    public static int Buckets(IEnumerable<AddAction> files, long target) => (int)Math.Clamp(files.Sum(static f => f.Size) / target, 1, 1 << 20);

    /// <summary>
    /// The rows at which a bucket is cut: it holds about the target size, give or take what the sample missed, and is one file (as Spark's); only one past twice its share (equal keys) is
    /// cut, so that none leaves a sliver.
    /// </summary>
    public static long MostRows(long rows, int buckets) => 2 * Math.Max(1, (rows + buckets - 1) / buckets);

    /// <summary>The tags of the files of one new cube.</summary>
    /// <param name="names">The columns it is clustered by (<see cref="NamesOf"/>).</param>
    public static Dictionary<string, string?> NewTags(string names) => new(StringComparer.Ordinal)
    {
        [Clustering.CubeIdTag] = Guid.NewGuid().ToString(),
        [Clustering.CubeColumnsTag] = names,
    };

    /// <summary>The commit of an OPTIMIZE of a clustered table, as Spark records it.</summary>
    /// <param name="files">The table's storage.</param>
    /// <param name="table">The version whose files are written again.</param>
    /// <param name="rewritten">Those files.</param>
    /// <param name="names">The columns they are clustered by (<see cref="NamesOf"/>).</param>
    /// <param name="full">Whether it is an OPTIMIZE FULL.</param>
    public static Transaction Begin(IWritableFileSystem files, Snapshot table, IEnumerable<AddAction> rewritten, string names, bool full) =>
        Transaction.Start(files, table, "OPTIMIZE")
            .ReadFiles(rewritten)
            .WithParameter("clusterBy", names)
            .WithParameter("predicate", "[]")
            .WithParameter("auto", false)
            .WithParameter("isFull", full)
            .WithParameter("zOrderBy", "[]");
}
