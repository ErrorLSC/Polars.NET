using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>The frame merge's update of target rows no source row matches (SQL <c>WHEN NOT MATCHED BY SOURCE THEN UPDATE</c>).</summary>
public class MergeBySourceUpdateTests
{
    private sealed record Item(int Id, string Category, double Price);

    [Fact]
    public void Target_rows_no_source_row_matches_get_the_columns_set_from_their_own_values()
    {
        using DataFrame target = DataFrame.From<Item>([new(1, "seasonal", 10), new(2, "core", 20), new(3, "core", 30)]);
        using DataFrame source = DataFrame.From<Item>([new(2, "core", 25), new(4, "new", 40)]);

        using DataFrame merged = target.Merge(source, "Id")
            .WhenMatchedUpdate()
            .WhenNotMatchedInsert()
            .WhenNotMatchedBySourceUpdate(s => s.Set("Price", m => m.Target("Price") * 2).Set("Category", Lit("stale")), m => m.Target("Category") == "seasonal")
            .Execute();
        using DataFrame sorted = merged.Sort("Id");

        Assert.Equal([1, 2, 3, 4], sorted["Id"].ToArray<int>());
        Assert.Equal(["stale", "core", "core", "new"], sorted["Category"].ToArray<string>());
        Assert.Equal([20.0, 25.0, 30.0, 40.0], sorted["Price"].ToArray<double>());
        Assert.Contains("UPDATE (By Source)", target.Merge(source, "Id").WhenNotMatchedBySourceUpdate(s => s.Set("Price", Lit(0.0))).ToMergePlanString());
    }
}
