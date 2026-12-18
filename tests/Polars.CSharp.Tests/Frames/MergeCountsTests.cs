using Polars.CSharp.Linq;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// The rows a frame merge's clauses inserted, updated and deleted (<c>ToDataFrame(out MergeCounts)</c>, <c>ToList(out ..)</c>,
/// <c>Execute(out ..)</c>), next to the rows the merge gives, which are those of the merge without counts.
/// </summary>
public class MergeCountsTests
{
    private sealed record Item(int Id, string Category, double Price);

    private static readonly Item[] Target = [new(1, "seasonal", 10), new(2, "core", 20), new(3, "core", 30), new(4, "old", 40), new(5, "core", 50)];

    // 2: price raised (updated). 3: same price (no clause takes it). 5: dropped (deleted). 6: inserted; 7: price 0, not
    // inserted. 1 (seasonal, no source row): repriced; 4 (old, no source row): deleted.
    private static readonly Item[] Source = [new(2, "core", 25), new(3, "core", 30), new(5, "drop", 0), new(6, "new", 60), new(7, "new", 0)];

    [Fact]
    public void A_frame_merge_counts_the_rows_each_kind_of_clause_took()
    {
        using DataFrame target = DataFrame.From(Target);
        using DataFrame source = DataFrame.From(Source);
        DataFrameMergeBuilder Merge() => target.Merge(source, "Id")
            .WhenMatchedDelete(m => m.Source("Category") == "drop")
            .WhenMatchedUpdate(m => m.Source("Price") != m.Target("Price"), s => s.Set("Price", m => m.Source("Price")))
            .WhenNotMatchedInsert(m => m.Source("Price") > 0.0)
            .WhenNotMatchedBySourceUpdate(s => s.Set("Price", m => m.Target("Price") * 2), m => m.Target("Category") == "seasonal")
            .WhenNotMatchedBySourceDelete(m => m.Target("Category") == "old");

        using DataFrame counted = Merge().Execute(out MergeCounts counts);
        using DataFrame plain = Merge().Execute();

        Assert.Equal(new MergeCounts(Inserted: 1, Updated: 2, Deleted: 2), counts);
        Assert.Equal(5, counts.Affected);
        using DataFrame sortedCounted = counted.Sort("Id"), sortedPlain = plain.Sort("Id");
        Assert.Equal(sortedPlain["Id"].ToArray<int>(), sortedCounted["Id"].ToArray<int>());
        Assert.Equal(sortedPlain["Price"].ToArray<double>(), sortedCounted["Price"].ToArray<double>());
        Assert.Equal([1, 2, 3, 6], sortedCounted["Id"].ToArray<int>());
    }

    [Fact]
    public void A_typed_merge_counts_the_rows_it_changed_as_a_join_of_the_two_would()
    {
        using DataFrame target = DataFrame.From(Target);
        using DataFrame source = DataFrame.From<Item>([.. Source.Where(s => s.Category != "drop")]);
        TypedMergeBuilder<Item, Item> Merge() => target.AsQueryable<Item>()
            .Merge(source.AsQueryable<Item>(), t => t.Id, s => s.Id)
            .WhenMatched((t, s) => t.Price != s.Price, then => then.Update())
            .WhenNotMatchedByTarget(then => then.Insert());

        using DataFrame merged = Merge().ToDataFrame(out MergeCounts counts);
        List<Item> listed = Merge().ToList(out MergeCounts listedCounts);

        // What a caller counted with a join of the source and the target before (an update only where the price differs).
        int inserted = Source.Count(s => s.Category != "drop" && Target.All(t => t.Id != s.Id));
        int updated = Source.Count(s => s.Category != "drop" && Target.Any(t => t.Id == s.Id && t.Price != s.Price));
        Assert.Equal(new MergeCounts(inserted, updated, 0), counts);
        Assert.Equal(new MergeCounts(Inserted: 2, Updated: 1, Deleted: 0), counts);
        Assert.Equal(counts, listedCounts);
        Assert.Equal(Target.Length + inserted, merged.Height);
        Assert.Equal(merged.Height, listed.Count);
    }

    [Fact]
    public void A_merge_without_clauses_upserts_and_one_of_no_source_rows_changes_nothing()
    {
        using DataFrame target = DataFrame.From(Target);
        using DataFrame source = DataFrame.From(Source);
        using DataFrame upserted = target.Merge(source, "Id").Execute(out MergeCounts upsert);
        // Every matched row updated (even 3, whose values stay), every new one inserted.
        Assert.Equal(new MergeCounts(Inserted: 2, Updated: 3, Deleted: 0), upsert);

        using DataFrame none = source.Filter(Col("Id") < 0);
        using DataFrame same = target.Merge(none, "Id").Execute(out MergeCounts nothing);
        Assert.Equal(new MergeCounts(0, 0, 0), nothing);
        Assert.Equal(Target.Length, same.Height);
    }
}
