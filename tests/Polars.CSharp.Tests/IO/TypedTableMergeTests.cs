using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Polars.CSharp.Linq;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Typed merges into Delta and Iceberg tables (<c>Delta.Table&lt;T&gt;(…).Merge(…)</c>): each one twinned with the same
/// merge written with the untyped builder, which must leave the same rows and commit the same counts; key names that
/// differ, sources that are queries, and refusals.
/// </summary>
public class TypedTableMergeTests
{
    private sealed record Product(long Id, string Name, string Category, double Price, bool? Discontinued);

    private sealed record Change(long ProductId, string Name, string Category, double Price, bool Deleted);

    private sealed record Clash(long ProductId, long Id, string Name);

    private static readonly Product[] Initial =
    [
        new(1, "a", "core", 10, false), new(2, "b", "core", 20, false), new(3, "c", "seasonal", 30, false), new(4, "d", "core", 40, false),
    ];

    private static readonly Change[] Changes =
    [
        new(1, "a", "core", 5, true), new(2, "B", "core", 25, false), new(4, "D", "core", 35, false), new(9, "n", "new", 9, false), new(10, "z", "new", 0, false),
    ];

    // 1 deleted; 2's price raised (its name kept); 4's lower price left; 9 inserted whole (Deleted passed over, Discontinued
    // none); 10 not inserted; 3 (seasonal, no source row) discontinued.
    private static readonly MergeCounts ExpectedCounts = new(Inserted: 1, Updated: 2, Deleted: 1);
    private static readonly Product[] Expected =
    [
        new(2, "b", "core", 25, false), new(3, "c", "seasonal", 30, true), new(4, "d", "core", 40, false), new(9, "n", "new", 9, null),
    ];

    private static void InDirectory(Action<string> body)
    {
        string root = Path.Combine(Path.GetTempPath(), $"typed_table_merge_{Guid.NewGuid():N}");
        Directory.CreateDirectory(root);
        try
        {
            body(root);
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    private static List<Product> Rows(DataFrame read)
    {
        using DataFrame sorted = read.Sort("Id");
        read.Dispose();
        return [.. sorted.Rows<Product>()];
    }

    private static void DeltaTableAt(string path)
    {
        Delta.CreateTable(path, PolarsSchema.From<Product>());
        using DataFrame rows = DataFrame.From(Initial);
        rows.WriteDelta(path, mode: DeltaSaveMode.Append);
    }

    private static void IcebergTableAt(string path, string mode)
    {
        Iceberg.CreateTable(path, PolarsSchema.From<Product>(), properties: new Dictionary<string, string> { ["write.merge.mode"] = mode });
        using DataFrame rows = DataFrame.From(Initial);
        rows.WriteIceberg(path);
    }

    /// <summary>The typed merge of <see cref="Changes"/>, every kind of clause.</summary>
    private static MergeCounts Typed(TypedTableMergeBuilder<Product, Change> merge) => merge
        .WhenMatched((t, s) => s.Deleted, m => m.Delete())
        .WhenMatched((t, s) => s.Price > t.Price, m => m.Update(set => set.Set(t => t.Price, (t, s) => s.Price)))
        .WhenNotMatchedByTarget(s => s.Price > 0, n => n.Insert())
        .WhenNotMatchedBySource(t => t.Category == "seasonal", b => b.Update(set => set.Set(t => t.Discontinued, true)))
        .Execute();

    /// <summary><see cref="Changes"/> as the untyped builders take them: the key under the table's name.</summary>
    private static DataFrame UntypedSource()
    {
        using DataFrame changes = DataFrame.From(Changes);
        return changes.WithColumns(Col("ProductId").Alias("Id"));
    }

    /// <summary>The last Delta commit's row counts.</summary>
    private static string DeltaCounts(string path)
    {
        string last = Directory.GetFiles(Path.Combine(path, "_delta_log"), "*.json").Order(StringComparer.Ordinal).Last();
        foreach (string line in File.ReadLines(last))
        {
            using JsonDocument action = JsonDocument.Parse(line);
            if (!action.RootElement.TryGetProperty("commitInfo", out JsonElement info)) continue;
            JsonElement metrics = info.GetProperty("operationMetrics");
            return string.Join(" ", metrics.EnumerateObject().Where(m => m.Name.Contains("Rows", StringComparison.Ordinal))
                .OrderBy(m => m.Name, StringComparer.Ordinal).Select(m => $"{m.Name}={m.Value.GetString()}"));
        }
        throw new InvalidOperationException("no commitInfo");
    }

    /// <summary>The current Iceberg snapshot's operation and counts.</summary>
    private static string IcebergCounts(string path)
    {
        IReadOnlyDictionary<string, string> summary = MetadataFiles.Load(new LocalFileSystem(path)).Metadata.CurrentSnapshot!.Summary;
        string[] keys = ["operation", "added-records", "deleted-records", "added-data-files", "deleted-data-files", "added-position-deletes", "total-records"];
        return string.Join(" ", keys.Select(k => $"{k}={summary.GetValueOrDefault(k)}"));
    }

    [Fact]
    public void A_typed_merge_into_a_Delta_table_commits_what_the_untyped_one_does()
    {
        InDirectory(root =>
        {
            string typed = Path.Combine(root, "typed"), untyped = Path.Combine(root, "untyped");
            DeltaTableAt(typed);
            DeltaTableAt(untyped);

            MergeCounts typedCounts = Typed(Delta.Table<Product>(typed).Merge(Changes, t => t.Id, s => s.ProductId));
            MergeCounts untypedCounts;
            using (DataFrame source = UntypedSource())
                untypedCounts = source.MergeDeltaOrdered(untyped, ["Id"])
                    .WhenMatchedDelete(m => m.Source("Deleted"))
                    .WhenMatchedUpdate(m => m.Source("Price") > m.Target("Price"), s => s.Set("Price", m => m.Source("Price")))
                    // The source has no Discontinued: its insert names the columns (Spark's INSERT * refuses such a source).
                    .WhenNotMatchedInsert(m => m.Source("Price") > 0.0, s => s.Set("Id", m => m.Source("Id")).Set("Name", m => m.Source("Name"))
                        .Set("Category", m => m.Source("Category")).Set("Price", m => m.Source("Price")))
                    .WhenNotMatchedBySourceUpdate(s => s.Set("Discontinued", Lit(true)), m => m.Target("Category") == "seasonal")
                    .Execute();

            Assert.Equal(Expected, Rows(DataFrame.ReadDelta(typed)));
            Assert.Equal(Rows(DataFrame.ReadDelta(untyped)), Rows(DataFrame.ReadDelta(typed)));
            Assert.Equal(DeltaCounts(untyped), DeltaCounts(typed));
            // What the merge tells is what its commit records.
            Assert.Equal(ExpectedCounts, typedCounts);
            Assert.Equal(ExpectedCounts, untypedCounts);
            Assert.Contains("numTargetRowsDeleted=1 numTargetRowsInserted=1", DeltaCounts(typed));
            using DataFrame columns = DataFrame.ReadDelta(typed);
            Assert.Equal(["Id", "Name", "Category", "Price", "Discontinued"], columns.Columns);
        });
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void A_typed_merge_into_an_Iceberg_table_commits_what_the_untyped_one_does(string mode)
    {
        InDirectory(root =>
        {
            string typed = Path.Combine(root, "typed"), untyped = Path.Combine(root, "untyped");
            IcebergTableAt(typed, mode);
            IcebergTableAt(untyped, mode);

            MergeCounts typedCounts = Typed(Iceberg.Table<Product>(typed).Merge(Changes, t => t.Id, s => s.ProductId));
            MergeCounts untypedCounts;
            using (DataFrame source = UntypedSource())
                untypedCounts = source.MergeIceberg(untyped, ["Id"])
                    .WhenMatchedDelete(m => m.Source("Deleted"))
                    .WhenMatchedUpdate(m => m.Source("Price") > m.Target("Price"), s => s.Set("Price", m => m.Source("Price")))
                    // The source has no Discontinued: its insert names the columns (Spark's INSERT * refuses such a source).
                    .WhenNotMatchedInsert(m => m.Source("Price") > 0.0, s => s.Set("Id", m => m.Source("Id")).Set("Name", m => m.Source("Name"))
                        .Set("Category", m => m.Source("Category")).Set("Price", m => m.Source("Price")))
                    .WhenNotMatchedBySourceUpdate(s => s.Set("Discontinued", Lit(true)), m => m.Target("Category") == "seasonal")
                    .Execute();

            Assert.Equal(Expected, Rows(DataFrame.ReadIceberg(typed)));
            Assert.Equal(Rows(DataFrame.ReadIceberg(untyped)), Rows(DataFrame.ReadIceberg(typed)));
            Assert.Equal(IcebergCounts(untyped), IcebergCounts(typed));
            Assert.Equal(ExpectedCounts, typedCounts);
            Assert.Equal(ExpectedCounts, untypedCounts);
        });
    }

    [Fact]
    public void Clauses_left_out_upsert_and_sources_may_be_queries_with_captured_values()
    {
        InDirectory(root =>
        {
            string path = Path.Combine(root, "t");
            DeltaTableAt(path);
            double cheapest = 8;
            using DataFrame changes = DataFrame.From(Changes);

            // A LINQ query over a frame as the source; a captured value in a condition.
            Delta.Table<Product>(path)
                .Merge(changes.AsQueryable<Change>().Where(c => !c.Deleted), t => t.Id, s => s.ProductId)
                .WhenMatched((t, s) => s.Price > cheapest, m => m.Update())
                .WhenNotMatchedByTarget(s => s.Price > cheapest, n => n.Insert())
                .Execute();
            Assert.Equal(
                [new(1, "a", "core", 10, false), new(2, "B", "core", 25, false), new(3, "c", "seasonal", 30, false), new(4, "D", "core", 35, false), new(9, "n", "new", 9, null)],
                Rows(DataFrame.ReadDelta(path)));

            // No clause: an upsert of whole rows.
            Delta.Table<Product>(path).Merge([new Change(3, "C", "seasonal", 31, false), new Change(11, "x", "new", 1, false)], t => t.Id, s => s.ProductId).Execute();
            List<Product> rows = Rows(DataFrame.ReadDelta(path));
            Assert.Equal(new Product(3, "C", "seasonal", 31, false), rows.Single(p => p.Id == 3));
            Assert.Equal(new Product(11, "x", "new", 1, null), rows.Single(p => p.Id == 11));
        });
    }

    [Fact]
    public void Merges_that_cannot_be_made_are_refused_before_any_commit()
    {
        InDirectory(root =>
        {
            string path = Path.Combine(root, "t");
            DeltaTableAt(path);
            int versions = Directory.GetFiles(Path.Combine(path, "_delta_log"), "*.json").Length;

            // The source has a column named as the table's key besides its own key.
            var clash = Assert.Throws<ArgumentException>(() => Delta.Table<Product>(path).Merge([new Clash(1, 7, "x")], t => t.Id, s => s.ProductId));
            Assert.Contains("has a column 'Id' of its own", clash.Message);

            // Two source rows for one target row with an update (Delta's check).
            Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(() => Delta.Table<Product>(path)
                .Merge([new Change(2, "x", "core", 1, false), new Change(2, "y", "core", 2, false)], t => t.Id, s => s.ProductId)
                .WhenMatched(m => m.Update()).Execute());
            Assert.Equal(versions, Directory.GetFiles(Path.Combine(path, "_delta_log"), "*.json").Length);
        });
    }
}
