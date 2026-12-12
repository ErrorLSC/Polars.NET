using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Iceberg;
using Polars.NET.Core.Merging;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Polars.NET.Core.Storage;

namespace Polars.CSharp.Tests;

/// <summary>
/// Updates and merges of Iceberg tables at a path, read back by our reader: copy-on-write (data files written again)
/// and merge-on-read (new data files and position delete files), as <c>write.update.mode</c> / <c>write.merge.mode</c>
/// say. (Against Spark: the integration tests.)
/// </summary>
public class IcebergUpdateMergeTests
{
    private sealed record Row(long id, string part, double? x);

    private static readonly IcebergPartitionField[] ByPart = [IcebergPartitionField.Identity("part")];

    private static string[] Rows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        // By id, then x: rows of one id (repeated source rows) come in no promised order.
        using DataFrame sorted = read.Sort([Col("id"), Col("x")]);
        long[] ids = sorted["id"].ToArray<long>();
        string[] parts = sorted["part"].ToArray<string>();
        double?[] xs = sorted["x"].ToArray<double?>();
        return [.. ids.Select((id, i) => FormattableString.Invariant($"{id}:{parts[i]}:{xs[i]?.ToString() ?? "null"}"))];
    }

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static IReadOnlyDictionary<string, string> Summary(string table) => Metadata(table).CurrentSnapshot!.Summary;

    /// <summary>A table partitioned by part: a=[1, 2, 3] b=[4]; its properties as given.</summary>
    private static string Table(TempDirectory dir, Dictionary<string, string> properties = null)
    {
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), ByPart, properties: properties ?? []);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1.5), new(2, "a", null), new(3, "a", 7), new(4, "b", -1)])) rows.WriteIceberg(table);
        return table;
    }

    [Fact]
    public void A_copy_on_write_delete_rewrites_no_file_its_predicate_matches_no_row_of()
    {
        using var dir = new TempDirectory("iceberg-delete-");
        string table = Table(dir, new() { ["write.delete.mode"] = "copy-on-write" });
        int snapshots = Metadata(table).Snapshots.Count;
        // x = 5 lies within the bounds of partition a's file (1.5 to 7), whose rows are read: none matches.
        Iceberg.Delete(table, Col("x") == 5.0);
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);
        Assert.Equal(["1:a:1.5", "2:a:null", "3:a:7", "4:b:-1"], Rows(table));
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void An_update_sets_the_columns_of_the_rows_its_predicate_matches(string mode)
    {
        using var dir = new TempDirectory("iceberg-update-");
        string table = Table(dir, new() { ["write.update.mode"] = mode });

        Iceberg.Update(table, Col("id") >= 2L, new Dictionary<string, Expr> { ["x"] = Col("x") * 10.0 + Col("id") });

        Assert.Equal(["1:a:1.5", "2:a:null", "3:a:73", "4:b:-6"], Rows(table));
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal("overwrite", summary["operation"]);
        Assert.Equal(mode == "copy-on-write" ? "4" : "7", summary["total-records"]); // merge-on-read: the deleted rows still counted
        if (mode == "copy-on-write")
        {
            Assert.Equal(("2", "2", "0"), (summary["deleted-data-files"], summary["added-data-files"], summary["total-delete-files"]));
        }
        else
        {
            // The three rows matched (one whose x is null too): written again as new rows, their old ones deleted by position.
            Assert.Equal(("3", "3", "2"), (summary["added-records"], summary["added-position-deletes"], summary["added-position-delete-files"]));
            Assert.False(summary.ContainsKey("deleted-data-files"));
        }
    }

    [Fact]
    public void A_merge_on_read_update_moves_rows_whose_partition_changes_and_holds_earlier_deletes_again()
    {
        using var dir = new TempDirectory("iceberg-update-");
        string table = Table(dir, new() { ["write.update.mode"] = "merge-on-read" });
        Iceberg.Update(table, Col("id") == 1L, new Dictionary<string, Expr> { ["part"] = Lit("b") });
        Assert.Equal(["1:b:1.5", "2:a:null", "3:a:7", "4:b:-1"], Rows(table));
        // The updated row went to a new data file of partition b; its old one is deleted in a's.
        Assert.Equal(2, Directory.EnumerateFiles(Path.Combine(table, "data", "part=b"), "*.parquet").Count(f => !f.EndsWith("-deletes.parquet", StringComparison.Ordinal)));
        Assert.Single(Directory.EnumerateFiles(Path.Combine(table, "data", "part=a"), "*-deletes.parquet"));

        Iceberg.Update(table, Col("id") == 2L, new Dictionary<string, Expr> { ["x"] = Lit(2.0) });
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal(("1", "1", "2"), (summary["removed-position-delete-files"], summary["added-position-delete-files"], summary["added-position-deletes"]));
        Assert.Equal(["1:b:1.5", "2:a:2", "3:a:7", "4:b:-1"], Rows(table));
    }

    [Fact]
    public void An_update_matching_nothing_commits_nothing_and_one_without_a_predicate_updates_every_row()
    {
        using var dir = new TempDirectory("iceberg-update-");
        string table = Table(dir);
        int snapshots = Metadata(table).Snapshots.Count;
        Iceberg.Update(table, Col("id") == 99L, new Dictionary<string, Expr> { ["x"] = Lit(0.0) });
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);

        Iceberg.Update(table, null, new Dictionary<string, Expr> { ["x"] = Lit(0) });
        Assert.Equal(["1:a:0", "2:a:0", "3:a:0", "4:b:0"], Rows(table));
    }

    [Fact]
    public void A_merge_on_read_update_setting_every_column_to_a_literal_writes_each_row()
    {
        using var dir = new TempDirectory("iceberg-update-");
        string table = Table(dir, new() { ["write.update.mode"] = "merge-on-read" });
        Iceberg.Update(table, Col("part") == "a", new Dictionary<string, Expr> { ["id"] = Lit(0L), ["part"] = Lit("z"), ["x"] = Lit(0.0) });
        Assert.Equal(["0:z:0", "0:z:0", "0:z:0", "4:b:-1"], Rows(table));
    }

    [Fact]
    public void A_merge_on_read_update_casts_its_values_to_the_columns_types()
    {
        using var dir = new TempDirectory("iceberg-update-");
        string table = Table(dir, new() { ["write.update.mode"] = "merge-on-read" });
        // An int into the double column x (no other value to settle the type with: the rows are written as updated).
        Iceberg.Update(table, Col("id") == 1L, new Dictionary<string, Expr> { ["x"] = Lit(5) });
        Assert.Equal(["1:a:5", "2:a:null", "3:a:7", "4:b:-1"], Rows(table));
    }

    [Fact]
    public void An_update_of_a_column_the_table_lacks_is_refused()
    {
        using var dir = new TempDirectory("iceberg-update-");
        string table = Table(dir);
        var e = Assert.Throws<IcebergException>(() => Iceberg.Update(table, null, new Dictionary<string, Expr> { ["y"] = Lit(1) }));
        Assert.Contains("no column 'y'", e.Message);
        Assert.Contains("id, part, x", e.Message);
    }

    private sealed record Source(long id, string part, double? x, string op);

    private static DataFrame Sources(params Source[] rows) => DataFrame.From<Source>(rows);

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void A_merge_without_clauses_upserts(string mode)
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir, new() { ["write.merge.mode"] = mode });
        using DataFrame source = DataFrame.From<Row>([new(2, "a", 20), new(9, "c", 90)]);

        source.MergeIceberg(table, ["id"]).Execute();

        Assert.Equal(["1:a:1.5", "2:a:20", "3:a:7", "4:b:-1", "9:c:90"], Rows(table));
        IReadOnlyDictionary<string, string> summary = Summary(table);
        Assert.Equal("overwrite", summary["operation"]);
        if (mode == "copy-on-write") Assert.Equal("1", summary["deleted-data-files"]);
        else Assert.Equal(("1", "2"), (summary["added-position-deletes"], summary["added-records"]));
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void Each_row_takes_the_first_clause_whose_state_and_condition_hold(string mode)
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir, new() { ["write.merge.mode"] = mode });
        using DataFrame source = Sources(new(1, "a", 10, "delete"), new(2, "a", 20, "update"), new(9, "c", 90, "insert"), new(10, "c", 100, "skip"));

        source.MergeIceberg(table, ["id"])
            .WhenMatchedDelete(m => m.Source("op") == "delete")
            .WhenMatchedUpdate(set: s => s.Set("x", m => m.Target("x").FillNull(0.0) + m.Source("x")))
            .WhenNotMatchedInsert(m => m.Source("op") == "insert", s => s.Set("id", m => m.Source("id")).Set("part", m => m.Source("part")))
            .WhenNotMatchedBySourceUpdate(s => s.Set("x", m => m.Target("x") * 2.0), m => m.Target("part") == "a")
            .WhenNotMatchedBySourceDelete()
            .Execute();

        // 1 deleted; 2 updated (its null x as 0); 3 (a, unmatched) doubled; 4 (b, unmatched) deleted; 9 inserted with x
        // left out (null); 10 not inserted.
        Assert.Equal(["2:a:20", "3:a:14", "9:c:null"], Rows(table));
    }

    [Fact]
    public void A_clause_whose_condition_is_null_does_not_take_the_row()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir, new() { ["write.merge.mode"] = "merge-on-read" });
        using DataFrame source = DataFrame.From<Row>([new(2, "a", 20), new(3, "a", 30)]);
        // Row 2's x is null: the delete's condition is null for it, so the update takes it; row 3's is 7 > 5: deleted.
        source.MergeIceberg(table, ["id"])
            .WhenMatchedDelete(m => m.Target("x") > 5.0)
            .WhenMatchedUpdate()
            .Execute();
        Assert.Equal(["1:a:1.5", "2:a:20", "4:b:-1"], Rows(table));
    }

    [Fact]
    public void A_merge_that_only_inserts_appends_and_takes_repeated_source_rows()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir, new() { ["write.merge.mode"] = "merge-on-read" });
        using DataFrame source = DataFrame.From<Row>([new(1, "a", 0), new(7, "a", 1), new(7, "a", 2)]);
        source.MergeIceberg(table, ["id"]).WhenNotMatchedInsert().Execute();
        Assert.Equal("append", Summary(table)["operation"]);
        Assert.Equal(["1:a:1.5", "2:a:null", "3:a:7", "4:b:-1", "7:a:1", "7:a:2"], Rows(table));
    }

    [Fact]
    public void A_table_row_matched_by_two_source_rows_fails_an_update_but_not_a_delete()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir, new() { ["write.merge.mode"] = "merge-on-read" });
        using DataFrame source = DataFrame.From<Row>([new(2, "a", 1), new(2, "a", 2)]);
        int snapshots = Metadata(table).Snapshots.Count;

        // As Spark: even when no update clause would take those rows.
        var e = Assert.Throws<IcebergException>(() => source.MergeIceberg(table, ["id"]).WhenMatchedUpdate(m => m.Source("x") > 5.0).Execute());
        Assert.Contains("id=2", e.Message);
        Assert.Contains("2 source rows", e.Message);
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);

        source.MergeIceberg(table, ["id"]).WhenMatchedDelete().Execute();
        Assert.Equal(["1:a:1.5", "3:a:7", "4:b:-1"], Rows(table));
        Assert.Equal(("delete", "1"), (Summary(table)["operation"], Summary(table)["added-position-deletes"]));
    }

    [Fact]
    public void Null_keys_match_nothing()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, PolarsSchema.From<Row>(), ByPart, properties: new Dictionary<string, string>());
        using (DataFrame rows = DataFrame.FromColumns(new { id = new long?[] { 1, null }, part = new[] { "a", "a" }, x = new double?[] { 1, 2 } })) rows.WriteIceberg(table);
        using DataFrame source = DataFrame.FromColumns(new { id = new long?[] { null }, part = new[] { "a" }, x = new double?[] { 3 } });

        source.MergeIceberg(table, ["id"]).Execute();

        using DataFrame read = DataFrame.ReadIceberg(table);
        Assert.Equal(3, read.Height); // the table's null-key row kept, the source's inserted
        Assert.Equal(2, read.Filter(Col("id").IsNull()).Height);
    }

    [Fact]
    public void A_merge_changing_nothing_commits_nothing_and_one_into_an_empty_table_appends()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir);
        int snapshots = Metadata(table).Snapshots.Count;
        using (DataFrame source = DataFrame.From<Row>([new(99, "z", 0)])) source.MergeIceberg(table, ["id"]).WhenMatchedUpdate().Execute();
        Assert.Equal(snapshots, Metadata(table).Snapshots.Count);

        string empty = Path.Combine(dir.Path, "e");
        Iceberg.CreateTable(empty, PolarsSchema.From<Row>(), ByPart, properties: new Dictionary<string, string>());
        using (DataFrame source = DataFrame.From<Row>([new(1, "a", 1)])) source.MergeIceberg(empty, ["id"]).Execute();
        Assert.Equal(["1:a:1"], Rows(empty));
        Assert.Equal("append", Summary(empty)["operation"]);
    }

    private sealed record Keyed(long id, string part);

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void Whole_rows_pass_over_source_columns_the_table_lacks_and_take_a_source_lacking_one_only_with_evolution(string mode)
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir, new() { ["write.merge.mode"] = mode });

        // The source's op is no column of the table (Spark passes it over too).
        using (DataFrame source = Sources(new Source(2, "a", 20, "u"), new Source(9, "c", 90, "i"))) source.MergeIceberg(table, ["id"]).Execute();
        Assert.Equal(["1:a:1.5", "2:a:20", "3:a:7", "4:b:-1", "9:c:90"], Rows(table));

        // A source without x: refused, as Spark refuses it; with evolution the updated row keeps its x, the inserted one has none.
        using (DataFrame source = DataFrame.From<Keyed>([new(3, "b"), new(10, "c")]))
        {
            Assert.Equal("The merge's source lacks the table's column 'x', which a clause of whole rows (an update or insert without assignments) takes from "
                         + "the source, as Spark's UPDATE SET * and INSERT * do: give it, name the columns the clause sets, or merge with canEvolve, which keeps an "
                         + "updated row's value and writes an inserted row's default (or null).",
                Assert.Throws<IcebergException>(() => source.MergeIceberg(table, ["id"]).Execute()).Message);
            Assert.Equal(["1:a:1.5", "2:a:20", "3:a:7", "4:b:-1", "9:c:90"], Rows(table));
            source.MergeIceberg(table, ["id"], canEvolve: true).Execute();
        }
        Assert.Equal(["1:a:1.5", "2:a:20", "3:b:7", "4:b:-1", "9:c:90", "10:c:null"], Rows(table));

        // The same with clauses of whole rows.
        using (DataFrame source = Sources(new Source(1, "b", 15, "u"), new Source(11, "c", 110, "i")))
            source.MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Assert.Equal(["1:b:15", "2:a:20", "3:b:7", "4:b:-1", "9:c:90", "10:c:null", "11:c:110"], Rows(table));
    }

    [Fact]
    public void Merges_the_table_cannot_take_are_refused()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir);
        using DataFrame source = Sources(new Source(2, "a", 20, "u"));
        // Named columns: the source's other columns are only read.
        source.MergeIceberg(table, ["id"]).WhenMatchedUpdate(set: s => s.Set("x", m => m.Source("x"))).Execute();
        Assert.Equal("2:a:20", Rows(table)[1]);

        var bySource = Assert.Throws<IcebergException>(() =>
            source.MergeIceberg(table, ["id"]).WhenNotMatchedBySourceUpdate(s => s.Set("x", m => m.Source("x"))).Execute());
        Assert.Contains("source's column 'x'", bySource.Message);
        var key = Assert.Throws<IcebergException>(() => source.MergeIceberg(table, ["op"]).WhenMatchedDelete().Execute());
        Assert.Contains("merge key 'op'", key.Message);
        var column = Assert.Throws<IcebergException>(() => source.MergeIceberg(table, ["id"]).WhenMatchedUpdate(set: s => s.Set("y", 1)).Execute());
        Assert.Contains("no column 'y'", column.Message);
    }

    /// <summary>A change made on the table as it was, after another writer changed it (its target is stale).</summary>
    private static void Stale(string table, Action meanwhile, Action<IcebergTableFiles, ICommitTarget> change)
    {
        (IWritableFileSystem store, string root) = TableStorage.Open(table, CloudArgs.Local);
        using var t = new IcebergTableFiles(store, root, CloudArgs.Local, table);
        using PathTable stale = PathTables.Load(store, root)!;
        meanwhile();
        using var target = new PathTarget(store, stale, root);
        change(t, target);
    }

    private static readonly Dictionary<string, string> Racing = new()
    {
        ["write.update.mode"] = "merge-on-read", ["write.merge.mode"] = "merge-on-read", ["write.delete.mode"] = "merge-on-read",
        ["write.update.isolation-level"] = "snapshot", ["write.merge.isolation-level"] = "snapshot", ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "2",
    };

    [Fact]
    public void An_update_another_writer_deleted_rows_of_meanwhile_is_made_again_and_brings_no_row_back()
    {
        using var dir = new TempDirectory("iceberg-update-");
        string table = Table(dir, Racing);
        Stale(table, () => Iceberg.Delete(table, Col("id") == 3L), (t, target) =>
        {
            using Expr predicate = Col("part") == "a";
            using Expr zero = Lit(0.0);
            using ExprHandle p = predicate.CloneHandle();
            IcebergUpdate.Update(t, target, p, [new MergeAssignment("x", zero.CloneHandle())]);
        });
        // Made on the stale table, the update would write row 3 again: the other writer's delete file conflicts.
        Assert.Equal(["1:a:0", "2:a:0", "4:b:-1"], Rows(table));
    }

    [Fact]
    public void A_merge_another_writer_deleted_rows_of_meanwhile_is_made_again_and_brings_no_row_back()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir, Racing);
        using DataFrame source = DataFrame.From<Row>([new(1, "a", 10), new(2, "a", 20), new(3, "a", 30)]);
        Stale(table, () => Iceberg.Delete(table, Col("id") == 3L), (t, target) =>
        {
            DataFrameHandle rows = source.Handle; // not consumed
            using var clause = new MergeClause(MergeClauseKind.MatchedUpdate, Lit(true).CloneHandle());
            IcebergMerge.Merge(t, target, rows, ["id"], [clause]);
        });
        Assert.Equal(["1:a:10", "2:a:20", "4:b:-1"], Rows(table));
    }

    private sealed record TextKey(string id, string part, double? x);

    [Fact]
    public void A_source_key_of_another_type_is_matched_in_the_tables_type()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir, new() { ["write.merge.mode"] = "merge-on-read" });
        // Text keys for the table's long ids: the files are chosen by the keys' range in the table's type.
        using DataFrame source = DataFrame.From<TextKey>([new("2", "a", 20), new("9", "c", 90)]);
        source.MergeIceberg(table, ["id"]).Execute();
        Assert.Equal(["1:a:1.5", "2:a:20", "3:a:7", "4:b:-1", "9:c:90"], Rows(table));
    }

    public static TheoryData<string, string> Refused => new()
    {
        { "unknown column", "{table} has no column 'zz' to set (its columns: id, part, x)." },
        { "update without assignments", "A merge clause updating target rows no source row matches names the columns it sets: there is no source row to take." },
        { "source read", "A merge clause of target rows no source row matches reads the source's column 'x': those rows have no source row; read the target's columns only." },
    };

    [Theory]
    [MemberData(nameof(Refused))]
    public void Clauses_Spark_refuses_are_refused_alike_for_Iceberg_and_Delta(string clause, string message)
    {
        using var dir = new TempDirectory("merge-refused-");
        string iceberg = Table(dir);
        string delta = Path.Combine(dir.Path, "delta");
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", 1.5)])) rows.WriteDelta(delta);
        using DataFrame source = DataFrame.From<Row>([new(2, "a", 20)]);

        Assert.Equal(message.Replace("{table}", $"The table at {iceberg}"),
            Assert.Throws<IcebergException>(() => OnIceberg(source.MergeIceberg(iceberg, ["id"])).Execute()).Message);
        Assert.Equal(message.Replace("{table}", "The table"),
            Assert.Throws<Kaminari.Seseragi.Lakehouse.Delta.DeltaException>(() => OnDelta(source.MergeDeltaOrdered(delta, ["id"])).Execute()).Message);

        IcebergMergeBuilder OnIceberg(IcebergMergeBuilder m) => clause switch
        {
            "unknown column" => m.WhenMatchedUpdate(set: s => s.Set("zz", Lit(1.0))),
            "update without assignments" => m.WhenNotMatchedBySourceUpdate(_ => { }),
            _ => m.WhenNotMatchedBySourceDelete(c => c.Source("x") > 1.0),
        };
        DeltaMergeBuilder OnDelta(DeltaMergeBuilder m) => clause switch
        {
            "unknown column" => m.WhenMatchedUpdate(set: s => s.Set("zz", Lit(1.0))),
            "update without assignments" => m.WhenNotMatchedBySourceUpdate(_ => { }),
            _ => m.WhenNotMatchedBySourceDelete(c => c.Source("x") > 1.0),
        };
    }

    private sealed record ShoutedKey(long ID, string part, double? x);

    private sealed record ShoutedX(long id, string part, double? X);

    [Fact]
    public void Names_match_exactly_and_a_refusal_names_the_column_in_another_case()
    {
        using var dir = new TempDirectory("iceberg-merge-");
        string table = Table(dir);
        using DataFrame shoutedKey = DataFrame.From<ShoutedKey>([new(2, "a", 20)]);
        using DataFrame shoutedX = DataFrame.From<ShoutedX>([new(2, "a", 20)]);

        // Names match exactly, as Iceberg's Java API matches them (Spark's SQL resolves them in any case first).
        Assert.Equal($"The merge key 'ID' is not a column of the table at {table}: its column 'id' differs only in case, and names match exactly; "
                     + "key the merge by 'id'.",
            Assert.Throws<IcebergException>(() => shoutedKey.MergeIceberg(table, ["ID"]).WhenMatchedUpdate(set: s => s.Set("x", Lit(1.0))).Execute()).Message);
        Assert.Equal("The merge key 'id' is not a column of the source: its column 'ID' differs only in case, and names match exactly; rename it to 'id'.",
            Assert.Throws<IcebergException>(() => shoutedKey.MergeIceberg(table, ["id"]).WhenMatchedUpdate(set: s => s.Set("x", Lit(1.0))).Execute()).Message);
        Assert.EndsWith(" The source has 'X' for 'x', which differ only in case: names match exactly; rename them to the table's.",
            Assert.Throws<IcebergException>(() => shoutedX.MergeIceberg(table, ["id"]).WhenMatchedUpdate().Execute()).Message);
        Assert.Equal($"The table at {table} has no column 'X' to set: its column 'x' differs only in case, and names match exactly; set 'x'.",
            Assert.Throws<IcebergException>(() => shoutedX.MergeIceberg(table, ["id"]).WhenMatchedUpdate(set: s => s.Set("X", Lit(1.0))).Execute()).Message);
        Assert.Equal(["1:a:1.5", "2:a:null", "3:a:7", "4:b:-1"], Rows(table));
    }
}
