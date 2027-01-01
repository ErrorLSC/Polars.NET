using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Delta merges with assignments (named SET of matched rows, INSERT of named columns), updates of target rows no source
/// row matches, and Delta's cardinality rule, through the public builder; as Spark with Delta does them (probed: Spark
/// twins in the integration tests).
/// </summary>
public class DeltaMergeClauseTests
{
    private sealed record Row(long id, string s, string part);

    private sealed record Change(long id, string s, string part, string op);

    private sealed record Key(long id, string s);

    private static void InTable(Action<string> body)
    {
        string path = Path.Combine(Path.GetTempPath(), $"delta_merge_clause_{Guid.NewGuid():N}");
        try
        {
            body(path);
        }
        finally
        {
            if (Directory.Exists(path)) Directory.Delete(path, true);
        }
    }

    /// <summary>A table of (1, a, p), (2, b, p), (3, c, p), (4, d, q), with its properties.</summary>
    private static void Table(string path, Dictionary<string, string> properties = null)
    {
        Delta.CreateTable(path, PolarsSchema.From<Row>(), properties: properties);
        using DataFrame rows = DataFrame.From<Row>([new(1, "a", "p"), new(2, "b", "p"), new(3, "c", "p"), new(4, "d", "q")]);
        rows.WriteDelta(path, mode: DeltaSaveMode.Append);
    }

    private static string[] Rows(string path)
    {
        using DataFrame read = DataFrame.ReadDelta(path).Sort("id");
        long[] ids = read["id"].ToArray<long>();
        string[] s = read["s"].ToArray<string>();
        string[] parts = read["part"].ToArray<string>();
        return [.. ids.Select((id, i) => $"{id}:{s[i]}:{parts[i]}")];
    }

    /// <summary>The last commit's commitInfo.</summary>
    private static JsonElement LastCommit(string path)
    {
        string last = Directory.GetFiles(Path.Combine(path, "_delta_log"), "*.json").Order(StringComparer.Ordinal).Last();
        foreach (string line in File.ReadLines(last))
        {
            using JsonDocument action = JsonDocument.Parse(line);
            if (action.RootElement.TryGetProperty("commitInfo", out JsonElement info)) return info.Clone();
        }
        throw new InvalidOperationException("no commitInfo");
    }

    private static long Metric(JsonElement commit, string name) => long.Parse(commit.GetProperty("operationMetrics").GetProperty(name).GetString()!);

    private static int Versions(string path) => Directory.GetFiles(Path.Combine(path, "_delta_log"), "*.json").Length;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Clauses_set_named_columns_and_update_target_rows_no_source_row_matches(bool deletionVectors)
    {
        InTable(path =>
        {
            Table(path, deletionVectors ? new() { ["delta.enableDeletionVectors"] = "true" } : null);
            using DataFrame source = DataFrame.From<Change>([new(2, "B", "p", "u"), new(3, "C", "p", "d"), new(9, "I", "q", "i"), new(10, "J", "r", "x")]);

            source.MergeDeltaOrdered(path, ["id"])
                .WhenMatchedDelete(m => m.Source("op") == "d")
                .WhenMatchedUpdate(set: s => s.Set("s", m => ConcatString("", false, m.Target("s"), m.Source("s"))))
                .WhenNotMatchedInsert(m => m.Source("op") == "i", s => s.Set("id", m => m.Source("id")).Set("part", m => m.Source("part")))
                .WhenNotMatchedBySourceUpdate(s => s.Set("s", Lit("Z")), m => m.Target("part") == "q")
                .Execute();

            // As Spark: 2 updated by its SET, 3 deleted, 9 inserted with s left out (null), 10 not inserted, 4 (no source
            // row, part q) set to Z, 1 kept.
            Assert.Equal(["1:a:p", "2:bB:p", "4:Z:q", "9::q"], Rows(path));
            JsonElement commit = LastCommit(path);
            Assert.Equal((1L, 1L, 1L, 0L, 1L), (Metric(commit, "numTargetRowsMatchedUpdated"), Metric(commit, "numTargetRowsMatchedDeleted"),
                Metric(commit, "numTargetRowsNotMatchedBySourceUpdated"), Metric(commit, "numTargetRowsNotMatchedBySourceDeleted"), Metric(commit, "numTargetRowsInserted")));
            Assert.Equal((2L, 1L), (Metric(commit, "numTargetRowsUpdated"), Metric(commit, "numTargetRowsDeleted")));
            // The clauses as Spark records them, each with its action, and a predicate where it has a condition.
            string[] Actions(string clauses)
            {
                using JsonDocument recorded = JsonDocument.Parse(commit.GetProperty("operationParameters").GetProperty(clauses).GetString()!);
                return [.. recorded.RootElement.EnumerateArray().Select(static c => c.GetProperty("actionType").GetString() + (c.TryGetProperty("predicate", out _) ? " where" : ""))];
            }
            Assert.Equal(["delete where", "update"], Actions("matchedPredicates"));
            Assert.Equal(["insert where"], Actions("notMatchedPredicates"));
            Assert.Equal(["update where"], Actions("notMatchedBySourcePredicates"));
        });
    }

    private sealed record TextKey(string id, string s, string part);

    [Fact]
    public void A_source_key_of_another_type_is_matched_in_the_tables_type()
    {
        InTable(path =>
        {
            Table(path);
            // Text keys for the table's long ids: the files are chosen by the keys' range in the table's type.
            using DataFrame source = DataFrame.From<TextKey>([new("2", "B", "p"), new("9", "I", "q")]);
            source.MergeDeltaOrdered(path, ["id"]).Execute();
            Assert.Equal(["1:a:p", "2:B:p", "3:c:p", "4:d:q", "9:I:q"], Rows(path));
        });
    }

    [Fact]
    public void Whole_rows_pass_over_source_columns_the_table_lacks_unless_the_schema_may_evolve()
    {
        InTable(path =>
        {
            Table(path);
            using (DataFrame source = DataFrame.From<Change>([new(2, "B", "p", "u"), new(9, "I", "q", "i")]))
                source.MergeDeltaOrdered(path, ["id"]).Execute();
            Assert.Equal(["1:a:p", "2:B:p", "3:c:p", "4:d:q", "9:I:q"], Rows(path));
            using (DataFrame read = DataFrame.ReadDelta(path)) Assert.Equal(["id", "s", "part"], read.Columns);

            using (DataFrame source = DataFrame.From<Change>([new(3, "C", "p", "u")]))
                source.MergeDeltaOrdered(path, ["id"], canEvolve: true).Execute();
            using DataFrame evolved = DataFrame.ReadDelta(path).Sort("id");
            Assert.Equal(["id", "s", "part", "op"], evolved.Columns);
            Assert.Equal([null, null, "u", null, null], evolved["op"].ToArray<string>());
        });
    }

    [Fact]
    public void Clauses_Delta_refuses_are_refused_before_any_commit()
    {
        InTable(path =>
        {
            Table(path);
            int versions = Versions(path);
            using DataFrame source = DataFrame.From<Change>([new(2, "B", "p", "u")]);
            var bySource = Assert.Throws<DeltaException>(() =>
                source.MergeDeltaOrdered(path, ["id"]).WhenNotMatchedBySourceUpdate(s => s.Set("s", m => m.Source("s"))).Execute());
            Assert.Contains("source's column 's'", bySource.Message);
            var unknown = Assert.Throws<DeltaException>(() => source.MergeDeltaOrdered(path, ["id"]).WhenMatchedUpdate(set: s => s.Set("nope", Lit(1))).Execute());
            Assert.Contains("no column 'nope'", unknown.Message);
            Assert.Equal(versions, Versions(path));
        });
    }

    /// <summary>A merge of a source matching target row 2 twice (and holding 11), by its clauses.</summary>
    public static TheoryData<string, string> Cardinality => new()
    {
        { "update whose condition takes neither", null },
        { "unconditional delete", "1:a:p 3:c:p 4:d:q" },
        { "conditional delete", null },
        { "two deletes", null },
        { "update of rows no source row matches", null },
        { "unconditional delete and insert", "1:a:p 3:c:p 4:d:q 11:z:p" },
        { "unconditional delete and delete of rows no source row matches", "1:a:p 3:c:p" },
        { "insert only", "1:a:p 2:b:p 3:c:p 4:d:q 11:z:p" },
    };

    [Theory]
    [MemberData(nameof(Cardinality))]
    public void A_target_row_two_source_rows_match_fails_the_merge_as_in_Delta(string clauses, string expected)
    {
        InTable(path =>
        {
            Table(path, new() { ["delta.enableChangeDataFeed"] = "true" });
            int versions = Versions(path);
            using DataFrame source = DataFrame.From<Row>([new(2, "x", "p"), new(2, "y", "p"), new(11, "z", "p")]);
            DeltaMergeBuilder merge = source.MergeDeltaOrdered(path, ["id"]);
            merge = clauses switch
            {
                "update whose condition takes neither" => merge.WhenMatchedUpdate(m => m.Source("s") == "never"),
                "unconditional delete" => merge.WhenMatchedDelete(),
                "conditional delete" => merge.WhenMatchedDelete(m => m.Source("s") == "x"),
                "two deletes" => merge.WhenMatchedDelete(m => m.Source("s") == "q").WhenMatchedDelete(),
                "update of rows no source row matches" => merge.WhenNotMatchedBySourceUpdate(s => s.Set("s", Lit("Z"))),
                "unconditional delete and insert" => merge.WhenMatchedDelete().WhenNotMatchedInsert(),
                "unconditional delete and delete of rows no source row matches" => merge.WhenMatchedDelete().WhenNotMatchedBySourceDelete(Col("id") == 4),
                _ => merge.WhenNotMatchedInsert(),
            };
            if (expected is null)
            {
                string message = Assert.Throws<DeltaException>(() => merge.Execute()).Message;
                Assert.Contains("matched a target row (id=2) with 2 source rows, more than one source row", message);
                Assert.Equal(versions, Versions(path));
                return;
            }
            merge.Execute();
            Assert.Equal(expected, string.Join(" ", Rows(path)));
            if (clauses.StartsWith("unconditional delete", StringComparison.Ordinal))
            {
                // Row 2 deleted once: counted once, one change.
                Assert.Equal(1L, Metric(LastCommit(path), "numTargetRowsMatchedDeleted"));
                long version = Versions(path) - 1;
                using DataFrame changes = Delta.ReadChangeDataFeed(path, version, version).Filter(Col("_change_type") == "delete" & Col("id") == 2L).Collect();
                Assert.Equal(1, changes.Height);
            }
        });
    }

    [Fact]
    public void Defaults_fill_and_generated_columns_follow_the_columns_a_clause_gives()
    {
        InTable(path =>
        {
            Delta.CreateTable(path, new PolarsSchema().Add("id", DataType.Int64).Add("s", DataType.String).Add("g", DataType.Int64),
                generatedColumns: [new DeltaGeneratedColumn("g", "id * 10")], columnDefaults: [new DeltaColumnDefault("s", "'dflt'")]);
            using (DataFrame rows = DataFrame.From<Key>([new(1, "a"), new(2, "b")])) rows.WriteDelta(path, mode: DeltaSaveMode.Append);

            // Insert of named columns: s takes its default, g is computed. Update of 1's id: g follows it. 2 untouched.
            using (DataFrame source = DataFrame.From<Key>([new(1, "A"), new(5, "E")]))
                source.MergeDeltaOrdered(path, ["id"])
                    .WhenMatchedUpdate(set: s => s.Set("id", m => m.Source("id") + 100))
                    .WhenNotMatchedInsert(set: s => s.Set("id", m => m.Source("id")))
                    .Execute();
            using (DataFrame read = DataFrame.ReadDelta(path).Sort("id"))
            {
                Assert.Equal([2L, 5L, 101L], read["id"].ToArray<long>());
                Assert.Equal(["b", "dflt", "a"], read["s"].ToArray<string>());
                Assert.Equal([20L, 50L, 1010L], read["g"].ToArray<long>());
            }

            // Rows no source row matches: their id set, g recomputed.
            using (DataFrame source = DataFrame.From<Key>([new(5, "E")]))
                source.MergeDeltaOrdered(path, ["id"]).WhenNotMatchedBySourceUpdate(s => s.Set("id", m => m.Target("id") + 1)).Execute();
            using (DataFrame read = DataFrame.ReadDelta(path).Sort("id"))
                Assert.Equal([30L, 50L, 1020L], read["g"].ToArray<long>());

            // One clause sets g, another does not: the other's rows compute it.
            using (DataFrame source = DataFrame.From<Key>([new(5, "E"), new(7, "G")]))
                source.MergeDeltaOrdered(path, ["id"])
                    .WhenMatchedUpdate(set: s => s.Set("g", m => m.Target("id") * 10))
                    .WhenNotMatchedInsert(set: s => s.Set("id", m => m.Source("id")).Set("s", m => m.Source("s")))
                    .Execute();
            using (DataFrame read = DataFrame.ReadDelta(path).Sort("id"))
                Assert.Equal([30L, 50L, 70L, 1020L], read["g"].ToArray<long>());

            // A generated column set: checked (its own value passes, another fails and commits nothing).
            int versions = Versions(path);
            using (DataFrame source = DataFrame.From<Key>([new(5, "E")]))
            {
                source.MergeDeltaOrdered(path, ["id"]).WhenMatchedUpdate(set: s => s.Set("g", m => m.Target("id") * 10)).Execute();
                Assert.Equal(versions + 1, Versions(path));
                Assert.ThrowsAny<DeltaException>(() => source.MergeDeltaOrdered(path, ["id"]).WhenMatchedUpdate(set: s => s.Set("g", Lit(1L))).Execute());
                Assert.Equal(versions + 1, Versions(path));
            }
        });
    }

    [Fact]
    public void Target_rows_no_source_row_matches_are_taken_from_every_file_not_only_those_of_the_source_keys()
    {
        InTable(path =>
        {
            Table(path);
            using (DataFrame far = DataFrame.From<Row>([new(100, "x", "p"), new(101, "y", "q")])) far.WriteDelta(path, mode: DeltaSaveMode.Append);
            using DataFrame source = DataFrame.From<Row>([new(2, "B", "p")]);
            source.MergeDeltaOrdered(path, ["id"])
                .WhenMatchedUpdate()
                .WhenNotMatchedBySourceUpdate(s => s.Set("s", Lit("Z")), m => m.Target("id") >= 100L)
                .Execute();
            Assert.Equal(["1:a:p", "2:B:p", "3:c:p", "4:d:q", "100:Z:p", "101:Z:q"], Rows(path));
        });
    }

    [Fact]
    public void Identity_columns_left_out_of_an_insert_are_generated_and_set_ones_refused()
    {
        InTable(path =>
        {
            Delta.CreateTable(path, new PolarsSchema().Add("id", DataType.Int64).Add("k", DataType.Int64).Add("s", DataType.String),
                identityColumns: [new DeltaIdentityColumn("id", Start: 100, Step: 10)]);
            using DataFrame source = DataFrame.FromColumns(new { k = new[] { 1L, 2L }, s = new[] { "a", "b" } });
            source.MergeDeltaOrdered(path, ["k"]).WhenNotMatchedInsert(set: s => s.Set("k", m => m.Source("k")).Set("s", m => m.Source("s"))).Execute();
            // Which inserted row takes which value is not defined (in Spark neither).
            using (DataFrame read = DataFrame.ReadDelta(path).Sort("id"))
                Assert.Equal([100L, 110L], read["id"].ToArray<long>());

            Assert.Contains("UPDATE on IDENTITY column id", Assert.Throws<DeltaException>(() =>
                source.MergeDeltaOrdered(path, ["k"]).WhenMatchedUpdate(set: s => s.Set("id", Lit(7L))).Execute()).Message);
            Assert.Contains("UPDATE on IDENTITY column id", Assert.Throws<DeltaException>(() =>
                source.MergeDeltaOrdered(path, ["k"]).WhenNotMatchedBySourceUpdate(s => s.Set("id", Lit(7L))).Execute()).Message);
            Assert.Contains("GENERATED ALWAYS AS IDENTITY", Assert.Throws<DeltaException>(() =>
                source.MergeDeltaOrdered(path, ["k"]).WhenNotMatchedInsert(set: s => s.Set("id", Lit(7L)).Set("k", m => m.Source("k"))).Execute()).Message);
        });
    }

    private sealed record KeyedText(long k, string s, string t);

    private sealed record KeyedOnly(long k, string s);

    [Fact]
    public void Without_evolution_whole_rows_need_every_column_of_the_table_but_identity_and_generated_ones()
    {
        // As Spark's UPDATE SET * / INSERT * (DELTA_MERGE_UNRESOLVED_EXPRESSION), but identity and generated columns, whose values
        // the table gives, are not looked for (Spark asks for them too, so its merges of whole rows into such tables need evolution).
        InTable(path =>
        {
            Delta.CreateTable(path, new PolarsSchema().Add("id", DataType.Int64).Add("k", DataType.Int64).Add("s", DataType.String).Add("g", DataType.Int64)
                    .Add("t", DataType.String),
                identityColumns: [new DeltaIdentityColumn("id", Start: 100, Step: 10)], generatedColumns: [new DeltaGeneratedColumn("g", "k * 10")]);
            using (DataFrame source = DataFrame.From<KeyedText>([new(1, "a", "x"), new(2, "b", "y")])) source.MergeDeltaOrdered(path, ["k"]).Execute();
            using (DataFrame read = DataFrame.ReadDelta(path).Sort("k"))
            {
                Assert.Equal([100L, 110L], read["id"].ToArray<long>().Order());
                Assert.Equal([10L, 20L], read["g"].ToArray<long>());
            }

            using DataFrame lacking = DataFrame.From<KeyedOnly>([new(1, "A")]);
            Assert.Equal("The merge's source lacks the table's column 't', which a clause of whole rows (an update or insert without assignments) takes from "
                         + "the source, as Spark's UPDATE SET * and INSERT * do: give it, name the columns the clause sets, or merge with canEvolve, which keeps an "
                         + "updated row's value and writes an inserted row's default (or null).",
                Assert.Throws<DeltaException>(() => lacking.MergeDeltaOrdered(path, ["k"]).Execute()).Message);
        });
    }

    [Fact]
    public void An_update_of_rows_no_source_row_matches_records_their_changes_and_keeps_their_row_ids()
    {
        InTable(path =>
        {
            Table(path, new() { ["delta.enableChangeDataFeed"] = "true", [DeltaTableProperties.EnableRowTracking] = "true" });
            Dictionary<string, long> before;
            using (DataFrame read = DataFrame.ReadDelta(path, rowIdColumn: "row_id"))
                before = read["s"].ToArray<string>().Zip(read["row_id"].ToArray<long>()).ToDictionary(p => p.First, p => p.Second);

            using (DataFrame source = DataFrame.From<Row>([new(2, "B", "p")]))
                source.MergeDeltaOrdered(path, ["id"]).WhenNotMatchedBySourceUpdate(s => s.Set("s", Lit("Z")), m => m.Target("id") == 4L).Execute();

            Assert.Equal(["1:a:p", "2:b:p", "3:c:p", "4:Z:q"], Rows(path));
            using (DataFrame read = DataFrame.ReadDelta(path, rowIdColumn: "row_id").Filter(Col("id") == 4L))
                Assert.Equal(before["d"], read["row_id"].ToArray<long>()[0]);
            long version = Versions(path) - 1;
            using DataFrame changes = Delta.ReadChangeDataFeed(path, version, version).Sort("_change_type").Collect();
            Assert.Equal(["update_postimage", "update_preimage"], changes["_change_type"].ToArray<string>());
            Assert.Equal(["Z", "d"], changes["s"].ToArray<string>());
        });
    }

    // ---- Names in any case (Spark: spark.sql.caseSensitive=false; probed with Spark 4.2 / Delta 4.4) ----

    private sealed record Item(long id, Part v);
    private sealed record Part(int a, string b);
    private sealed record ShoutedItem(long ID, ShoutedPart V);
    private sealed record ShoutedPart(int A, string B);
    private sealed record Grown(long ID, GrownPart V, int NewCol);
    private sealed record GrownPart(int A, string B, string C);
    private sealed record GrownItem(long id, GrownItemPart v, int? NewCol);
    private sealed record GrownItemPart(int a, string b, string C);
    private sealed record Upper(long ID, string S, string OP, int NewCol);
    private sealed record FieldsOnly(long id, ShoutedPart v);
    private sealed record Bag(long id, Part[] parts);
    private sealed record ShoutedBag(long id, ShoutedPart[] parts);
    private sealed record Shelf(long id, Dictionary<string, Part> m);
    private sealed record ShoutedShelf(long id, Dictionary<string, ShoutedPart> m);
    private sealed record SourceTwins(long id, long ID, string s);

    private static List<T> Items<T>(string path)
    {
        using DataFrame read = DataFrame.ReadDelta(path).Sort("id");
        return [.. read.AsEnumerable<T>()];
    }

    private static StructType Schema(string path) => Snapshot.Load(new LocalFileSystem(path)).Schema;

    [Fact]
    public void Source_columns_and_struct_fields_match_the_tables_in_any_case()
    {
        InTable(path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Item>());
            using (DataFrame rows = DataFrame.From<Item>([new(1, new(1, "p")), new(2, new(2, "q"))]))
                rows.WriteDelta(path, mode: DeltaSaveMode.Append);

            // Whole rows: the source's names take the table's spelling at any depth, the key's too.
            using (DataFrame source = DataFrame.From<ShoutedItem>([new(2, new(22, "Q2")), new(3, new(3, "r")), new(4, null)]))
                source.MergeDeltaOrdered(path, ["ID"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
            Assert.Equal(["id", "v"], Schema(path).Fields.Select(f => f.Name));
            Assert.Equal([new Item(1, new(1, "p")), new Item(2, new(22, "Q2")), new Item(3, new(3, "r")), new Item(4, null)], Items<Item>(path));
            // Only struct fields in another case.
            using (DataFrame source = DataFrame.From<FieldsOnly>([new(1, new(11, "P1"))]))
                source.MergeDeltaOrdered(path, ["id"]).WhenMatchedUpdate().Execute();
            Assert.Equal(new Item(1, new(11, "P1")), Items<Item>(path)[0]);

            // With evolution: a new column and a new struct field keep the source's spelling; the others are not added twice.
            using (DataFrame source = DataFrame.From<Grown>([new(2, new(23, "Q3", "n"), 7)]))
                source.MergeDeltaOrdered(path, ["ID"], canEvolve: true).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
            Assert.Equal(["id", "v", "NewCol"], Schema(path).Fields.Select(f => f.Name));
            Assert.Equal(["a", "b", "C"], ((StructType)Schema(path).Field("v").Type).Fields.Select(f => f.Name));
            Assert.Equal(
                [new GrownItem(1, new(11, "P1", null), null), new GrownItem(2, new(23, "Q3", "n"), 7), new GrownItem(3, new(3, "r", null), null),
                    new GrownItem(4, null, null)],
                Items<GrownItem>(path));
        });
    }

    [Fact]
    public void Struct_fields_inside_lists_match_the_tables_in_any_case()
    {
        InTable(path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Bag>());
            using (DataFrame rows = DataFrame.From<Bag>([new(1, [new(1, "p")])]))
                rows.WriteDelta(path, mode: DeltaSaveMode.Append);
            using (DataFrame source = DataFrame.From<ShoutedBag>([new(1, [new(2, "q"), new(3, "r")]), new(2, [])]))
                source.MergeDeltaOrdered(path, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
            List<Bag> bags = Items<Bag>(path);
            Assert.Equal([new Part(2, "q"), new Part(3, "r")], bags[0].parts);
            Assert.Empty(bags[1].parts);
        });
    }

    [Fact]
    public void Struct_fields_inside_maps_match_the_tables_in_any_case()
    {
        InTable(path =>
        {
            Delta.CreateTable(path, PolarsSchema.From<Shelf>());
            using (DataFrame rows = DataFrame.From<Shelf>([new(1, new() { ["x"] = new(1, "p") }), new(3, new() { ["z"] = new(9, "z") })]))
                rows.WriteDelta(path, mode: DeltaSaveMode.Append);
            // The map is rebuilt through its entries with the table's field names; an empty map and a null one stay so.
            using (DataFrame source = DataFrame.From<ShoutedShelf>([new(1, new() { ["x"] = new(2, "q"), ["y"] = new(3, "r") }), new(2, new()), new(3, null)]))
                source.MergeDeltaOrdered(path, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
            var map = (MapType)Schema(path).Field("m").Type;
            Assert.Equal(["a", "b"], ((StructType)map.ValueType).Fields.Select(f => f.Name));
            List<Shelf> shelves = Items<Shelf>(path);
            Assert.Equal([("x", new Part(2, "q")), ("y", new Part(3, "r"))], shelves[0].m.OrderBy(e => e.Key, StringComparer.Ordinal).Select(e => (e.Key, e.Value)));
            Assert.Empty(shelves[1].m);
            Assert.Null(shelves[2].m);
        });
    }

    [Fact]
    public void Keys_assignments_and_conditions_name_columns_in_any_case()
    {
        InTable(path =>
        {
            Table(path);
            // Conditions and values read either spelling, of the source or the target; an assignment sets the table's
            // column of that name, or (with evolution) adds the source's column in the source's spelling.
            using (DataFrame source = DataFrame.From<Upper>([new(2, "B", "u", 5), new(3, "C", "x", 6), new(9, "I", "i", 9)]))
            {
                source.MergeDeltaOrdered(path, ["Id"], canEvolve: true)
                    .WhenMatchedUpdate(m => (m.Source("op") == "u") & (m.Target("PART") == "p"),
                        s => s.Set("S", m => ConcatString("", false, m.Source("S"), m.Source("s"), m.Target("S"))).Set("newcol", m => m.Source("NewCol")))
                    .WhenNotMatchedInsert(m => m.Source("OP") == "i", s => s.Set("ID", m => m.Source("id")).Set("Part", Lit("z")))
                    .Execute();
            }
            Assert.Equal(["id", "s", "part", "NewCol"], Schema(path).Fields.Select(f => f.Name));
            Assert.Equal(["1:a:p", "2:BBb:p", "3:c:p", "4:d:q", "9::z"], Rows(path));
            using DataFrame updated = DataFrame.ReadDelta(path).Filter(Col("id") == 2L);
            Assert.Equal([5], updated["NewCol"].ToArray<int>());
        });
    }

    [Fact]
    public void A_source_with_columns_that_differ_only_in_case_is_refused()
    {
        InTable(path =>
        {
            Table(path);
            using DataFrame source = DataFrame.From<SourceTwins>([new(2, 2, "B")]);
            Assert.Equal("The merge's source has the columns 'id' and 'ID', which differ only in case: Delta matches column names without regard to "
                         + "case; rename one of them.",
                Assert.Throws<DeltaException>(() => source.MergeDeltaOrdered(path, ["id"]).Execute()).Message);
            Assert.Equal(["1:a:p", "2:b:p", "3:c:p", "4:d:q"], Rows(path));
        });
    }
}
