using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Delta;
using Polars.CSharp;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests;

/// <summary>
/// Delta merges with assignments, updates of target rows no source row matches, and Delta's cardinality rule, twinned
/// with Spark: Spark merges one of two equal tables by SQL, we merge the other through the public builder; the rows
/// (read by Spark), the change feed, the commit's row counts and its clauses' actions must be the same.
/// </summary>
public class SparkMergeClauseTests
{
    private sealed record Change(long id, string s, string part, string op);

    private sealed record Row(long id, string s, string part);

    private static void InRoot(Action<string> body)
    {
        string root = Path.Combine(Path.GetTempPath(), $"seseragi_merge_clause_{Guid.NewGuid():N}");
        try
        {
            body(root);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, true);
        }
    }

    /// <summary>Two tables (spark, ours) made by the same Spark statements, {table} standing for each.</summary>
    private static (string Spark, string Ours) Twins(string root, params string[] statements)
    {
        string spark = Path.Combine(root, "spark"), ours = Path.Combine(root, "ours");
        foreach (string table in (string[])[spark, ours])
            foreach (string statement in statements) LocalSpark.Run("sql", table, statement);
        return (spark, ours);
    }

    private static string Rows(string table) => LocalSpark.Run("read", table)[0].RootElement.GetProperty("rows").GetRawText();

    private static string Changes(string table) =>
        LocalSpark.Run("read_changes", table)[1].RootElement.GetProperty("rows").GetRawText();

    private static int Versions(string table) => Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json").Length;

    private static readonly string[] Counts =
    [
        "numSourceRows", "numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted", "numTargetRowsMatchedUpdated",
        "numTargetRowsMatchedDeleted", "numTargetRowsNotMatchedBySourceUpdated", "numTargetRowsNotMatchedBySourceDeleted",
    ];

    /// <summary>The last commit's row counts and its clauses' actions (Spark's predicates are its own text).</summary>
    private static string Commit(string table)
    {
        string last = Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json").Order(StringComparer.Ordinal).Last();
        foreach (string line in File.ReadLines(last))
        {
            using JsonDocument action = JsonDocument.Parse(line);
            if (!action.RootElement.TryGetProperty("commitInfo", out JsonElement info)) continue;
            JsonElement metrics = info.GetProperty("operationMetrics"), parameters = info.GetProperty("operationParameters");
            IEnumerable<string> counts = Counts.Select(k => $"{k}={metrics.GetProperty(k).GetString()}");
            IEnumerable<string> actions = ((string[])["matchedPredicates", "notMatchedPredicates", "notMatchedBySourcePredicates"]).Select(k =>
            {
                using JsonDocument clauses = JsonDocument.Parse(parameters.GetProperty(k).GetString()!);
                return $"{k}=[{string.Join(",", clauses.RootElement.EnumerateArray().Select(c => c.GetProperty("actionType").GetString()))}]";
            });
            return $"{info.GetProperty("operation").GetString()} {string.Join(" ", counts)} {string.Join(" ", actions)}";
        }
        throw new InvalidOperationException($"No commitInfo in {last}");
    }

    private static void Same(string what, string spark, string ours, bool changes = false)
    {
        Assert.True(Rows(spark) == Rows(ours), $"{what}: rows\n spark {Rows(spark)}\n ours  {Rows(ours)}");
        Assert.Equal(Commit(spark), Commit(ours));
        if (changes) Assert.True(Changes(spark) == Changes(ours), $"{what}: changes\n spark {Changes(spark)}\n ours  {Changes(ours)}");
    }

    [SparkTheory]
    [Trait("DeltaKernel", "Spark")]
    [InlineData("")]
    [InlineData(", 'delta.enableDeletionVectors'='true'")]
    [InlineData(", 'delta.enableChangeDataFeed'='true'")]
    public void Clauses_with_assignments_commit_what_Spark_commits(string properties)
    {
        InRoot(root =>
        {
            (string spark, string ours) = Twins(root,
                $"CREATE TABLE {{table}} (id BIGINT, s STRING DEFAULT 'dflt', part STRING) USING delta TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported'{properties})",
                "INSERT INTO {table} (id, s, part) VALUES (1, 'a', 'p'), (2, 'b', 'p'), (3, 'c', 'p'), (4, 'd', 'q'), (5, 'e', 'p')");
            Change[] changes = [new(2, "B", "p", "u"), new(3, "C", "p", "d"), new(9, "I", "q", "i"), new(10, "J", "r", "x")];
            string values = string.Join(", ", changes.Select(c => $"({c.id}L, '{c.s}', '{c.part}', '{c.op}')"));

            // Every clause: a matched delete, a matched update of one column from both sides, an insert of named columns
            // (s takes its default), and the rows no source row matches updated in one partition and deleted by id.
            LocalSpark.Run("sql", spark, $$"""
                MERGE INTO {table} t USING (SELECT * FROM VALUES {{values}} AS v(id, s, part, op)) s ON t.id = s.id
                WHEN MATCHED AND s.op = 'd' THEN DELETE
                WHEN MATCHED THEN UPDATE SET s = concat(t.s, s.s)
                WHEN NOT MATCHED AND s.op = 'i' THEN INSERT (id, part) VALUES (s.id, s.part)
                WHEN NOT MATCHED BY SOURCE AND t.part = 'q' THEN UPDATE SET s = 'Z'
                WHEN NOT MATCHED BY SOURCE AND t.id = 1 THEN DELETE
                """);
            using (DataFrame source = DataFrame.From<Change>(changes))
                source.MergeDeltaOrdered(ours, ["id"])
                    .WhenMatchedDelete(m => m.Source("op") == "d")
                    .WhenMatchedUpdate(set: s => s.Set("s", m => ConcatString("", false, m.Target("s"), m.Source("s"))))
                    .WhenNotMatchedInsert(m => m.Source("op") == "i", s => s.Set("id", m => m.Source("id")).Set("part", m => m.Source("part")))
                    .WhenNotMatchedBySourceUpdate(s => s.Set("s", Lit("Z")), m => m.Target("part") == "q")
                    .WhenNotMatchedBySourceDelete(m => m.Target("id") == 1L)
                    .Execute();
            Same("every clause", spark, ours, properties.Contains("ChangeDataFeed"));

            // An upsert of whole rows from a source with a column the table lacks: passed over.
            Change[] wider = [new(5, "E5", "q", "x"), new(11, "N11", "p", "y")];
            string widerValues = string.Join(", ", wider.Select(c => $"({c.id}L, '{c.s}', '{c.part}', '{c.op}')"));
            LocalSpark.Run("sql", spark, $"MERGE INTO {{table}} t USING (SELECT * FROM VALUES {widerValues} AS v(id, s, part, op)) s ON t.id = s.id "
                                         + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");
            using (DataFrame source = DataFrame.From<Change>(wider)) source.MergeDeltaOrdered(ours, ["id"]).Execute();
            Same("an upsert with a column the table lacks", spark, ours, properties.Contains("ChangeDataFeed"));
        });
    }

    private sealed record OnlyA(int a);

    private sealed record SourceA(long id, OnlyA st);

    private sealed record WithC(int a, string c);

    private sealed record SourceC(long id, WithC st);

    private sealed record Reordered(string b, int a);

    private sealed record SourceReordered(long id, Reordered st);

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Source_structs_of_other_fields_merge_as_Spark_merges_them()
    {
        InRoot(root =>
        {
            (string spark, string ours) = Twins(root,
                "CREATE TABLE {table} (id BIGINT, st STRUCT<a: INT, b: STRING>) USING delta",
                "INSERT INTO {table} VALUES (1, named_struct('a', 1, 'b', 'x')), (5, named_struct('a', 5, 'b', 'y'))");
            const string Upsert = "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *";

            // Without evolution a source struct lacking a field is refused by both.
            Assert.Contains("DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION", Assert.ThrowsAny<Exception>(() => LocalSpark.Run("sql", spark,
                $"MERGE INTO {{table}} t USING (SELECT 1L AS id, named_struct('a', 10) AS st) s {Upsert}")).Message);
            using (DataFrame source = DataFrame.From<SourceA>([new(1, new(10))]))
                Assert.Contains("lacks the struct field 'st.b'", Assert.Throws<DeltaException>(() => source.MergeDeltaOrdered(ours, ["id"]).Execute()).Message);

            // Its fields in another order: taken by name.
            LocalSpark.Run("sql", spark, $"MERGE INTO {{table}} t USING (SELECT 5L AS id, named_struct('b', 'z', 'a', 50) AS st) s {Upsert}");
            using (DataFrame source = DataFrame.From<SourceReordered>([new(5, new("z", 50))])) source.MergeDeltaOrdered(ours, ["id"]).Execute();
            Same("struct fields in another order", spark, ours);

            // With evolution: an updated row keeps its value of the field the source lacks, an inserted one has null; a field
            // the source adds is added.
            LocalSpark.Run("sql", spark, "MERGE WITH SCHEMA EVOLUTION INTO {table} t USING (SELECT * FROM VALUES (1L, named_struct('a', 10)), "
                                         + $"(2L, named_struct('a', 20)) AS v(id, st)) s {Upsert}");
            using (DataFrame source = DataFrame.From<SourceA>([new(1, new(10)), new(2, new(20))]))
                source.MergeDeltaOrdered(ours, ["id"], canEvolve: true).Execute();
            Same("evolution: a field lacking", spark, ours);
            LocalSpark.Run("sql", spark, "MERGE WITH SCHEMA EVOLUTION INTO {table} t USING (SELECT * FROM VALUES (1L, named_struct('a', 11, 'c', 'c1')), "
                                         + $"(3L, named_struct('a', 30, 'c', 'c3')) AS v(id, st)) s {Upsert}");
            using (DataFrame source = DataFrame.From<SourceC>([new(1, new(11, "c1")), new(3, new(30, "c3"))]))
                source.MergeDeltaOrdered(ours, ["id"], canEvolve: true).Execute();
            Same("evolution: a field added, one lacking", spark, ours);
        });
    }

    private sealed record ElementP(int p);

    private sealed record ElementQP(int q, int p);

    private sealed record ElementPQR(int p, int q, int r);

    private sealed record SourceCollectionsP(long id, List<ElementP> l, Dictionary<string, ElementP> m);

    private sealed record SourceCollectionsQP(long id, List<ElementQP?>? l, Dictionary<string, ElementQP?> m);

    private sealed record SourceCollectionsPQR(long id, List<ElementPQR> l, Dictionary<string, ElementPQR> m);

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Source_structs_inside_arrays_and_maps_merge_as_Spark_merges_them()
    {
        InRoot(root =>
        {
            (string spark, string ours) = Twins(root,
                "CREATE TABLE {table} (id BIGINT, l ARRAY<STRUCT<p: INT, q: INT>>, m MAP<STRING, STRUCT<p: INT, q: INT>>) USING delta",
                "INSERT INTO {table} VALUES (1, array(named_struct('p', 1, 'q', 2)), map('k', named_struct('p', 1, 'q', 2))), "
                + "(5, array(named_struct('p', 5, 'q', 6)), map('k', named_struct('p', 5, 'q', 6)))");
            const string Upsert = "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *";

            // Without evolution elements lacking a field are refused by both.
            Assert.Contains("DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION", Assert.ThrowsAny<Exception>(() => LocalSpark.Run("sql", spark,
                $"MERGE INTO {{table}} t USING (SELECT 1L AS id, array(named_struct('p', 10)) AS l, map('k', named_struct('p', 10)) AS m) s {Upsert}")).Message);
            using (DataFrame source = DataFrame.From<SourceCollectionsP>([new(1, [new(10)], new() { ["k"] = new(10) })]))
                Assert.Contains("lacks the struct field 'l[].q'", Assert.Throws<DeltaException>(() => source.MergeDeltaOrdered(ours, ["id"]).Execute()).Message);

            // Their fields in another order: taken by name (null elements, lists and map values kept).
            LocalSpark.Run("sql", spark, "MERGE INTO {table} t USING (SELECT * FROM VALUES (5L, array(named_struct('q', 60, 'p', 50), null), "
                                         + "map('k', named_struct('q', 60, 'p', 50), 'j', null)), (6L, null, map('k', named_struct('q', 80, 'p', 70))) "
                                         + $"AS v(id, l, m)) s {Upsert}");
            using (DataFrame source = DataFrame.From<SourceCollectionsQP>(
                       [new(5, [new(60, 50), null], new() { ["k"] = new(60, 50), ["j"] = null }), new(6, null, new() { ["k"] = new(80, 70) })]))
                source.MergeDeltaOrdered(ours, ["id"]).Execute();
            Same("struct fields in another order inside arrays and maps", spark, ours);

            // With evolution: a field the elements lack is null, in updated rows too; one they add is added (null in the others).
            LocalSpark.Run("sql", spark, "MERGE WITH SCHEMA EVOLUTION INTO {table} t USING (SELECT * FROM VALUES (1L, array(named_struct('p', 10)), "
                                         + "map('k', named_struct('p', 10))), (2L, array(named_struct('p', 20)), map('k', named_struct('p', 20))) "
                                         + $"AS v(id, l, m)) s {Upsert}");
            using (DataFrame source = DataFrame.From<SourceCollectionsP>([new(1, [new(10)], new() { ["k"] = new(10) }), new(2, [new(20)], new() { ["k"] = new(20) })]))
                source.MergeDeltaOrdered(ours, ["id"], canEvolve: true).Execute();
            Same("evolution: a field the elements lack", spark, ours);
            LocalSpark.Run("sql", spark, "MERGE WITH SCHEMA EVOLUTION INTO {table} t USING (SELECT * FROM VALUES (2L, array(named_struct('p', 21, 'q', 22, 'r', 23)), "
                                         + "map('k', named_struct('p', 21, 'q', 22, 'r', 23))), (3L, array(named_struct('p', 30, 'q', 31, 'r', 32)), "
                                         + $"map('k', named_struct('p', 30, 'q', 31, 'r', 32))) AS v(id, l, m)) s {Upsert}");
            using (DataFrame source = DataFrame.From<SourceCollectionsPQR>(
                       [new(2, [new(21, 22, 23)], new() { ["k"] = new(21, 22, 23) }), new(3, [new(30, 31, 32)], new() { ["k"] = new(30, 31, 32) })]))
                source.MergeDeltaOrdered(ours, ["id"], canEvolve: true).Execute();
            Same("evolution: a field the elements add", spark, ours);
        });
    }

    private sealed record Plain(int a, string b);

    private sealed record Other(int a, string b, int c);

    private sealed record SourceRow(long id, Plain st, Other other, int x, string z);

    private sealed record WiderRow(long id, Other st, Other other);

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Assignments_with_schema_evolution_evolve_and_fill_as_Spark_does()
    {
        InRoot(root =>
        {
            (string spark, string ours) = Twins(root,
                "CREATE TABLE {table} (id BIGINT, st STRUCT<a: INT, b: STRING>, v INT) USING delta",
                "INSERT INTO {table} VALUES (1, named_struct('a', 1, 'b', 'x'), 7), (3, named_struct('a', 3, 'b', 'w'), 9)");
            const string Using = "MERGE WITH SCHEMA EVOLUTION INTO {table} t USING (SELECT * FROM VALUES (1L, named_struct('a', 10, 'b', 'S'), "
                                 + "named_struct('a', 11, 'b', 'O', 'c', 12), 100, 'z1'), (2L, named_struct('a', 20, 'b', 'T'), named_struct('a', 21, 'b', 'P', 'c', 22), "
                                 + "200, 'z2') AS v(id, st, other, x, z)) s ON t.id = s.id ";
            DataFrame Source() => DataFrame.From<SourceRow>([new(1, new(10, "S"), new(11, "O", 12), 100, "z1"), new(2, new(20, "T"), new(21, "P", 22), 200, "z2")]);

            // Only assignments: no source column they do not name is added.
            LocalSpark.Run("sql", spark, Using + "WHEN MATCHED THEN UPDATE SET v = s.x");
            using (DataFrame source = Source()) source.MergeDeltaOrdered(ours, ["id"], canEvolve: true).WhenMatchedUpdate(set: s => s.Set("v", m => m.Source("x"))).Execute();
            Same("assignments add no other column", spark, ours);

            // An assigned struct lacking a field: null, in every clause.
            LocalSpark.Run("sql", spark, Using + "WHEN MATCHED THEN UPDATE SET st = named_struct('a', s.x) WHEN NOT MATCHED THEN INSERT (id, st) VALUES (s.id, "
                                         + "named_struct('a', 5)) WHEN NOT MATCHED BY SOURCE THEN UPDATE SET st = named_struct('a', 99)");
            using (DataFrame source = Source())
                source.MergeDeltaOrdered(ours, ["id"], canEvolve: true)
                    .WhenMatchedUpdate(set: s => s.Set("st", m => Struct(m.Source("x").Alias("a"))))
                    .WhenNotMatchedInsert(set: s => s.Set("id", m => m.Source("id")).Set("st", Struct(Lit(5).Alias("a"))))
                    .WhenNotMatchedBySourceUpdate(s => s.Set("st", Struct(Lit(99).Alias("a"))))
                    .Execute();
            Same("assigned structs lacking a field", spark, ours);

            // A column the assignment names: added in the source column's type, the value cast to it.
            LocalSpark.Run("sql", spark, Using + "WHEN MATCHED THEN UPDATE SET z = s.x");
            using (DataFrame source = Source()) source.MergeDeltaOrdered(ours, ["id"], canEvolve: true).WhenMatchedUpdate(set: s => s.Set("z", m => m.Source("x"))).Execute();
            Same("a named source column added", spark, ours);

            // A struct of another source column adds none of its fields: refused by both; with INSERT * evolving st (the
            // source's st has the field), taken.
            Assert.Contains("DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION", Assert.ThrowsAny<Exception>(() =>
                LocalSpark.Run("sql", spark, Using + "WHEN MATCHED THEN UPDATE SET st = s.other")).Message);
            using (DataFrame source = Source())
                Assert.Contains("adds struct fields from the source's column 'st' only", Assert.Throws<DeltaException>(() =>
                    source.MergeDeltaOrdered(ours, ["id"], canEvolve: true).WhenMatchedUpdate(set: s => s.Set("st", m => m.Source("other"))).Execute()).Message);
            LocalSpark.Run("sql", spark, "MERGE WITH SCHEMA EVOLUTION INTO {table} t USING (SELECT * FROM VALUES (1L, named_struct('a', 13, 'b', 'Q', 'c', 14), "
                                         + "named_struct('a', 11, 'b', 'O', 'c', 12)), (4L, named_struct('a', 40, 'b', 'R', 'c', 41), named_struct('a', 42, 'b', 'U', 'c', 43)) "
                                         + "AS v(id, st, other)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET st = s.other WHEN NOT MATCHED THEN INSERT *");
            using (DataFrame source = DataFrame.From<WiderRow>([new(1, new(13, "Q", 14), new(11, "O", 12)), new(4, new(40, "R", 41), new(42, "U", 43))]))
                source.MergeDeltaOrdered(ours, ["id"], canEvolve: true).WhenMatchedUpdate(set: s => s.Set("st", m => m.Source("other"))).WhenNotMatchedInsert().Execute();
            Same("a struct of another column with INSERT *", spark, ours);
        });
    }

    private sealed record WiderUnused(long id, Other st, int x);

    private sealed record LackingV(long id, Plain st);

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Without_evolution_unused_source_columns_are_passed_over_and_whole_rows_need_every_column_as_in_Spark()
    {
        InRoot(root =>
        {
            (string spark, string ours) = Twins(root,
                "CREATE TABLE {table} (id BIGINT, st STRUCT<a: INT, b: STRING>, v INT) USING delta",
                "INSERT INTO {table} VALUES (1, named_struct('a', 1, 'b', 'x'), 7), (3, named_struct('a', 3, 'b', 'w'), 9)");
            const string Wider = "MERGE INTO {table} t USING (SELECT * FROM VALUES (1L, named_struct('a', 10, 'b', 'S', 'c', 13), 100), "
                                 + "(2L, named_struct('a', 20, 'b', 'T', 'c', 23), 200) AS v(id, st, x)) s ON t.id = s.id ";
            DataFrame Source() => DataFrame.From<WiderUnused>([new(1, new(10, "S", 13), 100), new(2, new(20, "T", 23), 200)]);

            // A source struct no clause takes may have fields the table lacks.
            LocalSpark.Run("sql", spark, Wider + "WHEN MATCHED THEN UPDATE SET v = s.x WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.x)");
            using (DataFrame source = Source())
                source.MergeDeltaOrdered(ours, ["id"])
                    .WhenMatchedUpdate(set: s => s.Set("v", m => m.Source("x")))
                    .WhenNotMatchedInsert(set: s => s.Set("id", m => m.Source("id")).Set("v", m => m.Source("x")))
                    .Execute();
            Same("an unused wider struct passed over", spark, ours);

            // Whole rows from a source lacking v: refused by both.
            Assert.Contains("DELTA_MERGE_UNRESOLVED_EXPRESSION", Assert.ThrowsAny<Exception>(() => LocalSpark.Run("sql", spark,
                "MERGE INTO {table} t USING (SELECT 1L AS id, named_struct('a', 5, 'b', 'q') AS st) s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")).Message);
            using (DataFrame source = DataFrame.From<LackingV>([new(1, new(5, "q"))]))
                Assert.Contains("lacks the table's column 'v'", Assert.Throws<DeltaException>(() => source.MergeDeltaOrdered(ours, ["id"]).Execute()).Message);
            Same("nothing committed", spark, ours);
        });
    }

    [SparkFact]
    [Trait("DeltaKernel", "Spark")]
    public void Generated_columns_are_computed_and_checked_as_Spark_does()
    {
        InRoot(root =>
        {
            (string spark, string ours) = Twins(root,
                "CREATE TABLE {table} (id BIGINT, s STRING, g BIGINT GENERATED ALWAYS AS (id * 10)) USING delta",
                "INSERT INTO {table} (id, s) VALUES (1, 'a'), (2, 'b'), (3, 'c')");
            Row[] source = [new(2, "B", "-")];
            const string Using = "MERGE INTO {table} t USING (SELECT * FROM VALUES (2L, 'B') AS v(id, s)) s ON t.id = s.id ";

            // The rows no source row matches get a new id: g follows it; the matched row's s is set: g stays.
            LocalSpark.Run("sql", spark, Using + "WHEN MATCHED THEN UPDATE SET s = s.s WHEN NOT MATCHED BY SOURCE AND t.id = 3 THEN UPDATE SET id = t.id + 100");
            using (DataFrame rows = DataFrame.From<Row>(source))
                rows.MergeDeltaOrdered(ours, ["id"])
                    .WhenMatchedUpdate(set: s => s.Set("s", m => m.Source("s")))
                    .WhenNotMatchedBySourceUpdate(s => s.Set("id", m => m.Target("id") + 100), m => m.Target("id") == 3L)
                    .Execute();
            Same("generated columns computed", spark, ours);

            // A generated column set to its own value passes; to another fails, committing nothing.
            LocalSpark.Run("sql", spark, Using + "WHEN MATCHED THEN UPDATE SET g = t.id * 10");
            using (DataFrame rows = DataFrame.From<Row>(source))
                rows.MergeDeltaOrdered(ours, ["id"]).WhenMatchedUpdate(set: s => s.Set("g", m => m.Target("id") * 10)).Execute();
            Same("a generated column set to its value", spark, ours);
            (int sparkVersions, int ourVersions) = (Versions(spark), Versions(ours));
            Assert.Contains("DELTA_VIOLATE_CONSTRAINT_WITH_VALUES", Assert.Throws<InvalidOperationException>(() =>
                LocalSpark.Run("sql", spark, Using + "WHEN MATCHED THEN UPDATE SET g = 1")).Message);
            using (DataFrame rows = DataFrame.From<Row>(source))
                Assert.ThrowsAny<DeltaException>(() => rows.MergeDeltaOrdered(ours, ["id"]).WhenMatchedUpdate(set: s => s.Set("g", Lit(1L))).Execute());
            Assert.Equal((sparkVersions, ourVersions), (Versions(spark), Versions(ours)));
        });
    }

    /// <summary>Spark's clauses and ours, of a source matching target row 2 twice (and holding 11).</summary>
    public static TheoryData<string> Cardinality =>
    [
        "update whose condition takes neither", "unconditional delete", "conditional delete", "two deletes", "update of rows no source row matches",
        "unconditional delete and insert", "unconditional delete and delete of rows no source row matches", "insert only",
    ];

    [SparkTheory]
    [Trait("DeltaKernel", "Spark")]
    [MemberData(nameof(Cardinality))]
    public void Target_rows_two_source_rows_match_fail_the_merges_Spark_fails(string clauses)
    {
        InRoot(root =>
        {
            (string spark, string ours) = Twins(root,
                "CREATE TABLE {table} (id BIGINT, s STRING, part STRING) USING delta TBLPROPERTIES ('delta.enableChangeDataFeed'='true')",
                "INSERT INTO {table} VALUES (1, 'a', 'p'), (2, 'b', 'p'), (3, 'c', 'p'), (4, 'd', 'q')");
            string sql = clauses switch
            {
                "update whose condition takes neither" => "WHEN MATCHED AND s.s = 'never' THEN UPDATE SET s = s.s",
                "unconditional delete" => "WHEN MATCHED THEN DELETE",
                "conditional delete" => "WHEN MATCHED AND s.s = 'x' THEN DELETE",
                "two deletes" => "WHEN MATCHED AND s.s = 'q' THEN DELETE WHEN MATCHED THEN DELETE",
                "update of rows no source row matches" => "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET s = 'Z'",
                "unconditional delete and insert" => "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *",
                "unconditional delete and delete of rows no source row matches" => "WHEN MATCHED THEN DELETE WHEN NOT MATCHED BY SOURCE AND t.id = 4 THEN DELETE",
                _ => "WHEN NOT MATCHED THEN INSERT *",
            };
            using DataFrame source = DataFrame.From<Row>([new(2, "x", "p"), new(2, "y", "p"), new(11, "z", "p")]);
            DeltaMergeBuilder merge = source.MergeDeltaOrdered(ours, ["id"]);
            merge = clauses switch
            {
                "update whose condition takes neither" => merge.WhenMatchedUpdate(m => m.Source("s") == "never", s => s.Set("s", m => m.Source("s"))),
                "unconditional delete" => merge.WhenMatchedDelete(),
                "conditional delete" => merge.WhenMatchedDelete(m => m.Source("s") == "x"),
                "two deletes" => merge.WhenMatchedDelete(m => m.Source("s") == "q").WhenMatchedDelete(),
                "update of rows no source row matches" => merge.WhenNotMatchedBySourceUpdate(s => s.Set("s", Lit("Z"))),
                "unconditional delete and insert" => merge.WhenMatchedDelete().WhenNotMatchedInsert(),
                "unconditional delete and delete of rows no source row matches" => merge.WhenMatchedDelete().WhenNotMatchedBySourceDelete(Col("id") == 4L),
                _ => merge.WhenNotMatchedInsert(),
            };
            Exception? sparkError = null;
            try
            {
                LocalSpark.Run("sql", spark, $"MERGE INTO {{table}} t USING (SELECT * FROM VALUES (2L, 'x', 'p'), (2L, 'y', 'p'), (11L, 'z', 'p') AS v(id, s, part)) s ON t.id = s.id {sql}");
            }
            catch (InvalidOperationException e)
            {
                sparkError = e;
            }
            if (sparkError is not null)
            {
                Assert.Contains("DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE", sparkError.Message);
                int versions = Versions(ours);
                Assert.Contains("more than one source row", Assert.Throws<DeltaException>(() => merge.Execute()).Message);
                Assert.Equal(versions, Versions(ours));
                return;
            }
            merge.Execute();
            Same(clauses, spark, ours, changes: true);
        });
    }
}
