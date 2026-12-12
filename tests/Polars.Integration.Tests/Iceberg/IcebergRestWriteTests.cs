using Kaminari.Seseragi.Lakehouse.Iceberg;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Writes through Apache Iceberg's REST catalog test server by <see cref="IcebergRestCatalog"/>: tables made with their
/// rows in one commit (staged), appends, overwrites and deletes committed through the catalog, read by Spark (4.1,
/// Iceberg 1.12) through the catalog and by pyiceberg; Spark's changes to our tables and ours to Spark's; writes that
/// fail leave no table; concurrent writers all land.
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergRestWriteTests(IcebergRestFixture rest) : IClassFixture<IcebergRestFixture>
{
    private sealed record Row(long id, string s, string part);

    private IcebergRestCatalog Catalog() => new(rest.Url);

    private static string[] Ours(IcebergRestCatalog catalog, string ns, string table)
    {
        using DataFrame read = catalog.ReadTable([ns], table);
        using DataFrame sorted = read.Sort(Col("id"));
        return [.. Enumerable.Range(0, (int)sorted.Height).Select(i => $"{sorted["id"].ToArray<long>()[i]}|{sorted["s"].ToArray<string>()[i]}|{sorted["part"].ToArray<string>()[i]}")];
    }

    private string[] Sparks(string ns, string table) => rest.Spark($"Q:SELECT concat_ws('|', CAST(id AS STRING), s, part) FROM rest.{ns}.{table} ORDER BY id")[0];

    private static string[] Operations(IcebergRestCatalog catalog, string ns, string table)
    {
        using DataFrame snapshots = catalog.Snapshots([ns], table);
        return snapshots["operation"].ToArray<string>();
    }

    [IcebergSparkFact]
    public void A_write_makes_the_table_with_its_rows_and_every_reader_reads_it()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);

        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "y")]))
            catalog.WriteTable([ns], "t", rows, partitionBy: [IcebergPartitionField.Identity("part")]);
        using (DataFrame more = DataFrame.From<Row>([new(3, "c", "x")])) catalog.WriteTable([ns], "t", more);

        string[] expected = ["1|a|x", "2|b|y", "3|c|x"];
        Assert.Equal(expected, Ours(catalog, ns, "t"));
        Assert.Equal(expected, Sparks(ns, "t"));
        Assert.Equal(3, IcebergOracles.PyicebergRows(catalog.Detail([ns], "t").MetadataLocation!).Length);
        // The first commit made the table: no empty snapshot before the rows.
        Assert.Equal(["append", "append"], Operations(catalog, ns, "t"));
        IcebergTableDetail detail = catalog.Detail([ns], "t");
        Assert.Equal(["identity(part)"], detail.PartitionBy.Select(p => p.ToString()));
        Assert.Equal("zstd", detail.Properties["write.parquet.compression-codec"]);
    }

    /// <summary>Rows as <c>id|row id|sequence</c> (a null as <c>-</c>), by id.</summary>
    private static string[] OurLineage(IcebergRestCatalog catalog, string ns, string table)
    {
        using DataFrame read = catalog.ReadTable([ns], table, includeRowLineage: true);
        using DataFrame sorted = read.Sort(Col("id"));
        long?[] rowIds = sorted["_row_id"].ToArray<long?>(), sequences = sorted["_last_updated_sequence_number"].ToArray<long?>();
        return [.. sorted["id"].ToArray<long>().Select((id, i) => $"{id}|{rowIds[i]?.ToString() ?? "-"}|{sequences[i]?.ToString() ?? "-"}")];
    }

    private string[] SparkLineage(string ns, string table) =>
        rest.Spark($"Q:SELECT concat_ws('|', CAST(id AS STRING), coalesce(CAST(_row_id AS STRING), '-'), coalesce(CAST(_last_updated_sequence_number AS STRING), '-')) FROM rest.{ns}.{table} ORDER BY id")[0];

    [IcebergSparkFact]
    public void Tables_of_format_version_3_are_made_upgraded_and_written_through_the_catalog_with_their_row_lineage()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        // Made by its first write (staged), then changed: an append, a merge-on-read delete (a deletion vector), an update.
        Dictionary<string, string> v3 = new() { ["format-version"] = "3", ["write.delete.mode"] = "merge-on-read", ["write.update.mode"] = "merge-on-read" };
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "x"), new(3, "c", "y")]))
            catalog.WriteTable([ns], "t", rows, partitionBy: [IcebergPartitionField.Identity("part")], properties: v3);
        using (DataFrame more = DataFrame.From<Row>([new(4, "d", "x")])) catalog.WriteTable([ns], "t", more);
        catalog.Delete([ns], "t", Col("id") == 2L);
        catalog.Update([ns], "t", Col("id") == 1L, new Dictionary<string, Expr> { ["s"] = Lit("A") });
        IcebergTableDetail detail = catalog.Detail([ns], "t");
        Assert.Equal(3, detail.FormatVersion);
        string[] read = OurLineage(catalog, ns, "t");
        Assert.Equal(read, SparkLineage(ns, "t"));
        Assert.Equal(["1|A|x", "3|c|y", "4|d|x"], Sparks(ns, "t"));
        Assert.EndsWith("|4", read[0]); // the update's sequence number
        // The delete's vector, then the update's (holding both rows of the file; the first stays on disk until expired).
        Assert.Equal(2, Directory.GetFiles(detail.Location.Replace("file:", ""), "*.puffin", SearchOption.AllDirectories).Length);

        // A table made empty in version 2, written, upgraded through the catalog: lineage from the next commit on.
        catalog.CreateTable([ns], "u", PolarsSchema.From<Row>());
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x")])) catalog.WriteTable([ns], "u", rows);
        Assert.Equal(2, catalog.Detail([ns], "u").FormatVersion);
        catalog.AlterTable([ns], "u", [IcebergChange.UpgradeFormatVersion(3)]);
        Assert.Equal(3, catalog.Detail([ns], "u").FormatVersion);
        using (DataFrame rows = DataFrame.From<Row>([new(2, "b", "x")])) catalog.WriteTable([ns], "u", rows);
        Assert.Equal(OurLineage(catalog, ns, "u"), SparkLineage(ns, "u"));
        Assert.Equal(["1|1|1", "2|0|2"], OurLineage(catalog, ns, "u"));
        // And a table created empty in version 3.
        catalog.CreateTable([ns], "w", PolarsSchema.From<Row>(), properties: new Dictionary<string, string> { ["format-version"] = "3" });
        Assert.Equal(3, catalog.Detail([ns], "w").FormatVersion);
    }

    [IcebergSparkFact]
    public void A_table_whose_data_files_are_Avro_is_written_through_the_catalog_and_Spark_reads_it()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "y")]))
            catalog.WriteTable([ns], "t", rows, partitionBy: [IcebergPartitionField.Identity("part")],
                properties: new Dictionary<string, string> { ["write.format.default"] = "avro" });
        using (DataFrame more = DataFrame.From<Row>([new(3, "c", "x")])) catalog.WriteTable([ns], "t", more);
        catalog.Delete([ns], "t", Col("id") == 2);

        string[] expected = ["1|a|x", "3|c|x"];
        Assert.Equal(expected, Ours(catalog, ns, "t"));
        Assert.Equal(expected, Sparks(ns, "t"));
        Assert.Equal(["AVRO"], rest.Spark($"Q:SELECT DISTINCT file_format FROM rest.{ns}.t.files")[0]);
    }

    [IcebergSparkFact]
    public void Overwrites_and_deletes_commit_through_the_catalog_and_Spark_goes_on_from_them()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        rest.Spark($"CREATE NAMESPACE rest.{ns}",
            $"CREATE TABLE rest.{ns}.t (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
            $"INSERT INTO rest.{ns}.t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 'a', 'x'), (2L, 'b', 'x'), (3L, 'c', 'y'), (4L, 'd', 'z') AS v(id, s, part)",
            $"DELETE FROM rest.{ns}.t WHERE id = 2");

        catalog.Delete([ns], "t", Col("id") == 1L | Col("id") == 3L);
        using (DataFrame rows = DataFrame.From<Row>([new(5, "e", "z")])) catalog.WriteTable([ns], "t", rows, IcebergSaveMode.OverwritePartitions);
        using (DataFrame rows = DataFrame.From<Row>([new(6, "f", "w")])) catalog.WriteTable([ns], "t", rows, IcebergSaveMode.Overwrite, overwriteWhere: Col("part") == "w");
        Assert.Equal(["5|e|z", "6|f|w"], Ours(catalog, ns, "t"));
        Assert.Equal(["5|e|z", "6|f|w"], Sparks(ns, "t"));
        Assert.Equal(["append", "delete", "delete", "overwrite", "overwrite"], Operations(catalog, ns, "t"));

        rest.Spark($"DELETE FROM rest.{ns}.t WHERE id = 5", $"INSERT INTO rest.{ns}.t VALUES (7L, 'g', 'x')");
        Assert.Equal(["6|f|w", "7|g|x"], Ours(catalog, ns, "t"));
        using (DataFrame rows = DataFrame.From<Row>([new(8, "h", "v")])) catalog.WriteTable([ns], "t", rows, IcebergSaveMode.Overwrite);
        Assert.Equal(["8|h|v"], Sparks(ns, "t"));
    }

    [IcebergSparkFact]
    public void Updates_and_merges_commit_through_the_catalog_and_Spark_reads_them()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        rest.Spark($"CREATE NAMESPACE rest.{ns}",
            $"CREATE TABLE rest.{ns}.t (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) "
            + "TBLPROPERTIES ('format-version'='2', 'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')",
            $"INSERT INTO rest.{ns}.t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 'a', 'x'), (2L, 'b', 'x'), (3L, 'c', 'y') AS v(id, s, part)");

        catalog.Update([ns], "t", Col("id") == 2L, new Dictionary<string, Expr> { ["s"] = Lit("B") });
        using (DataFrame rows = DataFrame.From<Row>([new(3, "C", "y"), new(4, "d", "z")]))
            catalog.MergeTable([ns], "t", rows, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().WhenNotMatchedBySourceDelete(m => m.Target("id") == 1L).Execute();

        string[] expected = ["2|B|x", "3|C|y", "4|d|z"];
        Assert.Equal(expected, Ours(catalog, ns, "t"));
        Assert.Equal(expected, Sparks(ns, "t"));
        Assert.Equal(["append", "overwrite", "overwrite"], Operations(catalog, ns, "t"));
        // Spark goes on from our delete files.
        rest.Spark($"UPDATE rest.{ns}.t SET s = 'BB' WHERE id = 2");
        Assert.Equal(["2|BB|x", "3|C|y", "4|d|z"], Ours(catalog, ns, "t"));
    }

    [IcebergSparkFact]
    public void A_typed_merge_commits_through_the_catalog_and_Spark_reads_it()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        rest.Spark($"CREATE NAMESPACE rest.{ns}",
            $"CREATE TABLE rest.{ns}.t (id BIGINT, s STRING, part STRING) USING iceberg PARTITIONED BY (part) "
            + "TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read')",
            $"INSERT INTO rest.{ns}.t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 'a', 'x'), (2L, 'b', 'x'), (3L, 'c', 'y') AS v(id, s, part)");

        catalog.Table<Row>([ns], "t")
            .Merge([new Row(2, "B", "x"), new Row(4, "d", "z")], t => t.id, s => s.id)
            .WhenMatched(m => m.Update())
            .WhenNotMatchedByTarget(n => n.Insert())
            .WhenNotMatchedBySource(t => t.part == "y", b => b.Update(set => set.Set(t => t.s, t => t.s + "!")))
            .Execute();

        string[] expected = ["1|a|x", "2|B|x", "3|c!|y", "4|d|z"];
        Assert.Equal(expected, Ours(catalog, ns, "t"));
        Assert.Equal(expected, Sparks(ns, "t"));
    }

    [IcebergSparkFact]
    public void A_write_that_fails_leaves_no_table_and_one_of_no_rows_makes_it_empty()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);

        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "y")]))
        {
            Assert.Throws<IcebergException>(() => catalog.WriteTable([ns], "t", rows, IcebergSaveMode.Overwrite, overwriteWhere: Col("part") == "x"));
            Assert.False(catalog.TableExists([ns], "t"));
        }
        using (DataFrame none = DataFrame.From<Row>([])) catalog.WriteTable([ns], "empty", none);
        Assert.True(catalog.TableExists([ns], "empty"));
        Assert.Equal(0, catalog.Detail([ns], "empty").SnapshotCount);
        Assert.Empty(Sparks(ns, "empty"));

        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x")]))
        {
            catalog.WriteTable([ns], "empty", rows);
            Assert.Contains("has a table", Assert.Throws<IcebergException>(() => catalog.WriteTable([ns], "empty", rows, IcebergSaveMode.ErrorIfExists)).Message);
            catalog.WriteTable([ns], "empty", rows, IcebergSaveMode.Ignore);
        }
        Assert.Equal(["1|a|x"], Ours(catalog, ns, "empty"));
    }

    [IcebergSparkFact]
    public async Task Concurrent_appends_through_the_catalog_all_land()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        catalog.CreateTable([ns], "t", PolarsSchema.From<Row>(), properties: new Dictionary<string, string>
        {
            ["commit.retry.num-retries"] = "40", ["commit.retry.min-wait-ms"] = "5", ["commit.retry.max-wait-ms"] = "200",
        });

        using var start = new Barrier(6);
        await Task.WhenAll(Enumerable.Range(0, 6).Select(w => Task.Run(() =>
        {
            start.SignalAndWait();
            using DataFrame rows = DataFrame.From<Row>([new(w, "s", "x")]);
            catalog.WriteTable([ns], "t", rows);
        })));

        Assert.Equal(6, Ours(catalog, ns, "t").Length);
        Assert.Equal(6, Operations(catalog, ns, "t").Length);
        Assert.Equal(6, Sparks(ns, "t").Length);
    }

    [IcebergSparkFact]
    public async Task The_catalogs_operations_run_asynchronously_and_commit_as_the_blocking_ones()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        await catalog.CreateNamespaceAsync([ns]);
        Assert.True(await catalog.NamespaceExistsAsync([ns]));

        // A write that makes the table (staged, made by its commit), then a delete, an update, a merge, all awaited.
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(2, "b", "x"), new(3, "c", "y")]))
            await catalog.WriteTableAsync([ns], "t", rows, partitionBy: [IcebergPartitionField.Identity("part")],
                properties: new Dictionary<string, string> { ["write.update.mode"] = "merge-on-read" });
        Assert.Equal<string>(["t"], await catalog.ListTablesAsync([ns]));
        await catalog.DeleteAsync([ns], "t", Col("id") == 1L);
        await catalog.UpdateAsync([ns], "t", Col("id") == 2L, new Dictionary<string, Expr> { ["s"] = Lit("B") });
        using (DataFrame rows = DataFrame.From<Row>([new(3, "C", "y"), new(4, "d", "z")]))
            await catalog.MergeTable([ns], "t", rows, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().ExecuteAsync();

        string[] expected = ["2|B|x", "3|C|y", "4|d|z"];
        using (LazyFrame scan = await catalog.ScanTableAsync([ns], "t"))
        using (DataFrame read = scan.Sort(Col("id")).Collect())
        {
            string[] scanned = [.. Enumerable.Range(0, (int)read.Height).Select(i => $"{read["id"].ToArray<long>()[i]}|{read["s"].ToArray<string>()[i]}|{read["part"].ToArray<string>()[i]}")];
            Assert.Equal(expected, scanned);
        }
        Assert.Equal(expected, Sparks(ns, "t"));
        Assert.Equal(4, (await catalog.DetailAsync([ns], "t")).SnapshotCount);
        using (DataFrame snapshots = await catalog.SnapshotsAsync([ns], "t"))
            // The delete rewrites the file id 1 shares with id 2 (copy-on-write): an overwrite, as Spark commits it.
            Assert.Equal(["append", "overwrite", "overwrite", "overwrite"], snapshots["operation"].ToArray<string>());

        // Writers racing asynchronously: each commit made again on the table as the others left it, until it lands.
        await catalog.CreateTableAsync([ns], "r", PolarsSchema.From<Row>(), properties: new Dictionary<string, string>
        {
            ["commit.retry.num-retries"] = "40", ["commit.retry.min-wait-ms"] = "5", ["commit.retry.max-wait-ms"] = "200",
        });
        await Task.WhenAll(Enumerable.Range(0, 6).Select(async w =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(w, "s", "x")]);
            await catalog.WriteTableAsync([ns], "r", rows);
        }));
        Assert.Equal(6, Sparks(ns, "r").Length);

        await catalog.DropTableAsync([ns], "r", purge: true);
        Assert.False(await catalog.TableExistsAsync([ns], "r"));
    }

    [IcebergSparkFact]
    public void Files_go_where_the_tables_properties_place_them()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        string data = Path.Combine(rest.Warehouse, ns, "elsewhere");
        catalog.CreateTable([ns], "t", PolarsSchema.From<Row>(), [IcebergPartitionField.Identity("part")],
            properties: new Dictionary<string, string> { ["write.data.path"] = data, ["write.object-storage.enabled"] = "true" });

        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x")])) catalog.WriteTable([ns], "t", rows);

        string file = Assert.Single(Directory.GetFiles(data, "*.parquet", SearchOption.AllDirectories));
        Assert.Matches(@"[01]{4}/[01]{4}/[01]{4}/[01]{8}/" + ns + "/t/part=x/[^/]+\\.parquet$", file);
        Assert.Equal(["1|a|x"], Sparks(ns, "t"));
    }

    [IcebergSparkFact]
    public void Sort_orders_are_made_and_changed_through_the_catalog_and_Spark_writes_by_them()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        catalog.CreateTable([ns], "t", PolarsSchema.From<Row>(), sortOrder: [IcebergSortField.Desc("id"), IcebergSortField.Asc("s", IcebergTransform.Truncate, 1)]);
        Assert.Equal(["id DESC NULLS LAST", "truncate(1, s) ASC NULLS FIRST"], catalog.Detail([ns], "t").SortOrder.Select(static f => f.ToString()));
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a", "x"), new(3, "c", "x"), new(2, "b", "y")])) catalog.WriteTable([ns], "t", rows);
        Assert.Equal(["1"], rest.Spark($"Q:SELECT CAST(sort_order_id AS STRING) FROM rest.{ns}.t.files")[0]);

        catalog.SetSortOrder([ns], "t", [IcebergSortField.Asc("part")]);
        catalog.SetSortOrder([ns], "t", [IcebergSortField.Desc("id"), IcebergSortField.Asc("s", IcebergTransform.Truncate, 1)]);
        Assert.Equal(["id DESC NULLS LAST", "truncate(1, s) ASC NULLS FIRST"], catalog.Detail([ns], "t").SortOrder.Select(static f => f.ToString()));
        // Spark's writes through the catalog follow the order we set.
        rest.Spark($"INSERT INTO rest.{ns}.t VALUES (5, 'e', 'x'), (4, 'd', 'x')");
        Assert.Equal(["1", "1"], rest.Spark($"Q:SELECT CAST(sort_order_id AS STRING) FROM rest.{ns}.t.files")[0]);
        catalog.RemoveSortOrder([ns], "t");
        Assert.Empty(catalog.Detail([ns], "t").SortOrder);
        Assert.Equal(["1|a|x", "2|b|y", "3|c|x", "4|d|x", "5|e|x"], Sparks(ns, "t"));
    }

    private sealed record Typed(int id, string v, byte[]? g, DateTime at);

    private sealed record Id(int id);

    [Fact]
    public void Tables_of_version_3_types_are_made_and_written_through_the_catalog_and_refused_in_version_2()
    {
        using IcebergRestCatalog catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        DataType variant = DataType.Extension("arrow.parquet.variant", DataType.Struct(new Field("metadata", DataType.Binary), new Field("value", DataType.Binary)));
        (string, DataType)[] columns =
        [
            ("id", DataType.Int32), ("v", variant), ("g", DataType.Extension("geoarrow.wkb", DataType.Binary, """{"edges":"spherical"}""")),
            ("at", DataType.Datetime(TimeUnit.Nanoseconds)), ("u", DataType.Null),
        ];
        // Refused before the catalog is asked (a version 2 table), then made by the catalog (Java's parser) in version 3.
        Assert.Contains("which tables of format version 3 have", Assert.Throws<IcebergException>(() => catalog.CreateTable([ns], "t", columns)).Message);
        Assert.False(catalog.TableExists([ns], "t"));
        catalog.CreateTable([ns], "t", columns, properties: new Dictionary<string, string> { ["format-version"] = "3" });
        using (DataFrame rows = DataFrame.From<Typed>([new(1, """{"a":[1,2]}""", Convert.FromHexString("0101000000000000000000F03F0000000000000040"), new DateTime(2026, 1, 2))]))
            catalog.WriteTable([ns], "t", rows);
        using DataFrame read = catalog.ReadTable([ns], "t");
        Assert.Equal(1, read.Height);
        Assert.Equal(new DateTime(2026, 1, 2), read["at"].Cast(DataType.Datetime(TimeUnit.Microseconds)).ToArray<DateTime>()[0]);
        // A first write that makes the table: refused in version 2 alike.
        using DataFrame nanos = DataFrame.From<Id>([new(1)]).Lazy().WithColumns(Lit(new DateTime(2026, 1, 2)).Cast(DataType.Datetime(TimeUnit.Nanoseconds)).Alias("at")).Collect();
        Assert.Contains("which tables of format version 3 have", Assert.Throws<IcebergException>(() => catalog.WriteTable([ns], "w", nanos)).Message);
        Assert.False(catalog.TableExists([ns], "w"));
    }
}
