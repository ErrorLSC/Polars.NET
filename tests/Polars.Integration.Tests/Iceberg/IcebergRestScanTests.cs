using System.Globalization;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Tables Spark (4.1, Iceberg 1.12) wrote through Apache Iceberg's REST catalog test server, read through the catalog
/// by <see cref="IcebergRestCatalog"/>: the rows Spark reads, at the current snapshot, a tag, a snapshot id and a time;
/// position deletes (v2) and deletion vectors (v3) applied; a nested namespace's table; filters and the path column.
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergRestScanTests(IcebergRestFixture rest) : IClassFixture<IcebergRestFixture>
{
    /// <summary>The tables Spark made, and what Spark reads of them.</summary>
    private sealed record SparkTables(string Top, string[] Orders, string[] OrdersAtFirst, long[] Snapshots, DateTimeOffset FirstCommit,
        string[] Mor, string[] Dv, string[] Items, string[] DeleteFormats, string[] OrdersFiles, string OrdersMetadata, string[] OrdersRefs, string[] MorFiles);

    private const string OrderRow = """
        concat_ws('|', CAST(id AS STRING), coalesce(s, '~'), CAST(d AS STRING), coalesce(CAST(dt AS STRING), '~'),
          coalesce(date_format(ts, 'yyyy-MM-dd HH:mm:ss.SSSSSS'), '~'))
        """;

    private SparkTables Tables() => rest.Once("spark-tables", () =>
    {
        string top = IcebergRestFixture.NewNamespace();
        string t = $"rest.{top}";
        List<string[]> rows = rest.Spark(
            $"CREATE NAMESPACE {t}",
            $"CREATE NAMESPACE {t}.eu",
            $"CREATE TABLE {t}.orders (id BIGINT, s STRING, d DOUBLE, dt DATE, ts TIMESTAMP) USING iceberg PARTITIONED BY (days(ts)) TBLPROPERTIES ('format-version'='2')",
            $"""
             INSERT INTO {t}.orders VALUES (1, 'a', 1.5, DATE'2026-01-01', TIMESTAMP'2026-01-01 10:00:00'),
               (2, NULL, 2.25, DATE'2026-01-02', TIMESTAMP'2026-01-02 11:30:00.123456'), (3, 'c', -0.5, NULL, NULL)
             """,
            $"ALTER TABLE {t}.orders CREATE TAG first",
            $"INSERT INTO {t}.orders VALUES (4, 'd', 4.75, DATE'2026-02-01', TIMESTAMP'2026-02-01 00:00:00'), (5, 'e', 5.5, DATE'2026-02-02', TIMESTAMP'2026-02-02 23:59:59.999999')",
            $"CREATE TABLE {t}.mor (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
            $"INSERT INTO {t}.mor VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')",
            $"DELETE FROM {t}.mor WHERE id IN (2, 4)",
            $"CREATE TABLE {t}.dv (id BIGINT, s STRING) USING iceberg TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')",
            $"INSERT INTO {t}.dv VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            $"DELETE FROM {t}.dv WHERE id = 3",
            $"CREATE TABLE {t}.eu.items (k STRING, v INT) USING iceberg",
            $"INSERT INTO {t}.eu.items VALUES ('x', 1), ('y', 2)",
            $"Q:SELECT {OrderRow} FROM {t}.orders ORDER BY id",
            $"Q:SELECT {OrderRow} FROM {t}.orders VERSION AS OF 'first' ORDER BY id",
            $"Q:SELECT CAST(snapshot_id AS STRING) FROM {t}.orders.snapshots ORDER BY committed_at",
            $"Q:SELECT CAST(unix_millis(committed_at) AS STRING) FROM {t}.orders.snapshots ORDER BY committed_at",
            $"Q:SELECT concat_ws('|', CAST(id AS STRING), s) FROM {t}.mor ORDER BY id",
            $"Q:SELECT concat_ws('|', CAST(id AS STRING), s) FROM {t}.dv ORDER BY id",
            $"Q:SELECT concat_ws('|', k, CAST(v AS STRING)) FROM {t}.eu.items ORDER BY k",
            $"Q:SELECT concat_ws('|', 'mor', file_format) FROM {t}.mor.delete_files UNION ALL SELECT concat_ws('|', 'dv', file_format) FROM {t}.dv.delete_files",
            $"Q:SELECT concat_ws('|', CAST(count(*) AS STRING), CAST(sum(file_size_in_bytes) AS STRING), CAST(sum(record_count) AS STRING)) FROM {t}.orders.data_files",
            $"Q:SELECT file FROM {t}.orders.metadata_log_entries ORDER BY timestamp DESC LIMIT 1",
            $"Q:SELECT concat_ws('|', name, type) FROM {t}.orders.refs ORDER BY name",
            // Iceberg's summary counts the data files and their rows, and the size of all files (delete files too).
            $"Q:SELECT concat_ws('|', (SELECT CAST(count(*) AS STRING) FROM {t}.mor.data_files), (SELECT CAST(sum(file_size_in_bytes) AS STRING) FROM {t}.mor.files), (SELECT CAST(sum(record_count) AS STRING) FROM {t}.mor.data_files))");
        return new SparkTables(top, rows[0], rows[1], [.. rows[2].Select(long.Parse)],
            DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(rows[3][0])), rows[4], rows[5], rows[6], rows[7], rows[8][0].Split('|'), rows[9][0], rows[10], rows[11][0].Split('|'));
    });

    private IcebergRestCatalog Catalog() => new(rest.Url);

    /// <summary>An orders row as Spark's <see cref="OrderRow"/> renders it.</summary>
    private static string[] OrderRows(DataFrame df) =>
        [.. Enumerable.Range(0, (int)df.Height).Select(i =>
            string.Join('|', Text(df["id"][i]), Text(df["s"][i]), Text(df["d"][i]), Text(df["dt"][i]), Text(df["ts"][i])))];

    private static string[] Rows(DataFrame df, params string[] columns) =>
        [.. Enumerable.Range(0, (int)df.Height).Select(i => string.Join('|', columns.Select(c => Text(df[c][i]))))];

    private static string Text(object? value) => value switch
    {
        null => "~",
        double d => d.ToString("R", CultureInfo.InvariantCulture),
        DateOnly date => date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        DateTimeOffset time => time.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture),
        DateTime time => time.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString()!,
    };

    private static DataFrame Sorted(LazyFrame lf, string by = "id")
    {
        using (lf) return lf.Sort(by).Collect();
    }

    [IcebergSparkFact]
    public void The_current_rows_are_those_spark_reads()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();

        using DataFrame orders = Sorted(catalog.ScanTable([spark.Top], "orders"));
        using DataFrame eager = catalog.ReadTable([spark.Top], "orders").Sort("id");

        Assert.Equal(5, spark.Orders.Length);
        Assert.Equal(spark.Orders, OrderRows(orders));
        Assert.Equal(spark.Orders, OrderRows(eager));
    }

    [IcebergSparkFact]
    public void A_tag_a_snapshot_and_a_time_read_the_snapshot_spark_reads()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();

        using DataFrame tag = Sorted(catalog.ScanTable([spark.Top], "orders", reference: "first"));
        using DataFrame snapshot = Sorted(catalog.ScanTable([spark.Top], "orders", snapshotId: spark.Snapshots[0]));
        using DataFrame time = Sorted(catalog.ScanTable([spark.Top], "orders", asOf: spark.FirstCommit));
        using DataFrame later = Sorted(catalog.ScanTable([spark.Top], "orders", snapshotId: spark.Snapshots[1]));

        Assert.Equal(3, spark.OrdersAtFirst.Length);
        Assert.Equal(spark.OrdersAtFirst, OrderRows(tag));
        Assert.Equal(spark.OrdersAtFirst, OrderRows(snapshot));
        Assert.Equal(spark.OrdersAtFirst, OrderRows(time));
        Assert.Equal(spark.Orders, OrderRows(later));
    }

    [IcebergSparkFact]
    public void Position_deletes_and_deletion_vectors_are_applied()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();

        Assert.Equal(["dv|PUFFIN", "mor|PARQUET"], spark.DeleteFormats.Distinct().Order()); // Spark wrote both kinds
        using DataFrame mor = Sorted(catalog.ScanTable([spark.Top], "mor"));
        using DataFrame dv = Sorted(catalog.ScanTable([spark.Top], "dv"));

        Assert.Equal(["1|a", "3|c", "5|e"], spark.Mor);
        Assert.Equal(spark.Mor, Rows(mor, "id", "s"));
        Assert.Equal(["1|a", "2|b"], spark.Dv);
        Assert.Equal(spark.Dv, Rows(dv, "id", "s"));
    }

    [IcebergSparkFact]
    public void A_table_of_a_nested_namespace_is_read()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();

        Assert.Contains("items", catalog.ListTables([spark.Top, "eu"]));
        using DataFrame items = Sorted(catalog.ScanTable([spark.Top, "eu"], "items"), "k");

        Assert.Equal(spark.Items, Rows(items, "k", "v"));
    }

    [IcebergSparkFact]
    public void Filters_and_the_path_column_work_through_the_catalog()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();

        using DataFrame filtered = Sorted(catalog.ScanTable([spark.Top], "orders").Filter(Col("id") > Lit(3L)));
        using DataFrame paths = catalog.ScanTable([spark.Top], "orders", includePathColumn: "file").Select(Col("file")).Unique().Collect();

        Assert.Equal(spark.Orders[3..], OrderRows(filtered));
        Assert.Equal(5, (int)paths.Height); // one data file per day partition (two of them null)
        Assert.All(Rows(paths, "file"), p => Assert.StartsWith(Path.Combine(rest.Warehouse, spark.Top, "orders", "data"), p));
    }

    [IcebergSparkFact]
    public void The_detail_is_what_sparks_metadata_tables_tell_and_the_same_at_the_tables_path()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();

        IcebergTableDetail detail = catalog.Detail([spark.Top], "orders");

        Assert.Equal(("iceberg", 2, spark.Snapshots[1], 2), (detail.Format, detail.FormatVersion, detail.CurrentSnapshotId, detail.SnapshotCount));
        Assert.Equal(["day(ts)=ts_day"], detail.PartitionBy.Select(f => $"{f}={f.Name}"));
        string[] totals = [$"{detail.NumFiles}", $"{detail.SizeInBytes}", $"{detail.NumRecords}"];
        Assert.Equal(spark.OrdersFiles, totals);
        Assert.Equal(spark.OrdersMetadata, detail.MetadataLocation);
        Assert.Equal(["first|TAG", "main|BRANCH"], spark.OrdersRefs);
        Assert.Equal(["main"], detail.Branches);
        Assert.Equal(["first"], detail.Tags);
        Assert.Equal(Path.Combine(rest.Warehouse, spark.Top, "orders"), detail.Location);

        // At its metadata file's path, the same table.
        IcebergTableDetail atPath = Polars.CSharp.Iceberg.Detail(detail.MetadataLocation!);
        Assert.Equal((detail.Id, detail.Location, detail.MetadataLocation, detail.LastModified, detail.CurrentSnapshotId, detail.SnapshotCount),
            (atPath.Id, atPath.Location, atPath.MetadataLocation, atPath.LastModified, atPath.CurrentSnapshotId, atPath.SnapshotCount));
        Assert.Equal((detail.NumFiles, detail.SizeInBytes, detail.NumRecords), (atPath.NumFiles, atPath.SizeInBytes, atPath.NumRecords));
        Assert.Equal(detail.PartitionBy, atPath.PartitionBy);
        Assert.Equal(detail.Properties, atPath.Properties);
        Assert.Equal(detail.Branches, atPath.Branches);
        Assert.Equal(detail.Tags, atPath.Tags);
    }

    [IcebergSparkFact]
    public async Task A_table_registered_under_another_name_reads_the_same_and_drops_keep_or_purge_its_files()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();
        string ns = IcebergRestFixture.NewNamespace();
        catalog.CreateNamespace([ns]);

        // Registered from the metadata file Spark committed last: the same rows.
        catalog.RegisterTable([ns], "copy", catalog.Detail([spark.Top], "orders").MetadataLocation!);
        using (DataFrame copy = Sorted(catalog.ScanTable([ns], "copy"))) Assert.Equal(spark.Orders, OrderRows(copy));

        // Renamed into the nested namespace: found there, not here.
        catalog.CreateNamespace([ns, "moved"]);
        catalog.RenameTable([ns], "copy", [ns, "moved"], "orders");
        Assert.False(catalog.TableExists([ns], "copy"));
        using (DataFrame moved = Sorted(catalog.ScanTable([ns, "moved"], "orders"))) Assert.Equal(spark.Orders, OrderRows(moved));

        // Dropped without purge: the files stay (the original table still reads).
        catalog.DropTable([ns, "moved"], "orders");
        Assert.False(catalog.TableExists([ns, "moved"], "orders"));
        using (DataFrame original = Sorted(catalog.ScanTable([spark.Top], "orders"))) Assert.Equal(spark.Orders, OrderRows(original));
        Assert.Throws<IcebergTableNotFoundException>(() => catalog.DropTable([ns, "moved"], "orders"));

        // Purged: the server deletes the table's metadata files.
        await rest.CreateTableAsync(ns, "scratch");
        string metadata = Path.Combine(rest.Warehouse, ns, "scratch", "metadata");
        Assert.NotEmpty(Directory.GetFiles(metadata));
        catalog.DropTable([ns], "scratch", purge: true);
        Assert.Empty(Directory.GetFiles(metadata));
    }

    [IcebergSparkFact]
    public void A_tables_totals_are_its_data_files_their_size_and_their_rows()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();

        IcebergTableDetail mor = catalog.Detail([spark.Top], "mor");

        Assert.NotEqual(spark.MorFiles[0], spark.MorFiles[2]); // files and rows differ here
        string[] totals = [$"{mor.NumFiles}", $"{mor.SizeInBytes}", $"{mor.NumRecords}"];
        Assert.Equal(spark.MorFiles, totals);
    }

    [IcebergSparkFact]
    public void A_table_the_catalog_lacks_is_not_found()
    {
        SparkTables spark = Tables();
        using var catalog = Catalog();

        var e = Assert.Throws<IcebergTableNotFoundException>(() => catalog.ScanTable([spark.Top], "missing"));
        Assert.StartsWith($"The catalog has no table {spark.Top}.missing", e.Message);
        Assert.Throws<IcebergTableNotFoundException>(() => catalog.ScanTable([$"{spark.Top}x"], "orders"));
    }
}
