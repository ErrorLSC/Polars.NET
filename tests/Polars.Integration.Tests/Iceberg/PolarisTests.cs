using Kaminari.Seseragi.Lakehouse.Catalog;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// The public Iceberg REST catalog against Apache Polaris with MinIO: tables read with the credentials Polaris vends
/// (no storage credentials of the caller's), lists through Polaris's pages, its metadata, and what the client says
/// when Polaris refuses it. Renewals of tokens and vended credentials take Polaris's lifetimes (minutes): they are
/// checked by hand (see the probe in ~/.cache/seseragi/tools/ice/polaris), not here.
/// </summary>
[Trait("Iceberg", "Polaris")]
public class PolarisTests(PolarisFixture polaris) : IClassFixture<PolarisFixture>
{
    private IcebergRestCatalog Catalog() => new(polaris.Url, PolarisFixture.Credentials, PolarisFixture.Warehouse);

    [Fact]
    public void A_table_reads_with_the_credentials_the_catalog_vends_now_and_at_an_earlier_snapshot()
    {
        using var catalog = Catalog();

        using DataFrame now = catalog.ReadTable(["sales"], "items");
        using DataFrame first = catalog.ReadTable(["sales"], "items", snapshotId: polaris.ItemsSnapshots[0]);

        Assert.Equal(3, polaris.ItemsSnapshots.Length);
        Assert.Equal(["1:a", "3:c", "4:d", "5:null"], Rows(now));
        Assert.Equal(["1:a", "2:b", "3:c"], Rows(first));
    }

    [Fact]
    public void A_partitioned_table_of_a_nested_namespace_reads_only_the_files_a_filter_keeps()
    {
        using var catalog = Catalog();

        using LazyFrame lf = catalog.ScanTable(["sales", "eu"], "parts", includePathColumn: "_file");
        using DataFrame all = lf.Collect();
        using DataFrame jan2 = lf.Filter(Col("dt") == Lit(new DateOnly(2026, 1, 2))).Collect();
        using DataFrame files = jan2.Select(Col("_file")).Unique();

        Assert.Equal(40, all.Height);
        Assert.Equal(13, jan2.Height); // ids 1, 4, ..., 37
        Assert.Equal(polaris.PartsJan2Files, files.Height);
        Assert.All(Enumerable.Range(0, (int)files.Height), i => Assert.Contains("/dt=2026-01-02/", (string)files["_file"][i]!));
    }

    [Fact]
    public void The_tables_files_are_refused_without_the_vended_credentials()
    {
        using var catalog = Catalog();
        string metadata = catalog.Detail(["sales"], "items").MetadataLocation!;

        var e = Assert.ThrowsAny<Exception>(() => DataFrame.ReadIceberg(metadata,
            cloudOptions: CloudOptions.Aws("us-east-1", "minioadmin", "not-the-secret", endpoint: polaris.StoreUrl)));

        Assert.Contains("403", e.Message);
    }

    [Fact]
    public void Detail_tells_the_metadata_the_catalog_sends()
    {
        using var catalog = Catalog();

        IcebergTableDetail d = catalog.Detail(["sales", "eu"], "parts");

        Assert.Equal((2, 1, 40L), (d.FormatVersion, d.SnapshotCount, d.NumRecords));
        Assert.Equal(["bucket[4](id)", "identity(dt)"], d.PartitionBy.Select(p => p.ToString()));
        Assert.StartsWith("s3://warehouse/probe/sales/eu/parts", d.Location);
    }

    [Fact]
    public async Task Lists_longer_than_the_catalogs_largest_page_come_whole()
    {
        using var catalog = Catalog();
        string top = PolarisFixture.NewNamespace();
        catalog.CreateNamespace([top]);
        // Tables and namespaces named apart: Polaris refuses a table whose location is a namespace's.
        string[] names = [.. Enumerable.Range(0, 2 * PolarisFixture.PageSize + 1).Select(i => $"{i}")];
        foreach (string name in names)
        {
            catalog.CreateNamespace([top, $"n{name}"]);
            await polaris.CreateTableAsync([top], $"t{name}");
        }

        Assert.Equal(names.Select(n => $"n{n}"), catalog.ListNamespaces([top]).Select(n => n[1]).Order(StringComparer.Ordinal));
        Assert.Equal(names.Select(n => $"t{n}"), catalog.ListTables([top]).Order(StringComparer.Ordinal));
        Assert.Contains(catalog.ListNamespaces(), n => n.SequenceEqual([top]));
    }

    [Fact]
    public void Refusals_tell_what_to_pass()
    {
        using var defaultScope = new IcebergRestCatalog(polaris.Url, IcebergRestCredentials.OAuth2("root", "s3cr3t"), PolarisFixture.Warehouse);
        var scope = Assert.Throws<CatalogAuthorizationException>(() => defaultScope.ListNamespaces());
        Assert.Contains("invalid_scope", scope.Message);
        Assert.Contains("the scope asked for is 'catalog': pass the scope the catalog grants; Apache Polaris grants PRINCIPAL_ROLE:ALL", scope.Message);

        using var anonymous = new IcebergRestCatalog(polaris.Url, null, PolarisFixture.Warehouse);
        Assert.Contains("asks for credentials and none were given", Assert.Throws<CatalogException>(() => anonymous.ListNamespaces()).Message);

        using var nowhere = new IcebergRestCatalog(polaris.Url, PolarisFixture.Credentials, "nosuch");
        Assert.Contains($"The catalog at {polaris.Url} has no warehouse 'nosuch'", Assert.Throws<CatalogException>(() => nowhere.ListNamespaces()).Message);
    }

    /// <summary>The rows of (id, s) sorted by id, as "id:s".</summary>
    private static string[] Rows(DataFrame df)
    {
        using DataFrame sorted = df.Sort(Col("id"));
        return [.. Enumerable.Range(0, (int)sorted.Height).Select(i => $"{sorted["id"][i]}:{sorted["s"][i] ?? "null"}")];
    }

    private sealed record Row(long id, string s);

    [Fact]
    public void Merge_on_read_deletes_write_their_delete_files_to_the_store_and_merge_them_from_it()
    {
        using var catalog = new IcebergRestCatalog(polaris.Url, PolarisFixture.Credentials, PolarisFixture.Warehouse);
        string ns = PolarisFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b"), new(3, "c"), new(4, "d")]))
            catalog.WriteTable([ns], "t", rows, properties: new Dictionary<string, string> { ["write.delete.mode"] = "merge-on-read" });

        // Two deletes from the one data file: the second reads the first's delete file from the store and replaces it.
        catalog.Delete([ns], "t", Col("id") == 2L);
        catalog.Delete([ns], "t", Col("id") == 3L);

        using (DataFrame read = catalog.ReadTable([ns], "t"))
        using (DataFrame sorted = read.Sort(Col("id")))
            Assert.Equal([1L, 4L], sorted["id"].ToArray<long>());
        using DataFrame snapshots = catalog.Snapshots([ns], "t");
        using DataFrame last = snapshots.Select(Col("operation"), Col("summary").MapOps.Get("removed-delete-files").Alias("removed"),
            Col("summary").MapOps.Get("total-delete-files").Alias("total"), Col("summary").MapOps.Get("total-position-deletes").Alias("positions"));
        Assert.Equal(["append", "delete", "delete"], last["operation"].ToArray<string>());
        Assert.Equal(("1", "1", "2"), (last["removed"].ToArray<string>()[2], last["total"].ToArray<string>()[2], last["positions"].ToArray<string>()[2]));
    }

    [Fact]
    public void Compaction_rewrites_its_groups_side_by_side_through_the_catalog_with_its_credentials()
    {
        using var catalog = new IcebergRestCatalog(polaris.Url, PolarisFixture.Credentials, PolarisFixture.Warehouse);
        string ns = PolarisFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        // Five appends of a row in each of four partitions: four groups of five files, written at once.
        for (int i = 0; i < 5; i++)
        {
            using DataFrame rows = DataFrame.From<Row>([.. "abcd".Select((p, j) => new Row(i * 4 + j, p.ToString()))]);
            catalog.WriteTable([ns], "t", rows, partitionBy: [IcebergPartitionField.Identity("s")]);
        }
        string[] before;
        using (DataFrame read = catalog.ReadTable([ns], "t")) before = Rows(read);

        catalog.RewriteDataFiles([ns], "t");

        using DataFrame after = catalog.ReadTable([ns], "t", includePathColumn: "_file");
        Assert.Equal(before, Rows(after));
        Assert.Equal(20, before.Length);
        Assert.Equal(4, after["_file"].ToArray<string>().Distinct().Count());
    }

    [Fact]
    public void Updates_and_merges_write_through_the_catalog_to_the_store()
    {
        using var catalog = new IcebergRestCatalog(polaris.Url, PolarisFixture.Credentials, PolarisFixture.Warehouse);
        string ns = PolarisFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b"), new(3, "c")]))
            catalog.WriteTable([ns], "t", rows, properties: new Dictionary<string, string> { ["write.update.mode"] = "merge-on-read" });

        catalog.Update([ns], "t", Col("id") == 2L, new Dictionary<string, Expr> { ["s"] = Lit("B") });
        using (DataFrame rows = DataFrame.From<Row>([new(3, "C"), new(4, "d")])) catalog.MergeTable([ns], "t", rows, ["id"]).Execute();

        using DataFrame read = catalog.ReadTable([ns], "t");
        Assert.Equal(["1:a", "2:B", "3:C", "4:d"], Rows(read));
    }

    [Fact]
    public async Task Tables_written_through_the_catalog_with_its_credentials_read_back_and_a_reader_may_not_write()
    {
        using var catalog = new IcebergRestCatalog(polaris.Url, PolarisFixture.Credentials, PolarisFixture.Warehouse);
        string ns = PolarisFixture.NewNamespace();
        catalog.CreateNamespace([ns]);

        // Made with its rows (staged), changed, read back: every file written with the credentials Polaris vends.
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b"), new(3, "c")])) catalog.WriteTable([ns], "t", rows);
        catalog.Delete([ns], "t", Col("id") == 2L);
        using (DataFrame rows = DataFrame.From<Row>([new(4, "d")])) catalog.WriteTable([ns], "t", rows, IcebergSaveMode.Overwrite, overwriteWhere: Col("id") >= 3L);
        using (DataFrame read = catalog.ReadTable([ns], "t"))
        using (DataFrame sorted = read.Sort(Col("id")))
            Assert.Equal([1L, 4L], sorted["id"].ToArray<long>());
        using (DataFrame snapshots = catalog.Snapshots([ns], "t"))
            Assert.Equal(["append", "overwrite", "overwrite"], snapshots["operation"].ToArray<string>());
        Assert.StartsWith("s3://", catalog.Detail([ns], "t").MetadataLocation);

        // A principal that may read the table reads it, and may not write it.
        using var reader = new IcebergRestCatalog(polaris.Url, await polaris.ReaderAsync(), PolarisFixture.Warehouse);
        using (DataFrame read = reader.ReadTable([ns], "t")) Assert.Equal(2, read.Height);
        using DataFrame more = DataFrame.From<Row>([new(5, "e")]);
        var refused = Assert.Throws<Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException>(() => reader.WriteTable([ns], "t", more));
        Assert.Contains("lets this principal read the table but not write it", refused.Message);
        Assert.Contains("TABLE_WRITE_DATA", refused.Message);
        Assert.Throws<Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException>(() => reader.Delete([ns], "t", Col("id") == 1L));
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal(2, read.Height);
    }

    [Fact]
    public async Task Expiry_and_orphan_files_go_through_the_catalog_with_the_credentials_it_vends()
    {
        using var catalog = new IcebergRestCatalog(polaris.Url, PolarisFixture.Credentials, PolarisFixture.Warehouse);
        string ns = PolarisFixture.NewNamespace();
        catalog.CreateNamespace([ns]);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b")])) catalog.WriteTable([ns], "t", rows);
        string first = catalog.Detail([ns], "t").MetadataLocation!;
        using (DataFrame rows = DataFrame.From<Row>([new(3, "c")])) catalog.WriteTable([ns], "t", rows);
        catalog.Delete([ns], "t", Col("id") == 2L);
        var store = CloudOptions.Aws("us-east-1", "minioadmin", "minioadmin", endpoint: polaris.StoreUrl);
        store.Credentials!["aws_allow_http"] = "true";
        using (DataFrame read = DataFrame.ReadIceberg(first, cloudOptions: store)) Assert.Equal(["1:a", "2:b"], Rows(read)); // readable before

        await catalog.ExpireSnapshotsAsync([ns], "t", TimeSpan.Zero, 1);

        using (DataFrame snapshots = catalog.Snapshots([ns], "t")) Assert.Equal(["overwrite"], snapshots["operation"].ToArray<string>());
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal(["1:a", "3:c"], Rows(read));
        // The first snapshot's manifest list is gone from the store (deleted with the credentials Polaris vended).
        var gone = Assert.ThrowsAny<Exception>(() =>
        {
            using DataFrame read = DataFrame.ReadIceberg(first, cloudOptions: store);
        });
        Assert.Contains("snap-", gone.Message);
        // The vended credentials list the table's location: nothing there is old enough to be an orphan.
        Assert.Empty(catalog.FindOrphanFiles([ns], "t"));
        // Objects cannot be made old: files of any age, through the handle. One object planted under the table is the only orphan.
        string location = catalog.Detail([ns], "t").Location.TrimEnd('/');
        string key = location["s3://warehouse/".Length..] + "/data/stray.parquet";
        using (var s3 = new Amazon.S3.AmazonS3Client("minioadmin", "minioadmin",
                   new Amazon.S3.AmazonS3Config { ServiceURL = polaris.StoreUrl, ForcePathStyle = true, UseHttp = true }))
            await s3.PutObjectAsync(new Amazon.S3.Model.PutObjectRequest { BucketName = "warehouse", Key = key, ContentBody = "x" });
        Assert.Equal([$"{location}/data/stray.parquet"], await catalog.Handle.OrphanFilesOfAgeAsync([ns], "t", TimeSpan.Zero, remove: false, null, async: true, default));
        await catalog.Handle.OrphanFilesOfAgeAsync([ns], "t", TimeSpan.Zero, remove: true, null, async: false, default);
        Assert.Empty(await catalog.Handle.OrphanFilesOfAgeAsync([ns], "t", TimeSpan.Zero, remove: false, null, async: true, default));
        await catalog.RemoveOrphanFilesAsync([ns], "t");
        using (DataFrame read = catalog.ReadTable([ns], "t")) Assert.Equal(["1:a", "3:c"], Rows(read));
        // A table pyiceberg wrote (metadata, lists and manifests named its way): no file is an orphan at any age.
        Assert.Empty(await catalog.Handle.OrphanFilesOfAgeAsync(["sales"], "items", TimeSpan.Zero, remove: false, null, async: true, default));
    }
}
