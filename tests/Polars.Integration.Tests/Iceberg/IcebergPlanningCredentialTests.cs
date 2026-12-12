using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Credentials a catalog vends with its plans only (its loaded tables come without any): a scan it plans reads the
/// files with them, where the same settings without them cannot (<see cref="IcebergPlanningS3Fixture"/>, MinIO).
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergPlanningCredentialTests(IcebergPlanningS3Fixture server) : IClassFixture<IcebergPlanningS3Fixture>
{
    private sealed record Row(long id, string s);

    [PlanningFact]
    public void A_scan_the_catalog_plans_reads_with_the_credentials_vended_with_its_plan()
    {
        using var catalog = new IcebergRestCatalog(server.Url);
        string ns = $"n{Guid.NewGuid():N}"[..12];
        catalog.CreateNamespace([ns]);
        using (DataFrame rows = DataFrame.From<Row>([new(1, "a"), new(2, "b")])) catalog.WriteTable([ns], "t", rows, cloudOptions: server.Admin());

        using (DataFrame read = catalog.ScanTable([ns], "t", cloudOptions: server.Keyless()).Sort("id").Collect())
            Assert.Equal([1L, 2L], read["id"].ToArray<long>());

        // The same files, read with the same settings by their metadata (planned here, no plan credentials): refused.
        string metadata = catalog.Detail([ns], "t").MetadataLocation!;
        Assert.ThrowsAny<Exception>(() => LazyFrame.ScanIceberg(metadata, cloudOptions: server.Keyless()).Collect());
    }
}
