using System.Net;
using System.Text;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.Unity;
using Kaminari.Seseragi.Lakehouse.Delta;
using Polars.NET.Core;
using Polars.NET.Core.Wrappers;

namespace Polars.CSharp.Tests;

/// <summary>Operations on a catalog-managed table of Unity Catalog go through the catalog, or are refused before anything else.</summary>
public class UnityCatalogScopeTests
{
    /// <summary>A catalog with one managed table, whose Delta API knows no table.</summary>
    private sealed class Server(string location) : HttpMessageHandler
    {
        public List<string> Paths { get; } = [];

        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string path = request.RequestUri!.AbsolutePath;
            Paths.Add(path);
            string body = path.EndsWith("/tables/c.s.t", StringComparison.Ordinal)
                ? $$$"""
                  {"catalog_name": "c", "schema_name": "s", "name": "t", "table_id": "id", "table_type": "MANAGED", "data_source_format": "DELTA",
                   "storage_location": "{{{location}}}", "properties": {"delta.feature.catalogManaged": "supported"}}
                  """
                : """{"aws_temp_credentials": {"access_key_id": "a", "secret_access_key": "k", "session_token": "t"}}""";
            return new HttpResponseMessage(path.Contains("/delta/", StringComparison.Ordinal) ? HttpStatusCode.NotFound : HttpStatusCode.OK)
            {
                Content = new StringContent(body, Encoding.UTF8, "application/json"),
            };
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(Send(request, cancellationToken));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_operation_asks_the_catalog_for_the_tables_log(bool async)
    {
        var server = new Server("file:///nowhere/t");
        using var handle = new CatalogHandle(new UnityCatalogClient("http://uc.test/", "token", new HttpClient(server)));

        await Assert.ThrowsAsync<CatalogException>(() => PolarsWrapper.CatalogHistoryAsync(handle, "c", "s", "t", 1, null, null, async, default).AsTask());
        Assert.Contains("/delta/", server.Paths[^1]);

        server.Paths.Clear();
        DeltaException refused = await Assert.ThrowsAsync<DeltaException>(() =>
            PolarsWrapper.CatalogVacuumAsync(handle, "c", "s", "t", 0, false, false, false, null, null, async, default).AsTask());
        Assert.Contains("VACUUM is not supported on the catalog-managed table c.s.t", refused.Message);
        Assert.DoesNotContain(server.Paths, static p => p.Contains("/delta/", StringComparison.Ordinal));
    }
}
