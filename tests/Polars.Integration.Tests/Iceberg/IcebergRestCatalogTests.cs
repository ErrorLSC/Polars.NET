using System.Net;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.IcebergRest;
using Polars.Integration.Tests.Fixtures;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// The Iceberg REST client against Apache Iceberg's REST catalog test server: its configuration, namespaces (nested
/// ones through the separator it names), properties, tables, errors, and its OAuth2 token endpoint.
/// </summary>
[Trait("Iceberg", "Rest")]
public class IcebergRestCatalogTests(IcebergRestFixture rest) : IClassFixture<IcebergRestFixture>
{
    private IcebergRestClient Client() => new(rest.Url, null, null, null);

    [Fact]
    public void The_configuration_names_the_separator()
    {
        using var client = Client();

        Assert.Equal("%2E", client.Properties["namespace-separator"]);
    }

    [Fact]
    public void Nested_namespaces_are_created_listed_and_dropped()
    {
        using var client = Client();
        string top = IcebergRestFixture.NewNamespace();

        client.CreateNamespace([top]);
        var properties = client.CreateNamespace([top, "eu"], new Dictionary<string, string> { ["owner"] = "kernel" });

        Assert.Equal("kernel", properties["owner"]);
        Assert.Contains([top], client.ListNamespaces());
        Assert.Equal([[top, "eu"]], client.ListNamespaces([top]));
        Assert.True(client.NamespaceExists([top, "eu"]));
        Assert.False(client.NamespaceExists([top, "us"]));
        // The server decodes a dot as its separator too (%2E), so a level named with a dot is the nested namespace: as
        // for Java's client, such levels cannot be told apart there.
        Assert.True(client.NamespaceExists([$"{top}.eu"]));
        client.CreateNamespace([top, "a b"]);
        Assert.True(client.NamespaceExists([top, "a b"]));
        Assert.Equal([[top, "a b"], [top, "eu"]], client.ListNamespaces([top]).OrderBy(n => n[1], StringComparer.Ordinal));
        client.DropNamespace([top, "a b"]);
        Assert.Equal("kernel", client.NamespaceProperties([top, "eu"])["owner"]);

        client.DropNamespace([top, "eu"]);
        client.DropNamespace([top]);
        Assert.False(client.NamespaceExists([top]));
    }

    [Fact]
    public void Namespaces_under_a_parent_of_two_levels_are_listed()
    {
        using var client = Client();
        string top = IcebergRestFixture.NewNamespace();
        client.CreateNamespace([top]);
        client.CreateNamespace([top, "eu"]);
        client.CreateNamespace([top, "eu", "de"]);
        client.CreateNamespace([top, "eu", "fr"]);

        Assert.Equal([[top, "eu", "de"], [top, "eu", "fr"]], client.ListNamespaces([top, "eu"]).OrderBy(n => n[2], StringComparer.Ordinal));
        Assert.Empty(client.ListNamespaces([top, "eu", "de"]));
        Assert.True(client.NamespaceExists([top, "eu", "fr"]));
    }

    [Fact]
    public void Properties_are_set_and_removed()
    {
        using var client = Client();
        string ns = IcebergRestFixture.NewNamespace();
        client.CreateNamespace([ns], new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" });

        IcebergNamespaceUpdate update = client.UpdateNamespaceProperties([ns], new Dictionary<string, string> { ["a"] = "10", ["c"] = "3" }, ["b", "zz"]);

        Assert.Equal(["a", "c"], update.Updated.Order());
        Assert.Equal(["b"], update.Removed);
        Assert.Equal(["zz"], update.Missing);
        var properties = client.NamespaceProperties([ns]);
        Assert.Equal(("10", "3", false), (properties["a"], properties["c"], properties.ContainsKey("b")));
    }

    [Fact]
    public async Task Tables_of_a_nested_namespace_are_listed_and_found()
    {
        using var client = Client();
        string top = IcebergRestFixture.NewNamespace();
        client.CreateNamespace([top]);
        client.CreateNamespace([top, "eu"]);
        await rest.CreateTableAsync($"{top}%2Eeu", "orders");
        await rest.CreateTableAsync($"{top}%2Eeu", "items");

        Assert.Equal(["items", "orders"], client.ListTables([top, "eu"]).Order());
        Assert.Empty(client.ListTables([top]));
        Assert.True(client.TableExists([top, "eu"], "orders"));
        Assert.False(client.TableExists([top, "eu"], "missing"));
        Assert.False(client.TableExists([top], "orders"));
    }

    [Fact]
    public void Errors_are_told_by_the_servers_type_and_message()
    {
        using var client = Client();
        string ns = IcebergRestFixture.NewNamespace();
        client.CreateNamespace([ns]);

        var exists = Assert.Throws<CatalogException>(() => client.CreateNamespace([ns]));
        Assert.Equal(HttpStatusCode.Conflict, exists.StatusCode);
        Assert.EndsWith($"AlreadyExistsException: Namespace already exists: {ns}", exists.Message);

        var missing = Assert.Throws<CatalogException>(() => client.ListTables([$"{ns}x"]));
        Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        Assert.EndsWith($"NoSuchNamespaceException: Namespace does not exist: {ns}x", missing.Message);
    }

    [Fact]
    public void The_public_catalog_authenticates_with_a_token_or_client_credentials()
    {
        string ns = IcebergRestFixture.NewNamespace();
        using (var oauth = new Polars.CSharp.IcebergRestCatalog(rest.Url, Polars.CSharp.IcebergRestCredentials.OAuth2("kernel", "secret", scope: "catalog")))
        {
            oauth.CreateNamespace([ns]);
            Assert.True(oauth.NamespaceExists([ns]));
        }
        using var bearer = new Polars.CSharp.IcebergRestCatalog(rest.Url, Polars.CSharp.IcebergRestCredentials.Bearer("any"));
        Assert.Contains([ns], bearer.ListNamespaces());
    }

    [Fact]
    public void A_token_from_the_servers_token_endpoint_is_sent()
    {
        using var client = new IcebergRestClient(rest.Url,
            new OAuth2ClientCredentials($"{rest.Url}/v1/oauth/tokens", "kernel", "secret", null, null), null, null);

        string ns = IcebergRestFixture.NewNamespace();
        client.CreateNamespace([ns]);

        Assert.True(client.NamespaceExists([ns]));
    }
}
