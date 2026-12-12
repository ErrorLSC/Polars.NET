using System.Net;
using System.Text;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Catalog;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Catalog.Unity;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// How Unity Catalog responses are read: leniently (a field of another kind reads as missing), strings unescaped,
/// values that are not strings kept as their JSON text, the last of a repeated field winning, as JSON document
/// readers do.
/// </summary>
public class UnityCatalogJsonTests
{
    private static UnityCatalogClient Client(string response, HttpStatusCode status = HttpStatusCode.OK) =>
        new("http://uc.test/", "tok", new HttpClient(new StubHandler(_ => (status, response))));

    [Fact]
    public void Fields_of_another_kind_read_as_missing()
    {
        TableInfo table = Client("""
            {"name": "t", "table_id": "id", "table_type": "MANAGED",
             "comment": 5, "storage_location": ["s3://x"], "data_source_format": {"a": 1},
             "properties": [], "created_at": "1700000000000", "updated_at": 1.5, "created_by": null,
             "columns": [{"name": "c", "type_name": 1, "position": 2.5, "partition_index": 4294967296}]}
            """).GetTable("main", "default", "t");

        Assert.Null(table.Comment);
        Assert.Null(table.StorageLocation);
        Assert.Null(table.DataSourceFormat);
        Assert.Empty(table.Properties);
        Assert.Null(table.CreatedAt);
        Assert.Null(table.UpdatedAt);
        Assert.Null(table.CreatedBy);
        ColumnInfo column = Assert.Single(table.Columns!);
        Assert.Equal("", column.TypeName);
        Assert.Null(column.Position); // not an integer
        Assert.Null(column.PartitionIndex); // beyond an int
    }

    [Fact]
    public void Columns_that_are_not_a_list_are_none()
    {
        Assert.Null(Client("""{"name": "t", "table_id": "id", "table_type": "MANAGED", "columns": {}}""").GetTable("m", "d", "t").Columns);
        Assert.Null(Client("""{"name": "t", "table_id": "id", "table_type": "MANAGED"}""").GetTable("m", "d", "t").Columns);
    }

    [Fact]
    public void An_item_that_is_not_an_object_has_no_fields_and_takes_none_from_the_one_before()
    {
        var e = Assert.Throws<CatalogException>(() => Client("""
            {"name": "t", "table_id": "id", "table_type": "MANAGED", "columns": [{"name": "a", "position": 0}, 5]}
            """).GetTable("m", "d", "t"));
        Assert.Equal("The catalog response has no 'name' field.", e.Message);

        Assert.Equal("The catalog response has no 'version' number.", Assert.Throws<CatalogException>(() => Client("""
            {"metadata": {"table-uuid": "u"}, "latest-table-version": 3,
             "commits": [{"version": 3, "file-name": "f", "file-size": 1, "file-modification-timestamp": 1}, "x"]}
            """).LoadDeltaTable("m", "d", "t")).Message);
    }

    [Fact]
    public void An_item_takes_no_field_from_the_one_read_before_it()
    {
        TableInfo table = Client("""
            {"name": "t", "table_id": "id", "table_type": "MANAGED",
             "columns": [{"name": "a", "type_name": "INT", "comment": "x", "position": 0, "partition_index": 1}, {"name": "b"}]}
            """).GetTable("m", "d", "t");
        ColumnInfo b = table.Columns![1];
        Assert.Equal(("b", "", null, null, null), (b.Name, b.TypeName, b.Comment, b.Position, b.PartitionIndex));

        Assert.Equal("The catalog response has no 'file-size' number.", Assert.Throws<CatalogException>(() => Client("""
            {"metadata": {"table-uuid": "u"}, "latest-table-version": 4,
             "commits": [{"version": 3, "file-name": "f", "file-size": 1, "file-modification-timestamp": 1},
                         {"version": 4, "file-name": "g", "file-modification-timestamp": 2}]}
            """).LoadDeltaTable("m", "d", "t")).Message);

        // A longer prefix without an expiry: the credentials do not expire (none from the shorter one).
        TemporaryCredentials credentials = Client("""
            {"storage-credentials": [
              {"prefix": "s3://bucket/", "config": {"s3.access-key-id": "wide", "s3.secret-access-key": "1"}, "expiration-time-ms": 1700000000000},
              {"prefix": "s3://bucket/t", "config": {"s3.access-key-id": "near", "s3.secret-access-key": "2"}}]}
            """).GetStagingTableCredentials("id", "s3://bucket/t");
        Assert.Equal(("near", (DateTimeOffset?)null), (credentials.AwsAccessKeyId, credentials.ExpiresAt));
    }

    [Fact]
    public void Every_field_of_a_catalog_and_a_schema_is_read_from_its_own_name()
    {
        CatalogInfo catalog = Client("""
            {"catalogs": [{"name": "n", "comment": "c", "storage_location": "s3://l", "properties": {"p": "1"}, "options": {"o": "2"},
              "created_at": 1, "created_by": "cb", "updated_at": 2, "updated_by": "ub"}]}
            """).ListCatalogs()[0];
        Assert.Equal(("n", "c", "s3://l", "1", "2"), (catalog.Name, catalog.Comment, catalog.StorageLocation, catalog.Properties["p"], catalog.Options["o"]));
        Assert.Equal((1L, "cb", 2L, "ub"),
            (catalog.CreatedAt!.Value.ToUnixTimeMilliseconds(), catalog.CreatedBy, catalog.UpdatedAt!.Value.ToUnixTimeMilliseconds(), catalog.UpdatedBy));

        SchemaInfo schema = Client("""
            {"schemas": [{"name": "n", "comment": "c", "storage_location": "s3://l", "properties": {"p": "1"},
              "created_at": 1, "created_by": "cb", "updated_at": 2, "updated_by": "ub"}]}
            """).ListSchemas("main")[0];
        Assert.Equal(("n", "c", "s3://l", "1"), (schema.Name, schema.Comment, schema.StorageLocation, schema.Properties["p"]));
        Assert.Equal((1L, "cb", 2L, "ub"),
            (schema.CreatedAt!.Value.ToUnixTimeMilliseconds(), schema.CreatedBy, schema.UpdatedAt!.Value.ToUnixTimeMilliseconds(), schema.UpdatedBy));
    }

    [Fact]
    public void Every_field_of_a_table_and_its_columns_is_read_from_its_own_name()
    {
        TableInfo table = Client("""
            {"name": "n", "table_id": "i", "table_type": "tt", "comment": "c", "storage_location": "s3://l", "data_source_format": "f",
             "properties": {"p": "1"}, "created_at": 1, "created_by": "cb", "updated_at": 2, "updated_by": "ub",
             "columns": [{"name": "cn", "type_name": "tn", "type_text": "tx", "type_json": "tj", "position": 3, "comment": "cc", "partition_index": 4}]}
            """).GetTable("m", "d", "t");
        Assert.Equal(("n", "i", "tt", "c", "s3://l", "f", "1"),
            (table.Name, table.TableId, table.TableType, table.Comment, table.StorageLocation, table.DataSourceFormat, table.Properties["p"]));
        Assert.Equal((1L, "cb", 2L, "ub"),
            (table.CreatedAt!.Value.ToUnixTimeMilliseconds(), table.CreatedBy, table.UpdatedAt!.Value.ToUnixTimeMilliseconds(), table.UpdatedBy));
        ColumnInfo c = Assert.Single(table.Columns!);
        Assert.Equal(("cn", "tn", "tx", "tj", 3, "cc", 4), (c.Name, c.TypeName, c.TypeText, c.TypeJson, c.Position, c.Comment, c.PartitionIndex));
    }

    [Fact]
    public void Every_field_of_credentials_and_a_staged_table_is_read_from_its_own_name()
    {
        TemporaryCredentials aws = Client("""
            {"aws_temp_credentials": {"access_key_id": "a", "secret_access_key": "s", "session_token": "t"}, "expiration_time": 5}
            """).GetTableCredentials("id", write: false);
        Assert.Equal(("a", "s", "t", 5L), (aws.AwsAccessKeyId, aws.AwsSecretAccessKey, aws.AwsSessionToken, aws.ExpiresAt!.Value.ToUnixTimeMilliseconds()));
        Assert.Equal("g", Client("""{"gcp_oauth_token": {"oauth_token": "g"}}""").GetTableCredentials("id", write: false).GcpOauthToken);

        UnityStagingTable staging = Client("""
            {"table-id": "i", "location": "s3://b/t",
             "required-protocol": {"min-reader-version": 3, "min-writer-version": 7, "reader-features": ["r"], "writer-features": ["w"]},
             "suggested-protocol": {"reader-features": ["sr"], "writer-features": ["sw"]},
             "required-properties": {"rp": "1"}, "suggested-properties": {"sp": "2"},
             "storage-credentials": [{"prefix": "s3://b/", "config": {"s3.access-key-id": "a", "s3.secret-access-key": "s", "s3.session-token": "t"},
               "expiration-time-ms": 9}]}
            """).CreateStagingTable("m", "d", "t");
        Assert.Equal(("i", "s3://b/t", 3, 7), (staging.TableId, staging.Location, staging.RequiredProtocol.MinReaderVersion, staging.RequiredProtocol.MinWriterVersion));
        Assert.Equal(["r", "w", "sr", "sw"],
            [staging.RequiredProtocol.ReaderFeatures![0], staging.RequiredProtocol.WriterFeatures![0], staging.SuggestedReaderFeatures[0], staging.SuggestedWriterFeatures[0]]);
        Assert.Equal(("1", "2"), (staging.RequiredProperties["rp"], staging.SuggestedProperties["sp"]));
        Assert.Equal(("a", "s", "t", 9L),
            (staging.Credentials.AwsAccessKeyId, staging.Credentials.AwsSecretAccessKey, staging.Credentials.AwsSessionToken, staging.Credentials.ExpiresAt!.Value.ToUnixTimeMilliseconds()));
    }

    [Fact]
    public void Strings_and_field_names_are_unescaped()
    {
        TableInfo table = Client("""
            {"name": "aé\"b\\c", "table_id": "id", "table_type": "MANAGED", "comment": "line\nnext😀"}
            """).GetTable("m", "d", "t");

        Assert.Equal("aé\"b\\c", table.Name);
        Assert.Equal("line\nnext\U0001F600", table.Comment);
    }

    [Fact]
    public void Property_values_that_are_not_strings_keep_their_json_text()
    {
        SchemaInfo schema = Client("""
            {"schemas": [{"name": "s", "properties": {"text": "v\"q", "number": 1.50, "none": null, "flag": true, "nested": {"a": [1, 2]}}}]}
            """).ListSchemas("main")[0];

        Assert.Equal("v\"q", schema.Properties["text"]);
        Assert.Equal("1.50", schema.Properties["number"]);
        Assert.Equal("null", schema.Properties["none"]);
        Assert.Equal("true", schema.Properties["flag"]);
        Assert.Equal("""{"a": [1, 2]}""", schema.Properties["nested"]);
    }

    [Fact]
    public void A_repeated_field_keeps_its_last_value_as_a_json_document_does()
    {
        const string json = """{"name": "first", "name": "last", "table_id": "id", "table_type": "MANAGED"}""";
        using JsonDocument document = JsonDocument.Parse(json);

        Assert.Equal(document.RootElement.GetProperty("name").GetString(), Client(json).GetTable("m", "d", "t").Name);
        Assert.Equal("last", Client(json).GetTable("m", "d", "t").Name);
    }

    [Theory]
    [InlineData("""{"table_id": "id", "table_type": "MANAGED"}""", "The catalog response has no 'name' field.")]
    [InlineData("""{"name": 1, "table_id": "id", "table_type": "MANAGED"}""", "The catalog response has no 'name' field.")]
    [InlineData("""[{"name": "t"}]""", "The catalog response is not a JSON object.")]
    [InlineData(""" "text" """, "The catalog response is not a JSON object.")]
    public void A_response_without_what_is_needed_is_refused(string json, string message) =>
        Assert.Equal(message, Assert.Throws<CatalogException>(() => Client(json).GetTable("m", "d", "t")).Message);

    [Theory]
    [InlineData("<html>")]
    [InlineData("{\"name\": \"t\",")]
    [InlineData("{} {}")]
    [InlineData("")]
    public void A_response_that_is_not_json_is_refused(string text)
    {
        var e = Assert.Throws<CatalogException>(() => Client(text).GetTable("m", "d", "t"));
        Assert.StartsWith("The catalog response is not valid JSON:", e.Message);
    }

    [Fact]
    public void Credentials_take_the_first_cloud_that_is_an_object()
    {
        TemporaryCredentials azure = Client("""
            {"aws_temp_credentials": null, "azure_user_delegation_sas": {"sas_token": "sv=1&sig=x"}, "expiration_time": "soon"}
            """).GetTableCredentials("id", write: false);

        Assert.Equal(CredentialKind.Azure, azure.Kind);
        Assert.Equal("sv=1&sig=x", azure.AzureSasToken);
        Assert.Null(azure.ExpiresAt);

        var e = Assert.Throws<CatalogException>(() => Client("""{"aws_temp_credentials": {"access_key_id": "AK"}}""").GetTableCredentials("id", write: true));
        Assert.Equal("The catalog response has no 'secret_access_key' field.", e.Message);
    }

    [Fact]
    public void Paging_stops_at_a_token_that_is_empty_or_not_a_string()
    {
        Assert.Single(Client("""{"catalogs": [{"name": "a"}], "next_page_token": ""}""").ListCatalogs());
        Assert.Single(Client("""{"catalogs": [{"name": "a"}], "next_page_token": 7}""").ListCatalogs());
        Assert.Empty(Client("""{"catalogs": {"name": "a"}}""").ListCatalogs());
    }

    [Fact]
    public void A_delta_table_is_read_and_its_numbers_must_be_numbers()
    {
        UnityDeltaTable table = Client("""
            {"metadata": {"table-uuid": "u"}, "latest-table-version": 3,
             "commits": [{"version": 3, "file-name": "f.json", "file-size": 10, "file-modification-timestamp": 1700000000000}]}
            """).LoadDeltaTable("m", "d", "t");
        Assert.Equal(("u", 3L), (table.TableUuid, table.LatestVersion));
        Assert.Equal(("f.json", 10L), (table.Commits[0].FileName, table.Commits[0].Size));

        Assert.Equal("The catalog response has no 'latest-table-version'.",
            Assert.Throws<CatalogException>(() => Client("""{"metadata": {"table-uuid": "u"}, "latest-table-version": "3"}""").LoadDeltaTable("m", "d", "t")).Message);
        Assert.Equal("The catalog response has no 'file-size' number.",
            Assert.Throws<CatalogException>(() => Client("""
                {"metadata": {"table-uuid": "u"}, "latest-table-version": 3, "commits": [{"version": 3, "file-name": "f", "file-modification-timestamp": 1}]}
                """).LoadDeltaTable("m", "d", "t")).Message);
        Assert.Equal("The catalog response has no 'metadata' object.",
            Assert.Throws<CatalogException>(() => Client("""{"metadata": "u", "latest-table-version": 3}""").LoadDeltaTable("m", "d", "t")).Message);
        Assert.Empty(Client("""{"metadata": {"table-uuid": "u"}, "latest-table-version": 0, "commits": null}""").LoadDeltaTable("m", "d", "t").Commits);
    }

    [Fact]
    public void A_staged_table_reads_only_the_strings_of_its_lists_and_maps()
    {
        UnityStagingTable staging = Client("""
            {"table-id": "id", "location": "file:///t",
             "required-protocol": {"min-reader-version": 3, "min-writer-version": "7", "reader-features": ["a", 1, null, "b"], "writer-features": "x"},
             "suggested-protocol": [], "required-properties": {"k": "v", "n": 1}, "suggested-properties": "none"}
            """).CreateStagingTable("m", "d", "t");

        Assert.Equal(3, staging.RequiredProtocol.MinReaderVersion);
        Assert.Equal(2, staging.RequiredProtocol.MinWriterVersion); // not a number: the default
        Assert.Equal(["a", "b"], staging.RequiredProtocol.ReaderFeatures);
        Assert.Empty(staging.RequiredProtocol.WriterFeatures!);
        Assert.Empty(staging.SuggestedReaderFeatures);
        Assert.Equal(new Dictionary<string, string?> { ["k"] = "v", ["n"] = null }, staging.RequiredProperties);
        Assert.Empty(staging.SuggestedProperties);
        Assert.Equal(CredentialKind.None, staging.Credentials.Kind); // none vended
    }

    [Fact]
    public void Of_staged_credentials_with_the_same_prefix_the_first_is_taken()
    {
        TemporaryCredentials credentials = Client("""
            {"storage-credentials": [
              {"prefix": "s3://bucket/", "config": {"s3.access-key-id": "first", "s3.secret-access-key": "1"}},
              {"prefix": "s3://bucket/", "config": {"s3.access-key-id": "second", "s3.secret-access-key": "2"}}]}
            """).GetStagingTableCredentials("id", "s3://bucket/t");

        Assert.Equal("first", credentials.AwsAccessKeyId);
    }

    [Fact]
    public void Staged_credentials_for_another_location_are_none()
    {
        TemporaryCredentials credentials = Client("""
            {"storage-credentials": [{"prefix": "s3://other/", "config": {"s3.access-key-id": "AK", "s3.secret-access-key": "SK"}}]}
            """).GetStagingTableCredentials("id", "s3://bucket/t");

        Assert.Equal(CredentialKind.None, credentials.Kind);
    }

    [Fact]
    public void Copied_members_leave_out_one_name_and_keep_the_values_as_written()
    {
        const string configuration = "{\"clusteringColumns\":[[\"col-1\"],[\"a\\\"b\"]],\"domainName\":\"delta.clustering\",\"n\":1.50,\"o\":{\"x\":null},\"\u00e9\":\"\u00e9\"}";
        using var buffer = UnityCatalogClient.WriteJson(w => CatalogJson.CopyMembers(w, configuration, except: "domainName"));

        // Names as the writer writes them (non-ASCII escaped), values as they were.
        Assert.Equal("{\"clusteringColumns\":[[\"col-1\"],[\"a\\\"b\"]],\"n\":1.50,\"o\":{\"x\":null},\"\\u00E9\":\"\u00e9\"}",
            Encoding.UTF8.GetString(buffer.WrittenSpan));
    }

    [Fact]
    public void A_configuration_that_is_not_an_object_is_refused()
    {
        Assert.ThrowsAny<FormatException>(() =>
        {
            using var buffer = UnityCatalogClient.WriteJson(w => CatalogJson.CopyMembers(w, "[1]", except: "domainName"));
        });
    }
}
